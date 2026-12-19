use std::{io::{self, ErrorKind}, marker::PhantomData, pin::pin, sync::atomic::{AtomicU64, Ordering}, time::Duration};

use futures::TryStreamExt;
use parking_lot::Mutex;
use tokio::{io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt}, select, sync::mpsc};
use yazi_fs::{engine::{Attrs, FileBuilder, Transit}, identity::Sameness, stat::{Stat, StatMode}};
use yazi_macro::ok_or_not_found;
use yazi_shared::url::{UrlBuf, UrlCow, UrlLike};
use yazi_shim::tokio::SenderExt;

use super::{CopyStrategy, PER_CHUNK};
use crate::engine::{self, Demand, FileCursor, Resolver, RwFile, Successor};

pub(crate) struct Copier<E> {
	from:    UrlBuf,
	to:      UrlBuf,
	attrs:   Attrs,
	replace: bool,

	acc:     AtomicU64,
	bitmap:  Mutex<Vec<u8>>,
	tx:      mpsc::Sender<io::Result<u64>>,
	_engine: PhantomData<fn() -> E>,
}

impl<E: 'static> Copier<E>
where
	Self: CopyStrategy,
{
	pub(crate) fn spawn(from: UrlBuf, to: UrlBuf, attrs: Attrs, replace: bool) -> Transit {
		let (tx, rx) = mpsc::channel(20);
		let copier = Self {
			from,
			to,
			attrs,
			replace,
			acc: AtomicU64::new(0),
			bitmap: Mutex::new(Vec::new()),
			tx,
			_engine: PhantomData,
		};

		Transit::new(rx, tokio::spawn(copier.watch()))
	}

	async fn watch(self) {
		let mut done = pin!(self.work());

		let result = loop {
			select! {
				biased;
				r = &mut done => break r,
				_ = tokio::time::sleep(Duration::from_secs(3)) => self.report().await,
			}
		};

		self.report().await;
		if let Err(e) = result {
			self.tx.send(Err(e)).await.ok();
		}
	}

	async fn report(&self) {
		let n = self.acc.swap(0, Ordering::Relaxed);
		if n > 0 {
			self.tx.send(Ok(n)).await.ok();
		}
	}

	async fn work(&self) -> io::Result<()> {
		// Reject special sources before opening, since opening a FIFO can block indefinitely.
		let mut stat = engine::stat(&self.from).await?;
		stat.mode = self.perm(Self::check_file(stat)?);

		// Prepare the destination.
		let identity = self.prepare().await?;

		// Open the source.
		let src = engine::open(&self.from).await?;
		self.tx.ensure_open()?;

		// If the source and destination are known to be different, copy directly to the destination.
		if identity.is_different() {
			if !self.replace {
				ok_or_not_found!(engine::stat(&self.to).await.and_then(Self::check_file));
			}
			let mut dst = Demand::default()
				.create(true)
				.truncate(true)
				.write(true)
				.attrs(stat.mode)
				.open(&self.to)
				.await?;
			return self.copy_start(src, &mut dst, stat).await;
		}

		// Replace links and unverified aliases only after copying successfully.
		let dst = if self.replace { self.to.as_cow() } else { self.destination().await? };
		let mut successor = match self.resume(&stat).await {
			Some(successor) => successor,
			None => Successor::new(&dst).await?,
		};
		let result = self.copy_start(src, &mut successor, stat).await;

		match result {
			Ok(()) => {
				if yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
					let _ = yazi_fs::resume::remove(&self.to.to_string());
				}
				successor.replace(&dst).await.map(|_| ())
			}
			Err(e)
				if e.kind() == ErrorKind::Interrupted
					&& yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) =>
			{
				let part_url = successor.retain();
				let bitmap = self.bitmap.lock().clone();
				let (_, src_mtime) = yazi_fs::resume::sig_from_stat(&stat);
				let record = yazi_fs::resume::Record {
					to: self.to.to_string(),
					part_url: Some(part_url.to_string()),
					offset: 0,
					bitmap: Some(bitmap),
					src_len: stat.len,
					src_mtime,
					ts: yazi_fs::resume::now_secs(),
					done: false,
				};
				let to = record.to.clone();
				let _ = yazi_fs::resume::put(&to, record);
				Err(e)
			}
			Err(e) => Err(e),
		}
	}

	/// Opt-in resume: adopt the retained partial for this destination when its record
	/// validates; anything unusable is discarded (part + record) so the fresh copy
	/// starts clean. Never fails the transfer — worst case is a full copy.
	async fn resume(&self, stat: &Stat) -> Option<Successor> {
		if !yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
			return None;
		}

		let key = self.to.to_string();
		let records = yazi_fs::resume::load();
		let record = records.get(&key)?;
		let Some(part) = record.part_url.as_deref().and_then(|p| p.parse::<UrlBuf>().ok()) else {
			Self::discard(&key, record).await;
			return None;
		};

		let Ok(part_stat) = engine::stat(&part).await else {
			Self::discard(&key, record).await;
			return None;
		};
		if !yazi_fs::resume::resumable(
			record,
			part_stat.len,
			yazi_fs::resume::sig_from_stat(stat),
			PER_CHUNK,
		) {
			Self::discard(&key, record).await;
			return None;
		}

		match Successor::adopt(&part).await {
			// Seed only once the part is adopted: a failed adoption must not leave marked
			// chunks behind for the fresh copy to skip (that would leave zero-filled holes).
			Ok(successor) => {
				*self.bitmap.lock() = record.bitmap.clone().unwrap_or_default();
				let skipped: u64 = (0..record.src_len.div_ceil(PER_CHUNK))
					.filter(|i| self.is_marked(*i))
					.map(|i| PER_CHUNK.min(record.src_len - i * PER_CHUNK))
					.sum();
				self.advance(skipped);
				Some(successor)
			}
			Err(_) => {
				Self::discard(&key, record).await;
				None
			}
		}
	}

	async fn discard(key: &str, record: &yazi_fs::resume::Record) {
		if let Some(part) = record.part_url.as_deref().and_then(|p| p.parse::<UrlBuf>().ok()) {
			_ = engine::remove_file(part).await;
		}
		_ = yazi_fs::resume::remove(key);
	}

	async fn prepare(&self) -> io::Result<Sameness> {
		let lstat = if self.replace {
			Some(ok_or_not_found!(engine::lstat(&self.to).await, return Ok(Sameness::Unknown)))
		} else {
			None
		};

		// Replace the link itself, but never replace the source entry.
		if lstat.is_some_and(Stat::is_indirect) {
			if ok_or_not_found!(engine::same_entry(&self.from, &self.to).await).is_same() {
				return Err(io::Error::new(ErrorKind::InvalidInput, "Cannot copy a link onto itself"));
			}
			return Ok(Sameness::Unknown);
		}

		// Reject copying a file onto itself, since that can result in data loss.
		let identity = ok_or_not_found!(engine::same_file(&self.from, &self.to).await);
		if identity.is_same() {
			return Err(io::Error::new(ErrorKind::InvalidInput, "Cannot copy a file onto itself"));
		}

		if let Some(st) = lstat {
			Self::check_file(st)?;
			if !st.contains(StatMode::U_WRITE) {
				engine::set_attrs(&self.to, st.mode | StatMode::U_WRITE).await?;
			}
		}

		Ok(identity)
	}

	async fn copy_start(&self, mut src: RwFile, dst: &mut RwFile, stat: Stat) -> io::Result<()> {
		select! {
			biased;
			_ = self.tx.closed() => Err(ErrorKind::Interrupted.into()),
			r = async {
				self.copy(&mut src, dst, stat.len).await?;

				drop(src);
				dst.set_attrs(Attrs { mode: Some(stat.mode), ..self.attrs }).await.ok();

				Ok(())
			} => r,
		}
	}

	pub(crate) async fn copy_default(
		&self,
		src: &mut RwFile,
		dst: &mut RwFile,
		len: u64,
	) -> io::Result<()> {
		if len > 0 && src.random().read() && dst.random().write() {
			self.copy_random(len, src, dst).await
		} else {
			self.copy_sequential(src, dst).await
		}
	}

	async fn copy_sequential(&self, src: &mut RwFile, dst: &mut RwFile) -> io::Result<()> {
		let result = self.copy_buffered(src, dst).await;
		let shutdown = dst.shutdown().await;

		result.and(shutdown)
	}

	async fn copy_random(&self, len: u64, src: &RwFile, dst: &RwFile) -> io::Result<()> {
		dst.set_len(len).await?;

		let chunks = 0..len.div_ceil(PER_CHUNK);
		futures::stream::iter(chunks.map(Ok))
			.try_for_each_concurrent(4, |i| self.copy_chunk(i, len, src, dst))
			.await
	}

	async fn copy_chunk(&self, i: u64, len: u64, src: &RwFile, dst: &RwFile) -> io::Result<()> {
		if self.is_marked(i) {
			return Ok(());
		}

		let offset = i * PER_CHUNK;
		let take = PER_CHUNK.min(len - offset);

		let mut reader = FileCursor::reader(src, offset).await?.take(take);
		let mut writer = FileCursor::writer(dst, offset).await?;

		let result = self.copy_buffered(&mut reader, &mut writer).await;
		let copied = take - reader.limit();
		drop(reader);

		let shutdown = if result.is_err() {
			// Discard unsent buffered bytes on failure, but still finish the underlying write stream.
			writer.get_mut().shutdown().await
		} else {
			writer.shutdown().await
		};
		drop(writer);

		result.and(shutdown)?;
		if copied != take {
			return Err(io::Error::other(format!(
				"short copy for chunk {i}: copied {copied} bytes, expected {take}"
			)));
		}

		self.mark_chunk(i);
		Ok(())
	}

	fn is_marked(&self, i: u64) -> bool {
		let bitmap = self.bitmap.lock();
		let (byte_idx, bit_idx) = ((i / 8) as usize, (i % 8) as usize);
		byte_idx < bitmap.len() && bitmap[byte_idx] & (1 << bit_idx) != 0
	}

	fn mark_chunk(&self, i: u64) {
		let mut bitmap = self.bitmap.lock();
		let byte_idx = (i / 8) as usize;
		let bit_idx = (i % 8) as usize;
		if byte_idx >= bitmap.len() {
			bitmap.resize(byte_idx + 1, 0);
		}
		bitmap[byte_idx] |= 1 << bit_idx;
	}

	async fn copy_buffered(
		&self,
		src: &mut (impl AsyncRead + Unpin),
		dst: &mut (impl AsyncWrite + Unpin),
	) -> io::Result<()> {
		let mut buf = vec![0; 128 * 1024];

		loop {
			let n = src.read(&mut buf).await?;
			if n == 0 {
				return Ok(());
			}

			dst.write_all(&buf[..n]).await?;
			self.advance(n as u64);
		}
	}

	pub(crate) fn advance(&self, n: u64) { self.acc.fetch_add(n, Ordering::Relaxed); }

	async fn destination(&self) -> io::Result<UrlCow<'_>> {
		let lstat = ok_or_not_found!(engine::lstat(&self.to).await, return Ok(self.to.as_cow()));
		if !lstat.is_indirect() {
			Self::check_file(lstat)?;
			return Ok(self.to.as_cow());
		}

		select! {
			biased;
			_ = self.tx.closed() => Err(ErrorKind::Interrupted.into()),
			r = async {
				let dst = Resolver::new(&self.to).resolve().await?;
				ok_or_not_found!(engine::stat(&dst).await.and_then(Self::check_file));
				Ok(dst)
			} => r,
		}
	}

	fn perm(&self, src: StatMode) -> StatMode { self.attrs.mode.unwrap_or(src).without_setid() }

	fn check_file(stat: Stat) -> io::Result<StatMode> {
		if stat.is_file() {
			Ok(stat.mode)
		} else {
			Err(io::Error::new(ErrorKind::InvalidInput, "Not a regular file"))
		}
	}
}

#[cfg(test)]
mod tests {
	use std::{os::unix::fs::PermissionsExt, sync::atomic::Ordering, time::Duration};

	use tokio::io::AsyncWriteExt;
	use yazi_fs::engine::Attrs;
	use yazi_shared::url::{AsUrl, UrlLike};

	use super::*;
	use crate::{engine::lua::Lua, test_util::{GUARD, test_dir}};

	fn url(path: &std::path::Path) -> UrlBuf { UrlBuf::from(path.to_owned()) }

	fn payload(len: u64) -> Vec<u8> { (0..len).map(|i| (i % 251) as u8).collect() }

	async fn poll_record(key: &str) -> yazi_fs::resume::Record {
		for _ in 0..200 {
			if let Some(record) = yazi_fs::resume::load().get(key) {
				return record.clone();
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
		panic!("no resume record written");
	}

	// I2/I3: cancel mid-copy — the part is retained and the interrupt recorded; re-issue
	// completes the transfer cleanly (resumed when the bitmap validates, full copy otherwise).
	#[tokio::test]
	async fn cancel_retains_part_and_record() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("cancel");
		let len = 128 * 1024 * 1024;
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		std::fs::write(&src, payload(len)).unwrap();

		let key = url(&dst).to_string();
		let rx = Copier::<Lua<'static>>::spawn(url(&src), url(&dst), Attrs::default(), false);

		// Cancel once the successor temp exists, so the interrupt lands after the
		// pre-copy checkpoints (where a closed receiver exits without recording).
		let mut part = None;
		for _ in 0..1000 {
			part = std::fs::read_dir(&dir)
				.unwrap()
				.filter_map(Result::ok)
				.map(|e| e.path())
				.find(|p| p.extension().is_some_and(|e| e == "yazitmp"));
			if part.is_some() {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		let part = part.expect("successor temp never appeared");
		drop(rx);

		let record = poll_record(&key).await;
		assert_eq!(record.part_url, Some(url(&part).to_string()), "record points at the retained part");
		assert!(engine::stat(&url(&part)).await.is_ok(), "part retained");
		assert!(!dst.exists());

		let total = Copier::<Lua<'static>>::spawn(url(&src), url(&dst), Attrs::default(), false)
			.total()
			.await
			.unwrap();
		assert_eq!(total, len);
		assert_eq!(std::fs::read(&dst).unwrap(), payload(len));
		assert!(yazi_fs::resume::load().is_empty(), "record removed on success");
		assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2, "no leftover temps");
	}

	// I1: seeded resume — the marked chunk is trusted as-is, the unmarked one is re-copied.
	#[tokio::test]
	async fn seeded_resume_trusts_marked_chunks() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("seeded");
		let chunk = 8 * 1024 * 1024;
		let len = chunk + 4096;
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		std::fs::write(&src, payload(len)).unwrap();
		let src_mtime = yazi_fs::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap()).1;

		// Part: chunk 0 garbage (marked -> trusted), chunk 1 zeros (unmarked -> re-copied).
		let part = dir.join(".part");
		let mut part_data = vec![0xa5u8; len as usize];
		part_data[chunk as usize..].fill(0);
		std::fs::write(&part, &part_data).unwrap();

		let key = url(&dst).to_string();
		yazi_fs::resume::put(&key, yazi_fs::resume::Record {
			to: key.clone(),
			part_url: Some(url(&part).to_string()),
			offset: 0,
			bitmap: Some(vec![0b01]),
			src_len: len,
			src_mtime,
			ts: yazi_fs::resume::now_secs(),
			done: false,
		})
		.unwrap();

		let total = Copier::<Lua<'static>>::spawn(url(&src), url(&dst), Attrs::default(), false)
			.total()
			.await
			.unwrap();
		assert_eq!(total, len, "skipped + copied bytes account for the whole file");

		let dst_data = std::fs::read(&dst).unwrap();
		assert_eq!(
			&dst_data[..chunk as usize],
			&part_data[..chunk as usize],
			"marked chunk trusted as-is"
		);
		assert_eq!(
			&dst_data[chunk as usize..],
			&payload(len)[chunk as usize..],
			"unmarked chunk re-copied"
		);
		assert!(yazi_fs::resume::load().is_empty());
	}

	// A record whose source changed is discarded (part + record) and full-copies instead.
	#[tokio::test]
	async fn tampered_record_falls_back_to_full_copy() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("tampered");
		let len = 4096;
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		std::fs::write(&src, payload(len)).unwrap();

		let part = dir.join(".part");
		std::fs::write(&part, vec![0u8; len as usize]).unwrap();
		let key = url(&dst).to_string();
		yazi_fs::resume::put(&key, yazi_fs::resume::Record {
			to:        key.clone(),
			part_url:  Some(url(&part).to_string()),
			offset:    0,
			bitmap:    Some(vec![0b01]),
			src_len:   len,
			src_mtime: 1,
			ts:        yazi_fs::resume::now_secs(),
			done:      false,
		})
		.unwrap();

		let total = Copier::<Lua<'static>>::spawn(url(&src), url(&dst), Attrs::default(), false)
			.total()
			.await
			.unwrap();
		assert_eq!(total, len);
		assert_eq!(std::fs::read(&dst).unwrap(), payload(len));
		assert!(!part.exists(), "tampered part discarded");
		assert!(yazi_fs::resume::load().is_empty(), "record discarded");
	}

	// I6: flag off — cancellation leaves no record and no retained temp.
	#[tokio::test]
	async fn flag_off_writes_nothing() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);

		let dir = test_dir("flag-off");
		let src = dir.join("src");
		std::fs::write(&src, payload(1024)).unwrap();

		let rx =
			Copier::<Lua<'static>>::spawn(url(&src), url(&dir.join("dst")), Attrs::default(), false);
		drop(rx);

		for _ in 0..200 {
			if std::fs::read_dir(&dir).unwrap().count() == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
		assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "guard removed the temp");
		assert!(yazi_fs::resume::load().is_empty());
	}

	// I1b: a part that cannot be adopted (stat passes, open-for-write fails) must not
	// leak its seeded marks into the fresh copy — that would leave zero-filled holes.
	#[tokio::test]
	async fn resume_adopt_failure_copies_fresh() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("adopt-fail");
		let len = 2 * 8 * 1024 * 1024;
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		let data = payload(len);
		std::fs::write(&src, &data).unwrap();

		let part = dir.join(".part");
		std::fs::write(&part, &data).unwrap();
		// stat still succeeds; opening it for write fails (mode 000).
		std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o000)).unwrap();

		let src_mtime = yazi_fs::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap()).1;
		let key = url(&dst).to_string();
		yazi_fs::resume::put(&key, yazi_fs::resume::Record {
			to: key.clone(),
			part_url: Some(url(&part).to_string()),
			offset: 0,
			bitmap: Some(vec![0b01]), // chunk 0 marked — must not survive the failed adoption
			src_len: len,
			src_mtime,
			ts: yazi_fs::resume::now_secs(),
			done: false,
		})
		.unwrap();

		let total = Copier::<Lua<'static>>::spawn(url(&src), url(&dst), Attrs::default(), false)
			.total()
			.await
			.unwrap();
		assert_eq!(total, len);
		assert_eq!(std::fs::read(&dst).unwrap(), data, "fresh copy is complete, no holes");
		assert!(yazi_fs::resume::load().is_empty());

		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);
	}

	// I3: the deterministic temp is reused across attempts (open-or-create, no truncate).
	#[tokio::test]
	async fn deterministic_temp_reused() {
		let dir = test_dir("deterministic");
		let target = dir.join("dst");
		let key = "deadbeef";

		let mut s1 = Successor::new_deterministic(&target, key).await.unwrap();
		let url1 = s1.as_url().to_string();
		s1.write_all(b"keep").await.unwrap();
		s1.retain();

		let mut s2 = Successor::new_deterministic(&target, key).await.unwrap();
		assert_eq!(s2.as_url().to_string(), url1, "same key -> same temp url");
		s2.write_all(b"XX").await.unwrap();
		let url2 = s2.retain();

		// Writes start at position 0; the untouched tail proves the open did not truncate.
		assert_eq!(std::fs::read(url2.as_local().unwrap()).unwrap(), b"XXep");
	}
}
