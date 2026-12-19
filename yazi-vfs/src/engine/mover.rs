use std::io::{self, ErrorKind};

use tokio::{join, select, sync::mpsc};
use yazi_fs::{engine::{Attrs, Engine, Transit}, resume, stat::Stat};
use yazi_macro::ok_or_not_found;
use yazi_shared::{path::PathBufDyn, url::{AsUrl, UrlBuf, UrlLike}};
use yazi_shim::{io::ErrorExt, tokio::SenderExt};

use super::{Engines, engine};
use crate::{Identity, VfsStat};

pub(super) struct Mover {
	from:   UrlBuf,
	to:     UrlBuf,
	attrs:  Attrs,
	follow: bool,

	tx: mpsc::Sender<io::Result<u64>>,
	rx: Option<mpsc::Receiver<io::Result<u64>>>,
}

impl Mover {
	pub(super) fn new(from: UrlBuf, to: UrlBuf, attrs: Attrs, follow: bool) -> Self {
		let (tx, rx) = mpsc::channel(20);

		Self { from, to, attrs, follow, tx, rx: Some(rx) }
	}

	pub(super) fn spawn(mut self) -> Transit {
		let rx = self.rx.take().unwrap();

		let handle = tokio::spawn(async move {
			let result = select! {
				biased;
				_ = self.tx.closed() => return,
				r = self.work() => r,
			};

			if !matches!(result, Ok(0)) {
				self.tx.send(result).await.ok();
			}
		});

		Transit::new(rx, handle)
	}

	async fn work(&self) -> io::Result<u64> {
		if ok_or_not_found!(engine::same_entry(&self.from, &self.to).await).is_same() {
			return Ok(0);
		}

		let lstat = engine::lstat(&self.from).await?;
		self.fallback(lstat).await
	}

	async fn fallback(&self, lstat: Stat) -> io::Result<u64> {
		let stat = self.follow(lstat).await?;
		let key = self.to.to_string();
		let remaining = if stat.is_orphan() || (stat.is_indirect() && !self.follow) {
			self.symlink(stat).await.map(|()| stat.len)?
		} else if stat.is_dir() {
			return Err(ErrorKind::IsADirectory.into());
		} else {
			// CopyDone (move delete-leg): the copy leg already completed; a retry deletes
			// only — but only while the destination still holds the source content.
			let dst_len = engine::lstat(&self.to).await.ok().map(|s| s.len);
			let sig = resume::sig_from_stat(&stat);
			if resume::copy_done(resume::load().get(&key), sig, dst_len)
				&& self.probe_copy_done(stat.len).await
			{
				stat.len
			} else {
				engine::copy(&self.from, &self.to, self.attrs, true).await?.forward(&self.tx).await?;
				resume::copy_done_write(&key, sig);
				0
			}
		};

		self.tx.ensure_open()?;
		let removed = if lstat.is_dir_like() {
			engine::remove_dir(&self.from).await
		} else {
			engine::remove_file(&self.from).await
		};
		if let Err(e) = removed {
			// The source is already gone: with the copy in place the move is done.
			if e.kind() != ErrorKind::NotFound {
				return Err(e);
			}
		}

		resume::copy_done_clear(&key);
		Ok(remaining)
	}

	/// CopyDone guard: the destination must still hold the source content — a same-length
	/// rewrite that the (len, mtime) signature cannot see forces a full copy.
	async fn probe_copy_done(&self, len: u64) -> bool {
		let (Ok(mut src), Ok(mut dst)) = (join!(engine::open(&self.from), engine::open(&self.to)))
		else {
			return false;
		};
		resume::probe_async(&mut src, &mut dst, &resume::windows(len)).await
	}

	async fn follow(&self, lstat: Stat) -> io::Result<Stat> {
		if self.follow { Stat::from_follow(&self.from, lstat).await } else { Ok(lstat) }
	}

	async fn symlink(&self, stat: Stat) -> io::Result<()> {
		let target = self.link_target().await?;

		self.tx.ensure_open()?;
		if stat.is_dir_like() {
			engine::symlink_dir(&self.to, &target, true).await
		} else {
			engine::symlink_file(&self.to, &target, true).await
		}
	}

	async fn link_target(&self) -> io::Result<PathBufDyn> {
		let src_next = engine::read_link(&self.from).await?;
		let dst_next = self.to.parent().ok_or(ErrorKind::InvalidInput)?.try_join(&src_next)?;

		let (src_final, dst_final) =
			join!(Self::final_target(&self.from), Self::final_target(&dst_next));

		let engine = Engines::new(self.to.as_url()).await?;
		let paths = [Some(dst_next), src_final?, dst_final?];

		if ok_or_not_found!(
			Identity::same_entry_any(&engine, paths.iter().flatten().map(AsUrl::as_url)).await
		)
		.is_same()
		{
			return Err(io::Error::new(
				ErrorKind::InvalidInput,
				"Cannot move a symbolic link onto its target",
			));
		}

		Ok(src_next)
	}

	async fn final_target(url: impl AsUrl) -> io::Result<Option<UrlBuf>> {
		match engine::canonicalize(url).await {
			Ok(p) => Ok(Some(p)),
			Err(e) if e.kind() == ErrorKind::NotFound || e.is_filesystem_loop() => Ok(None),
			Err(e) => Err(e),
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::Ordering;

	use super::*;
	use crate::test_util::{GUARD, test_dir};

	// I7: CopyDone record — a re-issued move deletes only while the destination still
	// holds the source content; a same-length rewrite (caught by the probe) forces a
	// full copy.
	#[tokio::test]
	async fn move_copy_done_retries_delete_only() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("move-copy-done");
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		let key = UrlBuf::from(dst.clone()).to_string();

		// Matching content: delete only, no re-transfer.
		std::fs::write(&src, b"payload").unwrap();
		std::fs::write(&dst, b"payload").unwrap();
		let sig = yazi_fs::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap());
		yazi_fs::resume::copy_done_write(&key, sig);
		let total =
			Mover::new(UrlBuf::from(src.clone()), UrlBuf::from(dst.clone()), Attrs::default(), false)
				.spawn()
				.total()
				.await
				.unwrap();

		assert_eq!(total, 7);
		assert!(!src.exists(), "source deleted");
		assert_eq!(std::fs::read(&dst).unwrap(), b"payload", "no re-transfer");
		assert!(yazi_fs::resume::load().get(&key).is_none(), "record cleared after delete");

		// Same length, different content: the probe catches it and re-copies.
		std::fs::write(&src, b"payload").unwrap();
		std::fs::write(&dst, b"XXXXXXX").unwrap();
		let sig = yazi_fs::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap());
		yazi_fs::resume::copy_done_write(&key, sig);
		let total =
			Mover::new(UrlBuf::from(src.clone()), UrlBuf::from(dst.clone()), Attrs::default(), false)
				.spawn()
				.total()
				.await
				.unwrap();

		assert_eq!(total, 7);
		assert_eq!(std::fs::read(&dst).unwrap(), b"payload", "probe mismatch -> full copy");
		assert!(!src.exists());
		assert!(yazi_fs::resume::load().get(&key).is_none());

		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);
	}
}
