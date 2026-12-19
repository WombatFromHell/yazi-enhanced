use std::{fs, io::{self, ErrorKind}, mem, path::PathBuf};

use tokio::{sync::mpsc, task::spawn_blocking};
use yazi_macro::ok_or_not_found;
use yazi_shared::url::UrlLike;
use yazi_shim::{OptionExt, tokio::SenderExt};

use super::Progress;
use crate::{engine::{Attrs, Successor, Transit, local::Local}, identity::Identity, stat::{Stat, StatMode}};

pub struct Copier {
	pub(super) from:  PathBuf,
	pub(super) to:    PathBuf,
	pub(super) attrs: Attrs,
	replace:          bool,

	pub(super) tx:       mpsc::Sender<io::Result<u64>>,
	pub(super) progress: Progress,

	#[cfg(target_os = "macos")]
	pub(super) state:   super::Copystate,
	#[cfg(target_os = "macos")]
	pub(super) error:   Option<io::Error>,
	#[cfg(target_os = "macos")]
	pub(super) retries: u8,
}

impl Copier {
	pub(crate) fn new(
		from: impl Into<PathBuf>,
		to: impl Into<PathBuf>,
		attrs: Attrs,
		replace: bool,
		tx: mpsc::Sender<io::Result<u64>>,
	) -> io::Result<Self> {
		Ok(Self {
			from: from.into(),
			to: to.into(),
			attrs,
			replace,
			tx,

			progress: Progress::default(),

			#[cfg(target_os = "macos")]
			state: super::Copystate::new()?,
			#[cfg(target_os = "macos")]
			error: None,
			#[cfg(target_os = "macos")]
			retries: 0,
		})
	}

	pub(crate) fn spawn(self, rx: mpsc::Receiver<io::Result<u64>>) -> Transit {
		let tx = self.tx.clone();

		let handle = spawn_blocking(move || {
			let result = self.work();

			if !matches!(result, Ok(0)) {
				tx.blocking_send(result).ok();
			}
		});

		Transit::new(rx, handle)
	}

	pub(crate) fn work(mut self) -> io::Result<u64> {
		let replacement = self.prepare()?;

		let result = loop {
			self.tx.ensure_open()?;

			match self.copy() {
				Err(e) if self.retry(&e) => self.reset()?,
				r => break r,
			}
		};

		#[cfg(unix)]
		self.record_result(&result);

		result?;

		if let Some((successor, to)) = replacement {
			successor.replace(to)?;
		}

		Ok(self.progress.remaining())
	}

	fn prepare(&mut self) -> io::Result<Option<(Successor, PathBuf)>> {
		self.tx.ensure_open()?;
		if !self.replace {
			return Ok(None);
		}

		let meta = ok_or_not_found!(fs::symlink_metadata(&self.to), return Ok(None));
		let lstat = Stat::new(self.to.file_name().unwrap_or_default(), meta);

		if lstat.is_indirect() {
			if Identity::same_entry_any(&self.from, [self.to.as_path()]).and_then(bool::try_from)? {
				return Err(io::Error::new(ErrorKind::InvalidInput, "Cannot copy a link onto itself"));
			}

			let successor = Successor::new(&self.to)?;
			let to =
				mem::replace(&mut self.to, successor.as_local().owned().ok_or(ErrorKind::InvalidInput)?);
			return Ok(Some((successor, to)));
		} else if !lstat.contains(StatMode::U_WRITE) && lstat.is_file() {
			Local::set_mode(&self.to, lstat.mode | StatMode::U_WRITE)?;
		}

		Ok(None)
	}
}

#[cfg(all(test, unix))]
mod tests {
	use std::{sync::atomic::Ordering, time::Duration};

	use super::*;
	use crate::test_util::{GUARD, test_dir};

	fn payload(len: u64) -> Vec<u8> { (0..len).map(|i| (i % 251) as u8).collect() }

	fn key(path: &std::path::Path) -> String { path.to_string_lossy().into_owned() }

	fn seed(dir: &std::path::Path, len: u64) -> (std::path::PathBuf, std::path::PathBuf) {
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		std::fs::write(&src, payload(len)).unwrap();
		(src, dst)
	}

	// I4: seeded resume — a validated prefix + record lets the sequential mechanisms
	// continue from the recorded offset; the record is cleared on success.
	#[test]
	fn seeded_resume() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("seeded");
		let len = 64 * 1024;
		let (src, dst) = seed(&dir, len);
		let sig = crate::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap());

		// dst: valid 8KB prefix; the record covers exactly it.
		let offset = 8 * 1024;
		std::fs::write(&dst, &payload(len)[..offset as usize]).unwrap();

		let k = key(&dst);
		crate::resume::put(&k, crate::resume::Record {
			to: k.clone(),
			part_url: None,
			offset,
			bitmap: None,
			src_len: sig.0,
			src_mtime: sig.1,
			ts: crate::resume::now_secs(),
			done: false,
		})
		.unwrap();

		let (_tx, rx) = mpsc::channel(20);
		let result = Copier::new(&src, &dst, Attrs::default(), false, _tx).unwrap().work();
		drop(rx);

		assert!(result.is_ok(), "{result:?}");
		assert_eq!(std::fs::read(&dst).unwrap(), payload(len));
		assert!(crate::resume::load().is_empty(), "record cleared on success");
	}

	// I5: cancel mid-copy — the record carries the true written offset (dst IS the
	// partial); re-issue resumes from it and completes the transfer.
	#[test]
	fn cancel_records_offset_then_resumes() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("cancel");
		let len = 64 * 1024 * 1024;
		let (src, dst) = seed(&dir, len);
		let (src_run, dst_run) = (src.clone(), dst.clone());

		let (tx, rx) = mpsc::channel(20);
		let handle = std::thread::spawn(move || {
			Copier::new(src_run, dst_run, Attrs::default(), false, tx).unwrap().work()
		});

		// Cancel once the copy is observably underway (dst has grown past zero).
		let mut part = None;
		for _ in 0..2500 {
			part = std::fs::metadata(&dst).map(|m| m.len()).ok().filter(|n| *n > 0);
			if part.is_some() {
				break;
			}
			std::thread::sleep(Duration::from_millis(2));
		}
		let part_len = part.expect("copy never started");
		drop(rx);

		let result = handle.join().unwrap();
		assert!(matches!(result, Err(ref e) if e.kind() == ErrorKind::Interrupted), "{result:?}");

		let record = crate::resume::load().get(&key(&dst)).cloned().expect("interrupt recorded");
		assert!(record.offset > 0 && record.offset <= len, "offset {} in (0, {len}]", record.offset);
		assert_eq!(std::fs::metadata(&dst).unwrap().len(), record.offset, "dst frozen at the offset");

		// Re-issue: resumes from the recorded offset and completes.
		let (_tx, rx) = mpsc::channel(20);
		let result = Copier::new(&src, &dst, Attrs::default(), false, _tx).unwrap().work();
		drop(rx);

		assert!(result.is_ok(), "{result:?}");
		assert_eq!(std::fs::read(&dst).unwrap(), payload(len));
		assert!(crate::resume::load().is_empty(), "record cleared on success");
	}

	// I6: flag off — an interrupt writes no record (the legacy copier stages nothing).
	#[test]
	fn flag_off_writes_no_record() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);

		let dir = test_dir("flag-off");
		let len = 64 * 1024 * 1024;
		let (src, dst) = seed(&dir, len);

		let (tx, rx) = mpsc::channel(20);
		let (src_run, dst_run) = (src.clone(), dst.clone());
		let handle = std::thread::spawn(move || {
			Copier::new(src_run, dst_run, Attrs::default(), false, tx).unwrap().work()
		});

		// Cancel once the copy is observably underway.
		let mut started = false;
		for _ in 0..2500 {
			started = std::fs::metadata(&dst).map(|m| m.len()).ok().is_some_and(|n| n > 0);
			if started {
				break;
			}
			std::thread::sleep(Duration::from_millis(2));
		}
		assert!(started, "copy never started");
		drop(rx);

		let result = handle.join().unwrap();
		assert!(matches!(result, Err(ref e) if e.kind() == ErrorKind::Interrupted), "{result:?}");
		assert!(crate::resume::load().is_empty(), "no record with the flag off");
	}
}
