use std::{fs::{self, symlink_metadata}, io::{self, ErrorKind}, path::{Path, PathBuf}};

use tokio::{sync::mpsc, task::spawn_blocking};
use yazi_macro::ok_or_not_found;
use yazi_shared::url::UrlBuf;
use yazi_shim::{io::ErrorExt, tokio::SenderExt};

use crate::{copier::Copier, engine::{Attrs, Transit}, identity::Identity, resume::{self, sig_from_stat}, stat::Stat, symlinker::Symlinker};

pub(crate) struct Mover {
	from:   PathBuf,
	to:     PathBuf,
	attrs:  Attrs,
	follow: bool,

	tx: mpsc::Sender<io::Result<u64>>,
	rx: Option<mpsc::Receiver<io::Result<u64>>>,
}

impl Mover {
	pub(crate) fn new(from: &Path, to: &Path, attrs: Attrs, follow: bool) -> Self {
		let (tx, rx) = mpsc::channel(20);

		Self { from: from.to_owned(), to: to.to_owned(), attrs, follow, tx, rx: Some(rx) }
	}

	pub(crate) fn spawn(mut self) -> Transit {
		let tx = self.tx.clone();
		let rx = self.rx.take().unwrap();

		let handle = spawn_blocking(move || {
			let result = self.work();

			if !matches!(result, Ok(0)) {
				tx.blocking_send(result).ok();
			}
		});

		Transit::new(rx, handle)
	}

	fn work(self) -> io::Result<u64> {
		self.tx.ensure_open()?;
		let lstat = Stat::new(self.from.file_name().unwrap_or_default(), symlink_metadata(&self.from)?);
		let target = if lstat.is_link() && !self.follow { Some(self.link_target()?) } else { None };

		// Attempt to rename first, if it fails due to crossing devices, fallback to copy and remove.
		if self.rename(lstat)? {
			return Ok(lstat.len);
		}

		self.tx.ensure_open()?;
		self.fallback(lstat, target)
	}

	fn rename(&self, lstat: Stat) -> io::Result<bool> {
		if lstat.is_indirect() && self.follow {
			return Ok(false);
		}

		match fs::rename(&self.from, &self.to) {
			Ok(()) => Ok(true),
			Err(e) if e.kind() == ErrorKind::CrossesDevices => Ok(false),
			// Windows may report destination link conflicts as access or nonempty-directory errors.
			#[cfg(windows)]
			Err(e)
				if lstat.is_dir()
					&& matches!(e.kind(), ErrorKind::PermissionDenied | ErrorKind::DirectoryNotEmpty) =>
			{
				let meta = ok_or_not_found!(symlink_metadata(&self.to), return Err(e));
				let name = self.to.file_name().unwrap_or_default();
				Stat::new(name, meta).is_indirect().then_some(false).ok_or(e)
			}
			Err(e) => Err(e),
		}
	}

	fn fallback(self, lstat: Stat, target: Option<PathBuf>) -> io::Result<u64> {
		let stat = self.follow(lstat)?;
		let key = UrlBuf::from(self.to.clone()).to_string();
		let remaining = if stat.is_orphan() || (stat.is_indirect() && !self.follow) {
			self.symlink(stat, target).map(|()| stat.len)?
		} else if stat.is_dir() {
			return Err(ErrorKind::IsADirectory.into());
		} else {
			// CopyDone (move delete-leg): the copy leg already completed; a retry deletes
			// only — but only while the destination still holds the source content.
			let dst_len = fs::metadata(&self.to).map(|m| m.len()).ok();
			let sig = sig_from_stat(&stat);
			if resume::copy_done(resume::load().get(&key), sig, dst_len)
				&& probe_copy_done(&self.from, &self.to, stat.len)
			{
				stat.len
			} else {
				let remaining =
					Copier::new(&self.from, self.to, self.attrs, true, self.tx.clone())?.work()?;
				resume::copy_done_write(&key, sig);
				remaining
			}
		};

		self.tx.ensure_open()?;
		let removed =
			if lstat.is_dir_like() { fs::remove_dir(&self.from) } else { fs::remove_file(&self.from) };
		if let Err(e) = removed {
			// The source is already gone: with the copy in place the move is done.
			if e.kind() != ErrorKind::NotFound {
				return Err(e);
			}
		}

		resume::copy_done_clear(&key);
		Ok(remaining)
	}

	fn follow(&self, lstat: Stat) -> io::Result<Stat> {
		if !lstat.is_link() || !self.follow {
			return Ok(lstat);
		}

		let meta = ok_or_not_found!(fs::metadata(&self.from).map(Some));
		let followed = meta.map(|m| Stat::new(self.from.file_name().unwrap_or_default(), m));
		Ok(lstat.follow(followed))
	}

	fn symlink(&self, stat: Stat, target: Option<PathBuf>) -> io::Result<()> {
		let target = match target {
			Some(p) => p,
			None => self.link_target()?,
		};

		self.tx.ensure_open()?;
		if stat.is_dir_like() {
			Symlinker::dir(target.as_os_str(), &self.to, true)
		} else {
			Symlinker::file(target.as_os_str(), &self.to, true)
		}
	}

	fn link_target(&self) -> io::Result<PathBuf> {
		let src_next = fs::read_link(&self.from)?;
		let dst_next = self.to.parent().ok_or(ErrorKind::InvalidInput)?.join(&src_next);

		let src_final = Self::final_target(&self.from)?;
		let dst_final = Self::final_target(&dst_next)?;

		let paths = [
			// b -> a: moving a/link to b/link would overwrite the source entry.
			// to = b/link, from = a/link.
			Some(self.from.as_path()),
			// a/link -> file: moving it to b/file would make b/file point to itself.
			// to = b/file, dst_next = b/file.
			Some(dst_next.as_path()),
			// a/link -> x -> b/file: moving it to b/file would overwrite its current target (`b/file`).
			// to = b/file, src_final = b/file.
			src_final.as_deref(),
			// a/link -> x, b/x -> file: moving it to b/file would create a link cycle (b/file -> b/x -> b/file).
			// to = b/file, dst_final = b/file.
			dst_final.as_deref(),
		];

		if ok_or_not_found!(
			Identity::same_entry_any(&self.to, paths.into_iter().flatten()).and_then(bool::try_from)
		) {
			return Err(io::Error::new(
				ErrorKind::InvalidInput,
				"Cannot move a symbolic link onto its target",
			));
		}

		Ok(src_next)
	}

	fn final_target(path: &Path) -> io::Result<Option<PathBuf>> {
		match fs::canonicalize(path) {
			Ok(p) => Ok(Some(p)),
			Err(e) if e.kind() == ErrorKind::NotFound || e.is_filesystem_loop() => Ok(None),
			Err(e) => Err(e),
		}
	}
}

/// CopyDone guard: the destination must still hold the source content — a same-length
/// rewrite that the (len, mtime) signature cannot see forces a full copy.
fn probe_copy_done(from: &Path, to: &Path, len: u64) -> bool {
	let (Ok(mut src), Ok(mut dst)) = (fs::File::open(from), fs::File::open(to)) else {
		return false;
	};
	resume::probe(&mut src, &mut dst, &resume::windows(len))
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::Ordering;

	use yazi_shared::url::UrlBuf;

	use super::*;
	use crate::test_util::{GUARD, test_dir};

	// I7: CopyDone record — a re-issued move deletes only while the destination still
	// holds the source content; a same-length rewrite (caught by the probe) or a stale
	// signature forces a full copy.
	#[test]
	fn move_copy_done_retries_delete_only() {
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let dir = test_dir("move-copy-done");
		let (src, dst) = (dir.join("src"), dir.join("dst"));
		let key = UrlBuf::from(dst.clone()).to_string();

		// Matching content: delete only, no re-transfer.
		std::fs::write(&src, b"payload").unwrap();
		std::fs::write(&dst, b"payload").unwrap();
		let sig = crate::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap());
		crate::resume::copy_done_write(&key, sig);
		let lstat = Stat::new("src", std::fs::symlink_metadata(&src).unwrap());
		let result = Mover::new(&src, &dst, Attrs::default(), false).fallback(lstat, None);

		assert!(result.is_ok(), "{result:?}");
		assert!(!src.exists(), "source deleted");
		assert_eq!(std::fs::read(&dst).unwrap(), b"payload", "no re-transfer");
		assert!(crate::resume::load().get(&key).is_none(), "record cleared after delete");

		// Same length, different content: the probe catches it and re-copies.
		std::fs::write(&src, b"payload").unwrap();
		std::fs::write(&dst, b"XXXXXXX").unwrap();
		let sig = crate::resume::sig_from_metadata(&std::fs::metadata(&src).unwrap());
		crate::resume::copy_done_write(&key, sig);
		let lstat = Stat::new("src", std::fs::symlink_metadata(&src).unwrap());
		let result = Mover::new(&src, &dst, Attrs::default(), false).fallback(lstat, None);

		assert!(result.is_ok(), "{result:?}");
		assert_eq!(std::fs::read(&dst).unwrap(), b"payload", "probe mismatch -> full copy");
		assert!(!src.exists());
		assert!(crate::resume::load().get(&key).is_none());

		// Stale record (source changed since): full copy instead.
		std::fs::write(&src, b"payload2").unwrap();
		std::fs::write(&dst, b"XXXXXXX").unwrap();
		crate::resume::copy_done_write(&key, sig);
		let lstat = Stat::new("src", std::fs::symlink_metadata(&src).unwrap());
		let result = Mover::new(&src, &dst, Attrs::default(), false).fallback(lstat, None);

		assert!(result.is_ok(), "{result:?}");
		assert_eq!(std::fs::read(&dst).unwrap(), b"payload2", "stale sig -> full copy");
		assert!(crate::resume::load().get(&key).is_none(), "record cleared after delete");

		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);
	}
}
