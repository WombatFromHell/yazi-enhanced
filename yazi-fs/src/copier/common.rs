use std::{fs::{self, File, Metadata, Permissions}, io::{self, ErrorKind, Seek, SeekFrom}, os::unix::fs::{MetadataExt, PermissionsExt}, sync::atomic::Ordering};

use yazi_shim::tokio::SenderExt;

use super::Copier;

/// Sync window for `pace`.
#[cfg(all(unix, not(target_os = "macos")))]
pub(super) const PACE_WINDOW: u64 = 32 * 1024 * 1024;

impl Copier {
	pub(super) fn perm(&self, src: u32) -> u32 {
		// Keep read/write/execute permissions and sticky; clear setuid, setgid, and filetype bits.
		self.attrs.mode.map_or(src, |m| m.bits() as _) & 0o1777
	}

	pub(super) fn file_meta(file: &File) -> io::Result<Metadata> {
		let meta = file.metadata()?;

		if !meta.is_file() {
			return Err(io::Error::new(ErrorKind::InvalidInput, "File is not a regular file"));
		}

		Ok(meta)
	}

	pub(super) fn ensure_distinct(src: &Metadata, dst: &File) -> io::Result<Metadata> {
		let dst = Self::file_meta(dst)?;

		if src.ino() == dst.ino() && src.dev() == dst.dev() {
			Err(io::Error::new(ErrorKind::InvalidInput, "Cannot copy a file onto itself"))
		} else {
			Ok(dst)
		}
	}

	pub(super) fn skip_attrs(error: io::Error) -> io::Result<()> {
		match error.kind() {
			ErrorKind::PermissionDenied | ErrorKind::Unsupported => Ok(()),
			_ => Err(error),
		}
	}

	/// Bounds the kernel's dirty-page backlog on filesystems without a pipelined
	/// `sync_file_range` pace (see `linux.rs`): network mounts (CIFS/NFS) flush
	/// dirty pages on close, so an unpaced copy can leave gigabytes for the kernel
	/// to drain at process exit — a 20–30s quit stall. Syncing each window keeps
	/// that backlog, and any exit-time flush, chunk-sized. Filesystems that cannot
	/// sync skip pacing.
	#[cfg(all(unix, not(any(target_os = "linux", target_os = "android", target_os = "macos"))))]
	pub(super) fn pace(&self, dst: &File, synced: &mut u64) -> io::Result<()> {
		let written = self.progress.written();
		if written - *synced < PACE_WINDOW {
			return Ok(());
		}

		*synced = written;
		dst.sync_data().or_else(Self::skip_attrs)
	}

	pub(super) fn apply_perms<F>(&self, src: u32, cur: Option<u32>, set: F) -> io::Result<()>
	where
		F: FnOnce(Permissions) -> io::Result<()>,
	{
		let src = self.perm(src);
		if cur.is_some_and(|m| m & 0o7777 == src) {
			return Ok(());
		}

		self.tx.ensure_open()?;
		set(Permissions::from_mode(src)).or_else(Self::skip_attrs)
	}

	pub(super) fn apply_times(&self, file: &File) -> io::Result<()> {
		if let Ok(times) = self.attrs.try_into() {
			file.set_times(times).ok();
		}

		Ok(())
	}

	pub(super) fn key(&self) -> String { self.to.to_string_lossy().into_owned() }

	/// Stat-level resume validation: a valid record yields its offset, letting the
	/// sequential mechanisms continue from it; anything unusable is discarded. The
	/// content probe runs later (probe_resume), once the destination is open.
	pub(super) fn resume_offset(&self, src: &Metadata) -> u64 {
		if !yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
			return 0;
		}

		let key = self.key();
		let records = crate::resume::load();
		let Some(record) = records.get(&key) else {
			return 0;
		};

		let sig = crate::resume::sig_from_metadata(src);
		let dst_len = fs::metadata(&self.to).map(|m| m.len()).unwrap_or(0);
		let valid = record.bitmap.is_none()
			&& record.offset > 0
			&& record.offset <= src.len()
			&& record.src_len == src.len()
			&& (record.src_len, record.src_mtime) == sig
			// A destination at or beyond the recorded offset is resumable: the tail past
			// the offset is source-identical data the sequential copy rewrites, and the
			// prefix is still probed below. Tolerates shutdown snapshots taken a beat
			// before the copier stops writing; a longer-than-source destination is not.
			&& dst_len >= record.offset
			&& dst_len <= src.len();

		if !valid {
			let _ = crate::resume::remove(&key);
			return 0;
		}

		record.offset
	}

	/// Content probe (stale-attr-cache defense): the written prefix of the destination
	/// must match the source at both ends; a same-length rewrite that an attribute cache
	/// can hide fails here. Mismatch truncates and falls back to a full copy; success
	/// positions both handles at the offset.
	pub(super) fn probe_resume(&self, src: &mut File, dst: &mut File, offset: u64) -> u64 {
		if offset == 0 {
			return 0;
		}

		if !crate::resume::probe(src, dst, &crate::resume::windows(offset)) {
			let _ = crate::resume::remove(&self.key());
			let _ = dst.set_len(0);
			let _ = src.seek(SeekFrom::Start(0));
			let _ = dst.seek(SeekFrom::Start(0));
			return 0;
		}

		let _ = src.seek(SeekFrom::Start(offset));
		let _ = dst.seek(SeekFrom::Start(offset));
		offset
	}

	/// Record management around one copy attempt: success clears the record;
	/// an interrupt stores the true written offset — for the legacy copier the
	/// destination itself is the partial.
	pub(super) fn record_result(&self, result: &io::Result<()>) {
		if !yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
			return;
		}

		match result {
			Ok(()) => {
				let _ = crate::resume::remove(&self.key());
			}
			Err(e) if e.kind() == ErrorKind::Interrupted => {
				let offset = self.progress.written();
				if offset == 0 {
					return;
				}

				let sig =
					fs::metadata(&self.from).map(|m| crate::resume::sig_from_metadata(&m)).unwrap_or((0, 0));
				let key = self.key();
				let _ = crate::resume::put(&key, crate::resume::Record {
					to: key.clone(),
					part_url: None,
					offset,
					bitmap: None,
					src_len: sig.0,
					src_mtime: sig.1,
					ts: crate::resume::now_secs(),
					done: false,
				});
			}
			_ => {}
		}
	}
}
