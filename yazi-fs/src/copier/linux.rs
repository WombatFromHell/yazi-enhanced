use std::{fs::{File, Metadata, OpenOptions}, io::{self, Read, Write}, os::unix::{fs::{MetadataExt, OpenOptionsExt}, io::AsRawFd}, ptr, sync::atomic::{AtomicBool, AtomicU8, Ordering}, thread, time::Duration};

use rustix::io::Errno;
use yazi_shim::tokio::SenderExt;

use super::{Copier, PACE_WINDOW};

// Copy in 32 MiB chunks to avoid blocking the kernel for too long on large files.
const COPY_CHUNK: usize = 32 * 1024 * 1024;

// 0 = not probed, 1 = available, 2 = unavailable.
static COPY_RANGE: AtomicU8 = AtomicU8::new(0);

// 0 = not probed, 1 = available, 2 = unavailable.
static SFR: AtomicU8 = AtomicU8::new(0);

/// Pipelined writeback state: `start` is the copy's base offset, `kicked` the
/// offset writeback has been initiated up to. Each window is kicked, then the
/// previous one waited, bounding the dirty backlog to two windows.
pub(super) struct Pace {
	start:  u64,
	kicked: u64,
}

impl Copier {
	pub(super) fn copy(&mut self) -> io::Result<()> {
		let mut src = self.open_src()?;
		let meta = Self::file_meta(&src)?;

		let offset = self.resume_offset(&meta);
		let mut dst = self.open_dst(&meta, offset)?;

		let offset = self.probe_resume(&mut src, &mut dst, offset);
		if offset > 0 {
			self.progress.resume(offset, &self.tx);
		}

		// Virtual files may report zero length while still containing data: use buffered reads for them.
		let result = (|| {
			if meta.len() == 0 {
				self.copy_buffered(&src, &dst)
			} else if self.copy_range(&src, &dst)? {
				Ok(())
			} else if self.copy_sendfile(&src, &dst)? {
				Ok(())
			} else {
				self.copy_buffered(&src, &dst)
			}
		})();

		// record_result stores progress.written() as the resume offset on an interrupt;
		// flush first so the offset never claims bytes the server has not received.
		if result.is_err() {
			let _ = dst.sync_data();
		}
		result?;

		self.apply_times(&dst)
	}

	fn copy_range(&mut self, src: &File, dst: &File) -> io::Result<bool> {
		let mut avail = COPY_RANGE.load(Ordering::Relaxed);
		if avail == 2 {
			return Ok(false);
		}

		let start = self.progress.written();
		let mut pace = Pace { start, kicked: start };
		loop {
			self.tx.ensure_open()?;

			let result = rustix::fs::copy_file_range(src, None, dst, None, COPY_CHUNK);
			if avail == 0 && result.is_ok() {
				avail = 1;
				COPY_RANGE.store(avail, Ordering::Relaxed);
			}

			match result {
				Ok(0) => {
					Self::pace_flush(dst)?;
					return Ok(self.progress.written() > start);
				}
				Ok(n) => {
					self.progress.advance(n, &self.tx);
					self.pace(dst, &mut pace)?;
				}
				Err(e) if e == Errno::OVERFLOW => return Ok(false),
				Err(e) if self.progress.written() == start && Self::copy_range_fallback(e, avail) => {
					return Ok(false);
				}
				Err(e) => return Err(e.into()),
			}
		}
	}

	fn copy_range_fallback(error: Errno, avail: u8) -> bool {
		let probe = match error {
			// The syscall may be missing or intercepted; probe before caching its availability.
			Errno::NOSYS => true,
			// File restrictions and seccomp can both deny copying; probe to distinguish them before caching availability.
			Errno::PERM => true,
			// These files or offsets are unsupported; fall back without disabling the syscall globally.
			Errno::INVAL => false,
			// Range copying cannot handle this filesystem pair; fall back while keeping the syscall available.
			Errno::XDEV => false,
			// The filesystem or kernel may reject range copying; probe before deciding whether to disable it globally.
			Errno::OPNOTSUPP => true,
			// Descriptor access modes or flags may reject range copying; fall back while keeping the syscall available.
			Errno::BADF => false,
			_ => return false,
		};

		if avail == 0 {
			let b = if probe { Self::copy_range_probe() } else { true };
			COPY_RANGE.store(if b { 1 } else { 2 }, Ordering::Relaxed);
		}

		true
	}

	fn copy_range_probe() -> bool {
		// Invalid handles (-1) distinguish syscall restrictions from failures specific to the copied files.
		unsafe {
			libc::syscall(
				libc::SYS_copy_file_range,
				-1,
				ptr::null::<libc::loff_t>(),
				-1,
				ptr::null::<libc::loff_t>(),
				1usize,
				0u32,
			);
		}

		io::Error::last_os_error().raw_os_error() == Some(libc::EBADF)
	}

	fn copy_sendfile(&mut self, src: &File, dst: &File) -> io::Result<bool> {
		static AVAILABLE: AtomicBool = AtomicBool::new(true);

		if !AVAILABLE.load(Ordering::Relaxed) {
			return Ok(false);
		}

		let start = self.progress.written();
		let mut pace = Pace { start, kicked: start };
		loop {
			self.tx.ensure_open()?;

			match rustix::fs::sendfile(dst, src, None, COPY_CHUNK) {
				Ok(0) => {
					Self::pace_flush(dst)?;
					return Ok(true);
				}
				Ok(n) => {
					self.progress.advance(n, &self.tx);
					self.pace(dst, &mut pace)?;
				}
				Err(e) if e == Errno::OVERFLOW => return Ok(false),
				Err(e) if self.progress.written() == start => match e {
					Errno::NOSYS | Errno::PERM => {
						AVAILABLE.store(false, Ordering::Relaxed);
						return Ok(false);
					}
					Errno::INVAL => return Ok(false),
					_ => return Err(e.into()),
				},
				Err(e) => return Err(e.into()),
			}
		}
	}

	fn copy_buffered(&mut self, mut src: &File, mut dst: &File) -> io::Result<()> {
		let mut buf = [0; 128 * 1024];
		let start = self.progress.written();
		let mut pace = Pace { start, kicked: start };

		loop {
			self.tx.ensure_open()?;

			let n = match src.read(&mut buf) {
				Ok(0) => {
					Self::pace_flush(dst)?;
					return Ok(());
				}
				Ok(n) => n,
				Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
				Err(e) => return Err(e),
			};

			let mut remaining = &buf[..n];
			while !remaining.is_empty() {
				self.tx.ensure_open()?;

				let n = match dst.write(remaining) {
					Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
					Ok(n) => n,
					Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
					Err(e) => return Err(e),
				};

				remaining = &remaining[n..];
				self.progress.advance(n, &self.tx);
				self.pace(dst, &mut pace)?;
			}
		}
	}

	/// Bounds the dirty-page backlog with a pipelined `sync_file_range`: kick the
	/// window just filled, then wait the previous one so writeback overlaps the
	/// writer. A 2×window backlog drains in well under a second at the mount's
	/// real rate, keeping any exit-time flush small. Denial of the syscall falls
	/// back to blocking `sync_data`, cached like `COPY_RANGE`.
	pub(super) fn pace(&self, dst: &File, pace: &mut Pace) -> io::Result<()> {
		let written = self.progress.written();
		if written - pace.kicked < PACE_WINDOW {
			return Ok(());
		}

		if SFR.load(Ordering::Relaxed) == 2 {
			return Self::pace_sync(dst, pace, written);
		}

		let kick = pace.kicked;
		pace.kicked = kick + PACE_WINDOW;

		match Self::sfr(dst, kick, libc::SYNC_FILE_RANGE_WRITE) {
			Ok(()) => {}
			Err(e) if Self::sfr_unsupported(&e) => return Self::pace_sync(dst, pace, written),
			Err(e) => return Err(e),
		}

		if kick > pace.start {
			match Self::sfr(
				dst,
				kick - PACE_WINDOW,
				libc::SYNC_FILE_RANGE_WAIT_BEFORE
					| libc::SYNC_FILE_RANGE_WRITE
					| libc::SYNC_FILE_RANGE_WAIT_AFTER,
			) {
				Ok(()) => {}
				Err(e) if Self::sfr_unsupported(&e) => return Self::pace_sync(dst, pace, written),
				Err(e) => return Err(e),
			}
		}

		Ok(())
	}

	/// Makes the copy durable at EOF, so the resume offset and the destination
	/// length agree once the file is closed.
	fn pace_flush(dst: &File) -> io::Result<()> { dst.sync_data().or_else(Self::skip_attrs) }

	fn pace_sync(dst: &File, pace: &mut Pace, written: u64) -> io::Result<()> {
		pace.kicked = written;
		dst.sync_data().or_else(Self::skip_attrs)
	}

	fn sfr(dst: &File, offset: u64, flags: libc::c_uint) -> io::Result<()> {
		let ret = unsafe {
			libc::sync_file_range(
				dst.as_raw_fd(),
				offset as libc::off64_t,
				PACE_WINDOW as libc::off64_t,
				flags,
			)
		};
		if ret == 0 {
			return Ok(());
		}

		let error = io::Error::last_os_error();
		if Self::sfr_unsupported(&error) {
			SFR.store(2, Ordering::Relaxed);
		}
		Err(error)
	}

	fn sfr_unsupported(error: &io::Error) -> bool {
		matches!(error.raw_os_error(), Some(libc::ENOSYS) | Some(libc::EINVAL) | Some(libc::EOPNOTSUPP))
	}

	fn open_src(&self) -> io::Result<File> {
		let mut options = OpenOptions::new();
		options.read(true).custom_flags(libc::O_NONBLOCK);

		loop {
			self.tx.ensure_open()?;

			match options.open(&self.from) {
				// O_NONBLOCK avoids hanging on FIFOs but makes leases return WouldBlock: retry while checking cancellation.
				Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
					thread::sleep(Duration::from_millis(50));
				}
				result => return result,
			}
		}
	}

	fn open_dst(&self, src: &Metadata, offset: u64) -> io::Result<File> {
		let mut options = OpenOptions::new();
		// read(true): probe_resume verifies the retained prefix through this handle.
		options
			.read(true)
			.write(true)
			.create(true)
			.mode(self.perm(src.mode()))
			.custom_flags(libc::O_NONBLOCK);

		let dst = loop {
			self.tx.ensure_open()?;

			match options.open(&self.to) {
				// O_NONBLOCK avoids hanging on FIFOs but makes leases return WouldBlock: retry while checking cancellation.
				Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
					thread::sleep(Duration::from_millis(50));
				}
				result => break result?,
			}
		};

		let dst_meta = Self::ensure_distinct(src, &dst)?;
		if offset == 0 {
			dst.set_len(0)?;
		}

		self.apply_perms(src.mode(), Some(dst_meta.mode()), |p| dst.set_permissions(p))?;
		Ok(dst)
	}

	pub(super) fn reset(&mut self) -> io::Result<()> { Ok(()) }

	pub(super) fn retry(&mut self, _error: &io::Error) -> bool { false }
}
