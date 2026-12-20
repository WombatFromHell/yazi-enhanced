use std::{collections::HashMap, fs, io::{self, Read, Seek, SeekFrom}, path::PathBuf, sync::atomic::Ordering, time::{SystemTime, UNIX_EPOCH}};

use yazi_shared::url::{UrlBuf, UrlLike};

use crate::Xdg;

const TTL_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq)]
pub struct Record {
	pub to:        String,
	pub part_url:  Option<String>,
	pub offset:    u64,
	pub bitmap:    Option<Vec<u8>>,
	pub src_len:   u64,
	pub src_mtime: i64,
	pub ts:        u64,
	/// CopyDone (move delete-leg): the copy leg completed; a retried move only
	/// re-attempts the delete.
	pub done:      bool,
}

impl Record {
	fn serialize(&self) -> String {
		let mut s = sanitize(&self.to);
		s.push('\t');
		s.push_str(&sanitize(self.part_url.as_deref().unwrap_or("")));
		s.push('\t');
		s.push_str(&self.offset.to_string());
		s.push('\t');
		s.push_str(
			&self.bitmap.as_ref().map(|b| data_encoding::BASE32_NOPAD.encode(b)).unwrap_or_default(),
		);
		s.push('\t');
		s.push_str(&self.src_len.to_string());
		s.push('\t');
		s.push_str(&self.src_mtime.to_string());
		s.push('\t');
		s.push_str(&self.ts.to_string());
		s.push('\t');
		s.push_str(if self.done { "1" } else { "0" });
		s
	}

	fn deserialize(line: &str) -> Option<Self> {
		let parts: Vec<&str> = line.split('\t').collect();
		if parts.len() != 8 {
			return None;
		}

		Some(Self {
			to:        parts[0].to_owned(),
			part_url:  if parts[1].is_empty() { None } else { Some(parts[1].to_owned()) },
			offset:    parts[2].parse().ok()?,
			bitmap:    if parts[3].is_empty() {
				None
			} else {
				data_encoding::BASE32_NOPAD.decode(parts[3].as_bytes()).ok()
			},
			src_len:   parts[4].parse().ok()?,
			src_mtime: parts[5].parse().ok()?,
			ts:        parts[6].parse().ok()?,
			done:      parts[7] == "1",
		})
	}
}

fn sanitize(s: &str) -> String { s.replace(['\t', '\n'], " ") }

/// Persistent resume store: a single file of tab-separated records, atomically rewritten.
///
/// ponytail: plain text store, last-writer-wins, no locking; ceiling is concurrent
/// instances racing the rewrite (missed resume at worst), upgrade path = advisory lock.
pub struct Store {
	path: PathBuf,
}

impl Store {
	pub fn at(path: impl Into<PathBuf>) -> Self { Self { path: path.into() } }

	pub fn load(&self) -> HashMap<String, Record> {
		let Ok(data) = fs::read_to_string(&self.path) else { return HashMap::new() };
		let now = now_secs();
		data
			.lines()
			.filter_map(Record::deserialize)
			.filter(|r| now.saturating_sub(r.ts) < TTL_SECS)
			.map(|r| (r.to.clone(), r))
			.collect()
	}

	pub fn save(&self, records: &HashMap<String, Record>) -> io::Result<()> {
		if let Some(parent) = self.path.parent() {
			fs::create_dir_all(parent)?;
		}

		let tmp = self.path.with_extension("tmp");
		let mut data = String::new();
		for record in records.values() {
			data.push_str(&record.serialize());
			data.push('\n');
		}

		fs::write(&tmp, data)?;
		fs::rename(&tmp, &self.path)?;
		Ok(())
	}

	pub fn put(&self, to: &str, record: Record) -> io::Result<()> {
		let mut records = self.load();
		records.insert(to.to_owned(), record);
		self.save(&records)
	}

	pub fn remove(&self, to: &str) -> io::Result<()> {
		let mut records = self.load();
		if records.remove(to).is_none() {
			return Ok(());
		}
		self.save(&records)
	}

	/// Startup hygiene: drop TTL-expired records and delete their retained parts.
	/// Best-effort and never fails startup; remote parts (not local paths) are left.
	pub fn sweep(&self) {
		let Ok(data) = fs::read_to_string(&self.path) else { return };
		let now = now_secs();

		let mut fresh = HashMap::new();
		let mut stale_parts = Vec::new();
		let mut expired = 0;
		for record in data.lines().filter_map(Record::deserialize) {
			if now.saturating_sub(record.ts) < TTL_SECS {
				fresh.insert(record.to.clone(), record);
			} else {
				expired += 1;
				if let Some(part) = record.part_url.as_deref() {
					stale_parts.push(part.to_owned());
				}
			}
		}
		if expired == 0 {
			return;
		}

		for part in &stale_parts {
			if let Ok(url) = part.parse::<UrlBuf>()
				&& let Ok(regular) = url.to_regular()
			{
				let _ = fs::remove_file(regular.to_string());
			}
		}
		let _ = self.save(&fresh);
	}
}

impl Default for Store {
	fn default() -> Self { Self::at(Xdg::state_dir().join("resume")) }
}

pub fn load() -> HashMap<String, Record> { Store::default().load() }

/// Whether a partial-copy checkpoint exists for `to`: a live record that is not a
/// CopyDone (move delete-leg) marker. PARTIAL_RESUME gating stays with callers.
pub fn has_checkpoint(to: &str) -> bool { load().get(to).is_some_and(|r| !r.done) }

/// Record key for a local destination URL — the same derivation the copiers use.
pub fn key_of(to: &impl UrlLike) -> Option<String> {
	to.as_local().map(|p| p.to_string_lossy().into_owned())
}

pub fn put(to: &str, record: Record) -> io::Result<()> { Store::default().put(to, record) }

pub fn remove(to: &str) -> io::Result<()> { Store::default().remove(to) }

pub fn sweep() { Store::default().sweep() }

/// Whether a recorded partial can be resumed: the part is present at full length, the
/// source signature is unchanged, and the bitmap is sized for the file. Pure — all
/// evidence is passed in; callers fetch it (store, stat) beforehand.
pub fn resumable(record: &Record, part_len: u64, src_sig: (u64, i64), chunk_size: u64) -> bool {
	record.src_len == part_len
		&& (record.src_len, record.src_mtime) == src_sig
		&& record
			.bitmap
			.as_ref()
			.is_some_and(|b| b.len() == part_len.div_ceil(chunk_size).div_ceil(8) as usize)
}

pub fn sig_from_stat(stat: &crate::stat::Stat) -> (u64, i64) {
	let mtime = stat.mtime_dur().map(|d| d.as_nanos() as i64).unwrap_or(0);
	(stat.len, mtime)
}

pub fn sig_from_metadata(meta: &fs::Metadata) -> (u64, i64) {
	let mtime = meta
		.modified()
		.ok()
		.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
		.map(|d| d.as_nanos() as i64)
		.unwrap_or(0);
	(meta.len(), mtime)
}

pub fn now_secs() -> u64 {
	SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// CopyDone (move delete-leg): the copy leg completed, so a retried move only
/// re-attempts the delete. Pure validator — callers pass the record and evidence;
/// flag-gated so disabling the feature restores full-copy retries.
pub fn copy_done(record: Option<&Record>, src_sig: (u64, i64), dst_len: Option<u64>) -> bool {
	yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed)
		&& record
			.is_some_and(|r| r.done && dst_len == Some(r.src_len) && (r.src_len, r.src_mtime) == src_sig)
}

/// CopyDone (move delete-leg): records copy-leg completion for a move whose delete
/// failed; the retry skips the transfer and re-attempts only the delete.
pub fn copy_done_write(to: &str, src_sig: (u64, i64)) {
	if !yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
		return;
	}

	let _ = put(to, Record {
		to:        to.to_owned(),
		part_url:  None,
		offset:    0,
		bitmap:    None,
		src_len:   src_sig.0,
		src_mtime: src_sig.1,
		ts:        now_secs(),
		done:      true,
	});
}

pub fn copy_done_clear(to: &str) {
	if !yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) {
		return;
	}

	let _ = remove(to);
}

/// Whether a CopyDone record exists for `to` — the move-failure warning hook.
pub fn copy_done_exists(to: &str) -> bool {
	yazi_shared::PARTIAL_RESUME.load(Ordering::Relaxed) && load().get(to).is_some_and(|r| r.done)
}

/// Content probe at resume (stale-attr-cache defense): compares src against the
/// retained part at `windows` — (offset, len) pairs over regions the part is known
/// to hold valid data for. The sig is the pre-filter; the probe catches same-length
/// rewrites that an attribute cache can hide. A mismatch means full copy.
pub fn probe(
	src: &mut (impl Read + Seek),
	part: &mut (impl Read + Seek),
	windows: &[(u64, u64)],
) -> bool {
	windows.iter().all(|&(off, len)| {
		let len = (len as usize).min(PROBE_WINDOW as usize);
		if len == 0 {
			return true;
		}

		let mut a = vec![0; len];
		let mut b = vec![0; len];
		src.seek(SeekFrom::Start(off)).is_ok()
			&& part.seek(SeekFrom::Start(off)).is_ok()
			&& src.read_exact(&mut a).is_ok()
			&& part.read_exact(&mut b).is_ok()
			&& a == b
	})
}

/// Async twin of `probe` for engine handles (the vfs movers).
pub async fn probe_async(
	src: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin),
	part: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin),
	windows: &[(u64, u64)],
) -> bool {
	use tokio::io::{AsyncReadExt, AsyncSeekExt};

	for &(off, len) in windows {
		let len = (len as usize).min(PROBE_WINDOW as usize);
		if len == 0 {
			continue;
		}

		let mut a = vec![0; len];
		let mut b = vec![0; len];
		if !(src.seek(tokio::io::SeekFrom::Start(off)).await.is_ok()
			&& part.seek(tokio::io::SeekFrom::Start(off)).await.is_ok()
			&& src.read_exact(&mut a).await.is_ok()
			&& part.read_exact(&mut b).await.is_ok()
			&& a == b)
		{
			return false;
		}
	}
	true
}

/// Probe windows for a file of `len` bytes: a head window and, when it exceeds one
/// window, the tail just before the end.
pub fn windows(len: u64) -> Vec<(u64, u64)> {
	let mut w = vec![(0, PROBE_WINDOW.min(len))];
	if len > PROBE_WINDOW {
		w.push((len - PROBE_WINDOW, PROBE_WINDOW));
	}
	w
}

pub const PROBE_WINDOW: u64 = 4096;

#[cfg(test)]
mod tests {
	use std::{collections::HashMap, io::{Seek, Write}};

	use super::*;
	use crate::stat::Stat;

	struct TempDir(std::path::PathBuf);

	impl TempDir {
		fn new(tag: &str) -> Self {
			let path = std::env::temp_dir().join(format!(
				"yazi-resume-{tag}-{}-{}",
				std::process::id(),
				now_secs()
			));
			std::fs::create_dir_all(&path).unwrap();
			Self(path)
		}
	}

	impl Drop for TempDir {
		fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
	}

	fn record(to: &str, ts: u64) -> Record {
		Record {
			to: to.to_owned(),
			part_url: Some(format!("{to}.part")),
			offset: 0,
			bitmap: Some(vec![0b1010_1010]),
			src_len: 4096,
			src_mtime: 1_700_000_000_000_000_000,
			ts,
			done: false,
		}
	}

	// T2: std Metadata sig and Stat sig agree for the same file (cross-layer consistency).
	#[test]
	fn sig_consistency() {
		let dir = TempDir::new("sig");
		let file = dir.0.join("f");
		std::fs::write(&file, b"payload").unwrap();

		let meta = std::fs::metadata(&file).unwrap();
		let sig_meta = sig_from_metadata(&meta);
		let stat = Stat::new("f", meta);

		assert_eq!(sig_meta, sig_from_stat(&stat));
	}

	// T3: roundtrip preserves every field; remove drops the key.
	#[test]
	fn store_roundtrip_and_remove() {
		let dir = TempDir::new("rt");
		let store = Store::at(dir.0.join("resume"));

		let rec = record("file:///a", now_secs());
		store.put("file:///a", rec.clone()).unwrap();
		assert_eq!(store.load().get("file:///a"), Some(&rec));

		store.remove("file:///a").unwrap();
		assert!(store.load().is_empty());
	}

	// T1: decision matrix — every resume-vs-full-copy branch of the pure validator.
	#[test]
	fn resumable_decision_matrix() {
		let chunk = 8 * 1024 * 1024;
		let mtime = 1_700_000_000_000_000_000i64;
		let base = record("t", now_secs()); // src_len 4096, one bitmap byte

		// All good: 4096 bytes = 1 chunk = 1 bitmap byte.
		assert!(resumable(&base, 4096, (4096, mtime), chunk));

		// Part size mismatch.
		assert!(!resumable(&base, 4095, (4096, mtime), chunk));

		// Source changed (len / mtime).
		assert!(!resumable(&base, 4096, (4097, mtime), chunk));
		assert!(!resumable(&base, 4096, (4096, mtime + 1), chunk));

		// Bitmap length invalid (short / long / absent).
		let short = Record { bitmap: Some(vec![]), ..base.clone() };
		assert!(!resumable(&short, 4096, (4096, mtime), chunk));
		let long = Record { bitmap: Some(vec![0, 0]), ..base.clone() };
		assert!(!resumable(&long, 4096, (4096, mtime), chunk));
		let none = Record { bitmap: None, ..base.clone() };
		assert!(!resumable(&none, 4096, (4096, mtime), chunk));

		// Multi-chunk with a partial last chunk: chunk+1 bytes = 2 chunks = 1 bitmap byte.
		let two = Record { src_len: chunk + 1, bitmap: Some(vec![0b11]), ..base.clone() };
		assert!(resumable(&two, chunk + 1, (chunk + 1, mtime), chunk));
	}

	// I7 (unit): copy_done decision matrix — done flag, sig, dst size, flag gating.
	#[test]
	fn copy_done_decision_matrix() {
		use crate::test_util::GUARD;
		let _guard = GUARD.lock();
		yazi_shared::PARTIAL_RESUME.store(true, Ordering::Relaxed);

		let mtime = 1_700_000_000_000_000_000i64;
		let rec = Record { done: true, src_len: 4096, src_mtime: mtime, ..record("t", now_secs()) };

		assert!(copy_done(Some(&rec), (4096, mtime), Some(4096)));
		assert!(!copy_done(Some(&rec), (4097, mtime), Some(4096)), "src sig mismatch");
		assert!(!copy_done(Some(&rec), (4096, mtime + 1), Some(4096)), "src mtime mismatch");
		assert!(!copy_done(Some(&rec), (4096, mtime), None), "dst missing");
		assert!(!copy_done(Some(&rec), (4096, mtime), Some(4095)), "dst truncated");
		let not_done = Record { done: false, ..rec.clone() };
		assert!(!copy_done(Some(&not_done), (4096, mtime), Some(4096)), "not a CopyDone record");
		assert!(!copy_done(None, (4096, mtime), Some(4096)), "no record");

		yazi_shared::PARTIAL_RESUME.store(false, Ordering::Relaxed);
		assert!(!copy_done(Some(&rec), (4096, mtime), Some(4096)), "flag off");
	}

	// T3: a corrupt/garbage store parses to no records and never panics.
	#[test]
	fn store_corrupt_is_absent() {
		let dir = TempDir::new("corrupt");
		let path = dir.0.join("resume");
		std::fs::write(&path, "garbage\nshort\trow\n").unwrap();

		assert!(Store::at(&path).load().is_empty());
	}

	// T3: atomic rewrite leaves the final file and no stray .tmp sibling.
	#[test]
	fn store_atomic_no_stray_tmp() {
		let dir = TempDir::new("atomic");
		let path = dir.0.join("resume");
		let store = Store::at(&path);

		store.put("a", record("a", now_secs())).unwrap();
		assert!(path.exists());
		assert!(!dir.0.join("resume.tmp").exists());
	}

	// T3: TTL is enforced on load — stale records are never handed out, and the next
	// put/save rewrites them away.
	#[test]
	fn store_ttl_on_load() {
		let dir = TempDir::new("ttl");
		let store = Store::at(dir.0.join("resume"));

		let now = now_secs();
		let mut records = HashMap::new();
		records.insert("old".to_owned(), record("old", now.saturating_sub(TTL_SECS + 1)));
		records.insert("fresh".to_owned(), record("fresh", now));
		store.save(&records).unwrap();

		let loaded = store.load();
		assert!(!loaded.contains_key("old"));
		assert!(loaded.contains_key("fresh"));

		store.put("k", record("k", now)).unwrap();
		assert!(!store.load().contains_key("old"), "rewrite drops the expired record");
	}

	// The restart actor's sequence: capture the part, then drop the record, so the
	// reissued copier can't hit the stale checkpoint and the part is not orphaned.
	#[test]
	fn restart_drops_record_and_captures_part() {
		let dir = TempDir::new("restart");
		let store = Store::at(dir.0.join("resume"));
		store.put("k", record("k", now_secs())).unwrap();

		let part = store.load().get("k").and_then(|r| r.part_url.clone());
		store.remove("k");

		assert_eq!(part.as_deref(), Some("k.part"));
		assert!(store.load().is_empty());
	}

	// Startup sweep: expired records are dropped and their retained parts deleted;
	// fresh records and their parts are untouched.
	#[test]
	fn sweep_drops_expired_and_their_parts() {
		let dir = TempDir::new("sweep");
		let store = Store::at(dir.0.join("resume"));
		let now = now_secs();

		let expired_part = dir.0.join("expired.part");
		std::fs::write(&expired_part, b"x").unwrap();
		let fresh_part = dir.0.join("fresh.part");
		std::fs::write(&fresh_part, b"x").unwrap();

		// Seed via save(): put() seeds through load(), which already drops expired rows.
		let mut records = HashMap::new();
		let mut rec = record("expired", now.saturating_sub(TTL_SECS + 1));
		rec.part_url = Some(expired_part.to_str().unwrap().to_owned());
		records.insert("expired".to_owned(), rec);

		let mut rec = record("fresh", now);
		rec.part_url = Some(fresh_part.to_str().unwrap().to_owned());
		records.insert("fresh".to_owned(), rec);
		store.save(&records).unwrap();

		store.sweep();

		assert!(!expired_part.exists());
		assert!(fresh_part.exists());
		let loaded = store.load();
		assert!(!loaded.contains_key("expired"));
		assert!(loaded.contains_key("fresh"));
	}

	// T5: async probe — match and a 1-byte diff, mirroring the sync probe.
	#[tokio::test]
	async fn probe_async_windows() {
		let dir = TempDir::new("probe-async");
		let (src, part) = (dir.0.join("src"), dir.0.join("part"));
		let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
		std::fs::write(&src, &data).unwrap();

		let mut s = tokio::fs::File::open(&src).await.unwrap();
		let mut p = tokio::fs::File::open(&src).await.unwrap();
		assert!(super::probe_async(&mut s, &mut p, &windows(8192)).await);

		std::fs::write(&part, &data).unwrap();
		let mut part_file = std::fs::OpenOptions::new().write(true).open(&part).unwrap();
		part_file.seek(std::io::SeekFrom::Start(8191)).unwrap();
		part_file.write_all(&[0u8]).unwrap();
		drop(part_file);
		let mut s = tokio::fs::File::open(&src).await.unwrap();
		let mut p = tokio::fs::File::open(&part).await.unwrap();
		assert!(!super::probe_async(&mut s, &mut p, &windows(8192)).await, "tail-window diff caught");
	}

	// T5: content probe — match; 1-byte diffs in each window; short file; empty windows.
	#[test]
	fn probe_windows() {
		let dir = TempDir::new("probe");
		let (src, part) = (dir.0.join("src"), dir.0.join("part"));
		let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
		std::fs::write(&src, &data).unwrap();

		let mut s = std::fs::File::open(&src).unwrap();
		let mut p = std::fs::File::open(&src).unwrap(); // identical content: match
		assert!(probe(&mut s, &mut p, &[(0, 4096), (4096, 4096)]));

		// 1-byte diff at the end of the head window.
		std::fs::write(&part, &data).unwrap();
		let mut part_file = std::fs::OpenOptions::new().write(true).open(&part).unwrap();
		part_file.seek(std::io::SeekFrom::Start(4095)).unwrap();
		part_file.write_all(&[0u8]).unwrap();
		drop(part_file);
		let mut s = std::fs::File::open(&src).unwrap();
		let mut p = std::fs::File::open(&part).unwrap();
		assert!(!probe(&mut s, &mut p, &[(0, 4096)]), "head-window diff caught");

		// 1-byte diff at the start of the tail window.
		std::fs::write(&part, &data).unwrap();
		let mut part_file = std::fs::OpenOptions::new().write(true).open(&part).unwrap();
		part_file.seek(std::io::SeekFrom::Start(4096)).unwrap();
		part_file.write_all(&[0u8]).unwrap();
		drop(part_file);
		let mut s = std::fs::File::open(&src).unwrap();
		let mut p = std::fs::File::open(&part).unwrap();
		assert!(!probe(&mut s, &mut p, &[(4096, 4096)]), "tail-window diff caught");

		// File shorter than the window: short read fails the probe.
		let short = dir.0.join("short");
		std::fs::write(&short, &data[..100]).unwrap();
		let mut s = std::fs::File::open(&src).unwrap();
		let mut p = std::fs::File::open(&short).unwrap();
		assert!(!probe(&mut s, &mut p, &[(0, 4096)]));

		// Empty windows: nothing to compare, vacuously true.
		let mut s = std::fs::File::open(&src).unwrap();
		let mut p = std::fs::File::open(&src).unwrap();
		assert!(probe(&mut s, &mut p, &[]));
	}
}
