use yazi_fs::resume;
use yazi_macro::debug;
use yazi_scheduler::file::{FileInCopy, FileInLink, FileInMove};
use yazi_shared::url::{AsUrl, UrlBuf};

use super::Tasks;
use crate::mgr::Yanked;

type CopyPair = (UrlBuf, UrlBuf);

impl Tasks {
	pub fn file_move(&self, src: &Yanked, dest: impl AsUrl, force: bool) {
		let dest = dest.as_url();
		self.scheduler.behavior.reset();

		for u in src.urls() {
			let Some(Ok(to)) = u.name().map(|n| dest.try_join(n)) else {
				debug!("file_move: cannot join {u} with {dest}");
				continue;
			};
			self.scheduler.file_move(FileInMove::new(u.to_owned(), to, force));
		}
	}

	pub fn file_copy(&self, src: &Yanked, dest: impl AsUrl, follow: bool, force: bool) {
		let dest = dest.as_url();
		let pairs: Vec<_> = src
			.urls()
			.filter_map(|u| {
				let Some(Ok(to)) = u.name().map(|n| dest.try_join(n)) else {
					debug!("file_copy: cannot join {u} with {dest}");
					return None;
				};
				Some((u.to_owned(), to))
			})
			.collect();

		self.file_copy_pairs(pairs, follow, force);
	}

	/// Split yanked copy pairs into (checkpoint candidates, the rest), joining like
	/// [`Self::file_copy`]. Candidates are destinations with a live partial-copy record.
	pub fn copy_split(&self, src: &Yanked, dest: impl AsUrl) -> (Vec<CopyPair>, Vec<CopyPair>) {
		let dest = dest.as_url();
		let pairs: Vec<_> = src
			.urls()
			.filter_map(|u| {
				let Some(Ok(to)) = u.name().map(|n| dest.try_join(n)) else {
					debug!("copy_split: cannot join {u} with {dest}");
					return None;
				};
				Some((u.to_owned(), to))
			})
			.collect();

		let (cands, rest): (Vec<_>, Vec<_>) = pairs
			.into_iter()
			.partition(|(_, to)| resume::key_of(to).is_some_and(|k| resume::has_checkpoint(&k)));
		(cands, rest)
	}

	pub fn file_copy_pairs(&self, pairs: Vec<CopyPair>, follow: bool, force: bool) {
		self.scheduler.behavior.reset();

		for (u, to) in pairs {
			self.scheduler.file_copy(FileInCopy::new(u, to, follow, force));
		}
	}

	pub fn file_link(
		&self,
		src: &Yanked,
		dest: impl AsUrl,
		relative: bool,
		follow: bool,
		force: bool,
	) {
		let dest = dest.as_url();
		self.scheduler.behavior.reset();

		for u in src.urls() {
			let Some(Ok(to)) = u.name().map(|n| dest.try_join(n)) else {
				debug!("file_link: cannot join {u} with {dest}");
				continue;
			};
			self.scheduler.file_link(FileInLink::new(u.to_owned(), to, relative, follow, force));
		}
	}

	pub fn file_hardlink(&self, src: &Yanked, dest: impl AsUrl, follow: bool, force: bool) {
		let dest = dest.as_url();
		self.scheduler.behavior.reset();

		for u in src.urls() {
			let Some(Ok(to)) = u.name().map(|n| dest.try_join(n)) else {
				debug!("file_hardlink: cannot join {u} with {dest}");
				continue;
			};
			self.scheduler.file_hardlink(u.to_owned(), to, follow, force);
		}
	}

	pub fn file_remove(&self, targets: Vec<UrlBuf>, permanently: bool) {
		for u in targets {
			if permanently {
				self.scheduler.file_delete(u);
			} else {
				self.scheduler.file_trash(u);
			}
		}
	}
}
