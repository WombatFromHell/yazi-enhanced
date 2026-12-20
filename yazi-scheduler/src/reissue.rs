use yazi_shared::url::{AsUrl, Url};

use crate::{Scheduler, file::{FileInCopy, FileInDownload, FileInMove}};

#[derive(Clone, Debug)]
pub enum ReissueIn {
	Copy(FileInCopy),
	Move(FileInMove),
	Download(FileInDownload),
}

impl ReissueIn {
	/// The destination this payload re-issues to — the resume record key.
	pub fn destination(&self) -> Url<'_> {
		match self {
			Self::Copy(r#in) => r#in.to.as_url(),
			Self::Move(r#in) => r#in.to.as_url(),
			Self::Download(r#in) => r#in.target.as_url(),
		}
	}

	/// Re-issue with `force = true` so the original destination is kept (no
	/// unique-naming), letting the resume record for that destination hit.
	pub fn reissue(self, scheduler: &Scheduler) {
		match self {
			Self::Copy(mut r#in) => {
				r#in.force = true;
				scheduler.file_copy(r#in);
			}
			Self::Move(mut r#in) => {
				r#in.force = true;
				scheduler.file_move(r#in);
			}
			Self::Download(r#in) => {
				scheduler.file_download(r#in.target);
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use yazi_shared::id::Id;

	use super::*;
	use crate::file::{FileInCopy, FileInDownload, FileInMove};

	fn paths() -> (std::path::PathBuf, std::path::PathBuf) {
		(std::path::Path::new("/src/a").to_owned(), std::path::Path::new("/dst/a").to_owned())
	}

	#[test]
	fn destination_is_the_record_key() {
		let (from, to) = paths();
		assert_eq!(
			ReissueIn::Copy(FileInCopy {
				id:     Id::ZERO,
				from:   from.clone().into(),
				to:     to.clone().into(),
				follow: false,
				force:  false,
				stat:   None,
			})
			.destination()
			.to_string(),
			"/dst/a"
		);

		assert_eq!(
			ReissueIn::Move(FileInMove {
				id:     Id::ZERO,
				from:   from.into(),
				to:     to.into(),
				follow: false,
				force:  false,
				stat:   None,
				drop:   None,
			})
			.destination()
			.to_string(),
			"/dst/a"
		);

		assert_eq!(
			ReissueIn::Download(FileInDownload {
				id:     Id::ZERO,
				target: std::path::Path::new("/dst/b").to_owned().into(),
				stat:   None,
			})
			.destination()
			.to_string(),
			"/dst/b"
		);
	}
}
