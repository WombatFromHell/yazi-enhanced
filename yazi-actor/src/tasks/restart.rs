use anyhow::Result;
use yazi_core::Ctx;
use yazi_fs::resume;
use yazi_macro::{render, succ};
use yazi_parser::VoidForm;
use yazi_shared::{data::Data, url::UrlBuf};
use yazi_vfs::engine;

use crate::{Actor, act};

pub struct Restart;

impl Actor for Restart {
	type Form = VoidForm;

	const NAME: &str = "restart";

	fn act(cx: &mut Ctx, _: Self::Form) -> Result<Data> {
		let tasks = &mut cx.tasks;

		let Some(idx) =
			tasks.cursor.checked_sub(tasks.snaps.len()).filter(|&idx| idx < tasks.paused.len())
		else {
			succ!();
		};

		let paused = tasks.paused.remove(idx);
		let key = paused.reissue.destination().to_string();
		drop_checkpoint(&key);

		paused.reissue.reissue(&tasks.scheduler);

		tasks.snaps = tasks.paginate();
		act!(tasks:arrow, cx)?;
		succ!(render!());
	}
}

/// Capture the retained part, then drop the record: a reissued copier must not hit the
/// stale checkpoint, and the orphaned part is cleaned up after.
pub fn drop_checkpoint(key: &str) {
	let part = resume::load()
		.get(key)
		.and_then(|r| r.part_url.as_deref())
		.and_then(|p| p.parse::<UrlBuf>().ok());
	let _ = resume::remove(key);
	if let Some(part) = part {
		tokio::spawn(async move {
			_ = engine::remove_file(part).await;
		});
	}
}
