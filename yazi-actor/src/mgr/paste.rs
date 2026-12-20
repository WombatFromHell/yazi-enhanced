use std::sync::atomic::Ordering;

use anyhow::Result;
use yazi_config::YAZI;
use yazi_core::{Ctx, tasks::TaskOpt};
use yazi_fs::resume;
use yazi_macro::succ;
use yazi_parser::mgr::PasteForm;
use yazi_proxy::{PickProxy, TasksProxy};
use yazi_scheduler::file::FileInCopy;
use yazi_shared::{PARTIAL_RESUME, data::Data, url::UrlBuf};

use crate::{Actor, act, tasks::drop_checkpoint};

pub struct Paste;

impl Actor for Paste {
	type Form = PasteForm;

	const NAME: &str = "paste";

	fn act(cx: &mut Ctx, form: Self::Form) -> Result<Data> {
		let mgr = &mut cx.core.mgr;
		let tab = &mgr.tabs[cx.tab];

		let dest = tab.cwd();
		if mgr.yanked.cut {
			cx.core.tasks.file_move(&mgr.yanked, dest, form.force);

			mgr.tabs.iter_mut().for_each(|t| _ = t.selected.remove_many(mgr.yanked.urls()));
			act!(mgr:unyank, cx)
		} else if !PARTIAL_RESUME.load(Ordering::Relaxed) {
			succ!(cx.core.tasks.file_copy(&mgr.yanked, dest, form.follow, form.force));
		} else {
			let (cands, rest) = cx.core.tasks.copy_split(&mgr.yanked, dest);
			if cands.is_empty() {
				succ!(cx.core.tasks.file_copy(&mgr.yanked, dest, form.follow, form.force));
			} else {
				cx.core.tasks.file_copy_pairs(rest, form.follow, form.force);

				let pick = PickProxy::show(
					YAZI.pick.checkpoint(["Resume", "Restart", "Cancel"].map(Into::into).to_vec()),
				);
				let follow = form.follow;
				tokio::spawn(async move {
					match pick.await {
						Some(0) => Self::copy_pairs(cands, follow, false).await,
						Some(1) => Self::copy_pairs(cands, follow, true).await,
						_ => {}
					}
				});
				succ!();
			}
		}
	}
}

impl Paste {
	/// Issue candidate copies with `force = true` so the recorded destination is kept.
	/// `restart` drops the checkpoint first, turning the re-issue into a full copy.
	async fn copy_pairs(cands: Vec<(UrlBuf, UrlBuf)>, follow: bool, restart: bool) {
		for (u, to) in cands {
			if restart && let Some(key) = resume::key_of(&to) {
				drop_checkpoint(&key);
			}
			let _ = TasksProxy::spawn(TaskOpt::Copy(FileInCopy::new(u, to, follow, true))).await;
		}
	}
}
