use anyhow::Result;
use yazi_core::Ctx;
use yazi_macro::{render, succ};
use yazi_parser::VoidForm;
use yazi_shared::data::Data;

use crate::{Actor, act};

pub struct Resume;

impl Actor for Resume {
	type Form = VoidForm;

	const NAME: &str = "resume";

	fn act(cx: &mut Ctx, _: Self::Form) -> Result<Data> {
		let tasks = &mut cx.tasks;

		let Some(idx) =
			tasks.cursor.checked_sub(tasks.snaps.len()).filter(|&idx| idx < tasks.paused.len())
		else {
			succ!();
		};

		let paused = tasks.paused.remove(idx);

		paused.reissue.reissue(&tasks.scheduler);

		tasks.snaps = tasks.paginate();
		act!(tasks:arrow, cx)?;
		succ!(render!());
	}
}
