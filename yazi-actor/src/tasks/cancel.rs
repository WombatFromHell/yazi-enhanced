use anyhow::Result;
use yazi_core::Ctx;
use yazi_macro::{render, succ};
use yazi_parser::VoidForm;
use yazi_shared::data::Data;

use crate::{Actor, act};

pub struct Cancel;

impl Actor for Cancel {
	type Form = VoidForm;

	const NAME: &str = "cancel";

	fn act(cx: &mut Ctx, _: Self::Form) -> Result<Data> {
		let tasks = &mut cx.tasks;

		if tasks.cursor >= tasks.snaps.len() {
			_ = tasks.paused.remove(tasks.cursor - tasks.snaps.len());
		} else {
			let id = tasks.scheduler.ongoing.lock().get_id(tasks.cursor);
			if id.map(|id| tasks.scheduler.cancel(id, true)) != Some(true) {
				succ!();
			}
		}

		tasks.snaps = tasks.paginate();
		act!(tasks:arrow, cx)?;
		succ!(render!());
	}
}
