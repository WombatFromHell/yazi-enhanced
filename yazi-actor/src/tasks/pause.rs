use anyhow::Result;
use yazi_core::{Ctx, tasks::PausedTask};
use yazi_macro::{render, succ};
use yazi_parser::VoidForm;
use yazi_shared::data::Data;

use crate::{Actor, act};

pub struct Pause;

impl Actor for Pause {
	type Form = VoidForm;

	const NAME: &str = "pause";

	fn act(cx: &mut Ctx, _: Self::Form) -> Result<Data> {
		let tasks = &mut cx.tasks;

		// Paused rows have nothing left to park; non-resumable tasks (flag off, upload,
		// process) must not be cancelled by P — C is the cancel key.
		let Some(id) = tasks.id_at(tasks.cursor) else {
			succ!();
		};
		let Some((title, reissue)) = tasks.scheduler.ongoing.lock().pause(id) else {
			succ!();
		};

		// Cancelled copy/move tasks take the hook path and report false; that is the
		// normal teardown, not a failure, so the parked entry is kept either way.
		tasks.scheduler.cancel(id, true);
		tasks.paused.push(PausedTask { title, reissue });

		tasks.snaps = tasks.paginate();
		act!(tasks:arrow, cx)?;
		succ!(render!());
	}
}
