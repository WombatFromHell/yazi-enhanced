use std::{sync::Arc, time::Duration};

use tokio::{task::JoinHandle, time::sleep};
use yazi_scheduler::{ReissueIn, Scheduler, TaskSnap, TaskSummary};
use yazi_shared::id::Id;
use yazi_term::TERM;

use super::{TASKS_BORDER, TASKS_PADDING, TASKS_PERCENT};
use crate::AppProxy;

#[derive(Clone, Debug)]
pub struct PausedTask {
	pub title:   String,
	pub reissue: ReissueIn,
}

pub struct Tasks {
	pub scheduler: Arc<Scheduler>,
	handle:        JoinHandle<()>,

	pub visible: bool,
	pub cursor:  usize,
	pub snaps:   Vec<TaskSnap>,
	pub paused:  Vec<PausedTask>,
	pub summary: TaskSummary,
}

impl Tasks {
	pub(crate) fn serve() -> Self {
		let scheduler = Scheduler::serve();
		let ongoing = scheduler.ongoing.clone();

		let handle = tokio::spawn(async move {
			let mut last = TaskSummary::default();
			loop {
				sleep(Duration::from_millis(250)).await;

				let new = {
					let mut ongoing = ongoing.lock();
					ongoing.measure();
					TaskSummary::from(&*ongoing)
				};
				if last != new {
					last = new;
					AppProxy::update_progress(new);
				}
			}
		});

		Self {
			scheduler: Arc::new(scheduler),
			handle,

			visible: false,
			cursor: 0,
			snaps: Default::default(),
			paused: Default::default(),
			summary: Default::default(),
		}
	}

	pub fn shutdown(&self) {
		self.scheduler.shutdown();
		self.handle.abort();
	}

	pub fn limit() -> usize {
		((TERM.dimension().rows * TASKS_PERCENT / 100).saturating_sub(TASKS_BORDER + TASKS_PADDING)
			as usize)
			/ 3
	}

	pub fn paginate(&self) -> Vec<TaskSnap> {
		self.scheduler.ongoing.lock().values().take(Self::limit()).map(Into::into).collect()
	}

	/// Task id under the cursor when it sits on an active row; paused rows have none.
	pub fn id_at(&self, cursor: usize) -> Option<Id> {
		if cursor >= self.snaps.len() {
			return None;
		}

		self.scheduler.ongoing.lock().get_id(cursor)
	}
}
