use hashbrown::{HashMap, hash_map::Entry};
use yazi_config::YAZI;
use yazi_shared::id::{Id, Ids};

use super::Task;
use crate::{ReissueIn, TaskHandle, TaskIn, TaskProg, hook::HookIn};

#[derive(Default)]
pub struct Ongoing {
	inner: HashMap<Id, Task>,
}

impl Ongoing {
	pub(super) fn add<T>(&mut self, r#in: &mut T) -> &mut Task
	where
		T: TaskIn,
		T::Prog: Into<TaskProg> + Default,
	{
		static IDS: Ids = Ids::new();
		let id = IDS.next();

		let scope = r#in.scope().clone();
		let title = r#in.set_id(id).title().into_owned();
		let prog = T::Prog::default().into();
		let reissue = if YAZI.tasks.partial_resume { r#in.reissue() } else { None };

		self.inner.entry(id).insert(Task::new(id, scope, title, prog, reissue)).into_mut()
	}

	/// Take the re-issue parameters out of a task before it is cancelled.
	pub fn pause(&mut self, id: Id) -> Option<(String, ReissueIn)> {
		let task = self.inner.get_mut(&id)?;
		let reissue = task.reissue.take()?;
		Some((task.title.clone(), reissue))
	}

	pub(super) fn cancel(&mut self, id: Id) -> Option<HookIn> {
		match self.inner.entry(id) {
			Entry::Occupied(mut oe) => {
				let task = oe.get_mut();
				task.cancel();

				if let Some(hook) = task.hook.take() {
					return Some(hook);
				}

				oe.remove();
			}
			Entry::Vacant(_) => {}
		}
		None
	}

	pub(super) fn fulfill(&mut self, id: Id) -> Option<Task> {
		let task = self.inner.remove(&id)?;
		task.succeed();
		Some(task)
	}

	pub fn measure(&mut self) {
		for task in self.inner.values_mut() {
			if let Some((processed, _)) = task.prog.transfer() {
				task.meter.sample(processed);
			}
		}
	}

	#[inline]
	pub fn get_mut(&mut self, id: Id) -> Option<&mut Task> { self.inner.get_mut(&id) }

	pub fn get_id(&self, idx: usize) -> Option<Id> { self.values().nth(idx).map(|t| t.id) }

	#[inline]
	pub(crate) fn get_handle(&self, id: Id) -> Option<TaskHandle> {
		self.inner.get(&id).map(|t| t.handle.clone())
	}

	pub fn len(&self) -> usize {
		if YAZI.tasks.suppress_preload {
			self.inner.values().filter(|&t| t.prog.is_user()).count()
		} else {
			self.inner.len()
		}
	}

	#[inline]
	pub fn exists(&self, id: Id) -> bool { self.inner.contains_key(&id) }

	#[inline]
	pub(crate) fn intact(&self, id: Id) -> bool {
		self.inner.get(&id).is_some_and(|t| !t.is_canceled())
	}

	pub fn values(&self) -> impl Iterator<Item = &Task> {
		let suppress = YAZI.tasks.suppress_preload;
		self.inner.values().filter(move |&t| !suppress || t.prog.is_user())
	}

	#[inline]
	pub fn is_empty(&self) -> bool { self.len() == 0 }
}

#[cfg(test)]
mod tests {
	use yazi_shared::scope::Scope;

	use super::*;
	use crate::{TaskProg, TaskSummary, custom::{CustomOut, CustomProg}, file::{FileInCopy, FileProgCopy}, hook::HookInOutCopy};

	fn mock_copy() -> FileInCopy {
		FileInCopy {
			id:     Id::ZERO,
			from:   std::path::Path::new("/src/a").into(),
			to:     std::path::Path::new("/dst/a").into(),
			follow: false,
			force:  false,
			stat:   None,
		}
	}

	#[test]
	fn pause_takes_reissue_exactly_once() {
		let mut ongoing = Ongoing::default();
		let r#in = mock_copy();
		let reissue = r#in.reissue();
		assert!(reissue.is_some());

		let id = Id(7);
		ongoing.inner.insert(
			id,
			Task::new(
				id,
				Scope::default(),
				"mock".to_owned(),
				TaskProg::from(FileProgCopy::default()),
				reissue,
			),
		);

		assert!(ongoing.pause(id).is_some());
		assert!(ongoing.pause(id).is_none());
	}

	#[test]
	fn cancel_keeps_hooked_task_and_returns_hook() {
		let mut ongoing = Ongoing::default();

		let id = Id(1);
		ongoing.inner.insert(
			id,
			Task::new(
				id,
				Scope::default(),
				"plain".to_owned(),
				TaskProg::from(FileProgCopy::default()),
				None,
			),
		);
		assert!(ongoing.cancel(id).is_none());
		assert!(!ongoing.exists(id));

		let id = Id(2);
		let mut task = Task::new(
			id,
			Scope::default(),
			"hooked".to_owned(),
			TaskProg::from(FileProgCopy::default()),
			None,
		);
		task.with_hook(HookInOutCopy::from(&mock_copy()));
		ongoing.inner.insert(id, task);
		assert!(ongoing.cancel(id).is_some());
		assert!(ongoing.exists(id));
	}

	#[test]
	fn custom_progress_feeds_transfer_and_percent() {
		let mut ongoing = Ongoing::default();

		let id = Id(3);
		ongoing.inner.insert(
			id,
			Task::new(
				id,
				Scope::default(),
				"custom".to_owned(),
				TaskProg::Custom(CustomProg { progress: true, ..Default::default() }),
				None,
			),
		);

		CustomOut::Progress { total: 0, succeeded: 0, failed: 0, workload: 100, processed: 40 }
			.reduce(ongoing.get_mut(id).unwrap());
		ongoing.measure();

		let task = ongoing.get_mut(id).unwrap();
		assert_eq!(TaskSummary::from(task.prog).percent, Some(ordered_float::OrderedFloat(40.0)));
		assert_eq!(task.prog.transfer(), Some((40, 100)));
	}
}
