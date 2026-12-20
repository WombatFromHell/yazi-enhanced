use std::borrow::Cow;

use yazi_shared::{id::Id, scope::Scope};
use yazi_shim::SStr;

use crate::ReissueIn;

pub trait TaskIn {
	type Prog;

	fn id(&self) -> Id;

	fn set_id(&mut self, id: Id) -> &mut Self;

	fn scope(&self) -> &Scope { Default::default() }

	fn title(&self) -> Cow<'_, str>;

	fn set_title(&mut self, _title: impl Into<SStr>) -> &mut Self { self }

	/// Parameters sufficient to re-issue this task with the same semantics.
	fn reissue(&self) -> Option<ReissueIn> { None }
}
