use serde::Deserialize;
use yazi_binding::position::{Offset, Origin, Position};
use yazi_codegen::{DeserializeOver, DeserializeOver2};

use crate::popup::PickCfg;

#[derive(Deserialize, DeserializeOver, DeserializeOver2)]
pub struct Pick {
	// open
	open_title:  String,
	open_origin: Origin,
	open_offset: Offset,

	// checkpoint
	checkpoint_title:  String,
	checkpoint_origin: Origin,
	checkpoint_offset: Offset,
}

impl Pick {
	pub const BORDER: u16 = 2;

	fn config(&self, title: String, origin: Origin, offset: Offset, items: Vec<String>) -> PickCfg {
		let max_height = offset.height.min(Self::BORDER.saturating_add(items.len() as u16));
		PickCfg {
			title,
			items,
			position: Position::new(origin, Offset { height: max_height, ..offset }),
		}
	}

	pub fn open(&self, items: Vec<String>) -> PickCfg {
		self.config(self.open_title.clone(), self.open_origin, self.open_offset, items)
	}

	pub fn checkpoint(&self, items: Vec<String>) -> PickCfg {
		self.config(
			self.checkpoint_title.clone(),
			self.checkpoint_origin,
			self.checkpoint_offset,
			items,
		)
	}
}
