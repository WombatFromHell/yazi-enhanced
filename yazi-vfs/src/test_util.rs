use std::{path::PathBuf, sync::OnceLock};

use parking_lot::Mutex;

// Serializes the tests that touch the process-global resume store or flag.
pub(crate) static GUARD: Mutex<()> = Mutex::new(());
static STATE: OnceLock<PathBuf> = OnceLock::new();

/// Isolates the resume store: points XDG_STATE_HOME at a test dir before the first
/// Xdg::state_dir() access locks it in.
pub(crate) fn state() -> PathBuf {
	STATE
		.get_or_init(|| {
			let dir = std::env::temp_dir().join(format!("yazi-vfs-resume-{}", std::process::id()));
			let _ = std::fs::remove_dir_all(&dir);
			std::fs::create_dir_all(&dir).unwrap();
			unsafe { std::env::set_var("XDG_STATE_HOME", &dir) };
			dir
		})
		.clone()
}

pub(crate) fn test_dir(tag: &str) -> PathBuf {
	let dir = state().join(tag);
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).unwrap();
	dir
}
