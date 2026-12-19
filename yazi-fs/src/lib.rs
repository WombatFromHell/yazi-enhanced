extern crate self as yazi_fs;

yazi_macro::mod_pub!(stat casefold copier remover file files mounts mover path engine identity scanner trash op splatter symlinker sorter resume);

yazi_macro::mod_flat!(auth cwd entries filter fns hash normalizer stage url visibility xdg);

#[cfg(test)]
mod test_util;

pub fn init() {
	CWD.init(<_>::default());

	Xdg::load();
}
