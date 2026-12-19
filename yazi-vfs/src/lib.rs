#[macro_use]
mod macros;

yazi_macro::mod_pub!(engine remover);

yazi_macro::mod_flat!(stat completer entries file fns http identity stamp);

#[cfg(test)]
mod test_util;

pub fn init() { engine::init(); }
