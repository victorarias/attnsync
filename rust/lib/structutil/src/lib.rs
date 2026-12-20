//! Conversion of `lib/structutil`: struct defaults from `default` tags and filling of nil fields, driven by a per-struct field list.

mod structutil;

#[cfg(test)]
mod structutil_test;

pub use structutil::{
    FieldDefault, FillNil, FillNilSlices, ParseDefault, SetDefaults, fill_nil,
    fill_nil_except_deprecated, fill_nil_slices, set_defaults,
};

#[doc(hidden)]
pub mod __private {
    pub use go::errors::Error;
}
