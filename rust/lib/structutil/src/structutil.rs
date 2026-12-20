// Conversion of lib/structutil/structutil.go.

//! Go reads `default:"…"` struct tags and walks fields by reflection. Rust has
//! neither, so a struct lists its tagged and nested fields once, next to its
//! definition, with the [`structutil!`](crate::structutil) macro, which
//! implements [SetDefaults], [FillNilSlices] and [FillNil] for it:
//!
//! ```ignore
//! structutil::structutil!(FolderConfiguration {
//!     defaults { rescan_interval_s = "3600", fs_watcher_enabled = "true" }
//!     nested { versioning }
//!     fill_nil { versioning, devices }
//! });
//! ```
//!
//! `defaults` are the fields with a `default` tag, `nested` the untagged
//! struct fields `SetDefaults` recurses into, and `fill_nil` the fields
//! `FillNil` visits (structs, pointers and slices of structs).

use std::collections::{BTreeMap, HashMap};

use go::errors::Error;

/// Go's `defaultParser`: a field type that parses its own default.
pub trait ParseDefault {
    fn parse_default(&mut self, v: &str) -> Result<(), Error>;
}

/// One field's `default` tag, applied the way Go's type switch in
/// `SetDefaults` (and its `[]string` case in `FillNilSlices`) does.
///
/// Implement it for a [ParseDefault] type with
/// [`field_default_by_parse_default!`](crate::field_default_by_parse_default).
pub trait FieldDefault {
    fn set_default(&mut self, v: &str);

    /// `FillNilSlices`: only string slices take their default here.
    fn fill_nil_slice(&mut self, _v: &str) {}
}

/// A struct whose tagged fields `SetDefaults` fills.
pub trait SetDefaults {
    fn set_defaults(&mut self);
}

/// A struct whose `[]string` fields with a default `FillNilSlices` fills.
pub trait FillNilSlices {
    fn fill_nil_slices(&mut self) -> Result<(), Error>;
}

/// A value `FillNil` walks: nil pointers get a new value, and structs and
/// slices of structs are walked in turn.
pub trait FillNil {
    fn fill_nil(&mut self, skip_deprecated: bool);
}

/// SetDefaults sets default values on a struct, based on the default annotation.
pub fn set_defaults(data: &mut impl SetDefaults) {
    data.set_defaults();
}

pub fn fill_nil_except_deprecated(data: &mut impl FillNil) {
    data.fill_nil(true);
}

pub fn fill_nil(data: &mut impl FillNil) {
    data.fill_nil(false);
}

/// FillNilSlices sets default value on slices that are still nil.
pub fn fill_nil_slices(data: &mut impl FillNilSlices) -> Result<(), Error> {
    data.fill_nil_slices()
}

impl FieldDefault for String {
    fn set_default(&mut self, v: &str) {
        *self = v.to_string();
    }
}

macro_rules! int_default {
    ($($t:ty),*) => {$(
        impl FieldDefault for $t {
            fn set_default(&mut self, v: &str) {
                let i = go::strconv::atoi(v).unwrap_or_else(|err| panic!("{err}"));
                // Go's SetInt truncates to the field's width.
                *self = i as $t;
            }
        }
    )*};
}
int_default!(i64, i32);

macro_rules! float_default {
    ($($t:ty),*) => {$(
        impl FieldDefault for $t {
            fn set_default(&mut self, v: &str) {
                let f: f64 = v
                    .parse()
                    .unwrap_or_else(|err| panic!("strconv.ParseFloat: parsing {}: {err}", go::strconv::quote(v)));
                *self = f as $t;
            }
        }
    )*};
}
float_default!(f64, f32);

impl FieldDefault for bool {
    fn set_default(&mut self, v: &str) {
        *self = v == "true";
    }
}

/// Treat the default as a comma separated slice
fn split_default(v: &str) -> Vec<String> {
    v.split(',')
        .map(|s| go::strings::trim_space(s).to_string())
        .collect()
}

impl FieldDefault for Vec<String> {
    fn set_default(&mut self, _v: &str) {
        // We don't do anything with string slices here. Any default
        // we set will be appended to by the XML decoder, so we fill
        // those after decoding.
    }

    /// An empty `Vec` stands for Go's nil slice.
    fn fill_nil_slice(&mut self, v: &str) {
        if self.is_empty() {
            *self = split_default(v);
        }
    }
}

impl FieldDefault for Option<Vec<String>> {
    fn set_default(&mut self, _v: &str) {}

    fn fill_nil_slice(&mut self, v: &str) {
        if self.is_none() {
            *self = Some(split_default(v));
        }
    }
}

/// Implements [FieldDefault] for types that parse their own default, as Go
/// checks for `defaultParser` before its type switch. A parse error panics,
/// as in Go.
#[macro_export]
macro_rules! field_default_by_parse_default {
    ($($t:ty),* $(,)?) => {$(
        impl $crate::FieldDefault for $t {
            fn set_default(&mut self, v: &str) {
                if let Err(err) = $crate::ParseDefault::parse_default(self, v) {
                    panic!("{err}");
                }
            }
        }
    )*};
}

/// Lists a struct's `default` tags and the fields the walks visit, and
/// implements [SetDefaults], [FillNilSlices] and [FillNil] from the list.
/// See the module documentation.
#[macro_export]
macro_rules! structutil {
    ($t:ty {
        $(defaults { $($df:ident = $dv:literal),* $(,)? })?
        $(nested { $($nf:ident),* $(,)? })?
        $(fill_nil { $($ff:ident),* $(,)? })?
    }) => {
        impl $crate::SetDefaults for $t {
            fn set_defaults(&mut self) {
                $($($crate::FieldDefault::set_default(&mut self.$df, $dv);)*)?
                $($($crate::SetDefaults::set_defaults(&mut self.$nf);)*)?
            }
        }

        impl $crate::FillNilSlices for $t {
            fn fill_nil_slices(&mut self) -> Result<(), $crate::__private::Error> {
                $($($crate::FieldDefault::fill_nil_slice(&mut self.$df, $dv);)*)?
                Ok(())
            }
        }

        impl $crate::FillNil for $t {
            #[allow(unused_variables)]
            fn fill_nil(&mut self, skip_deprecated: bool) {
                $($(
                    if !(skip_deprecated && stringify!($ff).starts_with("deprecated")) {
                        $crate::FillNil::fill_nil(&mut self.$ff, skip_deprecated);
                    }
                )*)?
            }
        }
    };
}

impl<T: Default + FillNil> FillNil for Option<T> {
    fn fill_nil(&mut self, skip_deprecated: bool) {
        self.get_or_insert_with(T::default)
            .fill_nil(skip_deprecated);
    }
}

impl<T: FillNil + ?Sized> FillNil for Box<T> {
    fn fill_nil(&mut self, skip_deprecated: bool) {
        (**self).fill_nil(skip_deprecated);
    }
}

impl<T: FillNil> FillNil for Vec<T> {
    fn fill_nil(&mut self, skip_deprecated: bool) {
        for v in self {
            v.fill_nil(skip_deprecated);
        }
    }
}

/// Values with nothing to fill: Go's maps and slices that are never nil in
/// Rust, and scalars.
macro_rules! fill_nil_leaf {
    ($($t:ty),*) => {$(
        impl FillNil for $t {
            fn fill_nil(&mut self, _skip_deprecated: bool) {}
        }
    )*};
}
fill_nil_leaf!(bool, i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, String);

impl<K, V> FillNil for HashMap<K, V> {
    fn fill_nil(&mut self, _skip_deprecated: bool) {}
}

impl<K, V> FillNil for BTreeMap<K, V> {
    fn fill_nil(&mut self, _skip_deprecated: bool) {}
}
