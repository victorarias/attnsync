//! Go standard library behaviour the conversion needs. See ../CONVERSION.md.
//!
//! Each module is named after the Go package it stands in for and matches its
//! observable behaviour (error texts, formatting, cancellation order).
//! Deviations are listed in ../NOTES.md.

pub use crossbeam_channel as chan;

pub mod context;
mod errno;
pub mod errors;
pub mod filepath;
pub mod iter;
pub mod macros;
pub mod path;
pub mod slog;
pub mod strconv;
pub mod strings;
pub mod sync;
pub mod time;
