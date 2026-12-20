//! Conversion of `internal/slogutil`: the engine's log formatting handler, per-package levels, line recorders and the debug adapter.

mod expensive;
mod formatting;
mod leveler;
mod line;
mod recorder;
mod slogadapter;
mod sloginit;
mod slogvalues;

#[cfg(test)]
mod formatting_test;

pub use expensive::{Expensive, expensive};
pub use formatting::{LineFormat, set_line_format};
pub use leveler::{
    package_descrs, package_levels, set_default_level, set_level_overrides, set_package_level,
};
pub use line::Line;
pub use recorder::{LineRecorder, Recorder, new_recorder};
pub use slogadapter::{Adapter, adapter, new_adapter, register_package};
pub use sloginit::{DEFAULT_LINE_FORMAT, ERROR_RECORDER, GLOBAL_RECORDER, logger};
pub use slogvalues::{ErrorArg, address, error, file_path, map, uri};
