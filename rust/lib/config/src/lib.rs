//! Conversion of `lib/config`: the configuration's types, its XML and JSON forms, defaults and migrations, and the `Wrapper` service that applies changes and notifies subscribers.

mod authmode;
mod blockpullorder;
mod compression;
mod config;
mod copyrangemethod;
mod debug;
mod deviceconfiguration;
mod encoding;
mod filesystemtype;
mod folderconfiguration;
mod foldertype;
mod guiconfiguration;
mod ldapconfiguration;
mod ldaptransport;
mod migrations;
mod net;
mod observed;
mod optionsconfiguration;
mod pullorder;
mod size;
mod versioningconfiguration;
mod wrapper;

#[cfg(feature = "mocks")]
pub mod mocks;

#[cfg(test)]
mod commit_test;
#[cfg(test)]
mod compression_test;
#[cfg(test)]
mod config_test;
#[cfg(test)]
mod migrations_test;
#[cfg(test)]
mod size_test;

pub use authmode::*;
pub use blockpullorder::*;
pub use compression::*;
pub use config::*;
pub use copyrangemethod::*;
pub use debug::InstanceLogger;
pub use deviceconfiguration::*;
pub use filesystemtype::*;
pub use folderconfiguration::*;
pub use foldertype::*;
pub use guiconfiguration::*;
pub use ldapconfiguration::*;
pub use ldaptransport::*;
pub use observed::*;
pub use optionsconfiguration::*;
pub use pullorder::*;
pub use size::{Size, check_free_space, parse_size};
pub use versioningconfiguration::VersioningConfiguration;
pub use wrapper::{Committer, ModifyFunction, Verifier, Waiter, Wrapper, load, wrap};
