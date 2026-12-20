// Conversion of lib/versioner/versioner.go.

//! Package versioner implements common interfaces for file versioning and a
//! simple default versioning scheme.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use go::context::Context;
use go::errors::{self, Error};
use go::time::Time;
use serde::{Deserialize, Serialize};

pub trait Versioner: Send + Sync {
    fn archive(&self, file_path: &str) -> Result<(), Error>;
    fn get_versions(&self) -> Result<HashMap<String, Vec<FileVersion>>, Error>;
    fn restore(&self, file_path: &str, version_time: Time) -> Result<(), Error>;
    fn clean(&self, ctx: &Context) -> Result<(), Error>;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FileVersion {
    #[serde(rename = "versionTime")]
    pub version_time: Time,
    #[serde(rename = "modTime")]
    pub mod_time: Time,
    #[serde(rename = "size")]
    pub size: i64,
}

type Factory = fn(&config::FolderConfiguration) -> Arc<dyn Versioner>;

/// Go's `factories` map, which each versioner's `init` fills in. Rust has
/// no `init`, so the registrations are listed here.
static FACTORIES: LazyLock<HashMap<&'static str, Factory>> = LazyLock::new(|| {
    let mut factories: HashMap<&'static str, Factory> = HashMap::new();
    factories.insert("simple", |cfg| Arc::new(crate::simple::new_simple(cfg)));
    factories.insert("staggered", |cfg| {
        Arc::new(crate::staggered::new_staggered(cfg))
    });
    factories.insert("trashcan", |cfg| {
        Arc::new(crate::trashcan::new_trashcan(cfg))
    });
    factories.insert("external", |cfg| {
        Arc::new(crate::external::new_external(cfg))
    });
    factories
});

pub static ERR_RESTORATION_NOT_SUPPORTED: LazyLock<Error> = LazyLock::new(|| {
    errors::new("version restoration not supported with the current versioner")
});

pub const TIME_FORMAT: &str = "20060102-150405";
pub(crate) const TIME_GLOB: &str =
    "[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]-[0-9][0-9][0-9][0-9][0-9][0-9]"; // glob pattern matching TimeFormat

pub fn new(cfg: &config::FolderConfiguration) -> Result<Arc<dyn Versioner>, Error> {
    let Some(fac) = FACTORIES.get(cfg.versioning.r#type.as_str()) else {
        return Err(errors::new(format!(
            "requested versioning type {} does not exist",
            go::strconv::quote(&cfg.versioning.r#type)
        )));
    };

    Ok(Arc::new(VersionerWithErrorContext {
        versioner: fac(cfg),
        vtype: cfg.versioning.r#type.clone(),
    }))
}

struct VersionerWithErrorContext {
    versioner: Arc<dyn Versioner>,

    vtype: String,
}

impl VersionerWithErrorContext {
    fn wrap_error(&self, err: Error, op: &str) -> Error {
        go::errorf!(err; "{} versioner: {}: {}", self.vtype, op, err)
    }
}

impl Versioner for VersionerWithErrorContext {
    fn archive(&self, file_path: &str) -> Result<(), Error> {
        self.versioner
            .archive(file_path)
            .map_err(|err| self.wrap_error(err, "archive"))
    }

    fn get_versions(&self) -> Result<HashMap<String, Vec<FileVersion>>, Error> {
        self.versioner
            .get_versions()
            .map_err(|err| self.wrap_error(err, "get versions"))
    }

    fn restore(&self, file_path: &str, version_time: Time) -> Result<(), Error> {
        self.versioner
            .restore(file_path, version_time)
            .map_err(|err| self.wrap_error(err, "restore"))
    }

    fn clean(&self, ctx: &Context) -> Result<(), Error> {
        self.versioner
            .clean(ctx)
            .map_err(|err| self.wrap_error(err, "clean"))
    }
}
