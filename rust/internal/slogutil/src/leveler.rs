// Conversion of internal/slogutil/leveler.go.

use std::collections::HashMap;
use std::sync::RwLock;

use go::slog::{Attr, Level};

use crate::sloginit::{GLOBAL_LEVELS, logger};
use crate::slogvalues::error;

// A levelTracker keeps track of log level per package. This enables the
// traditional STTRACE variable to set certain packages to debug level, but
// also allows setting packages to other levels such as WARN to silence
// INFO-level messages.
//
// The STTRACE environment variable is one way of controlling this, where
// mentioning a package makes it DEBUG level:
//     STTRACE="model,protocol"  # model and protocol are at DEBUG level
// however you can also give specific levels after a colon:
//     STTRACE="model:WARNING,protocol:DEBUG"

pub fn package_descrs() -> HashMap<String, String> {
    GLOBAL_LEVELS.descrs()
}

pub fn package_levels() -> HashMap<String, Level> {
    GLOBAL_LEVELS.levels()
}

pub fn set_package_level(pkg: &str, level: Level) {
    GLOBAL_LEVELS.set(pkg, level);
}

pub fn set_default_level(level: Level) {
    GLOBAL_LEVELS.set_default(level);
}

pub fn set_level_overrides(sttrace: &str) {
    let pkgs = sttrace.split(',');
    for pkg in pkgs {
        let mut pkg = go::strings::trim_space(pkg);
        if pkg.is_empty() {
            continue;
        }
        let mut level = Level::DEBUG;
        if let Some((cut_pkg, level_str)) = pkg.split_once(':') {
            pkg = cut_pkg;
            match Level::parse(level_str) {
                Ok(l) => level = l,
                Err(err) => logger(None).warn(
                    "Bad log level requested in STTRACE",
                    &[
                        Attr::new("pkg", pkg),
                        Attr::new("level", level_str),
                        error(err),
                    ],
                ),
            }
        }
        GLOBAL_LEVELS.set(pkg, level);
    }
}

pub(crate) struct LevelTracker {
    pub(crate) mut_: RwLock<LevelTrackerInner>,
}

#[derive(Default)]
pub(crate) struct LevelTrackerInner {
    pub(crate) def_level: Level,
    /// package name to description
    pub(crate) descrs: HashMap<String, String>,
    /// package name to level
    pub(crate) levels: HashMap<String, Level>,
}

impl LevelTracker {
    pub(crate) fn get(&self, pkg: &str) -> Level {
        let t = self.mut_.read().unwrap();
        if let Some(level) = t.levels.get(pkg) {
            return *level;
        }
        t.def_level
    }

    pub(crate) fn set(&self, pkg: &str, level: Level) {
        let mut t = self.mut_.write().unwrap();
        let changed = t.levels.get(pkg).copied().unwrap_or_default() != level;
        t.levels.insert(pkg.to_string(), level);
        drop(t);
        if changed {
            logger(None).info(
                "Changed package log level",
                &[Attr::new("package", pkg), Attr::new("level", level)],
            );
        }
    }

    pub(crate) fn set_default(&self, level: Level) {
        let mut t = self.mut_.write().unwrap();
        let changed = t.def_level != level;
        t.def_level = level;
        drop(t);
        if changed {
            logger(None).info("Changed default log level", &[Attr::new("level", level)]);
        }
    }

    pub(crate) fn set_descr(&self, pkg: &str, descr: &str) {
        let mut t = self.mut_.write().unwrap();
        t.descrs.insert(pkg.to_string(), descr.to_string());
    }

    pub(crate) fn descrs(&self) -> HashMap<String, String> {
        let t = self.mut_.read().unwrap();
        t.descrs.clone()
    }

    pub(crate) fn levels(&self) -> HashMap<String, Level> {
        let t = self.mut_.read().unwrap();
        let mut m = HashMap::with_capacity(t.descrs.len());
        for pkg in t.descrs.keys() {
            if let Some(level) = t.levels.get(pkg) {
                m.insert(pkg.clone(), *level);
            } else {
                m.insert(pkg.clone(), t.def_level);
            }
        }
        m
    }
}
