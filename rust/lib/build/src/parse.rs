use std::sync::LazyLock;

use go::errors::{self, Error};
use regex::Regex;

// syncthing v1.1.4-rc.1+30-g6aaae618-dirty-crashrep "Erbium Earthworm" (go1.12.5 darwin-amd64) jb@kvin.kastelo.net 2019-05-23 16:08:14 UTC [foo, bar]
// or, somewhere along the way the "+" in the version tag disappeared:
// syncthing v1.23.7-dev.26.gdf7b56ae.dirty-stversionextra "Fermium Flea" (go1.20.5 darwin-arm64) jb@ok.kastelo.net 2023-07-12 06:55:26 UTC [Some Wrapper, purego, stnoupgrade]
// Go's \s is the ASCII class [\t\n\f\r ]; it is written out so the Rust regex
// does not widen it to Unicode white space.
static LONG_VERSION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"syncthing[\t\n\f\r ]+(v[^\t\n\f\r ]+)[\t\n\f\r ]+"([^"]+)"[\t\n\f\r ]\(([^\t\n\f\r ]+)[\t\n\f\r ]+([^-]+)-([^)]+)\)[\t\n\f\r ]+([^\t\n\f\r ]+)[^\[]*(?:\[(.+)\])?"#)
        .expect("valid regexp")
});
static GIT_EXTRA_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\.[0-9]+\.g[0-9a-f]+").expect("valid regexp")); // ".1.g6aaae618"
static GIT_EXTRA_SEP_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[.-]").expect("valid regexp")); // dot or dash

#[derive(Clone, Debug, Default, PartialEq)]
pub struct VersionParts {
    pub version: String,    // "v1.1.4-rc.1+30-g6aaae618-dirty-crashrep"
    pub tag: String,        // "v1.1.4-rc.1"
    pub commit: String,     // "6aaae618", blank when absent
    pub codename: String,   // "Erbium Earthworm"
    pub runtime: String,    // "go1.12.5"
    pub goos: String,       // "darwin"
    pub goarch: String,     // "amd64"
    pub builder: String,    // "jb@kvin.kastelo.net"
    pub extra: Vec<String>, // "foo", "bar"
}

impl VersionParts {
    pub fn environment(&self) -> &'static str {
        if !self.commit.is_empty() {
            return "Development";
        }
        if self.tag.contains("-rc.") {
            return "Candidate";
        }
        if self.tag.contains('-') {
            return "Beta";
        }
        "Stable"
    }
}

pub fn parse_version(line: &str) -> Result<VersionParts, Error> {
    let Some(m) = LONG_VERSION_RE.captures(line) else {
        return Err(errors::new("unintelligible version string"));
    };
    let group = |i: usize| m.get(i).map_or("", |g| g.as_str()).to_string();

    let mut v = VersionParts {
        version: group(1),
        codename: group(2),
        runtime: group(3),
        goos: group(4),
        goarch: group(5),
        builder: group(6),
        ..Default::default()
    };

    // Split the version tag into tag and commit. This is old style
    // v1.2.3-something.4+11-g12345678 or newer with just dots
    // v1.2.3-something.4.11.g12345678 or v1.2.3-dev.11.g12345678.
    let mut parts: Vec<&str> = vec![&v.version];
    if v.version.contains('+') {
        parts = v.version.split('+').collect();
    } else if let Some(idxs) = GIT_EXTRA_RE.find(&v.version) {
        parts = vec![&v.version[..idxs.start()], &v.version[idxs.start() + 1..]];
    }
    let tag = parts[0].to_string();
    let mut commit = String::new();
    if parts.len() > 1 {
        let fields: Vec<&str> = GIT_EXTRA_SEP_RE.split(parts[1]).collect();
        if fields.len() >= 2 && fields[1].starts_with('g') {
            commit = fields[1][1..].to_string();
        }
    }
    v.tag = tag;
    v.commit = commit;

    let tags = group(7);
    if !tags.is_empty() {
        v.extra = tags
            .split(',')
            .map(|t| go::strings::trim_space(t).to_string())
            .collect();
    }

    Ok(v)
}
