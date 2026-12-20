use std::sync::{LazyLock, Mutex, OnceLock};

use regex::Regex;

pub const CODENAME: &str = "Hafnium Hornet";

const fn or(v: Option<&'static str>, default: &'static str) -> &'static str {
    match v {
        Some(v) => v,
        None => default,
    }
}

// Injected by build script (Go's -ldflags -X; here environment variables at
// compile time).
pub const VERSION: &str = or(option_env!("ST_BUILD_VERSION"), "unknown-dev");
pub const HOST: &str = or(option_env!("ST_BUILD_HOST"), "unknown");
pub const USER: &str = or(option_env!("ST_BUILD_USER"), "unknown");
pub const STAMP: &str = or(option_env!("ST_BUILD_STAMP"), "0");
pub const TAGS: &str = or(option_env!("ST_BUILD_TAGS"), "");

// Added to by other packages
static EXTRA_TAGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The package variables Go sets in `setBuildData`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BuildData {
    pub date: go::time::Time,
    pub is_release: bool,
    pub is_candidate: bool,
    pub is_beta: bool,
    pub extra: String,
}

pub(crate) static ALLOWED_VERSION_EXP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^v[0-9]+\.[0-9]+\.[0-9]+(-[a-z0-9]+)*(\.[0-9]+)*(\+[0-9]+-g[0-9a-f]+|\+[0-9a-z]+)?(-[^\t\n\f\r ]+)?$")
        .expect("valid regexp")
});

const ENV_TAGS: [&str; 3] = ["STGUIASSETS", "STNORESTART", "STNOUPGRADE"];

fn replace_tag(tag: &str) -> Option<&'static str> {
    match tag {
        "sqlite_omit_load_extension" | "sqlite_dbstat" | "netgo" | "osusergo" => Some(""),
        _ => None,
    }
}

pub(crate) const VERSION_EXTRA_ALLOWED_CHARS: &str =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-. ";

static BUILD_DATA: OnceLock<BuildData> = OnceLock::new();

fn init_build_data() -> &'static BuildData {
    BUILD_DATA.get_or_init(|| {
        if VERSION != "unknown-dev" {
            // If not a generic dev build, version string should come from git describe
            if !ALLOWED_VERSION_EXP.is_match(VERSION) {
                eprintln!(
                    "Invalid version string {};\n\tdoes not match regexp {}",
                    go::strconv::quote(VERSION),
                    ALLOWED_VERSION_EXP.as_str()
                );
                std::process::exit(1);
            }
        }
        set_build_data()
    })
}

fn set_build_data() -> BuildData {
    // Check for a clean release build. A release is something like
    // "v0.1.2", with an optional suffix of letters and dot separated
    // numbers like "-beta3.47". If there's more stuff, like a plus sign and
    // a commit hash and so on, then it's not a release. If it has a dash in
    // it, it's some sort of beta, release candidate or special build. If it
    // has "-rc." in it, like "v0.14.35-rc.42", then it's a candidate build.
    //
    // So, every build that is not a stable release build has IsBeta = true.
    // This is used to enable some extra debugging (the deadlock detector).
    //
    // Release candidate builds are also "betas" from this point of view and
    // will have that debugging enabled. In addition, some features are
    // forced for release candidates - auto upgrade, and usage reporting.

    let exp = Regex::new(r"^v[0-9]+\.[0-9]+\.[0-9]+(-[a-z]+[0-9.]+)?$").expect("valid regexp");
    let stamp = go::strconv::atoi(STAMP).unwrap_or(0);
    BuildData {
        is_release: exp.is_match(VERSION),
        is_candidate: VERSION.contains("-rc."),
        is_beta: VERSION.contains('-'),
        extra: filter_string(
            &std::env::var("STVERSIONEXTRA").unwrap_or_default(),
            VERSION_EXTRA_ALLOWED_CHARS,
        ),
        date: go::time::unix(stamp, 0),
    }
}

/// Go's `Date`, `IsRelease`, `IsCandidate`, `IsBeta` and `Extra`.
pub fn build_data() -> &'static BuildData {
    init_build_data()
}

/// Go's `runtime.Version()`: the toolchain that built the program.
pub fn runtime_version() -> &'static str {
    "rust"
}

/// Go's `runtime.GOOS`.
pub fn goos() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        os => os,
    }
}

/// Go's `runtime.GOARCH`.
pub fn goarch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "386",
        arch => arch,
    }
}

pub fn long_version() -> String {
    long_version_for("syncthing")
}

/// LongVersionFor returns the long version string for the given program name.
pub fn long_version_for(program: &str) -> String {
    let data = init_build_data();
    // This string and date format is essentially part of our external API. Never change it.
    let date = data.date.utc().format("2006-01-02 15:04:05 MST");
    let mut v = format!(
        r#"{} {} "{}" ({} {}-{}) {}@{} {}"#,
        program,
        VERSION,
        CODENAME,
        runtime_version(),
        goos(),
        goarch(),
        USER,
        HOST,
        date
    );

    let tags = tags_list();
    if !tags.is_empty() {
        v = format!("{} [{}]", v, tags.join(", "));
    }

    v
}

pub fn user_agent() -> String {
    format!(
        "Syncthing/{} ({} {}-{})",
        VERSION.strip_prefix('v').unwrap_or(VERSION),
        runtime_version(),
        goos(),
        goarch()
    )
}

pub fn tags_list() -> Vec<String> {
    let data = init_build_data();
    let mut tags: Vec<String> = TAGS.split(',').map(String::from).collect();
    if tags.len() == 1 && tags[0].is_empty() {
        tags.clear();
    }
    for env_var in ENV_TAGS {
        if std::env::var_os(env_var).is_some_and(|v| !v.is_empty()) {
            tags.push(env_var.to_lowercase());
        }
    }
    if !data.extra.is_empty() {
        tags.push(data.extra.clone());
    }
    tags.extend(
        EXTRA_TAGS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned(),
    );

    // Replace any tag values we want to have more user friendly versions,
    // or be removed
    for tag in tags.iter_mut() {
        if let Some(repl) = replace_tag(tag) {
            *tag = repl.to_string();
        }
    }

    tags.sort();

    // Remove any empty tags, which will be at the front of the list now
    tags.retain(|t| !t.is_empty());

    tags.dedup();
    tags
}

/// filterString returns a copy of s with all characters not in allowedChars
/// removed.
pub(crate) fn filter_string(s: &str, allowed_chars: &str) -> String {
    s.chars().filter(|c| allowed_chars.contains(*c)).collect()
}

pub fn add_tag(tag: &str) {
    EXTRA_TAGS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(tag.to_string());
}
