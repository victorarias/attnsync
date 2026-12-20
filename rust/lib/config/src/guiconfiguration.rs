// Conversion of lib/config/guiconfiguration.go.

use std::sync::LazyLock;

use go::errors::{self, Error};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::net::parse_url;
use crate::{AUTH_MODE_LDAP, AuthMode};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GUIConfiguration {
    #[serde(rename = "enabled")]
    pub enabled: bool,
    #[serde(rename = "address")]
    pub raw_address: String,
    #[serde(rename = "unixSocketPermissions")]
    pub raw_unix_socket_permissions: String,
    #[serde(rename = "user")]
    pub user: String,
    #[serde(rename = "password")]
    pub password: String,
    #[serde(rename = "authMode")]
    pub auth_mode: AuthMode,
    #[serde(rename = "metricsWithoutAuth")]
    pub metrics_without_auth: bool,
    #[serde(rename = "useTLS")]
    pub raw_use_tls: bool,
    #[serde(rename = "apiKey")]
    pub api_key: String,
    #[serde(rename = "insecureAdminAccess")]
    pub insecure_admin_access: bool,
    #[serde(rename = "theme")]
    pub theme: String,
    #[serde(rename = "insecureSkipHostcheck")]
    pub insecure_skip_host_check: bool,
    #[serde(rename = "insecureAllowFrameLoading")]
    pub insecure_allow_frame_loading: bool,
    #[serde(rename = "sendBasicAuthPrompt")]
    pub send_basic_auth_prompt: bool,
    #[serde(rename = "sessionCookieDurationS")]
    pub session_cookie_duration_s: i64,
    #[serde(rename = "sessionCookiePath")]
    pub session_cookie_path: String,
}

structutil::structutil!(GUIConfiguration {
    defaults {
        enabled = "true",
        raw_address = "127.0.0.1:8384",
        metrics_without_auth = "false",
        theme = "default",
        session_cookie_duration_s = "604800",
        session_cookie_path = "/",
    }
});

crate::encoding::xml_struct!(GUIConfiguration {
    enabled: "enabled,attr",
    raw_address: "address",
    raw_unix_socket_permissions: "unixSocketPermissions,omitempty",
    user: "user,omitempty",
    password: "password,omitempty",
    auth_mode: "authMode,omitempty",
    metrics_without_auth: "metricsWithoutAuth",
    raw_use_tls: "tls,attr",
    api_key: "apikey,omitempty",
    insecure_admin_access: "insecureAdminAccess,omitempty",
    theme: "theme",
    insecure_skip_host_check: "insecureSkipHostcheck,omitempty",
    insecure_allow_frame_loading: "insecureAllowFrameLoading,omitempty",
    send_basic_auth_prompt: "sendBasicAuthPrompt,attr",
    session_cookie_duration_s: "sessionCookieDurationS,omitempty",
    session_cookie_path: "sessionCookiePath,omitempty",
});

/// Go's `os.Getenv`: unset and empty are both "".
fn getenv(key: &str) -> String {
    std::env::var(key).unwrap_or_default()
}

impl GUIConfiguration {
    pub fn is_auth_enabled(&self) -> bool {
        // This function should match isAuthEnabled() in syncthingController.js
        self.auth_mode == AUTH_MODE_LDAP || (!self.user.is_empty() && !self.password.is_empty())
    }

    pub fn is_overridden(&self) -> bool {
        !getenv("STGUIADDRESS").is_empty()
    }

    pub fn address(&self) -> String {
        let over = getenv("STGUIADDRESS");
        if !over.is_empty() {
            // This value may be of the form "scheme://address:port" or just
            // "address:port". We need to chop off the scheme. We try to parse it as
            // an URL if it contains a slash. If that fails, return it as is and let
            // some other error handling handle it.

            if over.contains('/') {
                let url = match parse_url(&over) {
                    Ok(url) => url,
                    Err(_) => return over,
                };
                if url.scheme.starts_with("unix") {
                    return url.path;
                }
                return url.host;
            }

            return over;
        }

        self.raw_address.clone()
    }

    /// Go returns an `os.FileMode`; here its permission bits.
    pub fn unix_socket_permissions(&self) -> u32 {
        // Go's strconv.ParseUint(s, 8, 32): no sign.
        let s = &self.raw_unix_socket_permissions;
        if s.starts_with(['+', '-']) {
            return 0;
        }
        match u32::from_str_radix(s, 8) {
            Ok(perm) => perm & 0o777,
            // ignore incorrectly formatted permissions
            Err(_) => 0,
        }
    }

    pub fn network(&self) -> String {
        let over = getenv("STGUIADDRESS");
        if !over.is_empty() {
            if let Ok(url) = parse_url(&over)
                && url.scheme.starts_with("unix")
            {
                return "unix".to_string();
            }
            return "tcp".to_string();
        }
        if self.raw_address.starts_with('/') {
            return "unix".to_string();
        }
        "tcp".to_string()
    }

    pub fn use_tls(&self) -> bool {
        let over = getenv("STGUIADDRESS");
        if !over.is_empty() {
            return over.starts_with("https:") || over.starts_with("unixs:");
        }
        self.raw_use_tls
    }

    pub fn url(&self) -> String {
        if self.network() == "unix" {
            if self.use_tls() {
                return format!("unixs://{}", self.address());
            }
            return format!("unix://{}", self.address());
        }

        let mut u = crate::net::Url {
            scheme: "http".to_string(),
            host: self.address(),
            path: "/".to_string(),
            ..Default::default()
        };

        if self.use_tls() {
            u.scheme = "https".to_string();
        }

        if u.host.starts_with(':') {
            // Empty host, i.e. ":port", use IPv4 localhost
            u.host = format!("127.0.0.1{}", u.host);
        } else if let Some(rest) = u.host.strip_prefix("0.0.0.0:") {
            // IPv4 all zeroes host, convert to IPv4 localhost
            u.host = format!("127.0.0.1:{rest}");
        } else if let Some(rest) = u.host.strip_prefix("[::]:") {
            // IPv6 all zeroes host, convert to IPv6 localhost
            u.host = format!("[::1]:{rest}");
        }

        u.string()
    }
}

// matches a bcrypt hash and not too much else
static BCRYPT_EXPR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\$2[aby]\$\d+\$.{50,}").expect("valid regexp"));

/// Go's `bcrypt.DefaultCost`.
const BCRYPT_DEFAULT_COST: u32 = 10;

impl GUIConfiguration {
    /// SetPassword takes a bcrypt hash or a plaintext password and stores it.
    /// Plaintext passwords are hashed. Returns an error if the password is not
    /// valid.
    pub fn set_password(&mut self, password: &str) -> Result<(), Error> {
        if BCRYPT_EXPR.is_match(password) {
            // Already hashed
            self.password = password.to_string();
            return Ok(());
        }
        let hash = bcrypt_generate_from_password(password.as_bytes(), BCRYPT_DEFAULT_COST)?;
        self.password = hash;
        Ok(())
    }

    /// CompareHashedPassword returns nil when the given plaintext password matches the stored hash.
    pub fn compare_hashed_password(&self, password: &str) -> Result<(), Error> {
        match bcrypt::verify(password.as_bytes(), &self.password) {
            Ok(true) => Ok(()),
            Ok(false) => Err(errors::new(
                "crypto/bcrypt: hashedPassword is not the hash of the given password",
            )),
            Err(err) => Err(errors::new(format!("crypto/bcrypt: {err}"))),
        }
    }

    /// IsValidAPIKey returns true when the given API key is valid, including both
    /// the value in config and any overrides
    pub fn is_valid_api_key(&self, api_key: &str) -> bool {
        if api_key.is_empty() {
            return false;
        }
        api_key == self.api_key || api_key == getenv("STGUIAPIKEY")
    }

    pub(crate) fn prepare(&mut self) {
        if self.api_key.is_empty() {
            self.api_key = rand::string(32);
        }
        let path = go::strings::trim_space(&self.session_cookie_path);
        if !path.is_empty() {
            let mut path = path.to_string();
            if !path.starts_with('/') {
                path = format!("/{path}");
            }
            self.session_cookie_path = path;
        }
    }

    pub fn copy(&self) -> GUIConfiguration {
        self.clone()
    }
}

/// Go's `bcrypt.GenerateFromPassword`: a `$2a$` hash, and an error for a
/// password over 72 bytes.
pub(crate) fn bcrypt_generate_from_password(password: &[u8], cost: u32) -> Result<String, Error> {
    if password.len() > 72 {
        return Err(errors::new("bcrypt: password length exceeds 72 bytes"));
    }
    let parts = bcrypt::hash_with_result(password, cost)
        .map_err(|err| errors::new(format!("crypto/bcrypt: {err}")))?;
    Ok(parts.format_for_version(bcrypt::Version::TwoA))
}
