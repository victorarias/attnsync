// Stand-in for the functions of Go's net and net/url that lib/config uses.
// Not a Go file of lib/config: the shared runtime crate `go` would be its
// home, and it lives here while that crate is owned elsewhere (see
// ../NOTES.md).

use go::errors::{self, Error};

/// Go's `net.JoinHostPort`.
pub(crate) fn join_host_port(host: &str, port: &str) -> String {
    if host.contains(':') {
        return format!("[{host}]:{port}");
    }
    format!("{host}:{port}")
}

/// Go's `net.SplitHostPort`, with Go's `AddrError` texts.
pub(crate) fn split_host_port(hostport: &str) -> Result<(String, String), Error> {
    let addr_err = |why: &str| errors::new(format!("address {hostport}: {why}"));
    const MISSING_PORT: &str = "missing port in address";
    const TOO_MANY_COLONS: &str = "too many colons in address";

    let (mut j, mut k) = (0, 0);
    let Some(i) = hostport.rfind(':') else {
        return Err(addr_err(MISSING_PORT));
    };
    let host;
    if hostport.starts_with('[') {
        let Some(end) = hostport.find(']') else {
            return Err(addr_err("missing ']' in address"));
        };
        if end + 1 == hostport.len() {
            return Err(addr_err(MISSING_PORT));
        } else if end + 1 != i {
            if hostport.as_bytes()[end + 1] == b':' {
                return Err(addr_err(TOO_MANY_COLONS));
            }
            return Err(addr_err(MISSING_PORT));
        }
        host = &hostport[1..end];
        (j, k) = (1, end + 1);
    } else {
        host = &hostport[..i];
        if host.contains(':') {
            return Err(addr_err(TOO_MANY_COLONS));
        }
    }
    if hostport[j..].contains('[') {
        return Err(addr_err("unexpected '[' in address"));
    }
    if hostport[k..].contains(']') {
        return Err(addr_err("unexpected ']' in address"));
    }
    Ok((host.to_string(), hostport[i + 1..].to_string()))
}

/// The parts of Go's `url.URL` that lib/config reads and writes. Components
/// are kept as written: no percent-decoding, so `string` reproduces them.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Url {
    pub scheme: String,
    pub opaque: String,
    pub user: Option<String>,
    pub host: String,
    pub path: String,
    pub force_query: bool,
    pub raw_query: String,
    pub fragment: Option<String>,
}

fn url_error(op: &str, raw: &str, msg: &str) -> Error {
    errors::new(format!("{op} {}: {msg}", go::strconv::quote(raw)))
}

/// Go's `getScheme`.
fn get_scheme(raw: &str) -> Result<(&str, &str), Error> {
    for (i, c) in raw.bytes().enumerate() {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' => {
                if i == 0 {
                    return Ok(("", raw));
                }
            }
            b':' => {
                if i == 0 {
                    return Err(errors::new("missing protocol scheme"));
                }
                return Ok((&raw[..i], &raw[i + 1..]));
            }
            // we have encountered an invalid character, so there is no
            // valid scheme
            _ => return Ok(("", raw)),
        }
    }
    Ok(("", raw))
}

/// Go's `url.Parse` for absolute URLs and paths: scheme, opaque part,
/// authority (user info and host, with Go's port check), path, query and
/// fragment.
pub(crate) fn parse_url(raw_url: &str) -> Result<Url, Error> {
    let (u, frag) = match raw_url.split_once('#') {
        Some((u, f)) => (u, Some(f.to_string())),
        None => (raw_url, None),
    };
    let mut url = parse(u).map_err(|e| url_error("parse", u, &e.to_string()))?;
    url.fragment = frag;
    Ok(url)
}

fn parse(u: &str) -> Result<Url, Error> {
    if u.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(errors::new("net/url: invalid control character in URL"));
    }
    if u.is_empty() {
        return Ok(Url::default());
    }
    let mut url = Url::default();
    if u == "*" {
        url.path = "*".to_string();
        return Ok(url);
    }
    let (scheme, mut rest) = get_scheme(u)?;
    url.scheme = go::strings::to_lower(scheme);

    if rest.ends_with('?') && rest.matches('?').count() == 1 {
        url.force_query = true;
        rest = &rest[..rest.len() - 1];
    } else if let Some((r, q)) = rest.split_once('?') {
        url.raw_query = q.to_string();
        rest = r;
    }

    if !rest.starts_with('/') {
        if !url.scheme.is_empty() {
            // We consider rootless paths per RFC 3986 as opaque.
            url.opaque = rest.to_string();
            return Ok(url);
        }
        // Avoid confusion with malformed schemes, like cache_object:foo/bar.
        let segment = rest.split('/').next().unwrap_or("");
        if segment.contains(':') {
            return Err(errors::new(
                "first path segment in URL cannot contain colon",
            ));
        }
    }

    if (!url.scheme.is_empty() || !rest.starts_with("///")) && rest.starts_with("//") {
        let (authority, r) = match rest[2..].find('/') {
            Some(i) => (&rest[2..2 + i], &rest[2 + i..]),
            None => (&rest[2..], ""),
        };
        rest = r;
        let (user, host) = match authority.rfind('@') {
            Some(i) => (Some(authority[..i].to_string()), &authority[i + 1..]),
            None => (None, authority),
        };
        check_port(host)?;
        url.user = user;
        url.host = host.to_string();
    }
    url.path = rest.to_string();
    Ok(url)
}

/// Go's `parseHost` port validation: what follows the host's last colon
/// must be digits.
fn check_port(host: &str) -> Result<(), Error> {
    let port_part = if host.starts_with('[') {
        match host.rfind(']') {
            Some(i) => &host[i + 1..],
            None => return Err(errors::new("missing ']' in host")),
        }
    } else {
        match host.rfind(':') {
            Some(i) => &host[i..],
            None => "",
        }
    };
    if let Some(port) = port_part.strip_prefix(':')
        && !port.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(errors::new(format!(
            "invalid port {} after host",
            go::strconv::quote(port_part)
        )));
    }
    Ok(())
}

impl Url {
    /// Go's `URL.String`.
    pub fn string(&self) -> String {
        let mut buf = String::new();
        if !self.scheme.is_empty() {
            buf.push_str(&self.scheme);
            buf.push(':');
        }
        if !self.opaque.is_empty() {
            buf.push_str(&self.opaque);
        } else {
            if (!self.scheme.is_empty() || !self.host.is_empty() || self.user.is_some())
                && (!self.host.is_empty() || !self.path.is_empty() || self.user.is_some())
            {
                buf.push_str("//");
                if let Some(user) = &self.user {
                    buf.push_str(user);
                    buf.push('@');
                }
                buf.push_str(&self.host);
            }
            if !self.path.is_empty() && !self.path.starts_with('/') && !self.host.is_empty() {
                buf.push('/');
            }
            buf.push_str(&self.path);
        }
        if self.force_query || !self.raw_query.is_empty() {
            buf.push('?');
            buf.push_str(&self.raw_query);
        }
        if let Some(f) = &self.fragment
            && !f.is_empty()
        {
            buf.push('#');
            buf.push_str(f);
        }
        buf
    }
}
