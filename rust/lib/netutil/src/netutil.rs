// Conversion of lib/netutil/netutil.go.

/// Address constructs a URL from the given network and hostname.
pub fn address_url(network: &str, host: &str) -> String {
    // Go's url.URL{Scheme: network, Host: host}.String().
    let mut buf = String::new();
    if !network.is_empty() {
        buf.push_str(network);
        buf.push(':');
    }
    if !host.is_empty() {
        buf.push_str("//");
        buf.push_str(&escape_host(host));
    }
    buf
}

/// Go's `url.escape(host, encodeHost)`.
fn escape_host(s: &str) -> String {
    const UPPER_HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if should_escape_host(c) {
            out.push('%');
            out.push(UPPER_HEX[usize::from(c >> 4)] as char);
            out.push(UPPER_HEX[usize::from(c & 15)] as char);
        } else {
            out.push(c as char);
        }
    }
    out
}

/// Go's `url.shouldEscape(c, encodeHost)`.
fn should_escape_host(c: u8) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    !matches!(
        c,
        b'!' | b'$'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b'+'
            | b','
            | b';'
            | b'='
            | b':'
            | b'['
            | b']'
            | b'<'
            | b'>'
            | b'"'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
    )
}
