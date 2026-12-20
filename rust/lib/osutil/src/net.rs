// Conversion of lib/osutil/net.go.

use std::net::{IpAddr, SocketAddr};

use go::errors::Error;
use netutil::IpNet;

/// GetInterfaceAddrs returns the IP networks of all interfaces that are up.
/// Point-to-point interfaces are excluded unless includePtP is true.
pub fn get_interface_addrs(include_ptp: bool) -> Result<Vec<IpNet>, Error> {
    let intfs = netutil::interfaces()?;
    let mut nets = Vec::new();

    for intf in &intfs {
        if !intf.flags.has(netutil::FLAG_RUNNING) {
            continue;
        }
        if !include_ptp && intf.flags.has(netutil::FLAG_POINT_TO_POINT) {
            // Point-to-point interfaces are typically VPNs and similar
            // which, for our purposes, do not qualify as LANs.
            continue;
        }
        nets.extend(netutil::interface_addrs_by_interface(intf)?);
    }

    Ok(nets)
}

/// Go's `net.ParseIP(host)` after stripping a port and an IPv6 zone; `None`
/// is Go's nil IP. An IPv4-mapped IPv6 address comes back as IPv4, as Go's
/// `IP.String()` prints it.
pub fn ip_from_string(addr: &str) -> Option<IpAddr> {
    // strip the port
    let host = split_host_port_host(addr).unwrap_or(addr);
    // strip IPv6 zone identifier
    let host = host.split_once('%').map_or(host, |(h, _)| h);
    host.parse::<IpAddr>().ok().map(|ip| ip.to_canonical())
}

/// Go's `IPFromAddr` for the TCP and UDP addresses it handles by type.
pub fn ip_from_addr(addr: &SocketAddr) -> IpAddr {
    addr.ip()
}

/// The host part of Go's `net.SplitHostPort`; `None` where Go errors.
fn split_host_port_host(hostport: &str) -> Option<&str> {
    let i = hostport.rfind(':')?;
    let (host, j, k);
    if hostport.starts_with('[') {
        let end = hostport.find(']')?;
        if end + 1 != i {
            // missing port, or too many colons
            return None;
        }
        host = &hostport[1..end];
        (j, k) = (1, end + 1);
    } else {
        host = &hostport[..i];
        if host.contains(':') {
            return None; // too many colons
        }
        (j, k) = (0, 0);
    }
    if hostport[j..].contains('[') || hostport[k..].contains(']') {
        return None;
    }
    Some(host)
}
