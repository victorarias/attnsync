// Conversion of lib/netutil/interfaces_other.go.

use std::collections::BTreeMap;
use std::ffi::CStr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use go::errors::{Error, SyscallError};
use ipnet::IpNet;

/// Go's `net.Flags`: the interface flags osutil reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Flags(pub u32);

pub const FLAG_UP: Flags = Flags(1 << 0);
pub const FLAG_BROADCAST: Flags = Flags(1 << 1);
pub const FLAG_LOOPBACK: Flags = Flags(1 << 2);
pub const FLAG_POINT_TO_POINT: Flags = Flags(1 << 3);
pub const FLAG_MULTICAST: Flags = Flags(1 << 4);
pub const FLAG_RUNNING: Flags = Flags(1 << 5);

impl Flags {
    /// Go's `flags&f != 0`.
    pub fn has(self, f: Flags) -> bool {
        self.0 & f.0 != 0
    }
}

/// Go's `net.Interface`, with the fields the engine reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Interface {
    pub index: i64,
    pub name: String,
    pub flags: Flags,
}

pub fn interfaces() -> Result<Vec<Interface>, Error> {
    let mut by_name: BTreeMap<String, Interface> = BTreeMap::new();
    for_each_ifaddr(|ifa| {
        let name = ifa_name(ifa);
        if by_name.contains_key(&name) {
            return;
        }
        let cname = ifa.ifa_name;
        // SAFETY: ifa_name is a NUL-terminated string owned by the list.
        let index = unsafe { libc::if_nametoindex(cname) };
        by_name.insert(
            name.clone(),
            Interface {
                index: i64::from(index),
                name,
                flags: link_flags(ifa.ifa_flags),
            },
        );
    })?;
    let mut ifs: Vec<Interface> = by_name.into_values().collect();
    // Go lists interfaces in index order.
    ifs.sort_by_key(|i| i.index);
    Ok(ifs)
}

pub fn interface_addrs_by_interface(intf: &Interface) -> Result<Vec<IpNet>, Error> {
    let mut addrs = Vec::new();
    for_each_ifaddr(|ifa| {
        if ifa_name(ifa) != intf.name {
            return;
        }
        // SAFETY: the address pointers are null or point at sockaddrs of
        // the family they declare, owned by the list.
        let (ip, mask) = unsafe { (sockaddr_ip(ifa.ifa_addr), sockaddr_ip(ifa.ifa_netmask)) };
        if let (Some(ip), Some(mask)) = (ip, mask)
            && let Ok(net) = IpNet::with_netmask(ip, mask)
        {
            addrs.push(net);
        }
    })?;
    Ok(addrs)
}

fn link_flags(raw: u32) -> Flags {
    let mut f = 0;
    for (sys, flag) in [
        (libc::IFF_UP, FLAG_UP),
        (libc::IFF_BROADCAST, FLAG_BROADCAST),
        (libc::IFF_LOOPBACK, FLAG_LOOPBACK),
        (libc::IFF_POINTOPOINT, FLAG_POINT_TO_POINT),
        (libc::IFF_MULTICAST, FLAG_MULTICAST),
        (libc::IFF_RUNNING, FLAG_RUNNING),
    ] {
        if raw & sys as u32 != 0 {
            f |= flag.0;
        }
    }
    Flags(f)
}

fn ifa_name(ifa: &libc::ifaddrs) -> String {
    // SAFETY: ifa_name is a NUL-terminated string owned by the list.
    unsafe { CStr::from_ptr(ifa.ifa_name) }
        .to_string_lossy()
        .into_owned()
}

/// Calls `f` on each entry of `getifaddrs(3)`.
fn for_each_ifaddr(mut f: impl FnMut(&libc::ifaddrs)) -> Result<(), Error> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs fills head with a list we free below.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        let err = Error::from(std::io::Error::last_os_error());
        return Err(Error::from_value(SyscallError {
            syscall: "getifaddrs".to_string(),
            err,
        }));
    }
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: cur is a node of the list getifaddrs returned.
        let ifa = unsafe { &*cur };
        f(ifa);
        cur = ifa.ifa_next;
    }
    // SAFETY: head came from getifaddrs and is freed once.
    unsafe { libc::freeifaddrs(head) };
    Ok(())
}

/// The IP in an `AF_INET` or `AF_INET6` sockaddr.
///
/// # Safety
/// `sa` is null or points at a sockaddr of the family it declares.
unsafe fn sockaddr_ip(sa: *const libc::sockaddr) -> Option<IpAddr> {
    if sa.is_null() {
        return None;
    }
    // SAFETY: the caller promises sa points at a sockaddr of its family.
    unsafe {
        match i32::from((*sa).sa_family) {
            libc::AF_INET => {
                let sin = &*(sa as *const libc::sockaddr_in);
                Some(IpAddr::V4(Ipv4Addr::from(u32::from_be(
                    sin.sin_addr.s_addr,
                ))))
            }
            libc::AF_INET6 => {
                let sin6 = &*(sa as *const libc::sockaddr_in6);
                Some(IpAddr::V6(Ipv6Addr::from(sin6.sin6_addr.s6_addr)))
            }
            _ => None,
        }
    }
}
