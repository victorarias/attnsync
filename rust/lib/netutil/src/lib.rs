//! Conversion of `lib/netutil`: address URLs and the host's network interfaces.

mod interfaces_other;
mod netutil;

#[cfg(test)]
mod netutil_test;

pub use interfaces_other::{
    FLAG_BROADCAST, FLAG_LOOPBACK, FLAG_MULTICAST, FLAG_POINT_TO_POINT, FLAG_RUNNING, FLAG_UP,
    Flags, Interface, interface_addrs_by_interface, interfaces,
};
pub use ipnet::IpNet;
pub use netutil::address_url;
