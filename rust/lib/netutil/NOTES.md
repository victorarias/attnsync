# netutil (attnsync-netutil): where it differs from Go

- `interfaces_android.go` is not converted (android). `interfaces_other.go`
  reads `getifaddrs(3)` through `libc` where Go uses netlink (linux) and
  routing sysctls (macOS). Checked against Go on linux: same interfaces,
  indexes, flags and addresses.
- `net.Interface` is `Interface { index, name, flags }`: the fields the
  engine reads. Go's `MTU` and `HardwareAddr` are left out (unread in scope).
  `net.Flags` is `Flags` with Go's bit values (`FLAG_UP` … `FLAG_RUNNING`;
  `flags.has(FLAG_RUNNING)` is Go's `flags&net.FlagRunning != 0`).
- `InterfaceAddrsByInterface` returns `Vec<ipnet::IpNet>` (re-exported as
  `netutil::IpNet`) for Go's `[]net.Addr` of `*net.IPNet`s.
- `Gateway` is not converted: nothing in scope calls it, and it would need
  `jackpal/gateway` written out. Convert it with its first caller.
- `AddressURL` writes out `url.URL{Scheme, Host}.String()` with Go's host
  escaping (checked against Go for IPv4, bracketed IPv6, spaces, non-ASCII,
  `%` and an empty host).
