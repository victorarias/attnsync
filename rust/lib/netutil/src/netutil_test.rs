// Conversion of lib/netutil/netutil_test.go.

use crate::address_url;

#[test]
fn test_address() {
    let tests = [
        ("tcp", "google.com", "tcp://google.com"),
        ("foo", "google", "foo://google"),
        ("123", "456", "123://456"),
    ];

    for (network, host, result) in tests {
        let got = address_url(network, host);
        assert_eq!(got, result, "{got} != {result}");
    }
}
