use crate::luhn::luhn32;

#[test]
fn test_luhn32() {
    let c = luhn32(b"AB725E4GHIQPL3ZFGT").unwrap();
    if c != b'G' {
        panic!("Incorrect check digit {} != G", c as char);
    }

    let err = luhn32(b"3734EJEKMRHWPZQTWYQ1").expect_err("Unexpected nil error");
    if !err.to_string().contains("'1'") {
        panic!("luhn32 should have errored on digit '1', got {err}");
    }
}
