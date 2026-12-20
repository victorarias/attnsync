use crate::deviceid::{DeviceID, device_id_from_bytes, device_id_from_string};

const FORMATTED: &str = "P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ2";
const FORMAT_CASES: &[&str] = &[
    "P56IOI-7MZJNU-2IQGDR-EYDM2M-GTMGL3-BXNPQ6-W5BTBB-Z4TJXZ-WICQ",
    "P56IOI-7MZJNU2Y-IQGDR-EYDM2M-GTI-MGL3-BXNPQ6-W5BM-TBB-Z4TJXZ-WICQ2",
    "P56IOI7 MZJNU2I QGDREYD M2MGTMGL 3BXNPQ6W 5BTB BZ4T JXZWICQ",
    "P56IOI7 MZJNU2Y IQGDREY DM2MGTI MGL3BXN PQ6W5BM TBBZ4TJ XZWICQ2",
    "P56IOI7MZJNU2IQGDREYDM2MGTMGL3BXNPQ6W5BTBBZ4TJXZWICQ",
    "p56ioi7mzjnu2iqgdreydm2mgtmgl3bxnpq6w5btbbz4tjxzwicq",
    "P56IOI7MZJNU2YIQGDREYDM2MGTIMGL3BXNPQ6W5BMTBBZ4TJXZWICQ2",
    "P561017MZJNU2YIQGDREYDM2MGTIMGL3BXNPQ6W5BMT88Z4TJXZWICQ2",
    "p56ioi7mzjnu2yiqgdreydm2mgtimgl3bxnpq6w5bmtbbz4tjxzwicq2",
    "p561017mzjnu2yiqgdreydm2mgtimgl3bxnpq6w5bmt88z4tjxzwicq2",
];

#[test]
fn test_format_device_id() {
    for (i, tc) in FORMAT_CASES.iter().enumerate() {
        let mut id = DeviceID::default();
        match id.unmarshal_text(tc.as_bytes()) {
            Err(err) => panic!("#{i} UnmarshalText({tc:?}); {err}"),
            Ok(()) => {
                let f = id.to_string();
                assert_eq!(f, FORMATTED, "#{i} FormatDeviceID({tc:?})");
            }
        }
    }
}

const VALIDATE_CASES: &[(&str, bool)] = &[
    ("", true), // Empty device ID, all zeroes
    ("a", false),
    (
        "P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ2",
        true,
    ),
    (
        "P56IOI7-MZJNU2-IQGDREY-DM2MGT-MGL3BXN-PQ6W5B-TBBZ4TJ-XZWICQ",
        true,
    ),
    (
        "P56IOI7 MZJNU2I QGDREYD M2MGTMGL 3BXNPQ6W 5BTB BZ4T JXZWICQ",
        true,
    ),
    ("P56IOI7MZJNU2IQGDREYDM2MGTMGL3BXNPQ6W5BTBBZ4TJXZWICQ", true),
    (
        "P56IOI7MZJNU2IQGDREYDM2MGTMGL3BXNPQ6W5BTBBZ4TJXZWICQCCCC",
        false,
    ),
    ("p56ioi7mzjnu2iqgdreydm2mgtmgl3bxnpq6w5btbbz4tjxzwicq", true),
    (
        "p56ioi7mzjnu2iqgdreydm2mgtmgl3bxnpq6w5btbbz4tjxzwicqCCCC",
        false,
    ),
];

#[test]
fn test_validate_device_id() {
    for &(s, ok) in VALIDATE_CASES {
        let mut id = DeviceID::default();
        let res = id.unmarshal_text(s.as_bytes());
        assert_eq!(res.is_ok(), ok, "ValidateDeviceID({s:?}); {res:?} != {ok}");
    }
}

#[test]
fn test_marshalling_device_id() {
    let n0 = DeviceID([
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 10, 21, 22, 23, 24, 25,
        26, 27, 28, 29, 30, 31, 32,
    ]);
    let mut n1 = DeviceID::default();
    let mut n2 = DeviceID::default();

    let bs = n0.marshal_text().unwrap();
    n1.unmarshal_text(&bs).unwrap();
    let bs = n1.marshal_text().unwrap();
    n2.unmarshal_text(&bs).unwrap();

    assert_eq!(n2.to_string(), n0.to_string(), "String marshalling error");
    assert!(n2.equals(&n0), "Equals error");
    assert_eq!(n2.compare(&n0), std::cmp::Ordering::Equal, "Compare error");
}

#[test]
fn test_short_id_string() {
    let id = device_id_from_string(FORMATTED).unwrap();

    let sid = id.short().to_string();
    // keep consistent with ShortIDStringLength in lib/protocol/deviceid.go
    assert_eq!(sid.len(), 7, "Wrong length for short ID");

    let want = &FORMATTED[..sid.len()];
    assert_eq!(sid, want, "Wrong short ID");
}

#[test]
fn test_device_id_from_bytes() {
    let id0 = device_id_from_string(FORMATTED).unwrap();
    let id1 = device_id_from_bytes(&id0.0).unwrap();
    assert_eq!(id1.to_string(), FORMATTED, "Wrong device ID");
}
