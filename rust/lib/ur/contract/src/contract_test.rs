// Conversion of lib/ur/contract/contract_test.go.

use std::collections::HashMap;

use crate::contract::{Report, clear, since_fields};

#[derive(Clone, Debug, Default, PartialEq)]
struct PtrStruct {
    a: String,
    b: HashMap<String, i64>,
}
since_fields!(PtrStruct { a = 2, b = 3 });

#[derive(Clone, Debug, Default, PartialEq)]
struct Nested {
    a: f32,
    b: [i64; 4],
    c: bool,
}
since_fields!(Nested { a = 4, b = 5, c = 1 });

#[derive(Clone, Debug, Default, PartialEq)]
struct TestStruct {
    a: i64,
    b: HashMap<String, String>,
    c: Vec<String>,
    nested: Nested,

    ptr: Option<Box<PtrStruct>>,
}
since_fields!(TestStruct {
    a,
    b = 1,
    c = 2,
    nested = 3 => nested,
    ptr = 2 => nested,
});

fn test_value() -> TestStruct {
    TestStruct {
        a: 1,
        b: HashMap::from([("foo".to_string(), "bar".to_string())]),
        c: vec!["a".to_string(), "b".to_string()],
        nested: Nested {
            a: 0.10,
            b: [1, 2, 3, 4],
            c: true,
        },
        ptr: Some(Box::new(PtrStruct {
            a: "value".to_string(),
            b: HashMap::from([("x".to_string(), 1), ("b".to_string(), 2)]),
        })),
    }
}

#[test]
fn test_clean() {
    expect(0, TestStruct::default());

    expect(
        1,
        TestStruct {
            // A unset, since it does not have "since"
            b: HashMap::from([("foo".to_string(), "bar".to_string())]),
            ..Default::default()
        },
    );

    expect(
        2,
        TestStruct {
            // A unset, since it does not have "since"
            b: HashMap::from([("foo".to_string(), "bar".to_string())]),
            c: vec!["a".to_string(), "b".to_string()],
            ptr: Some(Box::new(PtrStruct {
                a: "value".to_string(),
                ..Default::default()
            })),
            ..Default::default()
        },
    );

    expect(
        3,
        TestStruct {
            // A unset, since it does not have "since"
            b: HashMap::from([("foo".to_string(), "bar".to_string())]),
            c: vec!["a".to_string(), "b".to_string()],
            nested: Nested {
                c: true,
                ..Default::default()
            },
            ptr: Some(Box::new(PtrStruct {
                a: "value".to_string(),
                b: HashMap::from([("x".to_string(), 1), ("b".to_string(), 2)]),
            })),
            ..Default::default()
        },
    );

    expect(
        4,
        TestStruct {
            // A unset, since it does not have "since"
            b: HashMap::from([("foo".to_string(), "bar".to_string())]),
            c: vec!["a".to_string(), "b".to_string()],
            nested: Nested {
                a: 0.10,
                c: true,
                ..Default::default()
            },
            ptr: Some(Box::new(PtrStruct {
                a: "value".to_string(),
                b: HashMap::from([("x".to_string(), 1), ("b".to_string(), 2)]),
            })),
            ..Default::default()
        },
    );

    let mut x = test_value();
    x.a = 0;

    expect(5, x.clone());
    expect(6, x);
}

#[track_caller]
fn expect(since: i64, b: TestStruct) {
    let mut x = test_value();
    if let Err(err) = clear(&mut x, since) {
        panic!("{err}");
    }
    assert_eq!(x, b, "{x:?} != {b:?}");
}

#[test]
fn test_marshalling_behaviour() {
    let mut r = Report::default();

    if let Err(err) = r.scan(br#"{"folderUses":{"sendonly": 100}}"#) {
        panic!("{err}");
    }

    assert_eq!(
        r.folder_uses.send_only, 100,
        "{} != 100",
        r.folder_uses.send_only
    );

    if let Err(err) = r.scan(br#"{"folderUses":{"sendreceive": 200}}"#) {
        panic!("{err}");
    }

    assert_eq!(
        r.folder_uses.send_receive, 200,
        "{} != 200",
        r.folder_uses.send_receive
    );

    assert_eq!(
        r.folder_uses.send_only, 0,
        "{} != 0",
        r.folder_uses.send_only
    );
}
