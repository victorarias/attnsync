// Conversion of lib/structutil/structutil_test.go.

use std::collections::HashMap;

use go::errors::Error;

use crate::{ParseDefault, fill_nil, fill_nil_slices, set_defaults};

#[derive(Clone, Debug, Default, PartialEq)]
struct Defaulter {
    value: String,
}

impl ParseDefault for Defaulter {
    fn parse_default(&mut self, v: &str) -> Result<(), Error> {
        *self = Defaulter {
            value: v.to_string(),
        };
        Ok(())
    }
}

crate::field_default_by_parse_default!(Defaulter);

#[derive(Default)]
struct SetDefaultsX {
    a: String,
    b: i64,
    c: f64,
    d: bool,
    e: Defaulter,
}

crate::structutil!(SetDefaultsX {
    defaults { a = "string", b = "2", c = "2.2", d = "true", e = "defaulter" }
});

#[test]
fn test_set_defaults() {
    let mut x = SetDefaultsX::default();

    assert_eq!(x.a, "", "string failed");
    assert_eq!(x.b, 0, "int failed");
    assert_eq!(x.c, 0.0, "float failed");
    assert!(!x.d, "bool failed");
    assert_eq!(x.e.value, "", "defaulter failed");

    set_defaults(&mut x);

    assert_eq!(x.a, "string", "string failed");
    assert_eq!(x.b, 2, "int failed");
    assert_eq!(x.c, 2.2, "float failed");
    assert!(x.d, "bool failed");
    assert_eq!(x.e.value, "defaulter", "defaulter failed");
}

/// Go's `[]string` field, which can be nil or empty: `Option<Vec<String>>`.
struct SlicesAB {
    a: Option<Vec<String>>,
}
crate::structutil!(SlicesAB { defaults { a = "a,b" } });

struct SlicesCDE {
    a: Option<Vec<String>>,
}
crate::structutil!(SlicesCDE { defaults { a = "c,d,e" } });

#[test]
fn test_fill_nill_slices() {
    // Nil
    let mut x = SlicesAB { a: None };

    assert!(x.a.is_none(), "not nil");

    fill_nil_slices(&mut x).unwrap();

    assert_eq!(x.a.as_ref().map(Vec::len), Some(2), "length");

    // Already provided
    let mut y = SlicesCDE {
        a: Some(vec!["a".to_string(), "b".to_string()]),
    };

    assert_eq!(y.a.as_ref().map(Vec::len), Some(2), "length");

    fill_nil_slices(&mut y).unwrap();

    assert_eq!(y.a.as_ref().map(Vec::len), Some(2), "length");

    // Non-nil but empty
    let mut z = SlicesCDE {
        a: Some(Vec::new()),
    };

    assert_eq!(z.a.as_ref().map(Vec::len), Some(0), "length");

    fill_nil_slices(&mut z).unwrap();

    assert_eq!(z.a.as_ref().map(Vec::len), Some(0), "length");
}

// Go's nil-able slices and maps are Options here; Go's pointers are
// Option<Box<…>>. Go's channel fields have no Rust counterpart.

#[derive(Default)]
struct A {
    slice: Option<Vec<i64>>,
    map: Option<HashMap<String, String>>,
}
crate::structutil!(A { fill_nil { slice, map } });

#[derive(Default)]
struct B {
    slice: Option<Box<Option<Vec<i64>>>>,
    map: Option<Box<Option<HashMap<String, String>>>>,
}
crate::structutil!(B { fill_nil { slice, map } });

type P<T> = Option<Box<T>>;
/// Go's `*****[]int`.
type FivePointers = P<P<P<P<P<Option<Vec<i64>>>>>>>;

#[derive(Default)]
struct C {
    a: A,
    b: P<B>,
    d: FivePointers,
}
crate::structutil!(C { fill_nil { a, b, d } });

#[test]
fn test_fill_nil() {
    let mut c = C::default();
    fill_nil(&mut c);

    assert!(c.a.slice.is_some(), "c.A.Slice");
    assert!(c.a.map.is_some(), "c.A.Slice");
    let b = c.b.as_deref().expect("c.B");
    let slice = b.slice.as_deref().expect("c.B.Slice");
    let map = b.map.as_deref().expect("c.B.Slice");
    assert!(slice.is_some(), "*c.B.Slice");
    assert!(map.is_some(), "*c.B.Slice");
    let d =
        c.d.as_deref()
            .and_then(|d| d.as_deref())
            .and_then(|d| d.as_deref())
            .and_then(|d| d.as_deref())
            .and_then(|d| d.as_deref());
    assert!(d.is_some_and(|d| d.is_some()), "c.D");
}

#[derive(Default)]
struct C2 {
    a: A,
    b: P<B>,
    d: P<P<Option<Vec<i64>>>>,
}
crate::structutil!(C2 { fill_nil { a, b, d } });

#[test]
fn test_fill_nil_does_not_bulldoze_set_fields() {
    let d = vec![0i64; 10];

    let mut c = C2 {
        a: A {
            slice: Some(vec![1]),
            map: Some(HashMap::from([("k".to_string(), "v".to_string())])),
        },
        b: Some(Box::new(B {
            slice: Some(Box::new(Some(vec![1]))),
            map: Some(Box::new(Some(HashMap::from([(
                "k".to_string(),
                "v".to_string(),
            )])))),
        })),
        d: Some(Box::new(Some(Box::new(Some(d))))),
    };
    fill_nil(&mut c);

    assert_eq!(c.a.slice.as_ref().map(Vec::len), Some(1), "c.A.Slice");
    assert_eq!(c.a.map.as_ref().map(HashMap::len), Some(1), "c.A.Slice");
    let b = c.b.as_deref().expect("c.B");
    assert_eq!(
        b.slice.as_deref().and_then(Option::as_ref).map(Vec::len),
        Some(1),
        "c.B.Slice"
    );
    assert_eq!(
        b.map.as_deref().and_then(Option::as_ref).map(HashMap::len),
        Some(1),
        "c.B.Slice"
    );
    let dd =
        c.d.as_deref()
            .and_then(|d| d.as_deref())
            .and_then(Option::as_ref);
    assert_eq!(dd.map(Vec::len), Some(10), "c.D");
}
