//! Push iterators: the producer stops as soon as the consumer says so.

use attnsync_go as go;
use go::iter::{self, Seq, Seq2};

fn evens<'a>(limit: i64, produced: &'a mut Vec<i64>) -> Seq<'a, i64> {
    Box::new(move |yield_: &mut dyn FnMut(i64) -> bool| {
        for i in (0..limit).filter(|i| i % 2 == 0) {
            produced.push(i);
            if !yield_(i) {
                return;
            }
        }
    })
}

#[test]
fn seq_stops_when_yield_returns_false() {
    let mut produced = Vec::new();
    let mut seen = Vec::new();
    evens(100, &mut produced)(&mut |v| {
        seen.push(v);
        v < 4
    });
    assert_eq!(seen, [0, 2, 4]);
    assert_eq!(
        produced,
        [0, 2, 4],
        "the producer stopped at the first false"
    );

    let mut produced = Vec::new();
    assert_eq!(iter::collect(evens(7, &mut produced)), [0, 2, 4, 6]);
    assert_eq!(iter::collect(iter::from_iter(["a", "b"])), ["a", "b"]);
}

#[test]
fn seq2_yields_pairs() {
    let seq: Seq2<'_, &str, Result<i64, String>> = Box::new(|yield_| {
        let _ = yield_("one", Ok(1))
            && yield_("bad", Err("boom".to_string()))
            && yield_("never", Ok(3));
    });
    let mut got = Vec::new();
    seq(&mut |k, v| {
        let ok = v.is_ok();
        got.push((k, v));
        ok
    });
    assert_eq!(got, [("one", Ok(1)), ("bad", Err("boom".to_string()))]);
}
