// Conversion of internal/slogutil/formatting_test.go.

use std::io::Write;
use std::sync::{Arc, Mutex, RwLock};

use go::attr;
use go::slog::{self, Logger};

use crate::formatting::{FormattingHandler, FormattingOptions};
use crate::sloginit::DEFAULT_LINE_FORMAT;

/// A shared `bytes.Buffer`: the handler writes, the test reads.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn test_formatting_handler() {
    let buf = Buffer::default();
    let h = FormattingHandler {
        attrs: Vec::new(),
        groups: Vec::new(),
        opts: Arc::new(FormattingOptions {
            line_format: RwLock::new(DEFAULT_LINE_FORMAT.clone()),
            out: Mutex::new(Some(Box::new(buf.clone()))),
            recs: Vec::new(),
            time_override: go::time::unix(1234567890, 0).in_location(go::time::UTC),
        }),
    };

    let l = Logger::new(Arc::new(h)).with(&[attr!("a", "a")]);
    l.info(
        "A basic info line",
        &[
            attr!("attr1", "val with spaces"),
            attr!("attr2", 2),
            attr!("attr3", r#"val"quote"#),
        ],
    );
    l.info("A basic info line", &[attr!("attr1", "paren)thesis")]);
    l.info("An info line with an empty value", &[attr!("attr1", "")]);
    l.info(
        "An info line with grouped values",
        &[
            attr!("attr1", "val1"),
            slog::group(
                "foo",
                vec![
                    attr!("attr2", 2),
                    slog::group("bar", vec![attr!("attr3", "3")]),
                ],
            ),
        ],
    );

    let l2 = l.with_group("foo");
    l2.info(
        "An info line with grouped values via logger",
        &[attr!("attr1", "val1"), attr!("attr2", 2)],
    );

    let l3 = l2.with_group("bar");
    l3.info(
        "An info line with nested grouped values via logger",
        &[attr!("attr1", "val1"), attr!("attr2", 2)],
    );

    l3.debug("A debug entry", &[]);
    l3.warn("A warning entry", &[]);
    l3.error("An error", &[]);

    let exp = r#"
2009-02-13 23:31:30 INF A basic info line (attr1="val with spaces" attr2=2 attr3="val\"quote" a=a log.pkg=slogutil)
2009-02-13 23:31:30 INF A basic info line (attr1="paren)thesis" a=a log.pkg=slogutil)
2009-02-13 23:31:30 INF An info line with an empty value (attr1="" a=a log.pkg=slogutil)
2009-02-13 23:31:30 INF An info line with grouped values (attr1=val1 foo.attr2=2 foo.bar.attr3=3 a=a log.pkg=slogutil)
2009-02-13 23:31:30 INF An info line with grouped values via logger (foo.attr1=val1 foo.attr2=2 a=a log.pkg=slogutil)
2009-02-13 23:31:30 INF An info line with nested grouped values via logger (bar.foo.attr1=val1 bar.foo.attr2=2 a=a log.pkg=slogutil)
2009-02-13 23:31:30 WRN A warning entry (a=a log.pkg=slogutil)
2009-02-13 23:31:30 ERR An error (a=a log.pkg=slogutil)"#;

    let got = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert_eq!(got.trim(), exp.trim(), "mismatch");
}
