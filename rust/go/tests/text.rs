//! `strconv`, `strings` and `slog` text against outputs printed by Go 1.27.

// Rows are Go-printed tables; 3.14159 is an input, not an approximation of pi.
#![allow(clippy::type_complexity, clippy::approx_constant)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use attnsync_go as go;
use go::slog::{self, Attr, Level, Value};
use go::{attr, context, strconv, strings, time};

#[test]
fn quote_matches_go() {
    // (string, strconv.Quote)
    let rows: &[(&str, &str)] = &[
        ("", "\"\""),
        ("abc", "\"abc\""),
        ("a\"b", "\"a\\\"b\""),
        ("\\", "\"\\\\\""),
        ("\n\t\r\u{7}\u{8}\u{c}\u{b}", "\"\\n\\t\\r\\a\\b\\f\\v\""),
        ("\u{0}\u{1}\u{1f}\u{7f}", "\"\\x00\\x01\\x1f\\x7f\""),
        ("h\u{e9}llo", "\"h\u{e9}llo\""),
        ("\u{a0}", "\"\\u00a0\""),
        ("\u{ad}", "\"\\u00ad\""),
        ("\u{200b}", "\"\\u200b\""),
        ("\u{2028}", "\"\\u2028\""),
        ("\u{feff}", "\"\\ufeff\""),
        ("\u{65e5}\u{672c}", "\"\u{65e5}\u{672c}\""),
        ("\u{1f600}", "\"\u{1f600}\""),
        ("a b", "\"a b\""),
        ("'", "\"'\""),
        ("\u{85}", "\"\\u0085\""),
        ("\u{a1}", "\"\u{a1}\""),
        ("\u{e0001}", "\"\\U000e0001\""),
        ("\u{e000}", "\"\\ue000\""),
        ("\u{3000}", "\"\\u3000\""),
    ];
    for &(s, want) in rows {
        assert_eq!(strconv::quote(s), want, "Quote({s:?})");
    }
    assert_eq!(strconv::quote_bytes(b"a\xffb\xc3"), "\"a\\xffb\\xc3\"");
}

#[test]
fn format_float_matches_go() {
    // (value, strconv.FormatFloat(v, 'g', -1, 64))
    let rows: &[(f64, &str)] = &[
        (0e+00_f64, "0"),
        (1e+00_f64, "1"),
        (-1e+00_f64, "-1"),
        (5e-01_f64, "0.5"),
        (1e+06_f64, "1e+06"),
        (1e+20_f64, "1e+20"),
        (1e+21_f64, "1e+21"),
        (1.23456789e+08_f64, "1.23456789e+08"),
        (1.5e-05_f64, "1.5e-05"),
        (1e-04_f64, "0.0001"),
        (1e-05_f64, "1e-05"),
        (3.14159e+00_f64, "3.14159"),
        (1e-320_f64, "1e-320"),
        (2.5e+00_f64, "2.5"),
        (1e+02_f64, "100"),
        (1.23456e+05_f64, "123456"),
        (1.234567e+06_f64, "1.234567e+06"),
        (3e-01_f64, "0.3"),
        (-0e+00_f64, "-0"),
        (5e-324_f64, "5e-324"),
        (1.7976931348623157e+308_f64, "1.7976931348623157e+308"),
    ];
    for &(f, want) in rows {
        assert_eq!(strconv::format_float_g(f), want, "FormatFloat({f:e})");
    }
    assert_eq!(strconv::format_float_g(f64::NAN), "NaN");
    assert_eq!(strconv::format_float_g(f64::INFINITY), "+Inf");
    assert_eq!(strconv::format_float_g(f64::NEG_INFINITY), "-Inf");
}

#[test]
fn atoi_matches_go() {
    assert_eq!(strconv::atoi("-42").unwrap(), -42);
    assert_eq!(strconv::atoi("+7").unwrap(), 7);
    assert_eq!(strconv::atoi("-9223372036854775808").unwrap(), i64::MIN);
    let e = strconv::atoi("9223372036854775808").unwrap_err();
    assert_eq!(
        e.to_string(),
        "strconv.Atoi: parsing \"9223372036854775808\": value out of range"
    );
    assert!(go::errors::is(&e, &strconv::ERR_RANGE));
    let e = strconv::atoi("1x").unwrap_err();
    assert_eq!(
        e.to_string(),
        "strconv.Atoi: parsing \"1x\": invalid syntax"
    );
    assert!(go::errors::is(&e, &strconv::ERR_SYNTAX));
}

#[test]
fn case_mapping_matches_go() {
    // (string, strings.ToLower, strings.ToUpper)
    let rows: &[(&str, &str, &str)] = &[
        ("HELLO wOrld", "hello world", "HELLO WORLD"),
        ("\u{130}", "i", "\u{130}"),
        ("\u{131}", "\u{131}", "I"),
        (
            "\u{3a3}\u{391}\u{3a3}",
            "\u{3c3}\u{3b1}\u{3c3}",
            "\u{3a3}\u{391}\u{3a3}",
        ),
        ("\u{1e9e}", "\u{df}", "\u{1e9e}"),
        ("\u{df}", "\u{df}", "\u{df}"),
        ("\u{1c4}", "\u{1c6}", "\u{1c4}"),
        ("\u{1c5}", "\u{1c6}", "\u{1c4}"),
        ("\u{149}", "\u{149}", "\u{149}"),
        ("\u{fb00}", "\u{fb00}", "\u{fb00}"),
        ("\u{1f80}", "\u{1f80}", "\u{1f88}"),
        ("\u{1f88}", "\u{1f80}", "\u{1f88}"),
        ("\u{1fb3}", "\u{1fb3}", "\u{1fbc}"),
        ("\u{1ffc}", "\u{1ff3}", "\u{1ffc}"),
        ("\u{212a}", "k", "\u{212a}"),
        ("\u{17f}", "\u{17f}", "S"),
        ("\u{b5}", "\u{b5}", "\u{39c}"),
        ("\u{3d1}", "\u{3d1}", "\u{398}"),
        ("\u{2126}", "\u{3c9}", "\u{2126}"),
        ("\u{1f0}", "\u{1f0}", "\u{1f0}"),
        ("\u{390}", "\u{390}", "\u{390}"),
        ("\u{24b6}", "\u{24d0}", "\u{24b6}"),
        ("\u{10400}", "\u{10428}", "\u{10400}"),
    ];
    for &(s, lower, upper) in rows {
        assert_eq!(strings::to_lower(s), lower, "ToLower({s:?})");
        assert_eq!(strings::to_upper(s), upper, "ToUpper({s:?})");
    }
}

#[test]
fn equal_fold_matches_go() {
    // (a, b, strings.EqualFold)
    let rows: &[(&str, &str, bool)] = &[
        ("Go", "GO", true),
        ("\u{3c3}", "\u{3a3}", true),
        ("\u{3c2}", "\u{3a3}", true),
        ("\u{df}", "SS", false),
        ("\u{212a}", "k", true),
        ("\u{130}", "i", false),
        ("\u{131}", "I", false),
        ("\u{df}", "\u{1e9e}", true),
        ("\u{17f}", "S", true),
        ("\u{b5}", "\u{39c}", true),
        ("\u{3d1}", "\u{398}", true),
        ("abc", "ab", false),
        ("\u{2126}", "\u{3c9}", true),
        ("\u{1c5}", "\u{1c6}", true),
        ("\u{1f88}", "\u{1f80}", true),
    ];
    for &(a, b, want) in rows {
        assert_eq!(strings::equal_fold(a, b), want, "EqualFold({a:?}, {b:?})");
    }
}

#[test]
fn string_helpers_follow_go() {
    assert_eq!(strings::split("abc", ""), ["a", "b", "c"]);
    assert_eq!(strings::split("", ","), [""]);
    assert_eq!(strings::split_n("a,b,c", ",", 2), ["a", "b,c"]);
    assert!(strings::split_n("a,b", ",", 0).is_empty());
    assert_eq!(strings::split_n("abc", "", 2), ["a", "bc"]);
    assert_eq!(strings::count("cheese", "e"), 3);
    assert_eq!(strings::count("five", ""), 5);
    assert_eq!(strings::trim("xxhixyx", "xy"), "hi");
    assert_eq!(strings::trim_left("xxhix", "x"), "hix");
    assert_eq!(strings::trim_right("xxhix", "x"), "xxhi");
    assert_eq!(strings::index_any("golang", "ny"), Some(4));
    assert_eq!(strings::last_index_any("go gopher", "go"), Some(4));
    assert!(!strings::contains_any("failure", ""));
    assert_eq!(strings::fields("  a \u{85}b\tc  "), ["a", "b", "c"]);
}

#[test]
fn level_string_and_parse_match_go() {
    // (level, Level.String())
    let names: &[(i64, &str)] = &[
        (-8, "DEBUG-4"),
        (-4, "DEBUG"),
        (-3, "DEBUG+1"),
        (0, "INFO"),
        (2, "INFO+2"),
        (4, "WARN"),
        (5, "WARN+1"),
        (8, "ERROR"),
        (9, "ERROR+1"),
        (12, "ERROR+4"),
        (-5, "DEBUG-1"),
    ];
    for &(l, want) in names {
        assert_eq!(Level(l).to_string(), want, "Level({l}).String()");
    }
    // (text, Level.UnmarshalText, error)
    let parses: &[(&str, i64, Option<&str>)] = &[
        ("debug", -4, None),
        ("INFO+2", 2, None),
        ("warn-1", 3, None),
        ("ERROR", 8, None),
        (
            "WARNING",
            0,
            Some("slog: level string \"WARNING\": unknown name"),
        ),
        ("x", 0, Some("slog: level string \"x\": unknown name")),
        (
            "info+x",
            0,
            Some("slog: level string \"info+x\": strconv.Atoi: parsing \"+x\": invalid syntax"),
        ),
        ("Info", 0, None),
        ("DEBUG-4", -8, None),
        ("", 0, Some("slog: level string \"\": unknown name")),
    ];
    for &(s, want, err) in parses {
        match Level::parse(s) {
            Ok(l) => {
                assert_eq!(err, None, "UnmarshalText({s:?}) = {l}");
                assert_eq!(l, Level(want), "UnmarshalText({s:?})");
            }
            Err(e) => assert_eq!(Some(e.to_string().as_str()), err, "UnmarshalText({s:?})"),
        }
    }
}

struct Lazy;

impl slog::LogValuer for Lazy {
    fn log_value(&self) -> Value {
        Value::group(vec![attr!("k", "v")])
    }
}

#[test]
fn value_strings_match_go() {
    // Go: GroupValue(String("a","x"), Int("b",2), Group("c", Bool("d",true)), Group("empty")).String()
    let g = Value::group(vec![
        attr!("a", "x"),
        attr!("b", 2),
        slog::group("c", vec![attr!("d", true)]),
        slog::group("empty", vec![]),
    ]);
    assert_eq!(g.to_string(), "[a=x b=2 c=[d=true]]");
    assert_eq!(g.as_group().len(), 3);
    assert_eq!(Value::from(1.5).to_string(), "1.5");
    assert_eq!(Value::from(1e21).to_string(), "1e+21");
    assert_eq!(Value::from(Duration::from_millis(1500)).to_string(), "1.5s");
    assert_eq!(Value::default().to_string(), "<nil>");
    assert_eq!(
        Value::from(time::unix(1700000000, 5).utc()).to_string(),
        "2023-11-14 22:13:20.000000005 +0000 UTC"
    );
    assert_eq!(Value::from(u64::MAX).to_string(), "18446744073709551615");
    assert_eq!(Value::from(go::errors::new("boom")).to_string(), "boom");
    assert_eq!(Value::log_valuer(Lazy).resolve().to_string(), "[k=v]");
    assert_eq!(attr!("k", "v").to_string(), "k=v");
    assert!(Attr::empty().is_empty() && !attr!("", 0).is_empty());
}

/// A handler that keeps what it handles.
#[derive(Default)]
struct Capture {
    min: Level,
    attrs: Vec<Attr>,
    records: Arc<Mutex<Vec<(slog::Record, Vec<Attr>)>>>,
}

impl slog::Handler for Capture {
    fn enabled(&self, _: &context::Context, level: Level) -> bool {
        level >= self.min
    }
    fn handle(&self, _: &context::Context, r: slog::Record) -> Result<(), go::errors::Error> {
        self.records.lock().unwrap().push((r, self.attrs.clone()));
        Ok(())
    }
    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn slog::Handler> {
        let mut all = self.attrs.clone();
        all.extend(attrs);
        Arc::new(Capture {
            min: self.min,
            attrs: all,
            records: self.records.clone(),
        })
    }
    fn with_group(&self, name: &str) -> Arc<dyn slog::Handler> {
        self.with_attrs(vec![attr!("group", name)])
    }
}

#[test]
fn logger_passes_records_to_its_handler() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let logger = slog::Logger::new(Arc::new(Capture {
        min: Level::INFO,
        attrs: vec![],
        records: records.clone(),
    }));
    logger.debug("hidden", &[]);
    let model_logger = logger.with(&[attr!("svc", "model")]);
    let attrs = [attr!("n", 3), slog::group("g", vec![])];
    let line = line!() + 1;
    model_logger.warn("hello", &attrs);
    let got = records.lock().unwrap();
    assert_eq!(got.len(), 1);
    let (r, with) = &got[0];
    assert_eq!(
        (r.level, r.message.as_str(), r.num_attrs()),
        (Level::WARN, "hello", 1)
    );
    let mut attrs = Vec::new();
    r.attrs(|a| {
        attrs.push(a.to_string());
        true
    });
    assert_eq!(attrs, ["n=3"]);
    assert_eq!(
        with.iter().map(Attr::to_string).collect::<Vec<_>>(),
        ["svc=model"]
    );
    let src = r.source.unwrap();
    assert_eq!((src.file().ends_with("text.rs"), src.line()), (true, line));
    assert!(!logger.enabled(&context::background(), Level::DEBUG));
}
