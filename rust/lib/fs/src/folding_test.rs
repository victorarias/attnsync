// Conversion of lib/fs/folding_test.go. BenchmarkUnicodeLowercase is not
// converted.

use crate::folding::unicode_lowercase_normalized;

const CASE_CASES: &[(&str, &str)] = &[
    ("", ""),
    ("hej", "hej"),
    ("HeJ!@#", "hej!@#"),
    // Western Europe diacritical stuff is trivial.
    ("ÜBERRÄKSMÖRGÅS", "überräksmörgås"),
    // As are ligatures.
    ("Æglefinus", "æglefinus"),
    ("Ĳssel", "ĳssel"),
    // Cyrillic seems regular as well.
    ("Привет", "привет"),
    // Greek has multiple lower case characters for things depending on
    // context; we should always choose the same one.
    ("Ὀδυσσεύς", "ὀδυσσεύσ"),
    ("ὈΔΥΣΣΕΎΣ", "ὀδυσσεύσ"),
    // German ß doesn't really have an upper case variant, and we
    // shouldn't mess things up when lower casing it either. We don't
    // attempt to make ß equivalent to "ss".
    ("Reichwaldstraße", "reichwaldstraße"),
    // The Turks do their thing with the Is.... Like the Greek example
    // we pick just the one canonicalized "i" although you can argue
    // with this... From what I understand most operating systems don't
    // get this right anyway.
    ("İI", "ii"),
    // Arabic doesn't do case folding.
    ("العَرَبِيَّة", "العَرَبِيَّة"),
    // Neither does Hebrew.
    ("עברית", "עברית"),
    // Nor Chinese, in any variant.
    ("汉语/漢語 or 中文", "汉语/漢語 or 中文"),
    // Nor katakana, as far as I can tell.
    ("チャーハン", "チャーハン"),
    // Some special Unicode characters, however, are folded by OSes.
    ("\u{212A}", "k"),
    // Folding renormalizes to NFC
    ("A\u{0308}", "\u{00E4}"), // ä
    ("a\u{0308}", "\u{00E4}"), // ä
];

#[test]
fn test_unicode_lowercase_normalized() {
    for &(input, expected) in CASE_CASES {
        let res = unicode_lowercase_normalized(input);
        assert_eq!(res, expected, "UnicodeLowercaseNormalized({input:?})");
    }
}
