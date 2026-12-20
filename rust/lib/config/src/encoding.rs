// Stand-in for the reflection-driven parts of Go's encoding/xml and
// encoding/json that lib/config relies on. Not a Go file of lib/config: the
// shared runtime crate `go` would be its home, and it lives here while that
// crate is owned elsewhere (see ../NOTES.md).

//! Go's encoding/xml walks a struct's fields by reflection and reads their
//! `xml:"…"` tags. Rust has neither, so each struct lists its XML tags next
//! to its definition with [xml_struct!](crate::encoding::xml_struct), and the
//! traits here apply them the way encoding/xml does:
//!
//! - Marshal: attributes in field order on the start element (`omitempty`
//!   drops empty values), then each element field, slices as one element per
//!   item (`omitempty` checked per item, as Go does), never self-closing,
//!   indented as Go's printer indents, with Go's escaping (`&#34;`, `&#xA;` …).
//! - Unmarshal into an existing value: attributes and child elements matched
//!   by local name, unknown ones skipped, a repeated element overwriting a
//!   scalar and appending to a slice, a struct field decoded in place.
//!   Scalars read the element's direct character data (nested elements
//!   skipped); numbers and booleans are trimmed and empty means zero.
//!
//! JSON uses serde. A Go type with `MarshalText`/`UnmarshalText` is
//! (de)serialized through its text by both encoders ([text_marshaler!]).
//! Go's `json.Unmarshal` into an existing value keeps the fields the input
//! does not mention; [json_unmarshal_into] does the same.

use std::borrow::Cow;

use go::errors::{self, Error};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// One field's `xml:"name,flags"` tag.
pub(crate) struct Tag {
    pub name: &'static str,
    pub attr: bool,
    pub chardata: bool,
    pub omitempty: bool,
}

pub(crate) fn parse_tag(tag: &'static str) -> Tag {
    let mut parts = tag.split(',');
    let name = parts.next().unwrap_or("");
    let mut t = Tag {
        name,
        attr: false,
        chardata: false,
        omitempty: false,
    };
    for flag in parts {
        match flag {
            "attr" => t.attr = true,
            "chardata" => t.chardata = true,
            "omitempty" => t.omitempty = true,
            _ => panic!("xml: unsupported tag flag {flag:?} in {tag:?}"),
        }
    }
    t
}

// ---- Marshal -------------------------------------------------------------

/// Go's `xml.Encoder` printer: start and end tags, escaped text, and the
/// indentation of `Encoder.Indent`.
#[derive(Default)]
pub(crate) struct Encoder {
    buf: String,
    prefix: String,
    indent: String,
    depth: usize,
    indented_in: bool,
    put_newline: bool,
}

impl Encoder {
    pub fn new() -> Encoder {
        Encoder::default()
    }

    /// Go's `Encoder.Indent(prefix, indent)`.
    pub fn indent(&mut self, prefix: &str, indent: &str) {
        self.prefix = prefix.to_string();
        self.indent = indent.to_string();
    }

    fn write_indent(&mut self, depth_delta: i32) {
        if self.prefix.is_empty() && self.indent.is_empty() {
            return;
        }
        if depth_delta < 0 {
            self.depth -= 1;
            if self.indented_in {
                self.indented_in = false;
                return;
            }
            self.indented_in = false;
        }
        if self.put_newline {
            self.buf.push('\n');
        } else {
            self.put_newline = true;
        }
        self.buf.push_str(&self.prefix);
        for _ in 0..self.depth {
            self.buf.push_str(&self.indent);
        }
        if depth_delta > 0 {
            self.depth += 1;
            self.indented_in = true;
        }
    }

    pub fn start(&mut self, name: &str, attrs: &[(&str, String)]) {
        self.write_indent(1);
        self.buf.push('<');
        self.buf.push_str(name);
        for (k, v) in attrs {
            self.buf.push(' ');
            self.buf.push_str(k);
            self.buf.push_str("=\"");
            escape_string(&mut self.buf, v);
            self.buf.push('"');
        }
        self.buf.push('>');
    }

    pub fn text(&mut self, s: &str) {
        escape_string(&mut self.buf, s);
    }

    pub fn end(&mut self, name: &str) {
        self.write_indent(-1);
        self.buf.push_str("</");
        self.buf.push_str(name);
        self.buf.push('>');
    }

    pub fn into_string(self) -> String {
        self.buf
    }
}

/// Go's `xml.EscapeString` (also what `EscapeText` writes).
fn escape_string(out: &mut String, s: &str) {
    for r in s.chars() {
        match r {
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            _ if !is_in_character_range(r) => out.push('\u{FFFD}'),
            _ => out.push(r),
        }
    }
}

/// Go's `isInCharacterRange`: the characters XML allows.
fn is_in_character_range(r: char) -> bool {
    let r = r as u32;
    r == 0x09
        || r == 0x0A
        || r == 0x0D
        || (0x20..=0xD7FF).contains(&r)
        || (0xE000..=0xFFFD).contains(&r)
        || (0x10000..=0x10FFFF).contains(&r)
}

/// Go's `xml.MarshalIndent(v, prefix, indent)` of a struct whose element
/// name is `name` (the type name, or its `XMLName` tag).
pub(crate) fn marshal_indent<T: XmlStruct + ?Sized>(
    v: &T,
    name: &str,
    prefix: &str,
    indent: &str,
) -> String {
    let mut e = Encoder::new();
    e.indent(prefix, indent);
    v.marshal_xml(&mut e, name);
    e.into_string()
}

// ---- Unmarshal -----------------------------------------------------------

/// A parsed element: what Go's decoder sees as a start element, the tokens
/// up to its end element, and the end element.
#[derive(Debug, Default)]
pub(crate) struct Element {
    pub name: String,
    pub attrs: Vec<(String, String)>,
    pub children: Vec<Node>,
}

#[derive(Debug)]
pub(crate) enum Node {
    Element(Element),
    Text(String),
}

impl Element {
    /// The element's own character data, nested elements skipped, as Go
    /// collects it for a scalar or a TextUnmarshaler.
    pub fn chardata(&self) -> String {
        let mut s = String::new();
        for c in &self.children {
            if let Node::Text(t) = c {
                s.push_str(t);
            }
        }
        s
    }
}

fn syntax_error(line: usize, msg: impl std::fmt::Display) -> Error {
    errors::new(format!("XML syntax error on line {line}: {msg}"))
}

/// Go's decoder normalizes \r\n and a lone \r to \n.
fn normalize_newlines(s: Cow<'_, str>) -> String {
    if !s.contains('\r') {
        return s.into_owned();
    }
    s.replace("\r\n", "\n").replace('\r', "\n")
}

fn line_of(data: &[u8], pos: u64) -> usize {
    let pos = (pos as usize).min(data.len());
    1 + data[..pos].iter().filter(|&&b| b == b'\n').count()
}

/// Reads the first element of the document, as Go's `Decoder.Decode` does:
/// leading comments, processing instructions and whitespace are skipped, and
/// anything after the element is not read. An input without an element is
/// `io.EOF`.
pub(crate) fn parse_document(data: &[u8]) -> Result<Element, Error> {
    use quick_xml::events::Event;

    let mut reader = quick_xml::Reader::from_reader(data);
    let mut buf = Vec::new();
    let mut stack: Vec<Element> = Vec::new();
    loop {
        let pos = reader.buffer_position();
        let ev = reader
            .read_event_into(&mut buf)
            .map_err(|err| syntax_error(line_of(data, pos), err))?;
        let line = || line_of(data, pos);
        match ev {
            Event::Start(e) => stack.push(element_from(&e, line())?),
            Event::Empty(e) => {
                let el = element_from(&e, line())?;
                match stack.last_mut() {
                    Some(parent) => parent.children.push(Node::Element(el)),
                    None => return Ok(el),
                }
            }
            Event::End(_) => {
                let el = stack.pop().expect("the reader checks end tags");
                match stack.last_mut() {
                    Some(parent) => parent.children.push(Node::Element(el)),
                    None => return Ok(el),
                }
            }
            Event::Text(t) => {
                if let Some(top) = stack.last_mut() {
                    let s = t.decode().map_err(|err| syntax_error(line(), err))?;
                    top.children.push(Node::Text(normalize_newlines(s)));
                }
            }
            Event::CData(t) => {
                if let Some(top) = stack.last_mut() {
                    let s = t.decode().map_err(|err| syntax_error(line(), err))?;
                    top.children.push(Node::Text(normalize_newlines(s)));
                }
            }
            Event::GeneralRef(r) => {
                if let Some(top) = stack.last_mut() {
                    let s = resolve_ref(&r).ok_or_else(|| {
                        syntax_error(
                            line(),
                            format!("invalid character entity &{};", String::from_utf8_lossy(&r)),
                        )
                    })?;
                    top.children.push(Node::Text(s));
                }
            }
            Event::Eof => {
                if stack.is_empty() {
                    return Err(errors::EOF.clone());
                }
                return Err(syntax_error(
                    line_of(data, data.len() as u64),
                    "unexpected EOF",
                ));
            }
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) | Event::DocType(_) => {}
        }
        buf.clear();
    }
}

/// The predefined entities and character references, which is what Go's
/// strict decoder accepts.
fn resolve_ref(r: &quick_xml::events::BytesRef<'_>) -> Option<String> {
    if let Ok(Some(c)) = r.resolve_char_ref() {
        return Some(c.to_string());
    }
    let name = std::str::from_utf8(r).ok()?;
    quick_xml::escape::resolve_predefined_entity(name).map(str::to_string)
}

fn element_from(e: &quick_xml::events::BytesStart<'_>, line: usize) -> Result<Element, Error> {
    let name = String::from_utf8_lossy(e.local_name().as_ref()).into_owned();
    let mut attrs = Vec::new();
    for a in e.attributes() {
        let a = a.map_err(|err| syntax_error(line, err))?;
        // Namespace declarations are not attributes to Go's decoder.
        if a.key.as_ref() == b"xmlns" || a.key.as_ref().starts_with(b"xmlns:") {
            continue;
        }
        let key = String::from_utf8_lossy(a.key.local_name().as_ref()).into_owned();
        let value = a.unescape_value().map_err(|err| syntax_error(line, err))?;
        attrs.push((key, normalize_newlines(value)));
    }
    Ok(Element {
        name,
        attrs,
        children: Vec::new(),
    })
}

// ---- Field traits --------------------------------------------------------

/// A struct encoding/xml (un)marshals field by field, or one with Go's
/// `MarshalXML`/`UnmarshalXML`.
pub(crate) trait XmlStruct {
    fn marshal_xml(&self, e: &mut Encoder, name: &str);
    fn unmarshal_xml(&mut self, el: &Element) -> Result<(), Error>;
}

/// A field's value as encoding/xml treats it.
pub(crate) trait XmlField {
    fn marshal_elem(&self, e: &mut Encoder, name: &str, omitempty: bool);
    fn marshal_attr(&self, omitempty: bool) -> Option<String>;
    fn chardata(&self) -> String;
    fn unmarshal_elem(&mut self, el: &Element) -> Result<(), Error>;
    fn unmarshal_attr(&mut self, v: &str) -> Result<(), Error>;
}

/// A value written as text: Go's scalars and TextMarshalers.
pub(crate) trait XmlText {
    fn xml_marshal_text(&self) -> String;
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error>;
    /// Go's `isEmptyValue` for the value's kind, which `omitempty` checks.
    fn xml_is_empty(&self) -> bool;
}

impl<T: XmlText> XmlField for T {
    fn marshal_elem(&self, e: &mut Encoder, name: &str, omitempty: bool) {
        if omitempty && self.xml_is_empty() {
            return;
        }
        e.start(name, &[]);
        e.text(&self.xml_marshal_text());
        e.end(name);
    }

    fn marshal_attr(&self, omitempty: bool) -> Option<String> {
        if omitempty && self.xml_is_empty() {
            return None;
        }
        Some(self.xml_marshal_text())
    }

    fn chardata(&self) -> String {
        self.xml_marshal_text()
    }

    fn unmarshal_elem(&mut self, el: &Element) -> Result<(), Error> {
        self.xml_unmarshal_text(&el.chardata())
    }

    fn unmarshal_attr(&mut self, v: &str) -> Result<(), Error> {
        self.xml_unmarshal_text(v)
    }
}

/// Slices have no enclosing element: one element per item, each appended
/// when decoding.
impl<T: XmlField + Default> XmlField for Vec<T> {
    fn marshal_elem(&self, e: &mut Encoder, name: &str, omitempty: bool) {
        for v in self {
            v.marshal_elem(e, name, omitempty);
        }
    }

    fn marshal_attr(&self, _omitempty: bool) -> Option<String> {
        panic!("xml: unsupported type for an attribute: slice")
    }

    fn chardata(&self) -> String {
        panic!("xml: unsupported type for chardata: slice")
    }

    fn unmarshal_elem(&mut self, el: &Element) -> Result<(), Error> {
        let mut v = T::default();
        v.unmarshal_elem(el)?;
        self.push(v);
        Ok(())
    }

    fn unmarshal_attr(&mut self, _v: &str) -> Result<(), Error> {
        panic!("xml: unsupported type for an attribute: slice")
    }
}

/// Implements [XmlField] for a type implementing [XmlStruct].
macro_rules! xml_struct_field {
    ($t:ty) => {
        impl $crate::encoding::XmlField for $t {
            fn marshal_elem(
                &self,
                e: &mut $crate::encoding::Encoder,
                name: &str,
                _omitempty: bool,
            ) {
                $crate::encoding::XmlStruct::marshal_xml(self, e, name);
            }
            fn marshal_attr(&self, _omitempty: bool) -> Option<String> {
                panic!("xml: unsupported type for an attribute: struct")
            }
            fn chardata(&self) -> String {
                panic!("xml: unsupported type for chardata: struct")
            }
            fn unmarshal_elem(
                &mut self,
                el: &$crate::encoding::Element,
            ) -> Result<(), go::errors::Error> {
                $crate::encoding::XmlStruct::unmarshal_xml(self, el)
            }
            fn unmarshal_attr(&mut self, _v: &str) -> Result<(), go::errors::Error> {
                panic!("xml: unsupported type for an attribute: struct")
            }
        }
    };
}
pub(crate) use xml_struct_field;

/// Lists a struct's `xml` tags, in field order, and implements [XmlStruct]
/// and [XmlField] from them. `before_unmarshal` runs on the value before its
/// fields are decoded (Go's custom `UnmarshalXML` that sets defaults first).
macro_rules! xml_struct {
    ($t:ty $(, before_unmarshal = $before:expr,)? { $($f:ident: $tag:literal),* $(,)? }) => {
        impl $crate::encoding::XmlStruct for $t {
            fn marshal_xml(&self, e: &mut $crate::encoding::Encoder, name: &str) {
                let mut attrs: Vec<(&str, String)> = Vec::new();
                $({
                    let tag = $crate::encoding::parse_tag($tag);
                    if tag.attr {
                        if let Some(v) = $crate::encoding::XmlField::marshal_attr(&self.$f, tag.omitempty) {
                            attrs.push((tag.name, v));
                        }
                    }
                })*
                e.start(name, &attrs);
                $({
                    let tag = $crate::encoding::parse_tag($tag);
                    if tag.chardata {
                        e.text(&$crate::encoding::XmlField::chardata(&self.$f));
                    } else if !tag.attr {
                        $crate::encoding::XmlField::marshal_elem(&self.$f, e, tag.name, tag.omitempty);
                    }
                })*
                e.end(name);
            }

            fn unmarshal_xml(&mut self, el: &$crate::encoding::Element) -> Result<(), go::errors::Error> {
                $( let before: fn(&mut Self) = $before; before(self); )?
                for (k, v) in &el.attrs {
                    $({
                        let tag = $crate::encoding::parse_tag($tag);
                        if tag.attr && tag.name == k {
                            $crate::encoding::XmlField::unmarshal_attr(&mut self.$f, v)?;
                            continue;
                        }
                    })*
                }
                for child in &el.children {
                    let $crate::encoding::Node::Element(c) = child else { continue };
                    $({
                        let tag = $crate::encoding::parse_tag($tag);
                        if !tag.attr && !tag.chardata && tag.name == c.name {
                            $crate::encoding::XmlField::unmarshal_elem(&mut self.$f, c)?;
                            continue;
                        }
                    })*
                }
                $({
                    let tag = $crate::encoding::parse_tag($tag);
                    if tag.chardata {
                        $crate::encoding::XmlField::unmarshal_attr(&mut self.$f, &el.chardata())?;
                    }
                })*
                Ok(())
            }
        }

        $crate::encoding::xml_struct_field!($t);
    };
}
pub(crate) use xml_struct;

/// Go's `strconv.ParseInt(strings.TrimSpace(s), 10, 64)` as the decoder
/// calls it; the empty string is zero.
fn parse_int(s: &str) -> Result<i64, Error> {
    let s = go::strings::trim_space(s);
    if s.is_empty() {
        return Ok(0);
    }
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(num_error("ParseInt", s, "invalid syntax"));
    }
    s.parse::<i64>()
        .map_err(|_| num_error("ParseInt", s, "value out of range"))
}

pub(crate) fn num_error(func: &str, s: &str, msg: &str) -> Error {
    errors::new(format!(
        "strconv.{func}: parsing {}: {msg}",
        go::strconv::quote(s)
    ))
}

/// Go's `strconv.ParseFloat(s, 64)` for decimal input.
pub(crate) fn parse_float(s: &str) -> Result<f64, Error> {
    match s.parse::<f64>() {
        Ok(f) if f.is_infinite() && !s.to_ascii_lowercase().contains("inf") => {
            Err(num_error("ParseFloat", s, "value out of range"))
        }
        Ok(f) => Ok(f),
        Err(_) => Err(num_error("ParseFloat", s, "invalid syntax")),
    }
}

impl XmlText for String {
    fn xml_marshal_text(&self) -> String {
        self.clone()
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        *self = s.to_string();
        Ok(())
    }
    fn xml_is_empty(&self) -> bool {
        self.is_empty()
    }
}

impl XmlText for i64 {
    fn xml_marshal_text(&self) -> String {
        self.to_string()
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        *self = parse_int(s)?;
        Ok(())
    }
    fn xml_is_empty(&self) -> bool {
        *self == 0
    }
}

impl XmlText for f64 {
    fn xml_marshal_text(&self) -> String {
        go::strconv::format_float_g(*self)
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        let s = go::strings::trim_space(s);
        *self = if s.is_empty() { 0.0 } else { parse_float(s)? };
        Ok(())
    }
    fn xml_is_empty(&self) -> bool {
        *self == 0.0
    }
}

impl XmlText for bool {
    fn xml_marshal_text(&self) -> String {
        self.to_string()
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        // Go's strconv.ParseBool
        let s = go::strings::trim_space(s);
        *self = match s {
            "" => false,
            "1" | "t" | "T" | "TRUE" | "true" | "True" => true,
            "0" | "f" | "F" | "FALSE" | "false" | "False" => false,
            _ => return Err(num_error("ParseBool", s, "invalid syntax")),
        };
        Ok(())
    }
    fn xml_is_empty(&self) -> bool {
        !*self
    }
}

/// time.Time is a struct: never empty.
impl XmlText for go::time::Time {
    fn xml_marshal_text(&self) -> String {
        self.marshal_text().unwrap_or_else(|err| panic!("{err}"))
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        *self = go::time::unmarshal_text(s)?;
        Ok(())
    }
    fn xml_is_empty(&self) -> bool {
        false
    }
}

/// protocol.DeviceID is an array: never empty.
impl XmlText for protocol::DeviceID {
    fn xml_marshal_text(&self) -> String {
        self.to_string()
    }
    fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), Error> {
        self.unmarshal_text(s.as_bytes())
    }
    fn xml_is_empty(&self) -> bool {
        false
    }
}

/// Implements serde and [XmlText] for a type with Go's `MarshalText` and
/// `UnmarshalText` (inherent `marshal_text` and `unmarshal_text`), whose
/// zero value is `$zero` (what `omitempty` omits).
macro_rules! text_marshaler {
    ($t:ty, $zero:expr) => {
        impl serde::Serialize for $t {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let bs = self.marshal_text().map_err(serde::ser::Error::custom)?;
                s.serialize_str(&String::from_utf8_lossy(&bs))
            }
        }

        impl<'de> serde::Deserialize<'de> for $t {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<$t, D::Error> {
                let s = String::deserialize(d)?;
                let mut v = <$t>::default();
                v.unmarshal_text(s.as_bytes())
                    .map_err(serde::de::Error::custom)?;
                Ok(v)
            }
        }

        impl $crate::encoding::XmlText for $t {
            fn xml_marshal_text(&self) -> String {
                let bs = self.marshal_text().unwrap_or_else(|err| panic!("{err}"));
                String::from_utf8_lossy(&bs).into_owned()
            }
            fn xml_unmarshal_text(&mut self, s: &str) -> Result<(), go::errors::Error> {
                self.unmarshal_text(s.as_bytes())
            }
            fn xml_is_empty(&self) -> bool {
                let zero: $t = $zero;
                *self == zero
            }
        }
    };
}
pub(crate) use text_marshaler;

// ---- JSON ------------------------------------------------------------------

/// Go's `json.Unmarshal(data, dst)` into an existing value: object members
/// decode into the existing fields (nested structs and maps merge), array
/// elements decode into the existing elements and the array's length wins,
/// and `null` leaves a value alone (an array becomes empty). Fields that
/// JSON skips (`json:"-"`) come back as their defaults.
pub(crate) fn json_unmarshal_into<T: Serialize + DeserializeOwned>(
    dst: &mut T,
    data: &[u8],
) -> Result<(), Error> {
    let incoming: Value = serde_json::from_slice(data).map_err(json_error)?;
    json_merge_value_into(dst, incoming)
}

pub(crate) fn json_merge_value_into<T: Serialize + DeserializeOwned>(
    dst: &mut T,
    incoming: Value,
) -> Result<(), Error> {
    let mut existing = serde_json::to_value(&*dst).map_err(json_error)?;
    merge(&mut existing, incoming)?;
    *dst = serde_json::from_value(existing).map_err(json_error)?;
    Ok(())
}

fn merge(existing: &mut Value, incoming: Value) -> Result<(), Error> {
    match (existing, incoming) {
        (Value::Object(dst), Value::Object(src)) => {
            for (k, v) in src {
                match dst.get_mut(&k) {
                    Some(d) => {
                        if k == "versioning" && v.is_object() {
                            // VersioningConfiguration.UnmarshalJSON sets
                            // its defaults before decoding; every
                            // "versioning" member of a configuration is one.
                            crate::versioningconfiguration::set_defaults_json(d)?;
                        }
                        merge(d, v)?;
                    }
                    // A member that is not a field (or a new map key).
                    None => {
                        dst.insert(k, v);
                    }
                }
            }
        }
        (Value::Array(dst), Value::Array(src)) => {
            let n = src.len();
            for (i, v) in src.into_iter().enumerate() {
                match dst.get_mut(i) {
                    Some(d) => merge(d, v)?,
                    None => dst.push(v),
                }
            }
            dst.truncate(n);
        }
        (Value::Array(dst), Value::Null) => dst.clear(),
        (_, Value::Null) => {}
        (d, v) => *d = v,
    }
    Ok(())
}

pub(crate) fn json_error(err: serde_json::Error) -> Error {
    errors::new(err.to_string())
}

/// Go's encoding/json float64 output: integral values have no fraction
/// ("10", not serde_json's "10.0"); others use the shortest form, as Go does.
pub(crate) fn go_float<S: serde::Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
    if v.fract() == 0.0 && v.abs() < 1e21 {
        s.serialize_i128(*v as i128)
    } else {
        s.serialize_f64(*v)
    }
}
