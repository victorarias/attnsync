use std::fmt;

/// A node of the pattern tree. Go's node also links to its `Parent`; only
/// the parser follows that link, and here it keeps the path to the node it
/// is filling instead (see parser.rs).
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    pub children: Vec<Node>,
    pub value: Option<Value>,
    pub kind: Kind,
}

/// Go's `Value interface{}` holds one of these (or nil).
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    List(List),
    Range(Range),
    Text(Text),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::List(v) => v.fmt(f),
            Value::Range(v) => v.fmt(f),
            Value::Text(v) => v.fmt(f),
        }
    }
}

pub fn new_node(k: Kind, v: Option<Value>, ch: Vec<Node>) -> Node {
    let mut n = Node {
        children: Vec::new(),
        value: v,
        kind: k,
    };
    insert(&mut n, ch);
    n
}

impl Node {
    pub fn equal(&self, b: &Node) -> bool {
        if self.kind != b.kind {
            return false;
        }
        if self.value != b.value {
            return false;
        }
        if self.children.len() != b.children.len() {
            return false;
        }
        for (i, c) in self.children.iter().enumerate() {
            if !c.equal(&b.children[i]) {
                return false;
            }
        }
        true
    }
}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind)?;
        if let Some(value) = &self.value {
            write!(f, " ={value}")?;
        }
        if !self.children.is_empty() {
            f.write_str(" [")?;
            for (i, c) in self.children.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{c}")?;
            }
            f.write_str("]")?;
        }
        Ok(())
    }
}

pub fn insert(parent: &mut Node, children: Vec<Node>) {
    parent.children.extend(children);
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct List {
    pub not: bool,
    pub chars: String,
}

/// Go's `%v` of the struct: `{false abc}`.
impl fmt::Display for List {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{} {}}}", self.not, self.chars)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Range {
    pub not: bool,
    pub lo: char,
    pub hi: char,
}

/// Go's `%v` of the struct, runes as numbers: `{false 97 122}`.
impl fmt::Display for Range {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{} {} {}}}", self.not, self.lo as u32, self.hi as u32)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Text {
    pub text: String,
}

/// Go's `%v` of the struct: `{abc}`.
impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{}}}", self.text)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Nothing,
    Pattern,
    List,
    Range,
    Text,
    Any,
    Super,
    Single,
    AnyOf,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Nothing => "Nothing",
            Kind::Pattern => "Pattern",
            Kind::List => "List",
            Kind::Range => "Range",
            Kind::Text => "Text",
            Kind::Any => "Any",
            Kind::Super => "Super",
            Kind::Single => "Single",
            Kind::AnyOf => "AnyOf",
        })
    }
}
