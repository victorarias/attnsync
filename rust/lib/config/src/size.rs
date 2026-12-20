// Conversion of lib/config/size.go.

use std::fmt;

use go::errors::{self, Error};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Size {
    #[serde(rename = "value", serialize_with = "crate::encoding::go_float")]
    pub value: f64,
    #[serde(rename = "unit")]
    pub unit: String,
}

crate::encoding::xml_struct!(Size {
    value: ",chardata",
    unit: "unit,attr",
});

pub fn parse_size(s: &str) -> Result<Size, Error> {
    let s = go::strings::trim_space(s);
    if s.is_empty() {
        return Ok(Size::default());
    }

    let b = s.as_bytes();
    let mut num = "";
    let mut i = 0;
    while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.' || b[i] == b',') {
        num = &s[..i + 1];
        i += 1;
    }
    let mut i = num.len();
    while i < b.len() && b[i] == b' ' {
        i += 1;
    }
    let unit = &s[i..];

    let val = crate::encoding::parse_float(num)?;

    Ok(Size {
        value: val,
        unit: unit.to_string(),
    })
}

impl Size {
    pub fn base_value(&self) -> f64 {
        let mut unit_prefix = self.unit.as_str();
        if unit_prefix.len() > 1 {
            unit_prefix = &unit_prefix[..unit_prefix.ceil_char_boundary(1)];
        }

        let mult = match unit_prefix {
            "k" | "K" => 1000.0,
            "m" | "M" => 1000.0 * 1000.0,
            "g" | "G" => 1000.0 * 1000.0 * 1000.0,
            "t" | "T" => 1000.0 * 1000.0 * 1000.0 * 1000.0,
            _ => 1.0,
        };

        self.value * mult
    }

    pub fn percentage(&self) -> bool {
        self.unit.contains('%')
    }
}

impl fmt::Display for Size {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}",
            go::strconv::format_float_g(self.value),
            self.unit
        )
    }
}

impl structutil::ParseDefault for Size {
    fn parse_default(&mut self, str: &str) -> Result<(), Error> {
        let (sz, err) = match parse_size(str) {
            Ok(sz) => (sz, None),
            Err(err) => (Size::default(), Some(err)),
        };
        *self = sz;
        err.map_or(Ok(()), Err)
    }
}

structutil::field_default_by_parse_default!(Size);

/// CheckFreeSpace checks that the free space does not fall below the minimum required free space.
pub fn check_free_space(min_free: &Size, usage: fs::Usage) -> Result<(), Error> {
    let val = min_free.base_value();
    if val <= 0.0 {
        return Ok(());
    }

    if min_free.percentage() {
        let free_pct = (usage.free as f64 / usage.total as f64) * 100.0;
        if free_pct < val {
            return Err(errors::new(format!(
                "current {free_pct:.2} % < required {min_free}"
            )));
        }
    } else if (usage.free as f64) < val {
        return Err(errors::new(format!(
            "current {}B < required {min_free}",
            format_si(usage.free)
        )));
    }

    Ok(())
}

/// checkAvailableSpace checks that the free space does not fall below the minimum
/// required free space, considering additional required space for a future operation.
pub(crate) fn check_available_space(
    req: u64,
    min_free: &Size,
    mut usage: fs::Usage,
) -> Result<(), Error> {
    if usage.free < req {
        return Err(errors::new(format!(
            "current {}B < required {}B",
            format_si(usage.free),
            format_si(req)
        )));
    }
    usage.free -= req;
    check_free_space(min_free, usage)
}

pub(crate) fn format_si(b: u64) -> String {
    if b < 1000 {
        format!("{b} ")
    } else if b < 1000 * 1000 {
        format!("{:.1} K", b as f64 / 1000.0)
    } else if b < 1000 * 1000 * 1000 {
        format!("{:.1} M", b as f64 / (1000.0 * 1000.0))
    } else if b < 1000 * 1000 * 1000 * 1000 {
        format!("{:.1} G", b as f64 / (1000.0 * 1000.0 * 1000.0))
    } else {
        format!("{:.1} T", b as f64 / (1000.0 * 1000.0 * 1000.0 * 1000.0))
    }
}
