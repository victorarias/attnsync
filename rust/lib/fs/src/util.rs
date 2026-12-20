// Conversion of lib/fs/util.go.

use std::sync::LazyLock;

use go::errors::{self, Error};
use go::filepath;

use crate::basicfs::{
    ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR, ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME,
    ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD,
};
use crate::filesystem::PATH_SEPARATOR;

const PATH_SEPARATOR_STRING: &str = "/";

pub fn expand_tilde(path: &str) -> Result<String, Error> {
    if path == "~" {
        return get_home_dir();
    }

    let path = filepath::from_slash(path);
    if !path.starts_with(&format!("~{PATH_SEPARATOR}")) {
        return Ok(path.to_string());
    }

    let home = get_home_dir()?;
    Ok(filepath::join(&[home.as_str(), &path[2..]]))
}

/// Go's `getHomeDir`: `os.UserHomeDir` on unix (the Windows branch is not
/// converted).
fn get_home_dir() -> Result<String, Error> {
    match std::env::var("HOME") {
        Ok(home) if !home.is_empty() => Ok(home),
        _ => Err(errors::new("$HOME is not defined")),
    }
}

const WINDOWS_DISALLOWED_CHARACTERS: &str = concat!(
    "<>:\"|?*",
    "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f",
    "\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f"
);

pub fn windows_invalid_filename(name: &str) -> Result<(), Error> {
    // The path must not contain any disallowed characters.
    if let Some(idx) = go::strings::index_any(name, WINDOWS_DISALLOWED_CHARACTERS) {
        return Err(go::errorf!(
            ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR;
            "{}: {}",
            *ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR,
            go::strconv::quote_bytes(&name.as_bytes()[idx..idx + 1])
        ));
    }

    // None of the path components should end in space or period, or be a
    // reserved name.
    let mut name = name;
    while !name.is_empty() {
        let (part, rest) = name.split_once('\\').unwrap_or((name, ""));
        name = rest;

        if part.is_empty() {
            continue;
        }
        if let Some(b' ' | b'.') = part.as_bytes().last() {
            // Names ending in space or period are not valid.
            return Err(ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD.clone());
        }
        let reserved = windows_reserved_name_part(part);
        if !reserved.is_empty() {
            return Err(go::errorf!(
                ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME;
                "{}: {}",
                *ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME,
                go::strconv::quote(reserved)
            ));
        }
    }

    Ok(())
}

/// SanitizePath takes a string that might contain all kinds of special
/// characters and makes a valid, similar, path name out of it.
///
/// Spans of invalid characters, whitespace and/or non-UTF-8 sequences are
/// replaced by a single space. The result is always UTF-8 and contains only
/// printable characters, as determined by unicode.IsPrint.
///
/// Invalid characters are non-printing runes, things not allowed in file names
/// in Windows, and common shell metacharacters. Even if asterisks and pipes
/// and stuff are allowed on Unixes in general they might not be allowed by
/// the filesystem and may surprise the user and cause shell oddness. This
/// function is intended for file names we generate on behalf of the user,
/// and surprising them with odd shell characters in file names is unkind.
///
/// We include whitespace in the invalid characters so that multiple
/// whitespace is collapsed to a single space. Additionally, whitespace at
/// either end is removed.
///
/// If the result is a name disallowed on windows, a hyphen is prepended.
pub fn sanitize_path(path: &str) -> String {
    static DISALLOWED: LazyLock<String> =
        LazyLock::new(|| format!("'/\\[]{{}};:!@$%&^#{WINDOWS_DISALLOWED_CHARACTERS}"));
    let mut b = String::new();

    let mut prev = ' ';
    for c in path.chars() {
        let c = if !go::strconv::is_print(c)
            || c == char::REPLACEMENT_CHARACTER
            || DISALLOWED.contains(c)
        {
            ' '
        } else {
            c
        };

        if !(c == ' ' && prev == ' ') {
            b.push(c);
        }
        prev = c;
    }

    let path = go::strings::trim_space(&b);
    if !windows_reserved_name_part(path).is_empty() {
        return format!("-{path}");
    }
    path.to_string()
}

fn windows_reserved_name_part(part: &str) -> &str {
    // nul.txt.jpg is also disallowed.
    let part = match part.find('.') {
        Some(dot) => &part[..dot],
        None => part,
    };

    // Check length to skip allocating ToUpper.
    if part.len() != 3 && part.len() != 4 {
        return "";
    }

    // COM0 and LPT0 are missing from the Microsoft docs,
    // but Windows Explorer treats them as invalid too.
    // (https://docs.microsoft.com/windows/win32/fileio/naming-a-file)
    match go::strings::to_upper(part).as_str() {
        "CON" | "PRN" | "AUX" | "NUL" | "COM0" | "COM1" | "COM2" | "COM3" | "COM4" | "COM5"
        | "COM6" | "COM7" | "COM8" | "COM9" | "LPT0" | "LPT1" | "LPT2" | "LPT3" | "LPT4"
        | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9" => part,
        _ => "",
    }
}

/// IsParent compares paths purely lexicographically, meaning it returns false
/// if path and parent aren't both absolute or relative.
pub fn is_parent(path: &str, parent: &str) -> bool {
    if parent == path {
        // Twice the same root on windows would not be caught at the end.
        return false;
    }
    if filepath::is_abs(path) != filepath::is_abs(parent) {
        return false;
    }
    if parent.is_empty() || parent == "." {
        // The empty string is the parent of everything except the empty
        // string and ".". (Avoids panic in the last step.)
        return !path.is_empty() && path != ".";
    }
    if parent == "/" {
        // The root is the parent of everything except itself, which would
        // not be caught below.
        return path != "/";
    }
    if parent.as_bytes()[parent.len() - 1] == PATH_SEPARATOR as u8 {
        return path.starts_with(parent);
    }
    if !path.starts_with(parent) {
        return false;
    }
    if path.len() <= parent.len() {
        return false;
    }
    path.as_bytes()[parent.len()] == PATH_SEPARATOR as u8
}

pub fn common_prefix(first: &str, second: &str) -> String {
    if filepath::is_abs(first) != filepath::is_abs(second) {
        // Whatever
        return String::new();
    }

    let first_clean = filepath::clean(first);
    let second_clean = filepath::clean(second);
    let first_parts = path_components(&first_clean);
    let second_parts = path_components(&second_clean);

    let is_abs = filepath::is_abs(first) && filepath::is_abs(second);

    let count = second_parts.len().min(first_parts.len());

    let mut common: Vec<&str> = Vec::with_capacity(count);
    for i in 0..count {
        if first_parts[i] != second_parts[i] {
            break;
        }
        common.push(first_parts[i]);
    }

    if is_abs {
        if build::IS_WINDOWS && is_volume_name_only(&common) {
            // Because strings.Split strips out path separators, if we're at the volume name, we end up without a separator
            // Wedge an empty element to be joined with.
            common.push("");
        } else if common.len() == 1 {
            // If isAbs on non Windows, first element in both first and second is "", hence joining that returns nothing.
            return PATH_SEPARATOR_STRING.to_string();
        }
    }

    // This should only be true on Windows when drive letters are different or when paths are relative.
    // In case of UNC paths we should end up with more than a single element hence joining is fine
    if common.is_empty() {
        return String::new();
    }

    // This has to be strings.Join, because filepath.Join([]string{"", "", "?", "C:", "Audrius"}...) returns garbage
    let result = common.join(PATH_SEPARATOR_STRING);
    filepath::clean(&result)
}

/// PathComponents returns a list of names of parent directories and the leaf
/// item for the given native (fs.PathSeparator delimited) and clean path.
pub fn path_components(path: &str) -> Vec<&str> {
    go::strings::split(path, PATH_SEPARATOR_STRING)
}

fn is_volume_name_only(parts: &[&str]) -> bool {
    let is_normal_volume_name = parts.len() == 1 && parts[0].ends_with(':');
    let is_unc_volume_name = parts.len() == 4 && parts[3].ends_with(':');
    is_normal_volume_name || is_unc_volume_name
}
