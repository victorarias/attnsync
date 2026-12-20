// Conversion of lib/ignore/ignore.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::Read;
use std::sync::{Arc, Mutex, MutexGuard};

use fs::{File, FileInfo, FileMode, Filesystem};
use go::errors::{self, Error, ErrorValue};
use go::time::Time;
use go::{errorf, filepath, strconv, strings};
use ignoreresult::R;
use sha2::{Digest, Sha256};
use unicode_normalization::UnicodeNormalization;

const ESCAPE_PREFIX: &str = "#escape";

// Go switches this to the pipe character (|) where the path separator is a
// backslash (Windows only), as the pipe is not allowed in filenames there.
pub(crate) const DEFAULT_ESCAPE_CHAR: char = '\\';

/// A ParseError signifies an error with contents of an ignore file,
/// including I/O errors on included files. An I/O error on the root level
/// ignore file is not a ParseError.
#[derive(Debug)]
pub struct ParseError {
    inner: Error,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "parse error: {}", self.inner)
    }
}

impl ErrorValue for ParseError {
    fn unwrap(&self) -> std::option::Option<&Error> {
        Some(&self.inner)
    }
}

pub fn is_parse_error(err: &Error) -> bool {
    errors::as_ref::<ParseError>(err).is_some()
}

fn parse_error(err: Error) -> Error {
    Error::from_value(ParseError { inner: err })
}

#[derive(Clone)]
pub struct Pattern {
    pattern: String,
    match_: Arc<dyn glob::Glob>,
    result: R,
}

/// Go's `Pattern.String()`.
impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ret = self.pattern.clone();
        if !self.result.is_ignored() {
            ret = format!("!{ret}");
        }
        if self.result.is_case_folded() {
            ret = format!("(?i){ret}");
        }
        if self.result.is_deletable() {
            ret = format!("(?d){ret}");
        }
        f.write_str(&ret)
    }
}

impl Pattern {
    pub(crate) fn allows_skipping_ignored_dirs(&self) -> bool {
        if self.result.is_ignored() {
            return true;
        }
        if self.pattern.is_empty() || !self.pattern.starts_with('/') {
            return false;
        }
        // A "/**" at the end is allowed and doesn't have any bearing on the
        // below checks; remove it before checking.
        let pattern = self.pattern.strip_suffix("/**").unwrap_or(&self.pattern);
        if pattern.is_empty() {
            return true;
        }
        if pattern[1..].contains('/') {
            return false;
        }
        // Double asterisk everywhere in the path except at the end is bad
        !pattern.strip_suffix("**").unwrap_or(pattern).contains("**")
    }
}

/// The ChangeDetector is responsible for determining if files have changed
/// on disk. It gets told to Remember() files (name and modtime) and will
/// then get asked if a file has been Seen() (i.e., Remember() has been
/// called on it) and if any of the files have Changed(). To forget all
/// files, call Reset().
pub trait ChangeDetector: Send + Sync {
    fn remember(&mut self, fs: &Arc<dyn Filesystem>, name: &str, modtime: Time);
    fn seen(&self, fs: &Arc<dyn Filesystem>, name: &str) -> bool;
    fn changed(&self) -> bool;
    fn reset(&mut self);
}

pub struct Matcher {
    pub(crate) fs: Arc<dyn Filesystem>,
    mut_: Mutex<MatcherState>,
}

/// The fields of Go's Matcher that its mutex guards.
pub(crate) struct MatcherState {
    pub(crate) lines: Vec<String>,     // exact lines read from .stignore
    pub(crate) patterns: Vec<Pattern>, // patterns including those from included files
    cur_hash: String,
    change_detector: Box<dyn ChangeDetector>,
}

/// An Option can be passed to New()
pub type Option = Box<dyn FnOnce(&mut Matcher) + Send>;

/// WithChangeDetector sets a custom ChangeDetector. The default is to simply
/// use the on disk modtime for comparison.
pub fn with_change_detector(cd: Box<dyn ChangeDetector>) -> Option {
    Box::new(move |m: &mut Matcher| {
        m.state_mut().change_detector = cd;
    })
}

/// Go's `New(fs, opts...)`.
pub fn new(fs: Arc<dyn Filesystem>, opts: Vec<Option>) -> Arc<Matcher> {
    let mut m = Matcher {
        fs,
        mut_: Mutex::new(MatcherState {
            lines: Vec::new(),
            patterns: Vec::new(),
            cur_hash: String::new(),
            change_detector: Box::new(new_modtime_checker()),
        }),
    };
    for opt in opts {
        opt(&mut m);
    }
    Arc::new(m)
}

impl Matcher {
    pub(crate) fn lock(&self) -> MutexGuard<'_, MatcherState> {
        self.mut_.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn state_mut(&mut self) -> &mut MatcherState {
        self.mut_.get_mut().unwrap_or_else(|e| e.into_inner())
    }

    /// Load and parse a file. The returned error may be of type *ParseError in
    /// which case a file was loaded from disk but the patterns could not be
    /// parsed. In this case the contents of the file are nonetheless available
    /// in the Lines() method.
    pub fn load(&self, file: &str) -> Result<(), Error> {
        let mut m = self.lock();

        if m.change_detector.seen(&self.fs, file) && !m.change_detector.changed() {
            return Ok(());
        }

        let (fd, info) = match load_ignore_file(&*self.fs, file) {
            Ok(v) => v,
            Err(err) => {
                let _ = self.parse_locked(&mut m, &mut std::io::empty(), file);
                return Err(err);
            }
        };
        go::defer!(let _ = fd.close());

        m.change_detector.reset();

        let res = self.parse_locked(&mut m, &mut &*fd, file);
        // If we failed to parse, don't cache, as next time Load is called
        // we'll pretend it's all good.
        if res.is_ok() {
            m.change_detector.remember(&self.fs, file, info.mod_time());
        }
        res
    }

    /// Load and parse an io.Reader. See Load() for notes on the returned error.
    pub fn parse(&self, r: &mut dyn Read, file: &str) -> Result<(), Error> {
        let mut m = self.lock();
        self.parse_locked(&mut m, r, file)
    }

    fn parse_locked(
        &self,
        m: &mut MatcherState,
        r: &mut dyn Read,
        file: &str,
    ) -> Result<(), Error> {
        let (lines, patterns, err) = parse_ignore_file(
            &self.fs,
            r,
            file,
            &mut *m.change_detector,
            &mut HashSet::new(),
        );
        // Error is saved and returned at the end. We process the patterns
        // (possibly blank) anyway.
        let res = match err {
            Some(err) => Err(err),
            None => Ok(()),
        };

        m.lines = lines;

        let new_hash = hash_patterns(&patterns);
        if new_hash == m.cur_hash {
            // We've already loaded exactly these patterns.
            return res;
        }

        m.cur_hash = new_hash;
        m.patterns = patterns;

        res
    }

    /// Match matches the patterns plus temporary and internal files.
    ///
    /// The "file" parameter must be in the OS' native unicode format (NFD on macos,
    /// NFC everywhere else). This is always the case in real usage in syncthing, as
    /// we ensure native unicode normalisation on all entry points (scanning and from
    /// protocol) - so no need to normalize when calling this, except e.g. in tests.
    ///
    /// Go's `Match` (`match` is a keyword).
    pub fn match_(&self, file: &str) -> R {
        if fs::is_temporary(file) {
            return ignoreresult::IGNORE_AND_SKIP;
        }
        if fs::is_internal(file) {
            return ignoreresult::IGNORE_AND_SKIP;
        }
        if file == "." {
            return ignoreresult::NOT_IGNORED;
        }

        let m = self.lock();

        if m.patterns.is_empty() {
            return ignoreresult::NOT_IGNORED;
        }

        // Change backslashes to slashes (on Windows only)
        let file = filepath::to_slash(file);

        // Check all the patterns for a match. Track whether the patterns so far
        // allow skipping matched directories or not. As soon as we hit an
        // exclude pattern (with some exceptions), we can't skip directories
        // anymore.
        let mut lowercase_file = String::new();
        let mut can_skip_dir = true;
        for pattern in &m.patterns {
            if can_skip_dir && !pattern.allows_skipping_ignored_dirs() {
                can_skip_dir = false;
            }

            let mut res = pattern.result;
            if can_skip_dir {
                res = res.with_skip_dir();
            }
            if pattern.result.is_case_folded() {
                if lowercase_file.is_empty() {
                    lowercase_file = strings::to_lower(file);
                }
                if pattern.match_.is_match(&lowercase_file) {
                    return res;
                }
            } else if pattern.match_.is_match(file) {
                return res;
            }
        }

        // Default to not matching.
        ignoreresult::NOT_IGNORED
    }

    /// Lines return a list of the unprocessed lines in .stignore at last load
    pub fn lines(&self) -> Vec<String> {
        self.lock().lines.clone()
    }

    /// Patterns return a list of the loaded patterns, as they've been parsed
    pub fn patterns(&self) -> Vec<String> {
        self.lock().patterns.iter().map(|p| p.to_string()).collect()
    }

    pub fn hash(&self) -> String {
        self.lock().cur_hash.clone()
    }

    /// ParseMemory parses fixed patterns without opening include files.
    pub fn parse_memory(&self, lines: &[String]) -> Result<(), Error> {
        let joined = lines.join("\n");
        for line in joined.split('\n') {
            if strings::trim_space(line).starts_with("#include") {
                return Err(errors::new(format!(
                    "in-memory ignores do not support #include: {line}"
                )));
            }
        }
        self.parse(&mut joined.as_bytes(), "memory")
    }
}

/// Go's `Matcher.String()`: `Matcher/[p1 p2]@0x…`.
impl fmt::Display for Matcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Matcher/[{}]@{:p}", self.patterns().join(" "), self)
    }
}

impl fmt::Debug for Matcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A Matcher is the `fs.Matcher` a watch filters events with.
impl fs::Matcher for Matcher {
    fn match_(&self, name: &str) -> R {
        Matcher::match_(self, name)
    }
}

fn hash_patterns(patterns: &[Pattern]) -> String {
    let mut h = Sha256::new();
    for pat in patterns {
        h.update(pat.to_string().as_bytes());
        h.update(b"\n");
    }
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// An open ignore file and what it stat'ed as.
type Opened = (Arc<dyn File>, Arc<dyn FileInfo>);

fn load_ignore_file(ffs: &dyn Filesystem, file: &str) -> Result<Opened, Error> {
    let fd = ffs.open_file(file, fs::OPT_READ_ONLY | fs::OPT_FOLLOW, FileMode(0o666))?;

    match fd.stat() {
        Ok(info) => Ok((fd, info)),
        Err(err) => {
            let _ = fd.close();
            Err(err)
        }
    }
}

fn load_parse_include_file(
    filesystem: &Arc<dyn Filesystem>,
    file: &str,
    cd: &mut dyn ChangeDetector,
    lines_seen: &mut HashSet<String>,
) -> Result<Vec<Pattern>, Error> {
    let mut filesystem = filesystem.clone();
    let mut file = file.to_string();
    // Allow escaping the folders filesystem.
    // TODO: Deprecate, somehow?
    if filesystem.type_() == fs::FILESYSTEM_TYPE_BASIC {
        let uri = filesystem.uri();
        let joined = filepath::join(&[uri.as_str(), file.as_str()]);
        if !fs::is_parent(&joined, &uri) {
            filesystem = fs::new_filesystem(&filesystem.type_(), &filepath::dir(&joined), &[]);
            file = filepath::base(&joined).to_string();
        }
    }

    if cd.seen(&filesystem, &file) {
        return Err(errors::new("multiple include"));
    }

    let (fd, info) = match load_ignore_file(&*filesystem, &file) {
        Ok(v) => v,
        Err(err) => {
            // isNotExist is considered "ok" in a sense of that a folder doesn't have to act
            // upon it. This is because it is allowed for .stignore to not exist. However,
            // included ignore files are not allowed to be missing and these errors should be
            // acted upon on. So we don't preserve the error chain here and manually set an
            // error instead, if the file is missing.
            if fs::is_not_exist(&err) {
                return Err(errors::new("file not found"));
            }
            return Err(err);
        }
    };
    go::defer!(let _ = fd.close());

    cd.remember(&filesystem, &file, info.mod_time());

    let (_, patterns, err) = parse_ignore_file(&filesystem, &mut &*fd, &file, cd, lines_seen);
    match err {
        Some(err) => Err(err),
        None => Ok(patterns),
    }
}

pub(crate) fn parse_line(line: &str) -> Result<Vec<Pattern>, Error> {
    // We use native normalization internally, thus the patterns must match
    // that to avoid false negative matches.
    let mut line = native_unicode_norm(line);

    let mut result = ignoreresult::IGNORED;

    // Allow prefixes to be specified in any order, but only once.
    let mut seen_prefix = [false; 3];

    loop {
        if line.starts_with('!') && !seen_prefix[0] {
            seen_prefix[0] = true;
            line = line[1..].to_string();
            result = result.toggle_ignored();
        } else if line.starts_with("(?i)") && !seen_prefix[1] {
            seen_prefix[1] = true;
            result = result.with_fold_case();
            line = line[4..].to_string();
        } else if line.starts_with("(?d)") && !seen_prefix[2] {
            seen_prefix[2] = true;
            result = result.with_deletable();
            line = line[4..].to_string();
        } else {
            break;
        }
    }

    if line.is_empty() {
        return Err(parse_error(errors::new("missing pattern")));
    }

    if result.is_case_folded() {
        line = strings::to_lower(&line);
    }

    let compile = |pattern: &str| glob::compile(pattern, &['/']).map_err(parse_error);

    if let Some(rooted) = line.strip_prefix('/') {
        // Pattern is rooted in the current dir only
        let match_ = compile(rooted)?;
        return Ok(vec![Pattern {
            pattern: line,
            match_,
            result,
        }]);
    }
    if let Some(rest) = line.strip_prefix("**/") {
        // Add the pattern as is, and without **/ so it matches in current dir
        let first = Pattern {
            match_: compile(&line)?,
            pattern: line.clone(),
            result,
        };

        if rest.is_empty() {
            // Pattern was exactly "**/", already covered by patterns[0].
            return Ok(vec![first]);
        }
        let second = Pattern {
            match_: compile(rest)?,
            pattern: rest.to_string(),
            result,
        };
        return Ok(vec![first, second]);
    }
    // Path name or pattern, add it so it matches files both in
    // current directory and subdirs.
    let first = Pattern {
        match_: compile(&line)?,
        pattern: line.clone(),
        result,
    };

    let line = format!("**/{line}");
    let second = Pattern {
        match_: compile(&line)?,
        pattern: line,
        result,
    };
    Ok(vec![first, second])
}

pub(crate) fn native_unicode_norm(s: &str) -> String {
    if build::IS_DARWIN || build::IS_IOS {
        return s.nfd().collect();
    }
    s.nfc().collect()
}

/// Go's `bufio.MaxScanTokenSize`: a line must fit in a buffer this big.
const MAX_SCAN_TOKEN_SIZE: usize = 64 * 1024;

/// Go's `bufio.Scanner` with `ScanLines` over the whole reader: lines without
/// their "\n" or "\r\n", and `bufio.ErrTooLong` for a line that does not fit
/// the scanner's largest buffer.
fn scan_lines(r: &mut dyn Read) -> Result<Vec<String>, Error> {
    let mut data = Vec::new();
    r.read_to_end(&mut data).map_err(Error::from)?;

    let too_long = || errors::new("bufio.Scanner: token too long");
    let drop_cr = |b: &[u8]| -> String {
        let b = b.strip_suffix(b"\r").unwrap_or(b);
        String::from_utf8_lossy(b).into_owned()
    };

    let mut lines = Vec::new();
    let mut rest = &data[..];
    while !rest.is_empty() {
        match rest.iter().position(|&c| c == b'\n') {
            Some(i) => {
                // The line and its newline must fit in the buffer.
                if i + 1 > MAX_SCAN_TOKEN_SIZE {
                    return Err(too_long());
                }
                lines.push(drop_cr(&rest[..i]));
                rest = &rest[i + 1..];
            }
            None => {
                // The scanner sees EOF only after a read into a buffer that
                // is not yet full.
                if rest.len() >= MAX_SCAN_TOKEN_SIZE {
                    return Err(too_long());
                }
                lines.push(drop_cr(rest));
                rest = &[];
            }
        }
    }
    Ok(lines)
}

/// What Go's `parseIgnoreFile` returns: the lines read, the patterns, and the
/// error (nil slices are empty vectors).
type Parsed = (Vec<String>, Vec<Pattern>, std::option::Option<Error>);

fn parse_ignore_file(
    fs: &Arc<dyn Filesystem>,
    fd: &mut dyn Read,
    current_file: &str,
    cd: &mut dyn ChangeDetector,
    lines_seen: &mut HashSet<String>,
) -> Parsed {
    let mut patterns: Vec<Pattern> = Vec::new();

    let add_pattern = |patterns: &mut Vec<Pattern>, line: &str| -> std::option::Option<Error> {
        match parse_line(line) {
            Ok(new_patterns) => {
                patterns.extend(new_patterns);
                None
            }
            Err(err) => Some(
                errorf!(err; "invalid pattern {} in ignore file: {}", strconv::quote(line), err),
            ),
        }
    };

    let lines: Vec<String> = match scan_lines(fd) {
        Ok(lines) => lines
            .iter()
            .map(|l| strings::trim_space(l).to_string())
            .collect(),
        Err(err) => return (Vec::new(), Vec::new(), Some(err)),
    };

    let mut escape_char = DEFAULT_ESCAPE_CHAR;

    let mut escape_prefix_seen = false;
    let mut included_patterns = 0;
    for line in &lines {
        if let Some(after) = line.strip_prefix(ESCAPE_PREFIX) {
            if escape_prefix_seen {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(errors::new("mutiple #escape= lines found in ignore file")),
                );
            }

            if patterns.len() - included_patterns > 0 {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(errors::new(
                        "#escape= line found after patterns in ignore file",
                    )),
                );
            }

            escape_prefix_seen = true;
            let trimmed = strings::trim_space(after);
            if let Some(("", esc)) = trimmed.split_once('=') {
                let esc = strings::trim_space(esc);
                let mut chars = esc.chars();
                if let (Some(c), None) = (chars.next(), chars.next()) {
                    escape_char = c;
                    continue;
                }
            }

            return (
                Vec::new(),
                Vec::new(),
                Some(errors::new(format!(
                    "failed to parse #escape= line in ignore file: {}",
                    strconv::quote(line)
                ))),
            );
        }

        if lines_seen.contains(line) {
            continue;
        }
        lines_seen.insert(line.clone());
        if line.is_empty() || line.starts_with("//") {
            continue;
        }

        let mut line = line.clone();
        if escape_char != '\\' {
            // ToSlash changes backslashes to forward slashes on Windows only,
            // so we only need to do this, if escapeChar is not a backslash.
            // If escapeChar is a backslash, then the user is using forward
            // slashes for path separators, and we leave backslashes alone.
            line = filepath::to_slash(&line).to_string();
            // Replace all escapeChars with backslashes
            line = line.replace(escape_char, "\\");
            // Now restore double escapeChars to actually escape the escapeChar.
            line = line.replace("\\\\", &format!("\\{escape_char}"));
        }

        let err = if line.starts_with("#include") {
            let fields = strings::split_n(&line, " ", 2);
            let include_rel = if fields.len() == 2 {
                strings::trim_space(fields[1])
            } else {
                ""
            };
            if include_rel.is_empty() {
                Some(parse_error(errors::new(
                    "failed to parse #include line: no file?",
                )))
            } else {
                let include_file =
                    filepath::join(&[filepath::dir(current_file).as_str(), include_rel]);
                match load_parse_include_file(fs, &include_file, cd, lines_seen) {
                    Ok(include_patterns) => {
                        included_patterns += include_patterns.len();
                        patterns.extend(include_patterns);
                        None
                    }
                    // Wrap the error, as if the include does not exist, we get a
                    // IsNotExists(err) == true error, which we use to check
                    // existence of the .stignore file, and just end up assuming
                    // there is none, rather than a broken include.
                    Err(err) => Some(parse_error(
                        errorf!(err; "failed to load include file {}: {}", include_file, err),
                    )),
                }
            }
        } else if line.ends_with("/**") {
            add_pattern(&mut patterns, &line)
        } else if line.ends_with('/') {
            add_pattern(&mut patterns, &format!("{line}**"))
        } else {
            add_pattern(&mut patterns, &line)
                .or_else(|| add_pattern(&mut patterns, &format!("{line}/**")))
        };
        if let Some(err) = err {
            return (lines, Vec::new(), Some(err));
        }
    }

    (lines, patterns, None)
}

/// WriteIgnores is a convenience function to avoid code duplication
pub fn write_ignores(
    filesystem: &Arc<dyn Filesystem>,
    path: &str,
    content: &[String],
) -> Result<(), Error> {
    if content.is_empty() {
        return match filesystem.remove(path) {
            Err(err) if fs::is_not_exist(&err) => Ok(()),
            res => res,
        };
    }

    let mut fd = osutil::create_atomic_filesystem(filesystem.clone(), path)?;

    {
        let mut wr = osutil::line_endings_writer(&mut fd);
        for line in content {
            // Go's fmt.Fprintln ignores the write error; the AtomicWriter
            // keeps it and Close returns it.
            let _ = std::io::Write::write_all(&mut wr, format!("{line}\n").as_bytes());
        }
    }

    fd.close()?;
    let _ = filesystem.hide(path);

    Ok(())
}

/// Go's `modtimeCheckerKey`: Go compares the filesystem interface values, so
/// the key is the filesystem's identity (the `Arc` it is held by) and the name.
struct ModtimeCheckerKey {
    fs: Arc<dyn Filesystem>,
    name: String,
}

impl PartialEq for ModtimeCheckerKey {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.fs, &other.fs) && self.name == other.name
    }
}

impl Eq for ModtimeCheckerKey {}

impl Hash for ModtimeCheckerKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.fs) as *const () as usize).hash(state);
        self.name.hash(state);
    }
}

/// modtimeChecker is the default implementation of ChangeDetector
struct ModtimeChecker {
    modtimes: HashMap<ModtimeCheckerKey, Time>,
}

fn new_modtime_checker() -> ModtimeChecker {
    ModtimeChecker {
        modtimes: HashMap::new(),
    }
}

impl ChangeDetector for ModtimeChecker {
    fn remember(&mut self, fs: &Arc<dyn Filesystem>, name: &str, modtime: Time) {
        self.modtimes.insert(
            ModtimeCheckerKey {
                fs: fs.clone(),
                name: name.to_string(),
            },
            modtime,
        );
    }

    fn seen(&self, fs: &Arc<dyn Filesystem>, name: &str) -> bool {
        self.modtimes.contains_key(&ModtimeCheckerKey {
            fs: fs.clone(),
            name: name.to_string(),
        })
    }

    fn reset(&mut self) {
        self.modtimes = HashMap::new();
    }

    fn changed(&self) -> bool {
        for (key, modtime) in &self.modtimes {
            match key.fs.stat(&key.name) {
                Err(_) => return true,
                Ok(info) => {
                    if !info.mod_time().equal(modtime) {
                        return true;
                    }
                }
            }
        }

        false
    }
}
