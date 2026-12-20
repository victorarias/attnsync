// Conversion of lib/fs/fakefs.go.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use go::chan::{self, Receiver, select};
use go::context::Context;
use go::errors::{self, Error};
use go::filepath;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::filesystem::{
    ERR_EXIST, ERR_NOT_EXIST, ERR_PATH_INVALID, ERR_WATCH_NOT_SUPPORTED, Event, File, FileInfo,
    FileMode, Filesystem, MODE_PERM, Matcher, OPT_CREATE, OPT_EXCLUSIVE, Usage, XattrFilter,
};
use crate::folding::unicode_lowercase_normalized;
use crate::mathrand::Rand;
use crate::os;
use crate::platform_common::{GroupCache, UserCache, new_value_cache, unix_platform_data};
use crate::types::FilesystemType;
use crate::walkfs::WalkFunc;

pub const FILESYSTEM_TYPE_FAKE: FilesystemType = FilesystemType(std::borrow::Cow::Borrowed("fake"));

// see readShortAt()
pub(crate) const RANDOM_BLOCK_SHIFT: i64 = 14; // 128k

/// Locks a mutex, ignoring poisoning (a panicking test thread must not wedge
/// the shared fake filesystems).
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// fakeFS is a fake filesystem for testing and benchmarking. It has the
/// following properties:
///
///   - File metadata is kept in RAM. Specifically, we remember which files and
///     directories exist, their dates, permissions and sizes. Symlinks are
///     not supported.
///
///   - File contents are generated pseudorandomly with just the file name as
///     seed. Writes are discarded, other than having the effect of increasing
///     the file size. If you only write data that you've read from a file with
///     the same name on a different fakeFS, you'll never know the difference...
///
/// - We totally ignore permissions - pretend you are root.
///
///   - The root path can contain URL query-style parameters that pre populate
///     the filesystem at creation with a certain amount of random data:
///
///     files=n    to generate n random files (default 0)
///     maxsize=n  to generate files up to a total of n MiB (default 0)
///     sizeavg=n  to set the average size of random files, in bytes (default 1<<20)
///     seed=n     to set the initial random seed (default 0)
///     insens=b   "true" makes filesystem case-insensitive Windows- or OSX-style (default false)
///     latency=d  to set the amount of time each "disk" operation takes, where d is time.ParseDuration format
///     content=true to save actual file contents instead of generating pseudorandomly; n.b. memory usage
///     nostfolder=true skip the creation of .stfolder
///     timeprecisionsecond=true Modification times are stored with only second precision
///     watch=held  Watch waits until ReleaseFakeWatch, then runs without reporting events (default: watching is unsupported)
///
/// - Two fakeFS:s pointing at the same root path see the same files.
pub(crate) struct FakeFS {
    uri: String,
    // Go's `mut`, guarding the whole tree; it holds the counters.
    mut_: Arc<Mutex<FakeFSCounters>>,
    root: EntryRef,
    insens: bool,
    with_content: bool,
    time_precision_second: bool,
    latency: Duration,
    watch_held: Option<go::sync::Done>,
    user_cache: UserCache,
    group_cache: GroupCache,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FakeFSCounters {
    pub(crate) chmod: i64,
    pub(crate) lchown: i64,
    pub(crate) chtimes: i64,
    pub(crate) create: i64,
    pub(crate) dir_names: i64,
    pub(crate) lstat: i64,
    pub(crate) mkdir: i64,
    pub(crate) mkdir_all: i64,
    pub(crate) open: i64,
    pub(crate) open_file: i64,
    pub(crate) read_symlink: i64,
    pub(crate) remove: i64,
    pub(crate) remove_all: i64,
    pub(crate) rename: i64,
}

static FAKE_FS_CACHE: LazyLock<Mutex<HashMap<String, Arc<FakeFS>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Go's `url.Parse(rootURI)` then `uri.Query()`: the query is the text
/// after the first '?' (up to a '#'), split as `url.ParseQuery` does.
fn parse_query(root_uri: &str) -> HashMap<String, Vec<String>> {
    let mut params: HashMap<String, Vec<String>> = HashMap::new();
    let without_fragment = root_uri.split_once('#').map_or(root_uri, |(a, _)| a);
    let Some((_, query)) = without_fragment.split_once('?') else {
        return params;
    };
    for pair in query.split('&') {
        if pair.is_empty() || pair.contains(';') {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let (Some(key), Some(value)) = (query_unescape(key), query_unescape(value)) else {
            continue;
        };
        params.entry(key).or_default().push(value);
    }
    params
}

/// Go's `url.QueryUnescape`; `None` where Go returns an error.
fn query_unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b.get(i + 1..i + 3)?;
                let v = u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?;
                out.push(v);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn get<'a>(params: &'a HashMap<String, Vec<String>>, key: &str) -> &'a str {
    params
        .get(key)
        .and_then(|v| v.first())
        .map_or("", String::as_str)
}

pub(crate) fn new_fake_filesystem(root_uri: &str, _: &[Arc<dyn crate::Option>]) -> Arc<FakeFS> {
    let mut cache = lock(&FAKE_FS_CACHE);

    let params = parse_query(root_uri);

    if let Some(fs) = cache.get(root_uri) {
        // Already have an fs at this path
        return fs.clone();
    }

    let files = go::strconv::atoi(get(&params, "files")).unwrap_or(0);
    let maxsize = go::strconv::atoi(get(&params, "maxsize")).unwrap_or(0);
    let mut sizeavg = go::strconv::atoi(get(&params, "sizeavg")).unwrap_or(0);
    let seed = go::strconv::atoi(get(&params, "seed")).unwrap_or(0);

    let nostfolder = get(&params, "nostfolder") == "true";

    if sizeavg == 0 {
        sizeavg = 1 << 20;
    }

    let mut fs = FakeFS {
        uri: format!("fake://{root_uri}"),
        mut_: Arc::new(Mutex::new(FakeFSCounters::default())),
        root: Arc::new(Mutex::new(FakeEntry {
            name: "/".to_string(),
            entry_type: FakeEntryType::Dir,
            mode: FileMode(0o700),
            mtime: go::time::now(),
            ..Default::default()
        })),
        insens: get(&params, "insens") == "true",
        with_content: get(&params, "content") == "true",
        time_precision_second: get(&params, "timeprecisionsecond") == "true",
        latency: Duration::ZERO,
        watch_held: (get(&params, "watch") == "held").then(go::sync::Done::new),
        user_cache: new_value_cache(Duration::from_secs(3600), |uid: &String| os::lookup_id(uid)),
        group_cache: new_value_cache(Duration::from_secs(3600), |gid: &String| {
            os::lookup_group_id(gid)
        }),
    };

    if files > 0 || maxsize > 0 {
        // Generate initial data according to specs. Operations in here
        // *look* like file I/O, but they are not. Do not worry that they
        // might fail.

        let mut rng = Rand::new(seed);
        let mut created_files = 0;
        let mut written_data: i64 = 0;
        while (files == 0 || created_files < files)
            && (maxsize == 0 || written_data >> 20 < maxsize)
        {
            let dir = filepath::join(&[
                format!("{:02x}", rng.intn(255)),
                format!("{:02x}", rng.intn(255)),
            ]);
            let file = format!("{:016x}", rng.int63());
            let _ = fs.mkdir_all(&dir, MODE_PERM);

            let path = filepath::join(&[dir.as_str(), file.as_str()]);
            let fd = fs.create(&path);
            created_files += 1;

            let fsize = sizeavg / 2 + rng.intn(sizeavg);
            if let Ok(fd) = fd {
                let _ = fd.truncate(fsize);
            }
            written_data += fsize;

            let ftime = go::time::unix(1000000000 + rng.int63n(10 * 365 * 86400), 0);
            let _ = fs.chtimes(&path, ftime, ftime);
        }
    }

    if !nostfolder {
        // Also create a default folder marker for good measure
        let _ = fs.mkdir(".stfolder", MODE_PERM);
    }

    // We only set the latency after doing the operations required to create
    // the filesystem initially.
    fs.latency = go::time::parse_duration(get(&params, "latency"))
        .ok()
        .and_then(|ns| u64::try_from(ns).ok())
        .map_or(Duration::ZERO, Duration::from_nanos);

    let fs = Arc::new(fs);
    cache.insert(root_uri.to_string(), fs.clone());
    fs
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum FakeEntryType {
    #[default]
    File,
    Dir,
    Symlink,
}

type EntryRef = Arc<Mutex<FakeEntry>>;

/// fakeEntry is an entry (file or directory) in the fake filesystem
#[derive(Debug, Default)]
struct FakeEntry {
    name: String,
    entry_type: FakeEntryType,
    dest: String, // for symlinks
    size: i64,
    mode: FileMode,
    uid: i64,
    gid: i64,
    mtime: Time,
    children: HashMap<String, EntryRef>,
    content: Option<Vec<u8>>,
}

impl FakeFS {
    fn sleep(&self) {
        std::thread::sleep(self.latency);
    }

    /// The caller holds `mut_`.
    fn entry_for_name(&self, name: &str) -> Option<EntryRef> {
        let mut name = name.to_string();
        if self.insens {
            name = unicode_lowercase_normalized(&name);
        }

        let name = filepath::to_slash(&name);
        if name == "." || name == "/" {
            return Some(self.root.clone());
        }

        let name = go::strings::trim(name, "/");
        let comps = go::strings::split(name, "/");
        let mut entry = self.root.clone();
        for (i, comp) in comps.iter().enumerate() {
            let next = {
                let e = lock(&entry);
                if e.entry_type != FakeEntryType::Dir {
                    return None;
                }
                e.children.get(*comp)?.clone()
            };
            entry = next;
            let (entry_type, dest) = {
                let e = lock(&entry);
                (e.entry_type, e.dest.clone())
            };
            if i < comps.len() - 1 && entry_type == FakeEntryType::Symlink {
                // only absolute link targets are supported, and we assume
                // lookup is Lstat-kind so we only resolve symlinks when they
                // are not the last path component.
                return self.entry_for_name(&dest);
            }
        }
        Some(entry)
    }

    fn create_(&self, name: &str) -> Result<EntryRef, Error> {
        let mut counters = lock(&self.mut_);
        counters.create += 1;
        self.sleep();

        if let Some(entry) = self.entry_for_name(name) {
            let mut e = lock(&entry);
            match e.entry_type {
                FakeEntryType::Dir => return Err(ERR_EXIST.clone()),
                FakeEntryType::Symlink => {
                    return Err(errors::new("following symlink not supported"));
                }
                FakeEntryType::File => {}
            }
            e.size = 0;
            e.mtime = go::time::now();
            e.mode = FileMode(0o666);
            e.content = None;
            if self.with_content {
                e.content = Some(Vec::new());
            }
            drop(e);
            return Ok(entry);
        }

        let dir = filepath::dir(name);
        let mut base = filepath::base(name).to_string();
        let entry = self
            .entry_for_name(&dir)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let mut new = FakeEntry {
            name: base.clone(),
            mode: FileMode(0o666),
            mtime: go::time::now(),
            ..Default::default()
        };

        if self.insens {
            base = unicode_lowercase_normalized(&base);
        }

        if self.with_content {
            new.content = Some(Vec::new());
        }

        let new = Arc::new(Mutex::new(new));
        lock(&entry).children.insert(base, new.clone());
        Ok(new)
    }

    fn new_file(&self, entry: EntryRef, presented_name: String) -> Arc<dyn File> {
        Arc::new(FakeFile {
            fake_entry: entry,
            mut_: self.mut_.clone(),
            state: Mutex::new(FakeFileState::default()),
            presented_name,
        })
    }
}

impl Filesystem for FakeFS {
    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.chmod += 1;
        self.sleep();
        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        lock(&entry).mode = mode;
        Ok(())
    }

    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.lchown += 1;
        self.sleep();
        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let mut e = lock(&entry);
        e.uid = go::strconv::atoi(uid).unwrap_or(0);
        e.gid = go::strconv::atoi(gid).unwrap_or(0);
        Ok(())
    }

    fn chtimes(&self, name: &str, _: Time, mtime: Time) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.chtimes += 1;
        self.sleep();
        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let mut mtime = mtime;
        if self.time_precision_second {
            mtime = mtime.truncate(Duration::from_secs(1));
        }
        lock(&entry).mtime = mtime;
        Ok(())
    }

    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let entry = self.create_(name)?;
        if self.insens {
            return Ok(self.new_file(entry, filepath::base(name).to_string()));
        }
        Ok(self.new_file(entry, String::new()))
    }

    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        let entry = self.create_(name)?;
        let mut e = lock(&entry);
        e.entry_type = FakeEntryType::Symlink;
        e.dest = target.to_string();
        Ok(())
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        let mut counters = lock(&self.mut_);
        counters.dir_names += 1;
        self.sleep();

        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;

        let e = lock(&entry);
        let mut names = Vec::with_capacity(e.children.len());
        for child in e.children.values() {
            names.push(lock(child).name.clone());
        }

        Ok(names)
    }

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let mut counters = lock(&self.mut_);
        counters.lstat += 1;
        self.sleep();

        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;

        let mut info = FakeFileInfo::from(&*lock(&entry));
        if self.insens {
            info.name = filepath::base(name).to_string();
        }

        Ok(Arc::new(info))
    }

    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.mkdir += 1;
        self.sleep();

        let dir = filepath::dir(name);
        let base = filepath::base(name).to_string();
        let entry = self.entry_for_name(&dir);
        let mut key = base.clone();

        let entry = entry.ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let mut e = lock(&entry);
        if e.entry_type != FakeEntryType::Dir {
            return Err(ERR_EXIST.clone());
        }
        if self.insens {
            key = unicode_lowercase_normalized(&key);
        }
        if e.children.contains_key(&key) {
            return Err(ERR_EXIST.clone());
        }

        e.children.insert(
            key,
            Arc::new(Mutex::new(FakeEntry {
                name: base,
                entry_type: FakeEntryType::Dir,
                mode: perm,
                mtime: go::time::now(),
                ..Default::default()
            })),
        );
        Ok(())
    }

    fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.mkdir_all += 1;
        self.sleep();

        let name = filepath::to_slash(name);
        let name = go::strings::trim(name, "/");
        let comps = go::strings::split(name, "/");
        let mut entry = self.root.clone();
        for comp in comps {
            let mut key = comp.to_string();
            if self.insens {
                key = unicode_lowercase_normalized(&key);
            }

            let next = {
                let mut e = lock(&entry);
                match e.children.get(&key) {
                    None => {
                        let new = Arc::new(Mutex::new(FakeEntry {
                            name: comp.to_string(),
                            entry_type: FakeEntryType::Dir,
                            mode: perm,
                            mtime: go::time::now(),
                            ..Default::default()
                        }));
                        e.children.insert(key, new.clone());
                        new
                    }
                    Some(next) => {
                        if lock(next).entry_type != FakeEntryType::Dir {
                            return Err(errors::new("not a directory"));
                        }
                        next.clone()
                    }
                }
            };

            entry = next;
        }
        Ok(())
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let mut counters = lock(&self.mut_);
        counters.open += 1;
        self.sleep();

        let entry = match self.entry_for_name(name) {
            Some(entry) if lock(&entry).entry_type == FakeEntryType::File => entry,
            _ => return Err(ERR_NOT_EXIST.clone()),
        };

        if self.insens {
            return Ok(self.new_file(entry, filepath::base(name).to_string()));
        }
        Ok(self.new_file(entry, String::new()))
    }

    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
        if flags & OPT_CREATE == 0 {
            return self.open(name);
        }

        let mut counters = lock(&self.mut_);
        counters.open_file += 1;
        self.sleep();

        let dir = filepath::dir(name);
        let base = filepath::base(name).to_string();
        let entry = self.entry_for_name(&dir);
        let mut key = base.clone();

        let entry = entry.ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let mut e = lock(&entry);
        if e.entry_type != FakeEntryType::Dir {
            return Err(errors::new("not a directory"));
        }

        if self.insens {
            key = unicode_lowercase_normalized(&key);
        }
        if flags & OPT_EXCLUSIVE != 0 && e.children.contains_key(&key) {
            return Err(ERR_EXIST.clone());
        }

        let mut new_entry = FakeEntry {
            name: base,
            mode,
            mtime: go::time::now(),
            ..Default::default()
        };
        if self.with_content {
            new_entry.content = Some(Vec::new());
        }

        let new_entry = Arc::new(Mutex::new(new_entry));
        e.children.insert(key, new_entry.clone());
        drop(e);
        Ok(self.new_file(new_entry, String::new()))
    }

    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        let mut counters = lock(&self.mut_);
        counters.read_symlink += 1;
        self.sleep();

        let entry = self
            .entry_for_name(name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        let e = lock(&entry);
        if e.entry_type != FakeEntryType::Symlink {
            return Err(errors::new("not a symlink"));
        }
        Ok(e.dest.clone())
    }

    fn remove(&self, name: &str) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.remove += 1;
        self.sleep();

        let mut name = name.to_string();
        if self.insens {
            name = unicode_lowercase_normalized(&name);
        }

        let entry = self
            .entry_for_name(&name)
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;
        if !lock(&entry).children.is_empty() {
            return Err(errors::new("not empty"));
        }

        if let Some(entry) = self.entry_for_name(&filepath::dir(&name)) {
            lock(&entry).children.remove(filepath::base(&name));
        }
        Ok(())
    }

    fn remove_all(&self, name: &str) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.remove_all += 1;
        self.sleep();

        let mut name = name.to_string();
        if self.insens {
            name = unicode_lowercase_normalized(&name);
        }

        let Some(entry) = self.entry_for_name(&filepath::dir(&name)) else {
            return Ok(()); // all tested real systems exhibit this behaviour
        };

        // RemoveAll is easy when the file system uses garbage collection under
        // the hood... We even get the correct semantics for open fd:s for free.
        lock(&entry).children.remove(filepath::base(&name));
        Ok(())
    }

    fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error> {
        let mut counters = lock(&self.mut_);
        counters.rename += 1;
        self.sleep();

        let mut old_key = filepath::base(oldname).to_string();
        let mut new_key = filepath::base(newname).to_string();

        if self.insens {
            old_key = unicode_lowercase_normalized(&old_key);
            new_key = unicode_lowercase_normalized(&new_key);
        }

        let p0 = self
            .entry_for_name(&filepath::dir(oldname))
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;

        let entry = lock(&p0)
            .children
            .get(&old_key)
            .cloned()
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;

        let p1 = self
            .entry_for_name(&filepath::dir(newname))
            .ok_or_else(|| ERR_NOT_EXIST.clone())?;

        let dst = lock(&p1).children.get(&new_key).cloned();
        if let Some(dst) = dst {
            if self.insens && new_key == old_key {
                // case-only in-place rename
                lock(&entry).name = filepath::base(newname).to_string();
                return Ok(());
            }

            if lock(&dst).entry_type == FakeEntryType::Dir {
                return Err(errors::new("is a directory"));
            }
        }

        lock(&p1).children.insert(new_key, entry.clone());
        lock(&entry).name = filepath::base(newname).to_string();

        lock(&p0).children.remove(&old_key);

        Ok(())
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        self.lstat(name)
    }

    fn walk(&self, _: &str, _: &mut WalkFunc<'_>) -> Result<(), Error> {
        Err(errors::new("not implemented"))
    }

    fn watch(
        &self,
        _: &str,
        _: Arc<dyn Matcher>,
        ctx: &Context,
        _: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        let Some(watch_held) = &self.watch_held else {
            return Err(ERR_WATCH_NOT_SUPPORTED.clone());
        };
        select! {
            recv(watch_held.chan()) -> _ => {}
            recv(ctx.done()) -> _ => {
                return Err(ctx.err().expect("done context has an error"));
            }
        }
        // Go returns fresh channels nothing sends on or closes.
        Ok((chan::never(), chan::never()))
    }

    fn hide(&self, _: &str) -> Result<(), Error> {
        Ok(())
    }

    fn unhide(&self, _: &str) -> Result<(), Error> {
        Ok(())
    }

    fn get_xattr(&self, _: &str, _: &dyn XattrFilter) -> Result<Vec<Xattr>, Error> {
        Ok(Vec::new())
    }

    fn set_xattr(&self, _: &str, _: &[Xattr], _: &dyn XattrFilter) -> Result<(), Error> {
        Ok(())
    }

    /// A basic glob-implementation that should be able to handle
    /// simple test cases.
    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        let dir = filepath::dir(pattern);
        let file = filepath::base(pattern);
        if self.lstat(&dir).is_err() {
            return Err(ERR_PATH_INVALID.clone());
        }

        let mut matches = Vec::new();
        let names = self.dir_names(&dir)?;

        for n in names {
            if filepath::is_match(file, &n)? {
                matches.push(filepath::join(&[dir.as_str(), n.as_str()]));
            }
        }
        Ok(matches)
    }

    fn roots(&self) -> Result<Vec<String>, Error> {
        Ok(vec!["/".to_string()])
    }

    fn usage(&self, _: &str) -> Result<Usage, Error> {
        Err(errors::new("not implemented"))
    }

    fn type_(&self) -> FilesystemType {
        FILESYSTEM_TYPE_FAKE
    }

    fn uri(&self) -> String {
        self.uri.clone()
    }

    fn options(&self) -> Vec<Arc<dyn crate::Option>> {
        Vec::new()
    }

    fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool {
        // BUG: real systems base file sameness on path, inodes, etc
        // we try our best, but FileInfo just doesn't have enough data
        // so there be false positives, especially on Windows
        // where ModTime is not that precise
        let ok = if self.insens {
            unicode_lowercase_normalized(fi1.name()) == unicode_lowercase_normalized(fi2.name())
        } else {
            fi1.name() == fi2.name()
        };

        ok && fi1.mod_time().equal(&fi2.mod_time())
            && fi1.mode() == fi2.mode()
            && fi1.is_dir() == fi2.is_dir()
            && fi1.is_regular() == fi2.is_regular()
            && fi1.is_symlink() == fi2.is_symlink()
            && fi1.owner() == fi2.owner()
            && fi1.group() == fi2.group()
    }

    fn platform_data(
        &self,
        name: &str,
        scan_ownership: bool,
        scan_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        unix_platform_data(
            self,
            name,
            &self.user_cache,
            &self.group_cache,
            scan_ownership,
            scan_xattrs,
            xattr_filter,
        )
    }

    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        None
    }
}

/// ReleaseFakeWatch lets the watches of the fake filesystem at rootURI, which
/// was created with watch=held, start.
pub fn release_fake_watch(root_uri: &str) {
    let fs = lock(&FAKE_FS_CACHE).get(root_uri).cloned();
    fs.expect("no fake filesystem at this root")
        .watch_held
        .as_ref()
        .expect("close of nil channel")
        .close();
}

/// fakeFile is the representation of an open file. We don't care if it's
/// opened for reading or writing, it's all good.
struct FakeFile {
    fake_entry: EntryRef,

    mut_: Arc<Mutex<FakeFSCounters>>,
    state: Mutex<FakeFileState>,
    presented_name: String, // present (i.e. != "") on insensitive fs only
}

#[derive(Default)]
struct FakeFileState {
    rng: Option<Rand>,
    seed: i64,
    offset: i64,
    seed_offs: i64,
}

/// Go's 64-bit FNV-1 hash (`hash/fnv.New64`).
fn fnv64(data: &[u8]) -> u64 {
    let mut hash: u64 = 14695981039346656037;
    for &b in data {
        hash = hash.wrapping_mul(1099511628211);
        hash ^= u64::from(b);
    }
    hash
}

impl FakeFile {
    /// The caller holds `mut_`.
    fn read_short_at(
        &self,
        st: &mut FakeFileState,
        p: &mut [u8],
        offs: i64,
    ) -> Result<usize, Error> {
        // Here be a certain amount of magic... We want to return pseudorandom,
        // predictable data so that a read from the same offset in the same file
        // always returns the same data. But the RNG is a stream, and reads can
        // be random.
        //
        // We split the file into "blocks" numbered by "seedNo", where each
        // block becomes an instantiation of the RNG, seeded with the hash of
        // the file number plus the seedNo (block number). We keep the RNG
        // around in the hope that the next read will be sequential to this one
        // and we can continue reading from the same RNG.
        //
        // When that's not the case we create a new RNG for the block we are in,
        // read as many bytes from it as necessary to get to the right offset,
        // and then serve the read from there. We limit the length of the read
        // to the end of the block, as another RNG needs to be created to serve
        // the next block.
        //
        // The size of the blocks are a matter of taste... Larger blocks give
        // better performance for sequential reads, but worse for random reads
        // as we often need to generate and throw away a lot of data at the
        // start of the block to serve a given read. 128 KiB blocks fit
        // reasonably well with the type of IO Syncthing tends to do.

        let e = lock(&self.fake_entry);
        if e.entry_type == FakeEntryType::Dir {
            return Err(errors::new("is a directory"));
        }

        if offs >= e.size {
            return Err(errors::EOF.clone());
        }

        if let Some(content) = &e.content {
            let src = &content[offs as usize..];
            let n = p.len().min(src.len());
            p[..n].copy_from_slice(&src[..n]);
            st.offset = offs + n as i64;
            return Ok(n);
        }

        // Lazily calculate our main seed, a simple 64 bit FNV hash our file
        // name.
        if st.seed == 0 {
            st.seed = fnv64(e.name.as_bytes()) as i64;
        }

        // Check whether the read is a continuation of an RNG we already have or
        // we need to set up a new one.
        let seed_no = offs >> RANDOM_BLOCK_SHIFT;
        let min_offs = seed_no << RANDOM_BLOCK_SHIFT;
        let next_block_offs = (seed_no + 1) << RANDOM_BLOCK_SHIFT;
        if st.rng.is_none() || st.offset != offs || seed_no != st.seed_offs {
            // This is not a straight read continuing from a previous one
            let mut rng = Rand::new(st.seed.wrapping_add(seed_no));

            // If the read is not at the start of the block, discard data
            // accordingly.
            let mut diff = offs - min_offs;
            let mut discard = [0u8; 32 << 10];
            while diff > 0 {
                let n = diff.min(discard.len() as i64) as usize;
                rng.read(&mut discard[..n]);
                diff -= n as i64;
            }
            st.rng = Some(rng);

            st.offset = offs;
            st.seed_offs = seed_no;
        }

        let mut size = p.len() as i64;

        // Don't read past the end of the file
        if offs + size > e.size {
            size = e.size - offs;
        }

        // Don't read across the block boundary
        if offs + size > next_block_offs {
            size = next_block_offs - offs;
        }

        st.offset += size;
        let rng = st.rng.as_mut().expect("set above");
        Ok(rng.read(&mut p[..size as usize]))
    }
}

impl File for FakeFile {
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }

    fn read(&self, p: &mut [u8]) -> Result<usize, Error> {
        let _guard = lock(&self.mut_);
        let mut st = lock(&self.state);
        let offset = st.offset;
        self.read_short_at(&mut st, p, offset)
    }

    fn read_at(&self, p: &mut [u8], offs: i64) -> Result<usize, Error> {
        let _guard = lock(&self.mut_);
        let mut st = lock(&self.state);

        // ReadAt is spec:ed to always read a full block unless EOF or failure,
        // so we must loop. It's also not supposed to affect the seek position,
        // but that would make things annoying or inefficient in terms of
        // generating the appropriate RNG etc so I ignore that. In practice we
        // currently don't depend on that aspect of it...

        let mut read = 0;
        loop {
            let n = self.read_short_at(&mut st, &mut p[read..], offs + read as i64)?;
            read += n;
            if read == p.len() {
                return Ok(read);
            }
        }
    }

    fn seek(&self, pos: SeekFrom) -> Result<i64, Error> {
        let _guard = lock(&self.mut_);
        let mut st = lock(&self.state);
        let e = lock(&self.fake_entry);

        if e.entry_type == FakeEntryType::Dir {
            return Err(errors::new("is a directory"));
        }

        st.rng = None;

        match pos {
            SeekFrom::Current(offset) => st.offset += offset,
            SeekFrom::End(offset) => st.offset = e.size - offset,
            SeekFrom::Start(offset) => st.offset = offset as i64,
        }
        if st.offset < 0 {
            st.offset = 0;
            return Err(errors::new("seek before start"));
        }
        if st.offset > e.size {
            st.offset = e.size;
            return Err(errors::EOF.clone());
        }
        Ok(st.offset)
    }

    fn write(&self, p: &[u8]) -> Result<usize, Error> {
        let offs = {
            let _guard = lock(&self.mut_);
            lock(&self.state).offset
        };
        self.write_at(p, offs)
    }

    fn write_at(&self, p: &[u8], off: i64) -> Result<usize, Error> {
        let _guard = lock(&self.mut_);
        let mut st = lock(&self.state);
        let mut e = lock(&self.fake_entry);

        if e.entry_type == FakeEntryType::Dir {
            return Err(errors::new("is a directory"));
        }

        if let Some(content) = &mut e.content {
            let end = off as usize + p.len();
            if content.len() < end {
                content.resize(end, 0);
            }
            content[off as usize..end].copy_from_slice(p);
        }

        st.rng = None;
        st.offset = off + p.len() as i64;
        if st.offset > e.size {
            e.size = st.offset;
        }
        Ok(p.len())
    }

    fn name(&self) -> String {
        if !self.presented_name.is_empty() {
            return self.presented_name.clone();
        }
        let _guard = lock(&self.mut_);
        lock(&self.fake_entry).name.clone()
    }

    fn truncate(&self, size: i64) -> Result<(), Error> {
        let _guard = lock(&self.mut_);
        let mut st = lock(&self.state);
        let mut e = lock(&self.fake_entry);

        if let Some(content) = &mut e.content {
            content.resize(size as usize, 0);
        }
        st.rng = None;
        e.size = size;
        if st.offset > size {
            st.offset = size;
        }
        Ok(())
    }

    fn stat(&self) -> Result<Arc<dyn FileInfo>, Error> {
        let mut info = {
            let _guard = lock(&self.mut_);
            FakeFileInfo::from(&*lock(&self.fake_entry))
        };
        if !self.presented_name.is_empty() {
            info.name = self.presented_name.clone();
        }

        Ok(Arc::new(info))
    }

    fn sync(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// fakeFileInfo is the stat result: a copy of the entry's fields (Go copies
/// the whole struct; the children and content are not part of it).
#[derive(Clone, Debug)]
struct FakeFileInfo {
    name: String,
    entry_type: FakeEntryType,
    size: i64,
    mode: FileMode,
    uid: i64,
    gid: i64,
    mtime: Time,
}

impl From<&FakeEntry> for FakeFileInfo {
    fn from(e: &FakeEntry) -> FakeFileInfo {
        FakeFileInfo {
            name: e.name.clone(),
            entry_type: e.entry_type,
            size: e.size,
            mode: e.mode,
            uid: e.uid,
            gid: e.gid,
            mtime: e.mtime,
        }
    }
}

impl FileInfo for FakeFileInfo {
    fn name(&self) -> &str {
        &self.name
    }

    fn mode(&self) -> FileMode {
        self.mode
    }

    fn size(&self) -> i64 {
        self.size
    }

    fn mod_time(&self) -> Time {
        self.mtime
    }

    fn is_dir(&self) -> bool {
        self.entry_type == FakeEntryType::Dir
    }

    fn is_regular(&self) -> bool {
        self.entry_type == FakeEntryType::File
    }

    fn is_symlink(&self) -> bool {
        self.entry_type == FakeEntryType::Symlink
    }

    fn owner(&self) -> i64 {
        self.uid
    }

    fn group(&self) -> i64 {
        self.gid
    }

    fn sys(&self) -> Option<&dyn std::any::Any> {
        None
    }
}
