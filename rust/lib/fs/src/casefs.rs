// Conversion of lib/fs/casefs.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error, ErrorValue};
use go::filepath;
use go::time::Time;
use lru::LruCache;
use protocol::{PlatformData, Xattr};
use unicode_normalization::UnicodeNormalization;

use crate::filesystem::{
    ERR_NOT_EXIST, Event, File, FileInfo, FileMode, Filesystem, Matcher, Usage, XattrFilter,
    canonicalize, is_not_exist,
};
use crate::folding::unicode_lowercase_normalized;
use crate::types::FilesystemType;
use crate::util::path_components;
use crate::walkfs::WalkFunc;

// How long to consider cached dirnames valid
const CASE_CACHE_TIMEOUT: Duration = Duration::from_secs(1);
const CASE_CACHE_ITEM_LIMIT: usize = 4 << 10;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CaseConflictError {
    pub given: String,
    pub real: String,
}

impl fmt::Display for CaseConflictError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "remote \"{}\" uses different upper or lowercase characters than local \"{}\"; change the casing on either side to match the other",
            self.given, self.real
        )
    }
}

impl ErrorValue for CaseConflictError {}

pub fn is_err_case_conflict(err: &Error) -> bool {
    errors::as_ref::<CaseConflictError>(err).is_some()
}

pub(crate) trait RealCaser: Send + Sync {
    fn real_case(&self, name: &str) -> Result<String, Error>;
    fn drop_cache(&self);
    fn note_added(&self, name: &str);
    fn note_removed(&self, name: &str);
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct FsKey {
    fstype: FilesystemType,
    uri: String,
    opts: String,
}

pub(crate) struct CaseFilesystemRegistry {
    case_caches: Mutex<HashMap<FsKey, Weak<CaseCache>>>,
}

fn new_fs_key(fs: &dyn Filesystem) -> FsKey {
    let mut k = FsKey {
        fstype: fs.type_(),
        uri: fs.uri(),
        opts: String::new(),
    };
    let opts = fs.options();
    if let Some((first, rest)) = opts.split_first() {
        k.opts = first.to_string();
        for o in rest {
            k.opts += "&";
            k.opts += &o.to_string();
        }
    }
    k
}

impl CaseFilesystemRegistry {
    pub(crate) fn get(&self, fs: Arc<dyn Filesystem>) -> Arc<CaseFilesystem> {
        let k = new_fs_key(&*fs);
        let mut case_caches = self.case_caches.lock().unwrap_or_else(|e| e.into_inner());
        let cache = match case_caches.get(&k).and_then(Weak::upgrade) {
            Some(cache) => cache,
            None => {
                case_caches.retain(|_, entry| entry.strong_count() > 0);
                let cache = Arc::new(new_case_cache());
                case_caches.insert(k, Arc::downgrade(&cache));
                cache
            }
        };
        drop(case_caches);
        Arc::new(CaseFilesystem {
            filesystem: fs.clone(),
            real_caser: Box::new(DefaultRealCaser { fs, cache }),
        })
    }
}

pub(crate) static GLOBAL_CASE_FILESYSTEM_REGISTRY: LazyLock<CaseFilesystemRegistry> =
    LazyLock::new(|| CaseFilesystemRegistry {
        case_caches: Mutex::new(HashMap::new()),
    });

/// OptionDetectCaseConflicts ensures that the potentially case-insensitive filesystem
/// behaves like a case-sensitive filesystem. Meaning that it takes into account
/// the real casing of a path and returns ErrCaseConflict if the given path differs
/// from the real path. It is safe to use with any filesystem, i.e. also a
/// case-sensitive one. However it will add some overhead and thus shouldn't be
/// used if the filesystem is known to already behave case-sensitively.
#[derive(Clone, Copy, Debug, Default)]
pub struct OptionDetectCaseConflicts;

impl crate::Option for OptionDetectCaseConflicts {
    fn apply(&self, fs: Arc<dyn Filesystem>) -> Arc<dyn Filesystem> {
        GLOBAL_CASE_FILESYSTEM_REGISTRY.get(fs)
    }
}

impl fmt::Display for OptionDetectCaseConflicts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("detectCaseConflicts")
    }
}

/// caseFilesystem is a BasicFilesystem with additional checks to make a
/// potentially case insensitive underlying FS behave like it's case-sensitive.
pub(crate) struct CaseFilesystem {
    filesystem: Arc<dyn Filesystem>,
    real_caser: Box<dyn RealCaser>,
}

impl Filesystem for CaseFilesystem {
    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.chmod(name, mode)
    }

    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.lchown(name, uid, gid)
    }

    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.chtimes(name, atime, mtime)
    }

    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let can = self.check_case(name)?;
        self.filesystem.mkdir(name, perm)?;
        self.note_added(&can);
        Ok(())
    }

    fn mkdir_all(&self, path: &str, perm: FileMode) -> Result<(), Error> {
        self.check_case(path)?;
        self.filesystem.mkdir_all(path, perm)?;
        self.drop_cache();
        Ok(())
    }

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let name = canonicalize(name)?;
        let stat = self.filesystem.lstat(&name)?;
        self.check_case_existing(&name)?;
        Ok(stat)
    }

    fn remove(&self, name: &str) -> Result<(), Error> {
        let can = self.check_case(name)?;
        self.filesystem.remove(name)?;
        self.note_removed(&can);
        Ok(())
    }

    fn remove_all(&self, name: &str) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.remove_all(name)?;
        self.drop_cache();
        Ok(())
    }

    fn rename(&self, oldpath: &str, newpath: &str) -> Result<(), Error> {
        let oldcan = self.check_case(oldpath)?;
        let newcan = match self.check_case(newpath) {
            Ok(newcan) => newcan,
            Err(err) => {
                // Case-only rename is ok
                match errors::as_ref::<CaseConflictError>(&err) {
                    Some(e) if e.real == oldpath => String::new(),
                    _ => return Err(err),
                }
            }
        };
        self.filesystem.rename(oldpath, newpath)?;
        self.note_removed(&oldcan);
        self.note_added(&newcan);
        Ok(())
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let name = canonicalize(name)?;
        let stat = self.filesystem.stat(&name)?;
        self.check_case_existing(&name)?;
        Ok(stat)
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        self.check_case(name)?;
        self.filesystem.dir_names(name)
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        self.check_case(name)?;
        self.filesystem.open(name)
    }

    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
        let can = self.check_case(name)?;
        let file = self.filesystem.open_file(name, flags, mode)?;
        self.note_added(&can);
        Ok(file)
    }

    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        self.check_case(name)?;
        self.filesystem.read_symlink(name)
    }

    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let can = self.check_case(name)?;
        let file = self.filesystem.create(name)?;
        self.note_added(&can);
        Ok(file)
    }

    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        let can = self.check_case(name)?;
        self.filesystem.create_symlink(target, name)?;
        self.note_added(&can);
        Ok(())
    }

    fn walk(&self, root: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error> {
        // Walking the filesystem is likely (in Syncthing's case certainly) done
        // to pick up external changes, for which caching is undesirable.
        self.drop_cache();
        self.check_case(root)?;
        self.filesystem.walk(root, walk_fn)
    }

    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        self.check_case(path)?;
        self.filesystem.watch(path, ignore, ctx, ignore_perms)
    }

    fn hide(&self, name: &str) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.hide(name)
    }

    fn unhide(&self, name: &str) -> Result<(), Error> {
        self.check_case(name)?;
        self.filesystem.unhide(name)
    }

    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        Some(self.filesystem.clone())
    }

    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        self.filesystem.glob(pattern)
    }

    fn roots(&self) -> Result<Vec<String>, Error> {
        self.filesystem.roots()
    }

    fn usage(&self, name: &str) -> Result<Usage, Error> {
        self.filesystem.usage(name)
    }

    fn type_(&self) -> FilesystemType {
        self.filesystem.type_()
    }

    fn uri(&self) -> String {
        self.filesystem.uri()
    }

    fn options(&self) -> Vec<Arc<dyn crate::Option>> {
        self.filesystem.options()
    }

    fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool {
        self.filesystem.same_file(fi1, fi2)
    }

    fn platform_data(
        &self,
        name: &str,
        with_ownership: bool,
        with_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        self.filesystem
            .platform_data(name, with_ownership, with_xattrs, xattr_filter)
    }

    fn get_xattr(&self, name: &str, xattr_filter: &dyn XattrFilter) -> Result<Vec<Xattr>, Error> {
        self.filesystem.get_xattr(name, xattr_filter)
    }

    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn XattrFilter,
    ) -> Result<(), Error> {
        self.filesystem.set_xattr(path, xattrs, xattr_filter)
    }
}

impl CaseFilesystem {
    // Go's embedded realCaser.
    pub(crate) fn real_case(&self, name: &str) -> Result<String, Error> {
        self.real_caser.real_case(name)
    }
    fn drop_cache(&self) {
        self.real_caser.drop_cache();
    }
    fn note_added(&self, name: &str) {
        self.real_caser.note_added(name);
    }
    fn note_removed(&self, name: &str) {
        self.real_caser.note_removed(name);
    }

    fn check_case(&self, name: &str) -> Result<String, Error> {
        let name = canonicalize(name)?;
        // Stat is necessary for case sensitive FS, as it's then not a conflict
        // if name is e.g. "foo" and on dir there is "Foo".
        if let Err(err) = self.filesystem.lstat(&name) {
            if is_not_exist(&err) {
                return Ok(name);
            }
            return Err(err);
        }
        self.check_case_existing(&name)
    }

    /// checkCaseExisting must only be called after successfully canonicalizing and
    /// stating the file.
    fn check_case_existing(&self, name: &str) -> Result<String, Error> {
        let mut res = self.real_case(name);
        if let Err(err) = &res
            && is_not_exist(err)
        {
            // It did exist just before -> cache is outdated, try again
            self.drop_cache();
            res = self.real_case(name);
        }
        let real_name = res?;
        // We normalize the normalization (hah!) of the strings before
        // comparing, as we don't want to treat a normalization difference as a
        // case conflict.
        if real_name.nfc().ne(name.nfc()) {
            return Err(Error::from_value(CaseConflictError {
                given: name.to_string(),
                real: real_name,
            }));
        }
        Ok(real_name)
    }
}

struct DefaultRealCaser {
    cache: Arc<CaseCache>,
    fs: Arc<dyn Filesystem>,
}

/// Go's `caseCache`: the 2Q cache and the mutex guarding the nodes in it
/// (the cache's own lock and `mut` are one lock here).
struct CaseCache {
    mut_: Mutex<TwoQueueCache<String, CaseNode>>,
}

fn new_case_cache() -> CaseCache {
    CaseCache {
        mut_: Mutex::new(TwoQueueCache::new(CASE_CACHE_ITEM_LIMIT)),
    }
}

impl RealCaser for DefaultRealCaser {
    fn real_case(&self, name: &str) -> Result<String, Error> {
        let mut real_name = ".".to_string();
        if name == real_name {
            return Ok(real_name);
        }

        let mut cache = self.cache.lock();

        for comp in path_components(name) {
            let node = get_expire_add(&mut cache, &real_name, &*self.fs);

            if let Some(err) = &node.err {
                return Err(err.clone());
            }

            // Try to find a direct or case match
            let comp = if node.children.contains(comp) {
                comp.to_string()
            } else {
                match node.lower_to_real.get(&unicode_lowercase_normalized(comp)) {
                    Some(real) => real.clone(),
                    None => return Err(ERR_NOT_EXIST.clone()),
                }
            };

            real_name = filepath::join(&[real_name.as_str(), comp.as_str()]);
        }

        Ok(real_name)
    }

    fn drop_cache(&self) {
        self.cache.lock().purge();
    }

    fn note_added(&self, canonical_name: &str) {
        self.cache.added(canonical_name);
    }

    fn note_removed(&self, canonical_name: &str) {
        self.cache.removed(canonical_name);
    }
}

impl CaseCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, TwoQueueCache<String, CaseNode>> {
        self.mut_.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// added updates the cached listing of name's parent directory to include
    /// name, dropping any cached listing for name itself.
    fn added(&self, name: &str) {
        let mut c = self.lock();

        // Remove any stale entry for the name itself, though it should already
        // have been removed by a paired noteRemoved if it existed before.
        c.remove(name);

        // Get and update parent

        let Some(node) = c.get(&filepath::dir(name)) else {
            return;
        };
        if node.err.is_some() {
            return;
        }

        let base = filepath::base(name).to_string();
        node.lower_to_real
            .insert(unicode_lowercase_normalized(&base), base.clone());
        node.children.insert(base);
    }

    /// removed updates the cached listing of name's parent directory to no longer
    /// include name, dropping any cached listing for name itself.
    fn removed(&self, name: &str) {
        let mut c = self.lock();

        // Remove the cache entry for the name itself, if it exists
        c.remove(name);

        // Get the parent and remove it from its set of children

        let dir = filepath::dir(name);
        let Some(node) = c.get(&dir) else {
            return;
        };
        if node.err.is_some() {
            return;
        }

        if node.children.len() != node.lower_to_real.len() {
            // Some entries share a lowercase form, only possible on a
            // case-sensitive filesystem. That makes precise incremental removal
            // awkward (we'd need to rebuild lowerToReal in sorted order etc),
            // so drop the listing and let it be re-read.
            c.remove(&dir);
            return;
        }

        let base = filepath::base(name);
        node.children.remove(base);
        node.lower_to_real
            .remove(&unicode_lowercase_normalized(base));
    }
}

/// getExpireAdd gets an entry for the given key. If no entry exists, or it is
/// expired a new one is created and added to the cache. The caller must hold
/// c.mut.
fn get_expire_add<'a>(
    c: &'a mut TwoQueueCache<String, CaseNode>,
    key: &str,
    fs: &dyn Filesystem,
) -> &'a CaseNode {
    let expired = match c.get(key) {
        None => true,
        Some(node) => node.expires < Instant::now(),
    };
    if expired {
        let node = new_case_node(key, fs);
        c.add(key.to_string(), node);
    }
    c.peek(key).expect("just added")
}

/// The keys to children are "real", case resolved names of the path
/// component this node represents (i.e. containing no path separator).
/// lowerToReal is a map of lowercase path components (as in UnicodeLowercase)
/// to their corresponding "real", case resolved names.
/// A node is created empty and populated using once. If an error occurs the node
/// is removed from cache and the error stored in err, such that anyone that
/// already got the node doesn't try to access the nil maps.
struct CaseNode {
    expires: Instant,
    lower_to_real: HashMap<String, String>,
    children: HashSet<String>,
    err: Option<Error>,
}

fn new_case_node(name: &str, filesystem: &dyn Filesystem) -> CaseNode {
    let dir_names = filesystem.dir_names(name);
    // Set expiry after calling DirNames in case this is super-slow
    // (e.g. dirs with many children on android)
    let mut node = CaseNode {
        expires: Instant::now() + CASE_CACHE_TIMEOUT,
        lower_to_real: HashMap::new(),
        children: HashSet::new(),
        err: None,
    };
    let dir_names = match dir_names {
        Ok(dir_names) => dir_names,
        Err(err) => {
            node.err = Some(err);
            return node;
        }
    };

    let num = dir_names.len();
    node.children = HashSet::with_capacity(num);
    node.lower_to_real = HashMap::with_capacity(num);
    let mut last_lower = String::new();
    for n in dir_names {
        let lower = unicode_lowercase_normalized(&n);
        if lower != last_lower {
            node.lower_to_real.insert(lower.clone(), n.clone());
            last_lower = lower;
        }
        node.children.insert(n);
    }

    node
}

/// hashicorp/golang-lru's `TwoQueueCache` with its default ratios, over
/// the `lru` crate's LRU lists.
pub(crate) struct TwoQueueCache<K: Hash + Eq, V> {
    size: usize,
    recent_size: usize,

    recent: LruCache<K, V>,
    frequent: LruCache<K, V>,
    recent_evict: LruCache<K, ()>,
}

// Default2QRecentRatio and Default2QGhostEntries.
const DEFAULT_2Q_RECENT_RATIO: f64 = 0.25;
const DEFAULT_2Q_GHOST_ENTRIES: f64 = 0.50;

impl<K: Hash + Eq + Clone, V> TwoQueueCache<K, V> {
    pub(crate) fn new(size: usize) -> TwoQueueCache<K, V> {
        let recent_size = (size as f64 * DEFAULT_2Q_RECENT_RATIO) as usize;
        let evict_size = (size as f64 * DEFAULT_2Q_GHOST_ENTRIES) as usize;
        let cap = |n: usize| NonZeroUsize::new(n).expect("invalid size");
        TwoQueueCache {
            size,
            recent_size,
            recent: LruCache::new(cap(size)),
            frequent: LruCache::new(cap(size)),
            recent_evict: LruCache::new(cap(evict_size)),
        }
    }

    pub(crate) fn get<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized + ToOwned<Owned = K>,
    {
        // Check if this is a frequent value
        if self.frequent.contains(key) {
            return self.frequent.get_mut(key);
        }

        // If the value is contained in recent, then we
        // promote it to frequent
        if let Some(val) = self.recent.pop(key) {
            self.frequent.push(key.to_owned(), val);
            return self.frequent.get_mut(key);
        }

        // No hit
        None
    }

    /// The entry for key without touching recency (Go's getExpireAdd keeps
    /// the node it adds, without a second Get).
    fn peek<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.frequent.contains(key) {
            return self.frequent.peek_mut(key);
        }
        self.recent.peek_mut(key)
    }

    pub(crate) fn add(&mut self, key: K, value: V) {
        // Check if the value is frequently used already,
        // and just update the value
        if self.frequent.contains(&key) {
            self.frequent.push(key, value);
            return;
        }

        // Check if the value is recently used, and promote
        // the value into the frequent list
        if self.recent.contains(&key) {
            self.recent.pop(&key);
            self.frequent.push(key, value);
            return;
        }

        // If the value was recently evicted, then insert
        // it into the frequent list
        if self.recent_evict.contains(&key) {
            self.ensure_space(true);
            self.recent_evict.pop(&key);
            self.frequent.push(key, value);
            return;
        }

        // Add to the recently seen list
        self.ensure_space(false);
        self.recent.push(key, value);
    }

    /// ensureSpace is used to ensure we have space in the cache
    fn ensure_space(&mut self, recent_evict: bool) {
        // If we have space, nothing to do
        let recent_len = self.recent.len();
        let freq_len = self.frequent.len();
        if recent_len + freq_len < self.size {
            return;
        }

        // If the recent buffer is larger than
        // the target, evict from there
        if recent_len > 0
            && (recent_len > self.recent_size || (recent_len == self.recent_size && !recent_evict))
        {
            if let Some((k, _)) = self.recent.pop_lru() {
                self.recent_evict.push(k, ());
            }
            return;
        }

        // Remove from the frequent list otherwise
        self.frequent.pop_lru();
    }

    pub(crate) fn remove<Q>(&mut self, key: &Q)
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.frequent.pop(key).is_some() {
            return;
        }
        if self.recent.pop(key).is_some() {
            return;
        }
        self.recent_evict.pop(key);
    }

    pub(crate) fn purge(&mut self) {
        self.recent.clear();
        self.frequent.clear();
        self.recent_evict.clear();
    }
}
