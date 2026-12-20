// Conversion of lib/fs/platform_common.go.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use go::errors::Error;
use protocol::{PlatformData, UnixData};

use crate::filesystem::{Filesystem, XattrFilter};
use crate::os::{Group, User};

pub(crate) type UserCache = ValueCache<String, Option<User>>;
pub(crate) type GroupCache = ValueCache<String, Option<Group>>;

/// unixPlatformData is used on all platforms, because apart from being the
/// implementation for BasicFilesystem on Unixes it's also the implementation
/// in fakeFS.
pub(crate) fn unix_platform_data(
    fs: &dyn Filesystem,
    name: &str,
    user_cache: &UserCache,
    group_cache: &GroupCache,
    scan_ownership: bool,
    scan_xattrs: bool,
    xattr_filter: &dyn XattrFilter,
) -> Result<PlatformData, Error> {
    let mut pd = PlatformData::default();
    if scan_ownership {
        let mut ud = UnixData::default();

        let stat = fs.lstat(name)?;

        ud.uid = stat.owner();
        if let Some(user) = user_cache.lookup(&ud.uid.to_string()) {
            ud.owner_name = user.username;
        } else if ud.uid == 0 {
            // We couldn't look up a name, but UID zero should be "root". This
            // fixup works around the (unlikely) situation where the ownership
            // is 0:0 but we can't look up a name for either uid zero or gid
            // zero. If that were the case we'd return a zero PlatformData which
            // wouldn't get serialized over the wire and the other side would
            // assume a lack of ownership info...
            ud.owner_name = "root".to_string();
        }

        ud.gid = stat.group();
        if let Some(group) = group_cache.lookup(&ud.gid.to_string()) {
            ud.group_name = group.name;
        } else if ud.gid == 0 {
            ud.group_name = "root".to_string();
        }

        pd.unix = Some(ud);
    }

    if scan_xattrs {
        let xattrs = fs.get_xattr(name, xattr_filter)?;
        pd.set_xattrs(xattrs);
    }

    Ok(pd)
}

type FillFn<K, V> = Box<dyn Fn(&K) -> Result<V, Error> + Send + Sync>;

pub(crate) struct ValueCache<K, V> {
    validity: Duration,
    fill: FillFn<K, V>,

    mut_: Mutex<HashMap<K, CacheEntry<V>>>,
}

struct CacheEntry<V> {
    value: V,
    when: Instant,
}

pub(crate) fn new_value_cache<K, V>(
    validity: Duration,
    fill: impl Fn(&K) -> Result<V, Error> + Send + Sync + 'static,
) -> ValueCache<K, V> {
    ValueCache {
        validity,
        fill: Box::new(fill),
        mut_: Mutex::new(HashMap::new()),
    }
}

impl<K: Eq + Hash + Clone, V: Clone + Default> ValueCache<K, V> {
    pub(crate) fn lookup(&self, key: &K) -> V {
        let mut cache = self.mut_.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(e) = cache.get(key)
            && e.when.elapsed() < self.validity
        {
            return e.value.clone();
        }
        let value = (self.fill)(key).unwrap_or_default();
        cache.insert(
            key.clone(),
            CacheEntry {
                value: value.clone(),
                when: Instant::now(),
            },
        );
        value
    }
}
