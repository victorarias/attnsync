// Conversion of lib/scanner/walk.go.

use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use fs::{FileInfo, Filesystem};
use go::chan::{Receiver, Sender, bounded, select, tick};
use go::context::Context;
use go::errors::{self, Error};
use go::sync::Done;
use go::{errorf, filepath};
use protocol::{FlagLocal, ShortID};
use unicode_normalization::UnicodeNormalization;

use crate::blockqueue::new_parallel_hasher;
use crate::blocks::Counter;

#[derive(Clone, Default)]
pub struct Config {
    pub logger: Option<go::slog::Logger>,
    /// Folder for which the walker has been created
    pub folder: String,
    /// Limit walking to these paths within Dir, or no limit if Sub is empty
    pub subs: Vec<String>,
    /// If Matcher is not nil, it is used to identify files to ignore which were specified by the user.
    pub matcher: Option<Arc<ignore::Matcher>>,
    /// Number of hours to keep temporary files for
    pub temp_lifetime: Duration,
    /// If CurrentFiler is not nil, it is queried for the current file before rescanning.
    pub current_filer: Option<Arc<dyn CurrentFiler>>,
    /// The Filesystem provides an abstraction on top of the actual filesystem.
    pub filesystem: Option<Arc<dyn Filesystem>>,
    /// If IgnorePerms is true, changes to permission bits will not be
    /// detected.
    pub ignore_perms: bool,
    /// When AutoNormalize is set, file names that are in UTF8 but incorrect
    /// normalization form will be corrected.
    pub auto_normalize: bool,
    /// Number of routines to use for hashing
    pub hashers: i64,
    /// Our vector clock id
    pub short_id: ShortID,
    /// Optional progress tick interval which defines how often FolderScanProgress
    /// events are emitted. Negative number means disabled.
    pub progress_tick_interval_s: i64,
    /// Local flags to set on scanned files
    pub local_flags: FlagLocal,
    /// Modification time is to be considered unchanged if the difference is lower.
    pub mod_time_window: Duration,
    /// Event logger to which the scan progress events are sent
    pub event_logger: Option<Arc<dyn events::Logger>>,
    /// If ScanOwnership is true, we pick up ownership information on files while scanning.
    pub scan_ownership: bool,
    /// If ScanXattrs is true, we pick up extended attributes on files while scanning.
    pub scan_xattrs: bool,
    /// Filter for extended attributes
    pub xattr_filter: Option<Arc<dyn XattrFilter>>,
}

pub trait CurrentFiler: Send + Sync {
    /// CurrentFile returns the file as seen at last scan.
    fn current_file(&self, name: &str) -> Option<protocol::FileInfo>;
}

/// Go declares its own interface with fs.XattrFilter's methods; Rust's
/// traits are nominal, so the scanner takes fs's.
pub use fs::XattrFilter;

#[derive(Clone, Debug, Default)]
pub struct ScanResult {
    pub file: protocol::FileInfo,
    pub err: Option<Error>,
    pub path: String, // to be set in case Err != nil and File == nil
}

pub fn walk(ctx: &Context, cfg: Config) -> Receiver<ScanResult> {
    new_walker(cfg).walk(ctx)
}

pub fn walk_without_hashing(ctx: &Context, cfg: Config) -> Receiver<ScanResult> {
    new_walker(cfg).walk_without_hashing(ctx)
}

fn new_walker(cfg: Config) -> Walker {
    let mut w = Walker { config: cfg };

    if w.config.current_filer.is_none() {
        w.config.current_filer = Some(Arc::new(NoCurrentFiler));
    }
    let Some(filesystem) = &w.config.filesystem else {
        panic!("no filesystem specified");
    };
    if w.config.matcher.is_none() {
        w.config.matcher = Some(ignore::new(filesystem.clone(), Vec::new()));
    }

    w
}

static ERR_UTF8_INVALID: LazyLock<Error> =
    LazyLock::new(|| errors::new("item is not in UTF8 encoding"));
static ERR_UTF8_NORMALIZATION: LazyLock<Error> =
    LazyLock::new(|| errors::new("item is not in the correct UTF8 normalization form"));
static ERR_UTF8_CONFLICT: LazyLock<Error> =
    LazyLock::new(|| errors::new("item has UTF8 encoding conflict with another item"));

pub(crate) struct Walker {
    pub(crate) config: Config,
}

/// Go's `%v` of a `[]string`.
fn fmt_list(v: &[String]) -> String {
    format!("[{}]", v.join(" "))
}

impl Walker {
    fn l(&self) -> slogutil::Adapter {
        slogutil::adapter(self.config.logger.as_ref())
    }

    fn filesystem(&self) -> &Arc<dyn Filesystem> {
        self.config.filesystem.as_ref().expect("nil Filesystem")
    }

    fn matcher(&self) -> &Arc<ignore::Matcher> {
        self.config.matcher.as_ref().expect("nil Matcher")
    }

    fn current_filer(&self) -> &Arc<dyn CurrentFiler> {
        self.config
            .current_filer
            .as_ref()
            .expect("nil CurrentFiler")
    }

    fn event_logger(&self) -> &Arc<dyn events::Logger> {
        self.config.event_logger.as_ref().expect("nil EventLogger")
    }

    fn matcher_string(&self) -> String {
        match &self.config.matcher {
            Some(m) => m.to_string(),
            None => "<nil>".to_string(),
        }
    }

    /// Walk returns the list of files found in the local folder by scanning the
    /// file system. Files are blockwise hashed.
    fn walk(mut self, ctx: &Context) -> Receiver<ScanResult> {
        self.l().debugln(&[
            &self,
            &"Walk",
            &fmt_list(&self.config.subs),
            &self.matcher_string(),
        ]);

        let (to_hash_tx, to_hash_rx) = bounded::<protocol::FileInfo>(0);
        let (finished_tx, finished_rx) = bounded::<ScanResult>(0);

        // Defaults to every 2 seconds.
        if self.config.progress_tick_interval_s == 0 {
            self.config.progress_tick_interval_s = 2;
        }
        let w = Arc::new(self);

        // A routine which walks the filesystem tree, and sends files which have
        // been modified to the counter routine.
        {
            let w = w.clone();
            let ctx = ctx.clone();
            let finished_tx = finished_tx.clone();
            spawn("scanner walk", move || {
                w.scan(&ctx, to_hash_tx, finished_tx)
            });
        }

        // We're not required to emit scan progress events, just kick off hashers,
        // and feed inputs directly from the walker.
        if w.config.progress_tick_interval_s < 0 {
            new_parallel_hasher(
                ctx,
                w.filesystem().clone(),
                w.config.hashers,
                finished_tx,
                to_hash_rx,
                None,
                None,
            );
            return finished_rx;
        }

        // We need to emit progress events, hence we create a routine which buffers
        // the list of files to be hashed, counts the total number of
        // bytes to hash, and once no more files need to be hashed (chan gets closed),
        // start a routine which periodically emits FolderScanProgress events,
        // until a stop signal is sent by the parallel hasher.
        // Parallel hasher is stopped by this routine when we close the channel over
        // which it receives the files we ask it to hash.
        let ctx = ctx.clone();
        spawn("scanner progress", move || {
            let mut files_to_hash = Vec::new();
            let mut total: i64 = 1;

            for file in to_hash_rx.iter() {
                total += file.size;
                files_to_hash.push(file);
            }

            if files_to_hash.is_empty() {
                drop(finished_tx);
                return;
            }

            let (real_to_hash_tx, real_to_hash_rx) = bounded::<protocol::FileInfo>(0);
            let done = Arc::new(Done::new());
            let progress = new_byte_counter();

            new_parallel_hasher(
                &ctx,
                w.filesystem().clone(),
                w.config.hashers,
                finished_tx,
                real_to_hash_rx,
                Some(progress.clone() as Arc<dyn Counter>),
                Some(done.clone()),
            );

            // A routine which actually emits the FolderScanProgress events
            // every w.ProgressTicker ticks, until the hasher routines terminate.
            {
                let w = w.clone();
                let ctx = ctx.clone();
                spawn("scanner progress events", move || {
                    go::defer!(progress.close());

                    let emit_progress_event = || {
                        let current = progress.total();
                        let rate = progress.rate();
                        w.l().debugf(format_args!(
                            "{}: Walk {} {} current progress {}/{} at {:.1} MiB/s ({}%)",
                            w,
                            w.config.folder,
                            fmt_list(&w.config.subs),
                            current,
                            total,
                            rate / 1024.0 / 1024.0,
                            current * 100 / total
                        ));
                        w.event_logger().log(
                            events::FOLDER_SCAN_PROGRESS,
                            events::data(serde_json::json!({
                                "folder": w.config.folder,
                                "current": current,
                                "total": total,
                                "rate": rate, // bytes per second
                            })),
                        );
                    };

                    let ticker = tick(Duration::from_secs(
                        w.config.progress_tick_interval_s as u64,
                    ));
                    loop {
                        select! {
                            recv(done.chan()) -> _ => {
                                emit_progress_event();
                                w.l().debugln(&[&w, &"Walk progress done", &w.config.folder, &fmt_list(&w.config.subs), &w.matcher_string()]);
                                return;
                            }
                            recv(ticker) -> _ => emit_progress_event(),
                            recv(ctx.done()) -> _ => return,
                        }
                    }
                });
            }

            for file in files_to_hash {
                w.l().debugln(&[&w, &"real to hash:", &file.name]);
                select! {
                    send(real_to_hash_tx, file) -> _ => {}
                    recv(ctx.done()) -> _ => break,
                }
            }
            drop(real_to_hash_tx);
        });

        finished_rx
    }

    fn walk_without_hashing(self, ctx: &Context) -> Receiver<ScanResult> {
        self.l().debugln(&[
            &self,
            &"Walk without hashing",
            &fmt_list(&self.config.subs),
            &self.matcher_string(),
        ]);

        let (to_hash_tx, to_hash_rx) = bounded::<protocol::FileInfo>(0);
        let (finished_tx, finished_rx) = bounded::<ScanResult>(0);

        // A routine which walks the filesystem tree, and sends files which have
        // been modified to the counter routine.
        let w = Arc::new(self);
        {
            let ctx = ctx.clone();
            let finished_tx = finished_tx.clone();
            spawn("scanner walk", move || {
                w.scan(&ctx, to_hash_tx, finished_tx)
            });
        }

        spawn("scanner forward", move || {
            for file in to_hash_rx.iter() {
                // Go blocks forever once nobody receives; here the send fails.
                let _ = finished_tx.send(ScanResult {
                    file,
                    ..Default::default()
                });
            }
        });

        finished_rx
    }

    fn scan(
        &self,
        ctx: &Context,
        to_hash_chan: Sender<protocol::FileInfo>,
        finished_chan: Sender<ScanResult>,
    ) {
        let mut hash_files = self.walk_and_hash_files(ctx, to_hash_chan, finished_chan);
        let logger = slogutil::logger(self.config.logger.as_ref());
        if self.config.subs.is_empty() {
            let res = self.filesystem().walk(".", &mut hash_files);
            if let Err(err) = res
                && is_warnable_error(Some(&err))
            {
                self.event_logger().log(
                    events::FAILURE,
                    events::data(WALK_FAILURE_EVENT_DESC.to_string()),
                );
                logger.error_context(
                    ctx,
                    "Aborted scan due to an unexpected error",
                    &[slogutil::error(&err)],
                );
            }
        } else {
            for sub in &self.config.subs {
                if osutil::traverses_symlink(&**self.filesystem(), &filepath::dir(sub)).is_err() {
                    self.l().debugf(format_args!(
                        "{self}: Skip walking {sub} as it is below a symlink"
                    ));
                    continue;
                }
                let res = self.filesystem().walk(sub, &mut hash_files);
                if let Err(err) = res
                    && is_warnable_error(Some(&err))
                {
                    self.event_logger().log(
                        events::FAILURE,
                        events::data(WALK_FAILURE_EVENT_DESC.to_string()),
                    );
                    logger.error_context(
                        ctx,
                        "Aborted scan due to an unexpected error",
                        &[slogutil::file_path(sub), slogutil::error(&err)],
                    );
                }
            }
        }
        // close(toHashChan): the walk function holds the sender.
        drop(hash_files);
    }
}

const WALK_FAILURE_EVENT_DESC: &str = "Unexpected error while walking the filesystem during scan";

/// isWarnableError returns true if err is a kind of error we should warn
/// about receiving from the folder walk.
fn is_warnable_error(err: Option<&Error>) -> bool {
    match err {
        None => false,
        // intentional skip
        Some(err) if errors::is(err, &fs::SKIP_DIR) => false,
        // folder restarting
        Some(err) if errors::is(err, &go::context::CANCELED) => false,
        // sudden does-not-exist is fine for deleted files, deleted folder
        // root triggers health check error instead
        Some(err) if fs::is_not_exist(err) => false,
        Some(_) => true,
    }
}

/// Go's `fs.WalkFunc` that `walkAndHashFiles` returns.
pub(crate) type WalkFn<'a> =
    Box<dyn FnMut(&str, Option<Arc<dyn FileInfo>>, Option<Error>) -> Result<(), Error> + 'a>;

impl Walker {
    pub(crate) fn walk_and_hash_files<'a>(
        &'a self,
        ctx: &Context,
        to_hash_chan: Sender<protocol::FileInfo>,
        finished_chan: Sender<ScanResult>,
    ) -> WalkFn<'a> {
        let ctx = ctx.clone();
        let now = go::time::now();
        let mut ignored_parent = String::new();

        Box::new(
            move |path: &str,
                  info: Option<Arc<dyn FileInfo>>,
                  err: Option<Error>|
                  -> Result<(), Error> {
                if let Some(err) = ctx.err() {
                    return Err(err);
                }

                // Return value used when we are returning early and don't want to
                // process the item. For directories, this means do-not-descend.
                // info nil when error is not nil
                let is_dir = info.as_ref().is_some_and(|i| i.is_dir());
                let skip = || -> Result<(), Error> {
                    if is_dir {
                        Err(fs::SKIP_DIR.clone())
                    } else {
                        Ok(())
                    }
                };

                // Go checks utf8.ValidString(path) and reports ERR_UTF8_INVALID;
                // a &str is always valid UTF-8, and the fs layer skips names
                // that are not.
                let _ = &*ERR_UTF8_INVALID;

                if fs::is_temporary(path) {
                    let err_s = err.as_ref().map_or("<nil>".to_string(), |e| e.to_string());
                    self.l()
                        .debugln(&[&self, &"temporary:", &path, &"err:", &err_s]);
                    if err.is_none()
                        && let Some(info) = &info
                        && info.is_regular()
                        && info.mod_time().add(self.config.temp_lifetime).before(&now)
                    {
                        let _ = self.filesystem().remove(path);
                        self.l()
                            .debugln(&[&self, &"removing temporary:", &path, &info.mod_time()]);
                    }
                    return Ok(());
                }

                if fs::is_internal(path) {
                    self.l().debugln(&[&self, &"ignored (internal):", &path]);
                    return skip();
                }

                // Just in case the filesystem doesn't produce the normalization the OS
                // uses, and we use internally.
                let non_norm_path = path;
                let mut path = normalize_path(path);

                let m = self.matcher().match_(&path);
                if m.is_ignored() {
                    self.l().debugln(&[&self, &"ignored (patterns):", &path]);
                    // Only descend if matcher says so and the current file is not a symlink.
                    let info = match (&err, &info) {
                        (None, Some(info)) => info,
                        _ => return skip(),
                    };
                    if m.can_skip_dir() || info.is_symlink() {
                        return skip();
                    }
                    // If the parent wasn't ignored already, set this path as the "highest" ignored parent
                    if info.is_dir()
                        && (ignored_parent.is_empty() || !fs::is_parent(&path, &ignored_parent))
                    {
                        ignored_parent = path.clone();
                    }
                    return Ok(());
                }

                if let Some(err) = err {
                    // No need reporting errors for files that don't exist (e.g. scan
                    // due to filesystem watcher)
                    if !fs::is_not_exist(&err) {
                        handle_error(&ctx, "scan", &path, &err, &finished_chan);
                    }
                    return skip();
                }
                let info = info.expect("walk function called without info or error");

                if path == "." {
                    return Ok(());
                }

                if path != non_norm_path {
                    if !self.config.auto_normalize {
                        // We're not authorized to do anything about it, so complain and skip.
                        handle_error(
                            &ctx,
                            "normalizing path",
                            non_norm_path,
                            &ERR_UTF8_NORMALIZATION,
                            &finished_chan,
                        );
                        return skip();
                    }

                    match self.apply_normalization(non_norm_path, &path, &*info) {
                        Ok(p) => path = p,
                        Err(err) => {
                            handle_error(
                                &ctx,
                                "normalizing path",
                                non_norm_path,
                                &err,
                                &finished_chan,
                            );
                            return skip();
                        }
                    }
                }

                if ignored_parent.is_empty() {
                    // parent isn't ignored, nothing special
                    if let Err(err) =
                        self.handle_item(&ctx, &path, &info, &to_hash_chan, &finished_chan)
                    {
                        handle_error(&ctx, "scan", &path, &err, &finished_chan);
                        return skip();
                    }
                    return Ok(());
                }

                // Part of current path below the ignored (potential) parent
                let prefix = format!("{ignored_parent}{}", fs::PATH_SEPARATOR);
                let rel = path.strip_prefix(&prefix).unwrap_or(&path);

                // ignored path isn't actually a parent of the current path
                if rel == path {
                    ignored_parent.clear();
                    if let Err(err) =
                        self.handle_item(&ctx, &path, &info, &to_hash_chan, &finished_chan)
                    {
                        handle_error(&ctx, "scan", &path, &err, &finished_chan);
                        return skip();
                    }
                    return Ok(());
                }

                // The previously ignored parent directories of the current, not
                // ignored path need to be handled as well.
                // Prepend an empty string to handle ignoredParent without anything
                // appended in the first iteration.
                let mut names = vec![""];
                names.extend(fs::path_components(rel));
                for name in names {
                    ignored_parent = filepath::join(&[ignored_parent.as_str(), name]);
                    let info = match self.filesystem().lstat(&ignored_parent) {
                        Ok(info) => info,
                        // An error here would be weird as we've already gotten to this point, but act on it nonetheless
                        Err(err) => {
                            handle_error(&ctx, "scan", &ignored_parent, &err, &finished_chan);
                            return skip();
                        }
                    };
                    if let Err(err) = self.handle_item(
                        &ctx,
                        &ignored_parent,
                        &info,
                        &to_hash_chan,
                        &finished_chan,
                    ) {
                        handle_error(&ctx, "scan", &path, &err, &finished_chan);
                        return skip();
                    }
                }
                ignored_parent.clear();

                Ok(())
            },
        )
    }

    /// Returning an error does not indicate that the walk should be aborted - it
    /// will simply report the error for that path to the user (same for walk...
    /// functions called from here).
    fn handle_item(
        &self,
        ctx: &Context,
        path: &str,
        info: &Arc<dyn FileInfo>,
        to_hash_chan: &Sender<protocol::FileInfo>,
        finished_chan: &Sender<ScanResult>,
    ) -> Result<(), Error> {
        if info.is_symlink() {
            self.walk_symlink(ctx, path, &**info, finished_chan)?;
            if info.is_dir() {
                // under no circumstances shall we descend into a symlink
                return Err(fs::SKIP_DIR.clone());
            }
            Ok(())
        } else if info.is_dir() {
            self.walk_dir(ctx, path, &**info, finished_chan)
        } else if info.is_regular() {
            self.walk_regular(ctx, path, &**info, to_hash_chan)
        } else {
            // A special file, socket, fifo, etc. -- do nothing, just skip and continue scanning.
            self.l().debugf(format_args!(
                "Skipping non-regular file {path} ({})",
                info.mode()
            ));
            Ok(())
        }
    }

    fn comparison(&self) -> protocol::FileInfoComparison {
        protocol::FileInfoComparison {
            mod_time_window: self.config.mod_time_window,
            ignore_perms: self.config.ignore_perms,
            ignore_blocks: true,
            ignore_flags: self.config.local_flags,
            ignore_ownership: !self.config.scan_ownership,
            ignore_xattrs: !self.config.scan_xattrs,
        }
    }

    fn walk_regular(
        &self,
        ctx: &Context,
        rel_path: &str,
        info: &dyn FileInfo,
        to_hash_chan: &Sender<protocol::FileInfo>,
    ) -> Result<(), Error> {
        let cur = self.current_filer().current_file(rel_path);
        let has_cur_file = cur.is_some();
        let cur_file = cur.unwrap_or_default();

        let mut block_size = protocol::block_size(info.size());

        if has_cur_file {
            // Check if we should retain current block size.
            let cur_block_size = cur_file.block_size();
            if block_size > cur_block_size && block_size / cur_block_size <= 2 {
                // New block size is larger, but not more than twice larger.
                // Retain.
                block_size = cur_block_size;
            } else if cur_block_size > block_size && cur_block_size / block_size <= 2 {
                // Old block size is larger, but not more than twice larger.
                // Retain.
                block_size = cur_block_size;
            }
        }

        let f = create_file_info(
            info,
            rel_path,
            &**self.filesystem(),
            self.config.scan_ownership,
            self.config.scan_xattrs,
            self.config.xattr_filter.as_deref(),
        )?;
        let mut f = self.update_file_info(f, &cur_file);
        f.no_permissions = self.config.ignore_perms;
        f.raw_block_size = block_size as i32;
        self.l().debugln(&[&self, &"checking:", &f]);

        f.new = !has_cur_file;

        if has_cur_file {
            if cur_file.is_equivalent_optional(&f, self.comparison()) {
                self.l().debugln(&[&self, &"unchanged:", &cur_file]);
                return Ok(());
            }
            if cur_file.should_conflict() && !f.should_conflict() {
                // The old file was invalid for whatever reason and probably not
                // up to date with what was out there in the cluster. Drop all
                // others from the version vector to indicate that we haven't
                // taken their version into account, and possibly cause a
                // conflict. However, only do this if the new file is not also
                // invalid. This would indicate that the new file is not part
                // of the cluster, but e.g. a local change.
                f.version = std::mem::take(&mut f.version).drop_others(self.config.short_id);
            }
            self.l().debugln(&[&self, &"rescan:", &cur_file]);
        }

        self.l().debugln(&[&self, &"to hash:", &rel_path, &f]);

        select! {
            send(to_hash_chan, f) -> _ => {}
            recv(ctx.done()) -> _ => return Err(ctx.err().expect("done context has an error")),
        }

        Ok(())
    }

    fn walk_dir(
        &self,
        ctx: &Context,
        rel_path: &str,
        info: &dyn FileInfo,
        finished_chan: &Sender<ScanResult>,
    ) -> Result<(), Error> {
        let cur = self.current_filer().current_file(rel_path);
        let has_cur_file = cur.is_some();
        let cur_file = cur.unwrap_or_default();

        let f = create_file_info(
            info,
            rel_path,
            &**self.filesystem(),
            self.config.scan_ownership,
            self.config.scan_xattrs,
            self.config.xattr_filter.as_deref(),
        )?;
        let mut f = self.update_file_info(f, &cur_file);
        f.no_permissions = self.config.ignore_perms;
        self.l().debugln(&[&self, &"checking:", &f]);

        f.new = !has_cur_file;

        if has_cur_file {
            if cur_file.is_equivalent_optional(&f, self.comparison()) {
                self.l().debugln(&[&self, &"unchanged:", &cur_file]);
                return Ok(());
            }
            if cur_file.should_conflict() && !f.should_conflict() {
                // The old file was invalid for whatever reason and probably not
                // up to date with what was out there in the cluster. Drop all
                // others from the version vector to indicate that we haven't
                // taken their version into account, and possibly cause a
                // conflict. However, only do this if the new file is not also
                // invalid. This would indicate that the new file is not part
                // of the cluster, but e.g. a local change.
                f.version = std::mem::take(&mut f.version).drop_others(self.config.short_id);
            }
            self.l().debugln(&[&self, &"rescan:", &cur_file]);
        }

        self.l().debugln(&[&self, &"dir:", &rel_path, &f]);

        select! {
            send(finished_chan, ScanResult { file: f, ..Default::default() }) -> _ => {}
            recv(ctx.done()) -> _ => return Err(ctx.err().expect("done context has an error")),
        }

        Ok(())
    }

    fn walk_symlink(
        &self,
        ctx: &Context,
        rel_path: &str,
        info: &dyn FileInfo,
        finished_chan: &Sender<ScanResult>,
    ) -> Result<(), Error> {
        // Symlinks are not supported on Windows. We ignore instead of returning
        // an error.
        if build::IS_WINDOWS {
            return Ok(());
        }

        let f = create_file_info(
            info,
            rel_path,
            &**self.filesystem(),
            self.config.scan_ownership,
            self.config.scan_xattrs,
            self.config.xattr_filter.as_deref(),
        )?;

        let cur = self.current_filer().current_file(rel_path);
        let has_cur_file = cur.is_some();
        let cur_file = cur.unwrap_or_default();
        let mut f = self.update_file_info(f, &cur_file);
        self.l().debugln(&[&self, &"checking:", &f]);

        f.new = !has_cur_file;

        if has_cur_file {
            if cur_file.is_equivalent_optional(&f, self.comparison()) {
                self.l().debugln(&[
                    &self,
                    &"unchanged:",
                    &cur_file,
                    &info.mod_time().unix(),
                    &(info.mode() & fs::MODE_PERM),
                ]);
                return Ok(());
            }
            if cur_file.should_conflict() && !f.should_conflict() {
                // The old file was invalid for whatever reason and probably not
                // up to date with what was out there in the cluster. Drop all
                // others from the version vector to indicate that we haven't
                // taken their version into account, and possibly cause a
                // conflict. However, only do this if the new file is not also
                // invalid. This would indicate that the new file is not part
                // of the cluster, but e.g. a local change.
                f.version = std::mem::take(&mut f.version).drop_others(self.config.short_id);
            }
            self.l().debugln(&[&self, &"rescan:", &cur_file]);
        }

        self.l().debugln(&[&self, &"symlink:", &rel_path, &f]);

        select! {
            send(finished_chan, ScanResult { file: f, ..Default::default() }) -> _ => {}
            recv(ctx.done()) -> _ => return Err(ctx.err().expect("done context has an error")),
        }

        Ok(())
    }
}

fn normalize_path(path: &str) -> String {
    if build::IS_DARWIN || build::IS_IOS {
        // Mac OS X file names should always be NFD normalized.
        return path.nfd().collect();
    }
    // Every other OS in the known universe uses NFC or just plain
    // doesn't bother to define an encoding. In our case *we* do care,
    // so we enforce NFC regardless.
    path.nfc().collect()
}

impl Walker {
    /// applyNormalization fixes the normalization of the file on disk, i.e. ensures
    /// the file at path ends up named normPath. It shouldn't but may happen that the
    /// file ends up with a different name, in which case that one should be scanned.
    fn apply_normalization(
        &self,
        path: &str,
        norm_path: &str,
        info: &dyn FileInfo,
    ) -> Result<String, Error> {
        let filesystem = self.filesystem();
        let logger = slogutil::logger(self.config.logger.as_ref());
        // We will attempt to normalize it.
        let norm_info = match filesystem.lstat(norm_path) {
            Err(err) if fs::is_not_exist(&err) => {
                // Nothing exists with the normalized filename. Good.
                filesystem.rename(path, norm_path)?;
                logger.info(
                    "Normalized UTF8 encoding of file name",
                    &[slogutil::file_path(path)],
                );
                return Ok(norm_path.to_string());
            }
            res => res,
        };
        if let Ok(norm_info) = &norm_info
            && filesystem.same_file(info, &**norm_info)
        {
            // With some filesystems (ZFS), if there is an un-normalized path and you ask whether the normalized
            // version exists, it responds with true. Therefore we need to check fs.SameFile as well.
            // In this case, a call to Rename won't do anything, so we have to rename via a temp file.

            // We don't want to use the standard syncthing prefix here, as that will result in the file being ignored
            // and eventually deleted by Syncthing if the rename back fails.

            let temp_path = fs::temp_name_with_prefix(norm_path, "");
            filesystem.rename(path, &temp_path)?;
            if let Err(err) = filesystem.rename(&temp_path, norm_path) {
                // I don't ever expect this to happen, but if it does, we should probably tell our caller that the normalized
                // path is the temp path: that way at least the user's data still gets synced.
                logger.error(
                    "Failed to rename while normalizating UTF8 encoding; please rename temp file manually",
                    &[go::attr!("from", temp_path.as_str()), go::attr!("to", norm_path), slogutil::error(&err)],
                );
                return Ok(temp_path);
            }
            return Ok(norm_path.to_string());
        }
        // There is something already in the way at the normalized
        // file name.
        Err(ERR_UTF8_CONFLICT.clone())
    }

    /// updateFileInfo updates walker specific members of protocol.FileInfo that
    /// do not depend on type, and things that should be preserved from the
    /// previous version of the FileInfo.
    fn update_file_info(
        &self,
        mut dst: protocol::FileInfo,
        src: &protocol::FileInfo,
    ) -> protocol::FileInfo {
        if dst.r#type == protocol::FILE_INFO_TYPE_FILE && build::IS_WINDOWS {
            // If we have an existing index entry, copy the executable bits
            // from there.
            dst.permissions |= src.permissions & 0o111;
        }
        dst.version = src.version.clone().update(self.config.short_id);
        dst.modified_by = self.config.short_id;
        dst.local_flags = self.config.local_flags;
        dst.previous_blocks_hash = src.blocks_hash.clone();

        // Copy OS data from src to dst, unless it was already set on dst.
        dst.platform.merge_with(&src.platform);

        dst
    }
}

pub(crate) fn handle_error(
    ctx: &Context,
    context: &str,
    path: &str,
    err: &Error,
    finished_chan: &Sender<ScanResult>,
) {
    slogutil::adapter(None).debugf(format_args!("handle error on '{path}': {context}: {err}"));
    select! {
        send(finished_chan, ScanResult {
            err: Some(errorf!(err; "{}: {}", context, err)),
            path: path.to_string(),
            ..Default::default()
        }) -> _ => {}
        recv(ctx.done()) -> _ => {}
    }
}

/// Go's `walker.String()`.
impl fmt::Display for Walker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "walker/{}@{:p}", self.config.folder, self)
    }
}

/// The part of go-metrics' StandardEWMA in use: an exponentially-weighted
/// moving average of a rate, fed by Update and decayed by a Tick every five
/// seconds.
struct Ewma {
    uncounted: AtomicI64,
    alpha: f64,
    /// The rate in events per nanosecond, and whether the first Tick has
    /// set it.
    rate: Mutex<(f64, bool)>,
}

/// Go's `metrics.NewEWMA1()`: a one minute moving average.
fn new_ewma1() -> Ewma {
    Ewma {
        uncounted: AtomicI64::new(0),
        alpha: 1.0 - (-5.0f64 / 60.0 / 1.0).exp(),
        rate: Mutex::new((0.0, false)),
    }
}

impl Ewma {
    /// Rate returns the moving average rate of events per second.
    fn rate(&self) -> f64 {
        self.rate.lock().unwrap_or_else(|e| e.into_inner()).0 * 1e9
    }

    /// Tick ticks the clock to update the moving average.  It assumes it is called
    /// every five seconds.
    fn tick(&self) {
        let count = self.uncounted.swap(0, Ordering::SeqCst);
        let instant_rate = count as f64 / 5e9;
        let mut rate = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        if rate.1 {
            rate.0 += self.alpha * (instant_rate - rate.0);
        } else {
            *rate = (instant_rate, true);
        }
    }

    /// Update adds n uncounted events.
    fn update(&self, n: i64) {
        self.uncounted.fetch_add(n, Ordering::SeqCst);
    }
}

/// A byteCounter gets bytes added to it via Update() and then provides the
/// Total() and one minute moving average Rate() in bytes per second.
pub(crate) struct ByteCounter {
    ewma: Ewma,

    total: AtomicI64,
    stop: Done,
}

pub(crate) fn new_byte_counter() -> Arc<ByteCounter> {
    let c = Arc::new(ByteCounter {
        ewma: new_ewma1(), // a one minute exponentially weighted moving average
        total: AtomicI64::new(0),
        stop: Done::new(),
    });
    let ticker = c.clone();
    spawn("scanner byte counter", move || ticker.ticker());
    c
}

impl ByteCounter {
    fn ticker(&self) {
        // The metrics.EWMA expects clock ticks every five seconds in order to
        // decay the average properly.
        let t = tick(Duration::from_secs(5));
        loop {
            select! {
                recv(t) -> _ => self.ewma.tick(),
                recv(self.stop.chan()) -> _ => return,
            }
        }
    }

    pub(crate) fn total(&self) -> i64 {
        self.total.load(Ordering::SeqCst)
    }

    pub(crate) fn rate(&self) -> f64 {
        self.ewma.rate()
    }

    pub(crate) fn close(&self) {
        self.stop.close();
    }
}

impl Counter for ByteCounter {
    fn update(&self, bytes: i64) {
        self.total.fetch_add(bytes, Ordering::SeqCst);
        self.ewma.update(bytes);
    }
}

// A no-op CurrentFiler

struct NoCurrentFiler;

impl CurrentFiler for NoCurrentFiler {
    fn current_file(&self, _: &str) -> Option<protocol::FileInfo> {
        None
    }
}

/// Stands in for Go's nil XattrFilter, which is only dereferenced when
/// extended attributes are scanned: then it panics, as Go would.
struct NilXattrFilter;

impl XattrFilter for NilXattrFilter {
    fn permit(&self, _: &str) -> bool {
        panic!("nil XattrFilter")
    }
    fn get_max_single_entry_size(&self) -> i64 {
        panic!("nil XattrFilter")
    }
    fn get_max_total_size(&self) -> i64 {
        panic!("nil XattrFilter")
    }
}

pub fn create_file_info(
    fi: &dyn FileInfo,
    name: &str,
    filesystem: &dyn Filesystem,
    scan_ownership: bool,
    scan_xattrs: bool,
    xattr_filter: Option<&dyn XattrFilter>,
) -> Result<protocol::FileInfo, Error> {
    let mut f = protocol::FileInfo {
        name: name.to_string(),
        ..Default::default()
    };
    if scan_ownership || scan_xattrs {
        match filesystem.platform_data(
            name,
            scan_ownership,
            scan_xattrs,
            xattr_filter.unwrap_or(&NilXattrFilter),
        ) {
            Ok(plat) => f.platform = plat,
            Err(err) => return Err(errorf!(err; "reading platform data: {}", err)),
        }
    }

    if fi.is_symlink() {
        f.r#type = protocol::FILE_INFO_TYPE_SYMLINK;
        let target = filesystem.read_symlink(name)?;
        f.symlink_target = target.into_bytes();
        f.no_permissions = true; // Symlinks don't have permissions of their own
        return Ok(f);
    }

    f.permissions = (fi.mode() & fs::MODE_PERM).0;
    f.modified_s = fi.mod_time().unix();
    f.modified_ns = fi.mod_time().nanosecond() as i32;

    if fi.is_dir() {
        f.r#type = protocol::FILE_INFO_TYPE_DIRECTORY;
        return Ok(f);
    }

    f.size = fi.size();
    f.r#type = protocol::FILE_INFO_TYPE_FILE;

    Ok(f)
}

/// Go's `go f()`: a named thread.
fn spawn(name: &str, f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(f)
        .expect("spawning scanner thread");
}
