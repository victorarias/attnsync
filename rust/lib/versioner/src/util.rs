// Conversion of lib/versioner/util.go.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use fs::{FileInfo, Filesystem};
use go::context::{self, Context};
use go::errors::{self, Error};
use go::filepath;
use go::time::{self, Time};
use regex::Regex;

use crate::empty_dir_tracker::EmptyDirTracker;
use crate::versioner::{FileVersion, TIME_FORMAT, TIME_GLOB};

pub static ERR_DIRECTORY: LazyLock<Error> =
    LazyLock::new(|| errors::new("cannot restore on top of a directory"));
pub(crate) static ERR_NOT_FOUND: LazyLock<Error> =
    LazyLock::new(|| errors::new("version not found"));
pub(crate) static ERR_FILE_ALREADY_EXISTS: LazyLock<Error> =
    LazyLock::new(|| errors::new("file already exists"));

pub const DEFAULT_PATH: &str = ".stversions";

/// TagFilename inserts ~tag just before the extension of the filename.
pub fn tag_filename(name: &str, tag: &str) -> String {
    let (dir, file) = (filepath::dir(name), filepath::base(name));
    let ext = filepath::ext(file);
    let without_ext = &file[..file.len() - ext.len()];
    filepath::join(&[dir, format!("{without_ext}~{tag}{ext}")])
}

static TAG_EXP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r".*~([^~.]+)(?:\.[^.]+)?$").expect("tagExp compiles"));

/// extractTag returns the tag from a filename, whether at the end or middle.
pub(crate) fn extract_tag(path: &str) -> String {
    // match is ["whole match", "submatch"] when successful
    match TAG_EXP.captures(path).and_then(|m| m.get(1)) {
        Some(tag) => tag.as_str().to_string(),
        None => String::new(),
    }
}

/// UntagFilename returns the filename without tag, and the extracted tag
pub fn untag_filename(path: &str) -> (String, String) {
    let ext = filepath::ext(path);
    let version_tag = extract_tag(path);

    // Files tagged with old style tags cannot be untagged.
    if version_tag.is_empty() {
        return (String::new(), String::new());
    }

    // Old style tag
    if ext.ends_with(&version_tag) {
        let suffix = format!("~{version_tag}");
        let name = path.strip_suffix(&suffix).unwrap_or(path);
        return (name.to_string(), version_tag);
    }

    let without_ext = &path[..path.len() - ext.len() - version_tag.len() - 1];
    let name = format!("{without_ext}{ext}");
    (name, version_tag)
}

pub(crate) fn retrieve_versions(
    file_system: &dyn Filesystem,
) -> Result<HashMap<String, Vec<FileVersion>>, Error> {
    let mut files: HashMap<String, Vec<FileVersion>> = HashMap::new();

    file_system.walk(
        ".",
        &mut |path: &str, f: Option<Arc<dyn FileInfo>>, err: Option<Error>| {
            // Skip root (which is ok to be a symlink)
            if path == "." {
                return Ok(());
            }

            // Skip walking if we cannot walk...
            if let Some(err) = err {
                return Err(err);
            }
            let f = f.expect("walk passes a FileInfo when there is no error");

            // Ignore symlinks
            if f.is_symlink() {
                return Err(fs::SKIP_DIR.clone());
            }

            // No records for directories
            if f.is_dir() {
                return Ok(());
            }

            let mod_time = f.mod_time().truncate(Duration::from_secs(1));

            let path = osutil::normalized_filename(path);

            let (name, tag) = untag_filename(&path);
            // Something invalid, assume it's an untagged file (trashcan versioner stuff)
            if name.is_empty() || tag.is_empty() {
                files.entry(path).or_default().push(FileVersion {
                    version_time: mod_time,
                    mod_time,
                    size: f.size(),
                });
                return Ok(());
            }

            let Ok(version_time) = time::parse_in_location(TIME_FORMAT, &tag, time::LOCAL) else {
                // Can't parse it, welp, continue
                return Ok(());
            };

            files.entry(name).or_default().push(FileVersion {
                version_time,
                mod_time,
                size: f.size(),
            });

            Ok(())
        },
    )?;

    Ok(files)
}

/// Go's `fileTagger func(string, string) string`.
pub(crate) type FileTagger<'a> = dyn Fn(&str, &str) -> String + 'a;

pub(crate) fn archive_file(
    method: fs::CopyRangeMethod,
    src_fs: &dyn Filesystem,
    dst_fs: &dyn Filesystem,
    file_path: &str,
    tagger: &FileTagger<'_>,
) -> Result<(), Error> {
    let file_path = osutil::native_filename(file_path);
    let info = match src_fs.lstat(&file_path) {
        Err(err) if fs::is_not_exist(&err) => {
            slogutil::adapter(Some(&fs::logger(src_fs)))
                .debugln(&[&"not archiving nonexistent file", &file_path]);
            return Ok(());
        }
        Err(err) => return Err(err),
        Ok(info) => info,
    };
    if info.is_symlink() {
        panic!("bug: attempting to version a symlink");
    }

    if let Err(err) = dst_fs.stat(".") {
        if fs::is_not_exist(&err) {
            fs::logger(src_fs).debug("Creating versions dir", &[]);
            dst_fs.mkdir_all(".", fs::MODE_PERM)?;
            let _ = dst_fs.hide(".");
        } else {
            return Err(err);
        }
    }

    let file = filepath::base(&file_path);
    let in_folder_path = filepath::dir(&file_path);
    if let Err(err) = dup_dir_tree(src_fs, dst_fs, &in_folder_path) {
        slogutil::adapter(Some(&fs::logger(src_fs))).debugln(&[&"archiving", &file_path, &err]);
        return Err(err);
    }

    let now = time::now();

    let ver = tagger(file, &now.format(TIME_FORMAT));
    let dst = filepath::join(&[in_folder_path.as_str(), ver.as_str()]);
    slogutil::adapter(Some(&fs::logger(src_fs))).debugln(&[
        &"archiving",
        &file_path,
        &"moving to",
        &dst,
    ]);
    let err = osutil::rename_or_copy(method, src_fs, dst_fs, &file_path, &dst);

    let mut mtime = info.mod_time();
    // If it's a trashcan versioner type thing, then it does not have version time in the name
    // so use mtime for that.
    if ver == file {
        mtime = now;
    }

    let _ = dst_fs.chtimes(&dst, mtime, mtime);

    err
}

/// dupDirTree ensures folderPath exists in dstFs, copying permissions mostly
/// from srcFs. Permissions are altered to have the user read, write, and
/// execute bits set so that Syncthing file operations are possible within
/// the destination directory.
///
/// We want to retain the source group and other bits so that we do not
/// inadvertently open up a directory for users who shouldn't have access to
/// it, but we do not consider it a security issue to open up the permissions
/// for the current user.
///
/// This is based on os.MkdirAll with our srcFs adjustments.
pub(crate) fn dup_dir_tree(
    src_fs: &dyn Filesystem,
    dst_fs: &dyn Filesystem,
    path: &str,
) -> Result<(), Error> {
    const ALL_PERMS: fs::FileMode = fs::FileMode(0o777);
    const MIN_DIR_PERMS: fs::FileMode = fs::FileMode(0o700);

    // Fast path: if we can tell whether path is a directory or file, stop with success or error.
    if let Ok(dir) = dst_fs.lstat(path) {
        if !dir.is_dir() {
            return Err(errors::new("destination exists but is not a directory"));
        }
        if dir.mode() & MIN_DIR_PERMS != MIN_DIR_PERMS {
            // We want all the required permission bits set
            let _ = dst_fs.chmod(path, dir.mode() & ALL_PERMS | MIN_DIR_PERMS);
        }
        return Ok(());
    }

    // Slow path: make sure parent exists and then call Mkdir for path.

    // Extract the parent folder from path by first removing any trailing
    // path separator and then scanning backward until finding a path
    // separator or reaching the beginning of the string.
    let bytes = path.as_bytes();
    let mut i = bytes.len() as isize - 1;
    while i >= 0 && filepath::is_path_separator(bytes[i as usize]) {
        i -= 1;
    }
    while i >= 0 && !filepath::is_path_separator(bytes[i as usize]) {
        i -= 1;
    }
    if i < 0 {
        i = 0;
    }

    // If there is a parent directory, and it is not the volume name,
    // recurse to ensure parent directory exists.
    let parent = &path[..i as usize];
    if parent.len() > filepath::volume_name(path).len() {
        dup_dir_tree(src_fs, dst_fs, parent)?;
    }

    // Parent now exists; invoke Mkdir and use its result.
    let mut src_perms = MIN_DIR_PERMS;
    if let Ok(src_dir) = src_fs.lstat(path) {
        src_perms = src_dir.mode() & ALL_PERMS | MIN_DIR_PERMS;
    }
    if let Err(err) = dst_fs.mkdir(path, src_perms) {
        // Handle arguments like "foo/." by
        // double-checking that directory doesn't exist.
        if let Ok(dir) = dst_fs.lstat(path)
            && dir.is_dir()
        {
            return Ok(());
        }
        return Err(err);
    }

    // Extra chmod to ensure our permissions override umask
    let _ = dst_fs.chmod(path, src_perms);

    Ok(())
}

pub(crate) fn restore_file(
    method: fs::CopyRangeMethod,
    src: &dyn Filesystem,
    dst: &dyn Filesystem,
    file_path: &str,
    version_time: Time,
    tagger: &FileTagger<'_>,
) -> Result<(), Error> {
    let tag = version_time
        .local()
        .truncate(Duration::from_secs(1))
        .format(TIME_FORMAT);
    let tagged_file_path = tagger(file_path, &tag);

    // If the something already exists where we are restoring to, archive existing file for versioning
    // remove if it's a symlink, or fail if it's a directory
    match dst.lstat(file_path) {
        Ok(info) => {
            if info.is_dir() {
                return Err(ERR_DIRECTORY.clone());
            } else if info.is_symlink() {
                // Remove existing symlinks (as we don't want to archive them)
                if let Err(err) = dst.remove(file_path) {
                    return Err(go::errorf!(err; "removing existing symlink: {}", err));
                }
            } else if info.is_regular() {
                if let Err(err) = archive_file(method, dst, src, file_path, tagger) {
                    return Err(go::errorf!(err; "archiving existing file: {}", err));
                }
            } else {
                panic!("bug: unknown item type");
            }
        }
        Err(err) if !fs::is_not_exist(&err) => return Err(err),
        Err(_) => {}
    }

    let file_path = osutil::native_filename(file_path);

    // Try and find a file that has the correct mtime
    let mut source_file = String::new();
    let mut source_mtime = Time::default();
    match src.lstat(&tagged_file_path) {
        Ok(info) if info.is_regular() => {
            source_file = tagged_file_path;
            source_mtime = info.mod_time();
        }
        Ok(_) => slogutil::adapter(Some(&fs::logger(src))).debugln(&[
            &"restore:",
            &tagged_file_path,
            &"not regular",
        ]),
        Err(err) => slogutil::adapter(Some(&fs::logger(src))).debugln(&[
            &"restore:",
            &tagged_file_path,
            &err.error(),
        ]),
    }

    // Check for untagged file
    if source_file.is_empty()
        && let Ok(info) = src.lstat(&file_path)
        && info.is_regular()
        && info
            .mod_time()
            .truncate(Duration::from_secs(1))
            .equal(&version_time)
    {
        source_file = file_path.clone();
        source_mtime = info.mod_time();
    }

    if source_file.is_empty() {
        return Err(ERR_NOT_FOUND.clone());
    }

    // Check that the target location of where we are supposed to restore does not exist.
    // This should have been taken care of by the first few lines of this function.
    match dst.lstat(&file_path) {
        Ok(_) => return Err(ERR_FILE_ALREADY_EXISTS.clone()),
        Err(err) if !fs::is_not_exist(&err) => return Err(err),
        Err(_) => {}
    }

    let _ = dst.mkdir_all(&filepath::dir(&file_path), fs::MODE_PERM);
    let err = osutil::rename_or_copy(method, src, dst, &source_file, &file_path);
    let _ = dst.chtimes(&file_path, source_mtime, source_mtime);
    err
}

pub(crate) fn versioner_fs_from_folder_cfg(
    cfg: &config::FolderConfiguration,
) -> Arc<dyn Filesystem> {
    let folder_fs = cfg.filesystem(&[]);
    let opts: [Arc<dyn fs::Option>; 1] = [Arc::new(fs::OptionLogger {
        logger: cfg.logger(),
    })];
    let versions_fs = if cfg.versioning.fs_path.is_empty() {
        fs::new_filesystem(
            &folder_fs.type_(),
            &filepath::join(&[folder_fs.uri().as_str(), DEFAULT_PATH]),
            &opts,
        )
    } else if cfg.versioning.fs_type == config::FILESYSTEM_TYPE_BASIC {
        // Expand any leading tildes for basic filesystems,
        // before checking for absolute paths.
        let mut path = fs::expand_tilde(&cfg.versioning.fs_path)
            .unwrap_or_else(|_| cfg.versioning.fs_path.clone());
        // We only know how to deal with relative folders for
        // basic filesystems, as that's the only one we know
        // how to check if it's absolute or relative.
        if !filepath::is_abs(&path) {
            path = filepath::join(&[folder_fs.uri(), path]);
        }
        fs::new_filesystem(&cfg.versioning.fs_type.to_fs(), &path, &opts)
    } else {
        fs::new_filesystem(
            &cfg.versioning.fs_type.to_fs(),
            &cfg.versioning.fs_path,
            &opts,
        )
    };
    slogutil::adapter(Some(&cfg.logger())).debugf(format_args!(
        "{} ({}) folder using {} ({}) versioner dir",
        folder_fs.uri(),
        folder_fs.type_(),
        versions_fs.uri(),
        versions_fs.type_()
    ));
    versions_fs
}

pub(crate) fn find_all_versions(filesystem: &dyn Filesystem, file_path: &str) -> Vec<String> {
    let in_folder_path = filepath::dir(file_path);
    let file = filepath::base(file_path);

    // Glob according to the new file~timestamp.ext pattern.
    let pattern = filepath::join(&[in_folder_path, tag_filename(file, TIME_GLOB)]);
    let versions = match filesystem.glob(&pattern) {
        Ok(versions) => versions,
        Err(err) => {
            fs::logger(filesystem).warn(
                "Failed to glob for versions",
                &[go::attr!("pattern", pattern), slogutil::error(&err)],
            );
            return Vec::new();
        }
    };
    let mut versions = stringutil::unique_trimmed_strings(&versions);
    versions.sort();

    versions
}

/// Go's `toRemove func([]string, time.Time) []string`.
pub(crate) type ToRemove<'a> = dyn Fn(Vec<String>, Time) -> Vec<String> + 'a;

pub(crate) fn clean(
    ctx: &Context,
    versions_fs: &dyn Filesystem,
    to_remove: &ToRemove<'_>,
) -> Result<(), Error> {
    slogutil::adapter(Some(&fs::logger(versions_fs)))
        .debugln(&[&"Versioner clean: Cleaning", &versions_fs.uri()]);

    if let Err(err) = versions_fs.stat(".")
        && fs::is_not_exist(&err)
    {
        // There is no need to clean a nonexistent dir.
        return Ok(());
    }

    let mut versions_per_file: HashMap<String, Vec<String>> = HashMap::new();
    let mut dir_tracker = EmptyDirTracker::default();

    let mut walk_fn = |path: &str, f: Option<Arc<dyn FileInfo>>, err: Option<Error>| {
        if let Some(err) = err {
            return Err(err);
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        let f = f.expect("walk passes a FileInfo when there is no error");

        if f.is_dir() && !f.is_symlink() {
            dir_tracker.add_dir(path);
            return Ok(());
        }

        // Regular file, or possibly a symlink.
        dir_tracker.add_file(path);

        let (name, _) = untag_filename(path);
        if name.is_empty() {
            return Ok(());
        }

        versions_per_file
            .entry(name)
            .or_default()
            .push(path.to_string());

        Ok(())
    };

    if let Err(err) = versions_fs.walk(".", &mut walk_fn) {
        if !errors::is(&err, &context::CANCELED) {
            fs::logger(versions_fs).warn_context(
                ctx,
                "Failed to scan versions directory",
                &[slogutil::error(&err)],
            );
        }
        return Err(err);
    }

    for version_list in versions_per_file.into_values() {
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        clean_versions(versions_fs, version_list, to_remove);
    }

    dir_tracker.delete_empty_dirs(versions_fs);

    slogutil::adapter(Some(&fs::logger(versions_fs)))
        .debugln(&[&"Cleaner: Finished cleaning", &versions_fs.uri()]);
    Ok(())
}

pub(crate) fn clean_versions(
    versions_fs: &dyn Filesystem,
    versions: Vec<String>,
    to_remove: &ToRemove<'_>,
) {
    slogutil::adapter(Some(&fs::logger(versions_fs))).debugln(&[
        &"Versioner: Expiring versions",
        &format!("[{}]", versions.join(" ")),
    ]);
    for file in to_remove(versions, time::now()) {
        if let Err(err) = versions_fs.remove(&file) {
            fs::logger(versions_fs).warn(
                "Failed to remove versioned file during cleanup",
                &[slogutil::file_path(&file), slogutil::error(&err)],
            );
        }
    }
}
