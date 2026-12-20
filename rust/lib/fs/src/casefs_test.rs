// Conversion of lib/fs/casefs_test.go. BenchmarkWalkCaseFakeFS100k is not
// converted.

use std::sync::Arc;
use std::time::{Duration, Instant};

use go::errors::Error;
use go::filepath;

use crate::basicfs_test::setup;
use crate::casefs::{
    CaseFilesystem, GLOBAL_CASE_FILESYSTEM_REGISTRY, OptionDetectCaseConflicts,
    is_err_case_conflict,
};
use crate::fakefs::{FILESYSTEM_TYPE_FAKE, new_fake_filesystem};
use crate::filesystem::{FileMode, Filesystem, is_not_exist, new_filesystem};

#[test]
fn test_real_case() {
    // Verify realCase lookups on various underlying filesystems.

    // fake-sensitive
    test_real_case_(new_fake_filesystem("TestRealCase/fake-sensitive", &[]));
    // fake-insensitive
    test_real_case_(new_fake_filesystem(
        "TestRealCase/fake-insensitive?insens=true",
        &[],
    ));
    // actual
    let (fsys, _dir) = setup();
    test_real_case_(fsys);
}

fn new_case_filesystem(fsys: Arc<dyn Filesystem>) -> Arc<CaseFilesystem> {
    GLOBAL_CASE_FILESYSTEM_REGISTRY.get(fsys)
}

fn test_real_case_(fsys: Arc<dyn Filesystem>) {
    let test_fs = new_case_filesystem(fsys);
    let comps = ["Foo", "bar", "BAZ", "bAs"];
    let path = filepath::join(&comps);
    test_fs
        .mkdir_all(&filepath::join(&comps[..comps.len() - 1]), FileMode(0o777))
        .unwrap();
    let fd = test_fs.create(&path).unwrap();
    fd.close().unwrap();

    for (i, (input, len)) in [
        (path.clone(), 4),
        (path.to_lowercase(), 4),
        (path.to_uppercase(), 4),
        ("foo".to_string(), 1),
        ("FOO".to_string(), 1),
        ("foO".to_string(), 1),
        (filepath::join(&["Foo", "bar"]), 2),
        (filepath::join(&["Foo", "bAr"]), 2),
        (filepath::join(&["FoO", "bar"]), 2),
        (filepath::join(&["foo", "bar", "BAZ"]), 3),
        (filepath::join(&["Foo", "bar", "bAz"]), 3),
        (filepath::join(&["foo", "bar", "BAZ"]), 3), // Repeat on purpose
    ]
    .into_iter()
    .enumerate()
    {
        let out = test_fs.real_case(&input).unwrap();
        let exp = filepath::join(&comps[..len]);
        assert_eq!(out, exp, "tc {i}");
    }
}

#[test]
fn test_real_case_sensitive() {
    // Verify that realCase returns the best on-disk case for case sensitive
    // systems. Test is skipped if the underlying fs is insensitive.

    // fake-sensitive
    test_real_case_sensitive_(new_fake_filesystem(
        "TestRealCaseSensitive/fake-sensitive",
        &[],
    ));
    // actual
    let (fsys, _dir) = setup();
    test_real_case_sensitive_(fsys);
}

fn test_real_case_sensitive_(fsys: Arc<dyn Filesystem>) {
    let test_fs = new_case_filesystem(fsys);

    let names = ["foo".to_string(), "foo".to_uppercase()];
    for n in &names {
        if let Err(err) = test_fs.mkdir_all(n, FileMode(0o777)) {
            if is_err_case_conflict(&err) {
                eprintln!("Filesystem is case-insensitive");
                return;
            }
            panic!("{err}");
        }
    }

    for n in &names {
        let rn = test_fs.real_case(n).unwrap();
        assert_eq!(&rn, n);
    }
}

#[test]
fn test_case_fs_stat() {
    // Verify that a Stat() lookup behaves in a case sensitive manner
    // regardless of the underlying fs.

    // fake-sensitive
    test_case_fs_stat_(new_fake_filesystem("TestCaseFSStat/fake-sensitive", &[]));
    // fake-insensitive
    test_case_fs_stat_(new_fake_filesystem(
        "TestCaseFSStat/fake-insensitive?insens=true",
        &[],
    ));
    // actual
    let (fsys, _dir) = setup();
    test_case_fs_stat_(fsys);
}

fn test_case_fs_stat_(fsys: Arc<dyn Filesystem>) {
    let fd = fsys.create("foo").unwrap();
    fd.close().unwrap();

    // Check if the underlying fs is sensitive or not
    let sensitive = fsys.stat("FOO").is_err();

    let test_fs = new_case_filesystem(fsys);
    let err = test_fs.stat("FOO").err();
    if sensitive {
        assert!(
            err.as_ref().is_some_and(is_not_exist),
            "expected NotExist, not {err:?} for sensitive fs"
        );
    } else {
        assert!(
            err.as_ref().is_some_and(is_err_case_conflict),
            "expected ErrCaseConflict, not {err:?} for insensitive fs"
        );
    }
}

#[test]
#[ignore = "long test: Go skips it under -short"]
fn test_stress_case_fs() {
    // Exercise a bunch of parallel operations for stressing out race
    // conditions in the realnamer cache etc.

    const LIMIT: Duration = Duration::from_secs(10);

    let (fsys, paths) = fakefs_for_test(
        10_000,
        Duration::ZERO,
        &[Arc::new(OptionDetectCaseConflicts)],
    )
    .unwrap();
    let paths = Arc::new(paths);
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get()) / 2 + 1;
    let mut handles = Vec::new();
    for _ in 0..workers {
        // walker: Walk the filesystem and stat everything
        let (fsys1, paths1) = (fsys.clone(), paths.clone());
        handles.push(std::thread::spawn(move || {
            let t0 = Instant::now();
            while t0.elapsed() < LIMIT {
                double_walk_fs(&*fsys1, &paths1).unwrap();
            }
        }));
        // toucher: Touch all the things
        let (fsys2, paths2) = (fsys.clone(), paths.clone());
        handles.push(std::thread::spawn(move || {
            let t0 = Instant::now();
            while t0.elapsed() < LIMIT {
                for p in paths2.iter() {
                    let now = go::time::now();
                    fsys2.chtimes(p, now, now).unwrap();
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

fn double_walk_fs(fsys: &dyn Filesystem, paths: &[String]) -> Result<(), Error> {
    double_walk_fs_with_other_ops(fsys, paths, 0, "")
}

fn double_walk_fs_with_other_ops(
    fsys: &dyn Filesystem,
    paths: &[String],
    other_op_every: usize,
    other_op_path: &str,
) -> Result<(), Error> {
    let mut i = 0;
    fsys.walk("/", &mut |_path, _info, err| {
        i += 1;
        if other_op_every != 0 && i % other_op_every == 0 {
            fsys.lstat(other_op_path)?;
        }
        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    })?;

    for p in paths {
        let mut p = p.clone();
        while p != "." {
            i += 1;
            if other_op_every != 0 && i % other_op_every == 0 {
                fsys.lstat(other_op_path)?;
            }
            fsys.lstat(&p)?;
            p = filepath::dir(&p);
        }
    }
    Ok(())
}

fn fakefs_for_test(
    nfiles: usize,
    latency: Duration,
    opts: &[Arc<dyn crate::Option>],
) -> Result<(Arc<dyn Filesystem>, Vec<String>), Error> {
    let fsys = new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        &format!(
            "fakefsForBenchmark?files={nfiles}&insens=true&latency={}",
            go::time::format_duration(latency)
        ),
        opts,
    );

    let mut paths = Vec::new();
    fsys.walk("/", &mut |path, _info, err| {
        paths.push(path.to_string());
        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    })?;
    if paths.len() < nfiles {
        return Err(go::errors::new("didn't find enough stuff"));
    }

    paths.sort();

    Ok((fsys, paths))
}

#[test]
fn test_case_rename_is_immediately_visible_through_another_handle() {
    let dir = tempfile::tempdir().unwrap();
    let root = format!("{}?insens=true", dir.path().to_str().unwrap());
    let first = new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        &root,
        &[Arc::new(OptionDetectCaseConflicts)],
    );
    let second = new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        &root,
        &[Arc::new(OptionDetectCaseConflicts)],
    );
    let file = first.create("Original.md").unwrap();
    file.close().unwrap();
    second.stat("Original.md").unwrap();
    first.rename("Original.md", "original.md").unwrap();
    second.stat("original.md").unwrap();
    let err = second.stat("Original.md").err();
    assert!(
        err.as_ref().is_some_and(is_err_case_conflict),
        "wrong casing: {err:?}"
    );
}
