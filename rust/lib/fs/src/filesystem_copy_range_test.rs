// Conversion of lib/fs/filesystem_copy_range_test.go.

use std::io::{Read, SeekFrom};

use go::errors::{self, Errno, Error};

use crate::basicfs::FILESYSTEM_TYPE_BASIC;
use crate::copyrangemethod::{
    COPY_RANGE_METHOD_ALL_WITH_FALLBACK, COPY_RANGE_METHOD_COPY_FILE_RANGE,
    COPY_RANGE_METHOD_DUPLICATE_EXTENTS, COPY_RANGE_METHOD_IOCTL, COPY_RANGE_METHOD_SEND_FILE,
    COPY_RANGE_METHOD_STANDARD, CopyRangeMethod,
};
use crate::filesystem::{File, new_filesystem};
use crate::filesystem_copy_range::COPY_RANGE_METHODS;
use crate::mathrand::Rand;

const GENERATION_SIZE: i64 = 4 << 20;
const DEFAULT_COPY_SIZE: i64 = 1 << 20;

#[derive(Clone, Copy)]
enum Expected {
    UnexpectedEof,
    Einval,
}

struct TestCase {
    name: &'static str,
    // Starting size of files
    src_size: i64,
    dst_size: i64,
    // Offset from which to read
    src_offset: i64,
    dst_offset: i64,
    // Cursor position before the copy
    src_starting_pos: i64,
    dst_starting_pos: i64,
    // Expected destination size
    expected_dst_size_after_copy: i64,
    // Custom copy size
    copy_size: i64,
    // Expected failure
    expected_errors: &'static [(CopyRangeMethod, Expected)],
}

const ALL_UNEXPECTED_EOF: &[(CopyRangeMethod, Expected)] = &[
    (COPY_RANGE_METHOD_IOCTL, Expected::UnexpectedEof),
    (COPY_RANGE_METHOD_STANDARD, Expected::UnexpectedEof),
    (COPY_RANGE_METHOD_COPY_FILE_RANGE, Expected::UnexpectedEof),
    (COPY_RANGE_METHOD_SEND_FILE, Expected::UnexpectedEof),
    (COPY_RANGE_METHOD_ALL_WITH_FALLBACK, Expected::UnexpectedEof),
    (COPY_RANGE_METHOD_DUPLICATE_EXTENTS, Expected::UnexpectedEof),
];

const CLONE_EINVAL: &[(CopyRangeMethod, Expected)] = &[
    (COPY_RANGE_METHOD_IOCTL, Expected::Einval),
    (COPY_RANGE_METHOD_DUPLICATE_EXTENTS, Expected::Einval),
];

const TEST_CASES: &[TestCase] = &[
    TestCase {
        name: "append to end",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: GENERATION_SIZE,
        src_starting_pos: GENERATION_SIZE,
        dst_starting_pos: GENERATION_SIZE,
        expected_dst_size_after_copy: GENERATION_SIZE + DEFAULT_COPY_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    TestCase {
        name: "append to end offsets at start",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: GENERATION_SIZE,
        src_starting_pos: 0, // We seek back to start, and expect src not to move after copy
        dst_starting_pos: 0, // Seek back, but expect dst pos to not change
        expected_dst_size_after_copy: GENERATION_SIZE + DEFAULT_COPY_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    TestCase {
        name: "overwrite part of destination region",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: DEFAULT_COPY_SIZE,
        dst_offset: GENERATION_SIZE,
        src_starting_pos: GENERATION_SIZE,
        dst_starting_pos: GENERATION_SIZE,
        expected_dst_size_after_copy: GENERATION_SIZE + DEFAULT_COPY_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    TestCase {
        name: "overwrite all of destination",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: 0,
        src_starting_pos: GENERATION_SIZE,
        dst_starting_pos: GENERATION_SIZE,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    TestCase {
        name: "overwrite part of destination",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: DEFAULT_COPY_SIZE,
        dst_offset: 0,
        src_starting_pos: GENERATION_SIZE,
        dst_starting_pos: GENERATION_SIZE,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    // Write way past the end of the file
    TestCase {
        name: "destination gets expanded as it is being written to",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: GENERATION_SIZE * 2,
        src_starting_pos: GENERATION_SIZE,
        dst_starting_pos: GENERATION_SIZE,
        expected_dst_size_after_copy: GENERATION_SIZE * 2 + DEFAULT_COPY_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: &[],
    },
    // Source file does not have enough bytes to copy in that range, should result in an unexpected eof.
    TestCase {
        name: "source file too small",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: -11, // Does not matter, should fail.
        copy_size: DEFAULT_COPY_SIZE * 10,
        // ioctl returns syscall.EINVAL, rest are wrapped
        expected_errors: ALL_UNEXPECTED_EOF,
    },
    TestCase {
        name: "unaligned source offset unaligned size",
        src_size: GENERATION_SIZE,
        dst_size: 0,
        src_offset: 1,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: DEFAULT_COPY_SIZE + 1,
        copy_size: DEFAULT_COPY_SIZE + 1,
        expected_errors: CLONE_EINVAL,
    },
    TestCase {
        name: "unaligned source offset aligned size",
        src_size: GENERATION_SIZE,
        dst_size: 0,
        src_offset: 1,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: DEFAULT_COPY_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: CLONE_EINVAL,
    },
    TestCase {
        name: "unaligned destination offset unaligned size",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: 1,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: DEFAULT_COPY_SIZE + 1,
        expected_errors: CLONE_EINVAL,
    },
    TestCase {
        name: "unaligned destination offset aligned size",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: 1,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: DEFAULT_COPY_SIZE,
        expected_errors: CLONE_EINVAL,
    },
    TestCase {
        name: "aligned offsets unaligned size",
        src_size: GENERATION_SIZE,
        dst_size: GENERATION_SIZE,
        src_offset: 0,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: DEFAULT_COPY_SIZE + 1,
        expected_errors: CLONE_EINVAL,
    },
    // Last block that starts on a nice boundary
    TestCase {
        name: "last block",
        src_size: GENERATION_SIZE + 2,
        dst_size: 0,
        src_offset: GENERATION_SIZE,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: 2,
        copy_size: 2,
        // Succeeds on all, as long as the offset is file-system block aligned.
        expected_errors: &[],
    },
    // Copy whole file
    TestCase {
        name: "whole file copy block aligned",
        src_size: GENERATION_SIZE,
        dst_size: 0,
        src_offset: 0,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: GENERATION_SIZE,
        copy_size: GENERATION_SIZE,
        expected_errors: &[],
    },
    TestCase {
        name: "whole file copy not block aligned",
        src_size: GENERATION_SIZE + 1,
        dst_size: 0,
        src_offset: 0,
        dst_offset: 0,
        src_starting_pos: 0,
        dst_starting_pos: 0,
        expected_dst_size_after_copy: GENERATION_SIZE + 1,
        copy_size: GENERATION_SIZE + 1,
        expected_errors: &[],
    },
];

fn expected_error(test_case: &TestCase, method: CopyRangeMethod) -> Option<Error> {
    let (_, expected) = test_case
        .expected_errors
        .iter()
        .find(|(m, _)| *m == method)?;
    Some(match expected {
        Expected::UnexpectedEof => errors::ERR_UNEXPECTED_EOF.clone(),
        Expected::Einval => Error::from_value(Errno(libc::EINVAL)),
    })
}

/// The outcome of one case: Ok(false) when the method is unsupported on the
/// test filesystem (Go skips the subtest).
fn run_case(
    test_path: &std::path::Path,
    copy_method: CopyRangeMethod,
    imp: &crate::filesystem_copy_range::CopyRangeImplementation,
    test_case: &TestCase,
    rand_src: &mut Rand,
) -> Result<bool, String> {
    let mut src_buf = vec![0u8; test_case.src_size as usize];
    let mut dst_buf = vec![0u8; test_case.dst_size as usize];
    let td = tempfile::tempdir_in(test_path).unwrap();

    let fs = new_filesystem(&FILESYSTEM_TYPE_BASIC, td.path().to_str().unwrap(), &[]);

    rand_src.read(&mut src_buf);
    rand_src.read(&mut dst_buf);

    let src = fs.create("src").unwrap();
    let dst = fs.create("dst").unwrap();

    // Write some data

    src.write(&src_buf).unwrap();
    dst.write(&dst_buf).unwrap();

    // Set the offsets

    let n = src
        .seek(SeekFrom::Start(test_case.src_starting_pos as u64))
        .unwrap();
    assert_eq!(n, test_case.src_starting_pos);
    let n = dst
        .seek(SeekFrom::Start(test_case.dst_starting_pos as u64))
        .unwrap();
    assert_eq!(n, test_case.dst_starting_pos);

    let want_err = expected_error(test_case, copy_method);
    match imp(
        &*src,
        &*dst,
        test_case.src_offset,
        test_case.dst_offset,
        test_case.copy_size,
    ) {
        Err(err) => {
            if errors::is(&err, &errors::ERR_UNSUPPORTED) {
                // Test runner can adjust directory in which to run the tests, that allow broader tests.
                eprintln!("Not supported on the current filesystem, set STFSTESTPATH env var.");
                return Ok(false);
            }
            if want_err.as_ref() == Some(&err) {
                return Ok(true);
            }
            return Err(err.to_string());
        }
        Ok(()) => {
            if want_err.is_some() {
                return Err("did not get expected error".to_string());
            }
        }
    }

    let mut failures = Vec::new();

    // Check offsets where we expect them

    let src_cur_pos = src.seek(SeekFrom::Current(0)).unwrap();
    if src_cur_pos != test_case.src_starting_pos {
        failures.push(format!(
            "src pos expected {} got {src_cur_pos}",
            test_case.src_starting_pos
        ));
    }

    let dst_cur_pos = dst.seek(SeekFrom::Current(0)).unwrap();
    if dst_cur_pos != test_case.dst_starting_pos {
        failures.push(format!(
            "dst pos expected {} got {dst_cur_pos}",
            test_case.dst_starting_pos
        ));
    }

    // Check dst size

    let fi = dst.stat().unwrap();
    if fi.size() != test_case.expected_dst_size_after_copy {
        failures.push(format!(
            "expected {} size, got {}",
            test_case.expected_dst_size_after_copy,
            fi.size()
        ));
    }

    // Check the data is as expected

    dst.seek(SeekFrom::Start(0)).unwrap();

    let mut result_buf = vec![0u8; test_case.expected_dst_size_after_copy as usize];
    let mut reader: &dyn File = &*dst;
    reader.read_exact(&mut result_buf).unwrap();

    let (so, doff, cs) = (
        test_case.src_offset as usize,
        test_case.dst_offset as usize,
        test_case.copy_size as usize,
    );
    if src_buf[so..so + cs] != result_buf[doff..doff + cs] {
        failures.push("Not equal".to_string());
    }

    // Check not copied content does not get corrupted

    let dst_size = test_case.dst_size as usize;
    if doff > dst_size {
        if dst_buf[..dst_size] != result_buf[..dst_size] {
            failures.push("region before copy region not equals".to_string());
        }
        if result_buf[dst_size..doff].iter().any(|&b| b != 0) {
            failures.push("found non zeroes in expected zero region".to_string());
        }
    } else {
        if dst_buf[..doff] != result_buf[..doff] {
            failures.push("region before copy region not equals".to_string());
        }
        let after_copy_start = doff + cs;

        if after_copy_start < dst_size
            && dst_buf[after_copy_start..] != result_buf[after_copy_start..dst_buf.len()]
        {
            failures.push("region after copy region not equals".to_string());
        }
    }

    let _ = src.close();
    let _ = dst.close();

    if failures.is_empty() {
        Ok(true)
    } else {
        Err(failures.join("; "))
    }
}

#[test]
fn test_copy_range() {
    let mut rand_src = Rand::new(rand::int63());
    let paths: Vec<String> = match std::env::var("STFSTESTPATH") {
        Ok(v) if !v.is_empty() => v.split(':').map(str::to_string).collect(),
        _ => vec![String::new()],
    };
    let methods: Vec<_> = COPY_RANGE_METHODS
        .lock()
        .unwrap()
        .iter()
        .map(|(m, imp)| (*m, imp.clone()))
        .collect();

    let mut failures = Vec::new();
    for path in paths {
        let test_path = if path.is_empty() {
            tempfile::tempdir().unwrap()
        } else {
            tempfile::tempdir_in(&path).unwrap()
        };
        let name = if path.is_empty() {
            "tmp"
        } else {
            path.as_str()
        };
        for (copy_method, imp) in &methods {
            for test_case in TEST_CASES {
                let case = format!("{name}/{copy_method}/{}", test_case.name);
                match run_case(
                    test_path.path(),
                    *copy_method,
                    imp,
                    test_case,
                    &mut rand_src,
                ) {
                    Ok(true) => {}
                    Ok(false) => eprintln!("--- SKIP: {case}"),
                    Err(msg) => failures.push(format!("{case}: {msg}")),
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
