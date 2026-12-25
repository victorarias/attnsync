//! From the Go engine to this one: an outpost that was off while the home changed the folder.

mod machines;

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use attnsync_clock::Clock;
use attnsync_engine::{GoEra, GoIndex};
use attnsync_sim::{Fault, FaultKind, Item, Storage, StorageConfig, block_on};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use machines::{Machine, join, stop};

const HOME_DEVICE: &str = "HOMEHOM-EHOMEHO-MEHOMEH-OMEHOME-HOMEHOM-EHOMEHO-MEHOMEH-OMEHOME";
const THIS_DEVICE: &str = "7777777-777777N-7777777-777777N-7777777-777777N-7777777-77777Q4";
const UNKNOWN: u64 = 0;
const BLOCK: usize = 128 << 10;

/// When the Go engine saw the files.
fn then() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789)
}

/// What the Go index has of one file on one machine.
#[derive(Clone)]
struct Row {
    version: &'static str,
    blocks: Option<Vec<u8>>,
    block_size: usize,
    flags: i64,
    deleted: bool,
    mode: u64,
}

struct File {
    name: &'static str,
    size: i64,
    here: Row,
    there: Row,
}

/// The hash of a file that is smaller than a block.
fn blocks_of(content: &[u8]) -> Vec<u8> {
    Sha256::digest(Sha256::digest(content)).to_vec()
}

/// Both machines had it.
fn both(name: &'static str, content: &[u8]) -> File {
    let row = Row {
        version: "a:1",
        blocks: Some(blocks_of(content)),
        block_size: BLOCK,
        flags: 0,
        deleted: false,
        mode: 0o644,
    };
    File {
        name,
        size: content.len().try_into().unwrap(),
        here: row.clone(),
        there: row,
    }
}

/// A `FileInfo`, with fields around the ones that count.
fn file_info(name: &str, mode: u64, block_size: usize) -> Vec<u8> {
    let mut info = vec![0x0a, name.len().try_into().unwrap()];
    info.extend(name.as_bytes());
    if mode == UNKNOWN {
        info.extend([8 << 3, 1]);
    } else {
        let low = u8::try_from(mode & 0x7f).unwrap() | 0x80;
        info.extend([4 << 3, low, u8::try_from(mode >> 7).unwrap()]);
    }
    let sevens = [0, 7, 14].map(|at| u8::try_from((block_size >> at) & 0x7f).unwrap());
    info.extend([13 << 3, sevens[0] | 0x80, sevens[1] | 0x80, sevens[2]]);
    // The local flags, 0. Their number takes two bytes.
    info.extend([0xc0, 0x3e, 0]);
    info
}

/// How much of the index SQLite has moved out of the `-wal`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wal {
    HasAll,
    HasTheNewest,
    /// The Go engine has closed the index, and there is none.
    Gone,
}

/// The files of an index as the Go engine leaves them, by name.
#[expect(
    clippy::disallowed_methods,
    reason = "SQLite makes these on the real disk, for the simulated one"
)]
fn go_index(files: &[File], wal: Wal) -> Vec<(String, Vec<u8>)> {
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str, tables: &str| {
        let db = Connection::open(dir.path().join(name)).unwrap();
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        db.execute_batch(tables).unwrap();
        db
    };
    let main = open("main.db", include_str!("go_main.sql"));
    let named = "INSERT INTO folders (folder_id, database_name) VALUES ('n', 'folder.0001-x.db')";
    main.execute(named, []).unwrap();
    let folder = open("folder.0001-x.db", include_str!("go_folder.sql"));
    for (idx, device) in [(1, THIS_DEVICE), (2, HOME_DEVICE)] {
        let device = (idx, device);
        folder
            .execute("INSERT INTO devices VALUES (?1, ?2)", device)
            .unwrap();
    }
    let modified = then().duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let modified = i64::try_from(modified.as_nanos()).unwrap();
    for (at, file) in (1_i64..).zip(files) {
        let name = "INSERT INTO file_names VALUES (?1, ?2)";
        folder.execute(name, (at, file.name)).unwrap();
        for (device, row) in [(1, &file.here), (2, &file.there)] {
            let version = "INSERT OR IGNORE INTO file_versions (version) VALUES (?1)";
            folder.execute(version, [row.version]).unwrap();
            let add = "INSERT INTO files (device_idx, name_idx, type, modified, size, version_idx,
                                          deleted, local_flags, blocklist_hash)
                       SELECT ?1, ?2, 0, ?3, ?4, idx, ?5, ?6, ?7 FROM file_versions
                       WHERE version = ?8";
            let (deleted, flags, blocks) = (row.deleted, row.flags, &row.blocks);
            let of_file = (
                device,
                at,
                modified,
                file.size,
                deleted,
                flags,
                blocks,
                row.version,
            );
            folder.execute(add, of_file).unwrap();
            let info = "INSERT INTO fileinfos VALUES (last_insert_rowid(), ?1)";
            folder
                .execute(info, [file_info(file.name, row.mode, row.block_size)])
                .unwrap();
        }
    }
    if wal == Wal::HasTheNewest {
        for (db, newest) in [
            (
                &main,
                "INSERT INTO folders (folder_id, database_name) VALUES ('m', 'm.db')",
            ),
            (
                &folder,
                "INSERT INTO file_versions (version) VALUES ('b:1')",
            ),
        ] {
            db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                .unwrap();
            db.execute(newest, []).unwrap();
        }
    }
    let open = if wal == Wal::Gone {
        main.close().unwrap();
        folder.close().unwrap();
        None
    } else {
        Some((main, folder))
    };
    let mut index = Vec::new();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        index.push((name, std::fs::read(entry.path()).unwrap()));
    }
    drop(open);
    index
}

struct Outpost(Storage);

impl Outpost {
    fn new(index: &[(String, Vec<u8>)]) -> Self {
        let storage = Storage::new(&StorageConfig::default(), 2);
        for (name, content) in index {
            let path = Path::new("/go").join(name);
            storage.user_write(&path, content, false).unwrap();
        }
        Self(storage)
    }

    /// It is as the Go engine saw it.
    fn has(&self, path: &str, content: &[u8]) {
        let path = path_of(path);
        self.0.user_write(&path, content, false).unwrap();
        self.0.user_set_mtime(&path, then()).unwrap();
    }
}

fn path_of(path: &str) -> PathBuf {
    Path::new("/n").join(path)
}

fn go(home: &str, home_device: Option<&str>) -> GoEra {
    GoEra {
        home: home.into(),
        index: home_device.map(|home_device| GoIndex {
            dir: "/go".into(),
            folder: "n".into(),
            home_device: home_device.into(),
        }),
    }
}

/// Starts both, and returns what both have once they are in sync, and why the outpost could
/// not read the index.
async fn meet(
    outpost: Outpost,
    at_home: &[(&str, &[u8])],
    home_device: &str,
) -> (Vec<(String, Vec<u8>)>, Option<String>) {
    meet_after(outpost, at_home, "h", home_device).await
}

/// The same, and somebody told the outpost that `home` was the home in the Go era.
async fn meet_after(
    outpost: Outpost,
    at_home: &[(&str, &[u8])],
    home: &str,
    home_device: &str,
) -> (Vec<(String, Vec<u8>)>, Option<String>) {
    let storage = Storage::new(&StorageConfig::default(), 1);
    for (path, content) in at_home {
        storage.user_write(&path_of(path), content, false).unwrap();
    }
    let folders = [("n", "h")];
    let h = Machine::start_on(storage, "h", 1, &folders, Some(go("h", None)));
    let o = Machine::start_on(
        outpost.0,
        "o",
        2,
        &folders,
        Some(go(home, Some(home_device))),
    );
    // It is there before any connection.
    let index: Vec<_> = o.storage.tree(Path::new("/go"), &[]).into_iter().collect();
    join(&h, &o);
    h.until("both are in sync", || {
        h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
    })
    .await;
    let files = |m: &Machine| {
        let tree = m.storage.tree(Path::new("/n"), &[".attn"]).into_iter();
        tree.map(|(path, item)| match item {
            Item::File { content, .. } => (path, content),
            _ => (path + "/", Vec::new()),
        })
        .collect::<Vec<_>>()
    };
    let (all, unread) = (
        files(&o),
        o.engine.status("n", "h").unwrap().go_index_unread,
    );
    assert_eq!(files(&h), all);
    let after: Vec<_> = o.storage.tree(Path::new("/go"), &[]).into_iter().collect();
    assert!(index == after, "the index of the Go engine changed");
    let data = o.storage.tree(Path::new("/data"), &[]);
    assert!(
        !data.keys().any(|path| path.contains(".go")),
        "a copy is left"
    );
    stop([h, o]).await;
    (all, unread)
}

fn count(all: &[(String, Vec<u8>)], content: &[u8]) -> usize {
    all.iter().filter(|(_, c)| c == content).count()
}

fn at<'a>(all: &'a [(String, Vec<u8>)], path: &str) -> Option<&'a [u8]> {
    let found = all.iter().find(|(p, _)| p == path);
    found.map(|(_, content)| &content[..])
}

#[test]
fn an_outpost_that_was_off_takes_what_the_home_did() {
    for wal in [Wal::HasAll, Wal::HasTheNewest, Wal::Gone] {
        block_on(1, async move {
            let was: [(&'static str, &[u8]); 11] = [
                ("same", b"same"),
                ("of the same size", b"then"),
                ("touched", b"touched then"),
                ("edited", b"edited then"),
                ("deleted", b"deleted then"),
                ("gone/a", b"gone a"),
                ("gone/deep/b", b"gone b"),
                ("half/old", b"half old"),
                ("mine", b"mine then"),
                ("only mine", b"only mine then"),
                ("deleted there, edited here", b"both then"),
            ];
            let files: Vec<File> = was.iter().map(|(name, c)| both(name, c)).collect();
            let outpost = Outpost::new(&go_index(&files, wal));
            for (path, content) in was {
                outpost.has(path, content);
            }
            for (path, content) in [
                ("mine", &b"mine, by the outpost"[..]),
                ("only mine", b"only mine, by the outpost"),
                ("deleted there, edited here", b"by the outpost"),
                ("half/new", b"half new"),
                ("touched", b"touched then"),
            ] {
                outpost
                    .0
                    .user_write(&path_of(path), content, false)
                    .unwrap();
            }
            // The Go engine puts the time of the home's file on it when only that is new there.
            outpost.has("of the same size", b"here");
            let at_home: [(&str, &[u8]); 7] = [
                ("same", b"same"),
                ("of the same size", b"then"),
                ("touched", b"touched, by the home"),
                ("edited", b"edited, by the home"),
                ("added", b"added, by the home"),
                ("mine", b"mine, by the home"),
                ("only mine", b"only mine then"),
            ];
            let (all, unread) = meet(outpost, &at_home, HOME_DEVICE).await;
            assert_eq!(unread, None);
            let copies: Vec<_> = (all.iter())
                .filter(|(path, _)| path.contains("sync-conflict"))
                .collect();
            assert_eq!(copies.len(), 3, "{all:?}");
            assert_eq!(count(&all, b"here"), 1);
            assert_eq!(count(&all, b"mine, by the outpost"), 1);
            // The index does not say what was in it, so nobody can tell that the home did
            // not touch it.
            assert_eq!(count(&all, b"only mine, by the outpost"), 1);
            let others: Vec<(&str, &[u8])> = (all.iter())
                .filter(|(path, _)| !path.contains("sync-conflict"))
                .map(|(path, content)| (&path[..], &content[..]))
                .collect();
            let expected: [(&str, &[u8]); 10] = [
                ("added", b"added, by the home"),
                ("deleted there, edited here", b"by the outpost"),
                ("edited", b"edited, by the home"),
                ("half/", b""),
                ("half/new", b"half new"),
                ("mine", b"mine, by the home"),
                ("of the same size", b"then"),
                ("only mine", b"only mine then"),
                ("same", b"same"),
                ("touched", b"touched, by the home"),
            ];
            assert_eq!(others, expected);
        });
    }
}

/// The home edited one file and deleted another. The outpost has both as they were, but the
/// index does not say for sure that both machines had them.
#[test]
fn a_file_in_doubt_is_compared_by_content() {
    type Change = fn(&mut File);
    let doubts: [(&str, Change); 14] = [
        ("unsupported here", |f| f.here.flags = 1),
        ("ignored here", |f| f.here.flags = 2),
        ("to be scanned again here", |f| f.here.flags = 4),
        ("changed on a receive-only folder", |f| f.here.flags = 8),
        ("invalid there", |f| f.there.flags = 64),
        ("ignored there", |f| f.there.flags = 2),
        ("another version", |f| f.there.version = "a:2"),
        ("other blocks", |f| {
            f.there.blocks = Some(blocks_of(b"other"))
        }),
        ("no blocks", |f| {
            f.here.blocks = None;
            f.there.blocks = None;
        }),
        ("deleted there", |f| f.there.deleted = true),
        ("another mode there", |f| f.there.mode = 0o755),
        ("no mode here", |f| f.here.mode = UNKNOWN),
        ("no mode there", |f| f.there.mode = UNKNOWN),
        ("executable then, and not now", |f| {
            f.here.mode = 0o755;
            f.there.mode = 0o755;
        }),
    ];
    for (doubt, change) in doubts {
        block_on(1, async move {
            let was: [(&'static str, &[u8]); 4] = [
                ("edited", b"edited then"),
                ("deleted", b"deleted then"),
                ("sure edited", b"sure edited then"),
                ("sure deleted", b"sure deleted then"),
            ];
            let mut files: Vec<File> = was.iter().map(|(name, c)| both(name, c)).collect();
            files[..2].iter_mut().for_each(change);
            // These two say nothing about the content.
            files[2].here.flags = 16 | 32;
            let outpost = Outpost::new(&go_index(&files, Wal::HasAll));
            for (path, content) in was {
                outpost.has(path, content);
            }
            let at_home: [(&str, &[u8]); 2] = [
                ("edited", b"edited, by the home"),
                ("sure edited", b"sure edited, by the home"),
            ];
            let (all, unread) = meet(outpost, &at_home, HOME_DEVICE).await;
            assert_eq!(unread, None, "{doubt}");
            assert_eq!(at(&all, "edited"), Some(&b"edited, by the home"[..]));
            assert_eq!(count(&all, b"edited then"), 1, "{doubt}: {all:?}");
            assert_eq!(at(&all, "deleted"), Some(&b"deleted then"[..]), "{doubt}");
            assert_eq!(at(&all, "sure edited"), Some(at_home[1].1), "{doubt}");
            assert_eq!(all.len(), 4, "{doubt}: {all:?}");
        });
    }
}

/// The hashes are what `Blocks` and `BlocksHash` of the Go engine say of these files. The home
/// deleted them all.
#[test]
fn a_file_is_known_by_its_blocks() {
    let files = [
        (
            0,
            BLOCK,
            "5df6e0e2761359d30a8275058e299fcc0381534545f55cf43e41983f5d4c9456",
        ),
        (
            300_000,
            BLOCK,
            "eb45d5a61acde890695c62e3ef8b4882eb6c59dd4d354543ff7625bb9be46982",
        ),
        // Its row says nothing of the size of a block.
        (
            300_000,
            0,
            "eb45d5a61acde890695c62e3ef8b4882eb6c59dd4d354543ff7625bb9be46982",
        ),
        // It was larger once, and has kept its large blocks.
        (
            300_000,
            2 * BLOCK,
            "65bf884936841c019b24433cf1a81ab115e160e57fae14bafa530335d7033df7",
        ),
        (
            2 * BLOCK,
            BLOCK,
            "2f541d961074146383b39e44d03c4875fc95f93f176f56cd5aebc67261040df6",
        ),
    ];
    for (size, block_size, hash) in files {
        block_on(1, async move {
            let content: Vec<u8> = (0..=250).cycle().take(size).collect();
            let mut file = both("file", &content);
            let hash = (0..32).map(|at| u8::from_str_radix(&hash[2 * at..][..2], 16).unwrap());
            let hash: Vec<u8> = hash.collect();
            for row in [&mut file.here, &mut file.there] {
                (row.blocks, row.block_size) = (Some(hash.clone()), block_size);
            }
            let outpost = Outpost::new(&go_index(&[file], Wal::HasAll));
            outpost.has("file", &content);
            let (all, unread) = meet(outpost, &[], HOME_DEVICE).await;
            assert_eq!(unread, None);
            assert_eq!(
                at(&all, "file"),
                None,
                "{size} bytes, blocks of {block_size}"
            );
        });
    }
}

/// While the outpost reads the index, an edited file has its old content back, or nobody may
/// read it. The home deleted it.
#[test]
fn an_edit_that_comes_and_goes_is_no_old_file() {
    let edited = path_of("file");
    let cannot_be_read = |o: &Outpost| o.0.user_set_mode(&path_of("file"), 0).unwrap();
    for away in [|o: &Outpost| o.has("file", b"then"), cannot_be_read] {
        block_on(1, async {
            let outpost = Outpost::new(&go_index(&[both("file", b"then")], Wal::HasAll));
            outpost.has("file", b"edited");
            let storage = outpost.0.clone();
            let its = Some(go("h", Some(HOME_DEVICE)));
            let o = Machine::start_on(storage.clone(), "o", 2, &[("n", "h")], its);
            let reads_index = || {
                let data = storage.tree(Path::new("/data"), &[]);
                data.keys().any(|path| path.contains(".go"))
            };
            while !reads_index() {
                let soon = o.clock.instant() + Duration::from_micros(10);
                o.clock.sleep_until(soon).await;
            }
            away(&outpost);
            o.pause(5_000).await;
            outpost.has("file", b"edited");
            outpost.0.user_set_mode(&edited, 0o644).unwrap();
            stop([o]).await;
            let (all, _) = meet(outpost, &[], HOME_DEVICE).await;
            assert_eq!(count(&all, b"edited"), 1, "{all:?}");
        });
    }
}

/// Another machine was the home in the Go era, and this one never had what that one deleted.
#[test]
fn a_new_home_does_not_follow_the_home_of_the_go_era() {
    block_on(1, async {
        let outpost = Outpost::new(&go_index(&[both("file", b"then")], Wal::HasAll));
        outpost.has("file", b"then");
        let (all, unread) = meet_after(outpost, &[], "another", HOME_DEVICE).await;
        assert_eq!(unread, None);
        assert_eq!(at(&all, "file"), Some(&b"then"[..]));
    });
}

/// The home still has all that both had, but its first scan cannot put it into the table.
#[test]
fn what_the_home_cannot_read_is_not_deleted() {
    type Trouble = fn(&Storage);
    let troubles: [(&str, Trouble); 3] = [
        ("a file that nobody may read", |home| {
            home.user_set_mode(&path_of("notes/a"), 0).unwrap();
        }),
        ("a folder that nobody may read", |home| {
            home.user_set_mode(&path_of("notes"), 0).unwrap();
        }),
        ("two names that differ in case", |home| {
            home.user_write(&path_of("Notes/c"), b"c", false).unwrap();
        }),
    ];
    for (what, trouble) in troubles {
        block_on(1, async move {
            let was: [(&'static str, &[u8]); 2] = [("notes/a", b"then a"), ("notes/b", b"then b")];
            let files: Vec<File> = was.iter().map(|(name, c)| both(name, c)).collect();
            let outpost = Outpost::new(&go_index(&files, Wal::HasAll));
            let home = Storage::new(&StorageConfig::default(), 1);
            for (path, content) in was {
                outpost.has(path, content);
                home.user_write(&path_of(path), content, false).unwrap();
            }
            trouble(&home);
            let folders = [("n", "h")];
            let h = Machine::start_on(home, "h", 1, &folders, Some(go("h", None)));
            let its = Some(go("h", Some(HOME_DEVICE)));
            let o = Machine::start_on(outpost.0, "o", 2, &folders, its);
            join(&h, &o);
            // Two of these never get in sync: the home has something in the way.
            o.pause(10_000).await;
            for (path, content) in was {
                assert!(o.holds(&format!("n/{path}"), content), "{what}: {path}");
            }
            stop([h, o]).await;
        });
    }
}

/// Somebody puts a copy of the whole folder in its place while the home scans it for the first
/// time. That scan says nothing of the folder. The outpost connects at any moment after it.
#[test]
fn a_folder_that_is_replaced_under_the_first_scan_is_not_empty() {
    for ms in (0..200).step_by(5) {
        block_on(1, async move {
            let was: [(&'static str, &[u8]); 2] = [("a", b"both had a"), ("b", b"both had b")];
            let files: Vec<File> = was.iter().map(|(name, c)| both(name, c)).collect();
            let outpost = Outpost::new(&go_index(&files, Wal::HasAll));
            let home = Storage::new(&StorageConfig::default(), 1);
            for (path, content) in was {
                outpost.has(path, content);
                home.user_write(&path_of(path), content, false).unwrap();
            }
            let folders = [("n", "h")];
            let its = Some(go("h", Some(HOME_DEVICE)));
            let o = Machine::start_on(outpost.0, "o", 2, &folders, its);
            // It has read the index by then.
            o.pause(5_000).await;
            let h = Machine::start_on(home, "h", 1, &folders, Some(go("h", None)));
            // The first scan takes from 66 to 101 ms after the start.
            h.pause(80).await;
            let (folder, copy) = (Path::new("/n"), Path::new("/copy"));
            for (path, item) in h.storage.tree(folder, &[]) {
                if let Item::File { content, .. } = item {
                    let path = copy.join(path);
                    h.storage.user_write(&path, &content, false).unwrap();
                }
            }
            h.storage.user_rename(folder, Path::new("/old")).unwrap();
            h.storage.user_rename(copy, folder).unwrap();
            h.pause(ms).await;
            join(&h, &o);
            h.until("both are in sync", || {
                h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
            })
            .await;
            let trash = o.storage.tree(Path::new("/trash"), &[]);
            assert!(
                trash.is_empty(),
                "{ms} ms: the outpost took {trash:?} for deleted"
            );
            for (path, content) in was {
                assert!(o.holds(&format!("n/{path}"), content), "{ms} ms: {path}");
            }
            stop([h, o]).await;
        });
    }
}

/// A program at the home writes to one file all the time, so no scan can read it. The home
/// has no error for that: it only never gets up to date.
#[test]
fn a_file_that_never_rests_at_the_home_is_not_deleted() {
    block_on(1, async {
        let content = b"both had it".to_vec();
        let outpost = Outpost::new(&go_index(&[both("disk.img", &content)], Wal::HasAll));
        outpost.has("disk.img", &content);
        let home = Storage::new(&StorageConfig::default(), 1);
        home.user_write(&path_of("disk.img"), &content, false)
            .unwrap();
        let folders = [("n", "h")];
        let h = Machine::start_on(home, "h", 1, &folders, Some(go("h", None)));
        let program = CancellationToken::new();
        let (storage, clock, stopped) = (h.storage.clone(), h.clock.clone(), program.clone());
        h.tracker.spawn(async move {
            while !stopped.is_cancelled() {
                let image = path_of("disk.img");
                storage.user_set_mtime(&image, clock.now()).unwrap();
                // Less than it takes to read the file.
                let next = clock.instant() + Duration::from_micros(50);
                clock.sleep_until(next).await;
            }
        });
        let its = Some(go("h", Some(HOME_DEVICE)));
        let o = Machine::start_on(outpost.0, "o", 2, &folders, its);
        join(&h, &o);
        o.pause(10_000).await;
        assert!(o.holds("n/disk.img", &content));
        assert!(!h.is_in_sync("n", &o), "the home has never read the file");
        program.cancel();
        o.until("both are in sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
        })
        .await;
        assert!(h.holds("n/disk.img", &content) && o.holds("n/disk.img", &content));
        stop([h, o]).await;
    });
}

/// A person made both executable while the machine was off, which changes no time.
#[test]
fn a_changed_executable_bit_is_an_edit() {
    block_on(1, async {
        let index = go_index(
            &[both("edited", b"old"), both("deleted", b"kept")],
            Wal::HasAll,
        );
        let outpost = Outpost::new(&index);
        for (path, content) in [("edited", &b"old"[..]), ("deleted", b"kept")] {
            outpost.has(path, content);
            outpost.0.user_set_mode(&path_of(path), 0o755).unwrap();
        }
        let at_home: [(&str, &[u8]); 1] = [("edited", b"by the home")];
        let (all, unread) = meet(outpost, &at_home, HOME_DEVICE).await;
        assert_eq!(unread, None);
        assert_eq!(at(&all, "edited"), Some(&b"by the home"[..]));
        assert_eq!(count(&all, b"old"), 1);
        assert_eq!(at(&all, "deleted"), Some(&b"kept"[..]));
    });
}

/// The outpost goes down at each write of its first start in turn, and starts again.
#[test]
fn a_crash_while_it_reads_the_index_changes_nothing() {
    let was: [(&'static str, &[u8]); 3] = [
        ("edited", b"edited then"),
        ("deleted", b"deleted then"),
        ("gone/a", b"gone a"),
    ];
    let files: Vec<File> = was.iter().map(|(name, c)| both(name, c)).collect();
    let index = &go_index(&files, Wal::HasAll);
    let mut crashes = 0;
    for after in 0.. {
        let has_crashed = block_on(after, async move {
            let outpost = Outpost::new(index);
            for (path, content) in was {
                outpost.has(path, content);
            }
            let storage = outpost.0;
            storage.arm(Fault {
                after,
                kind: FaultKind::CrashAfter {
                    lose_unsynced: after % 2 == 0,
                },
                under: Some("/data".into()),
            });
            let its = Some(go("h", Some(HOME_DEVICE)));
            let o = Machine::start_on(storage.clone(), "o", 2, &[("n", "h")], its);
            o.pause(5_000).await;
            storage.disarm();
            let has_crashed = storage.death().is_some();
            if has_crashed {
                storage.restart();
            }
            stop([o]).await;
            let at_home: [(&str, &[u8]); 1] = [("edited", b"edited, by the home")];
            let (all, unread) = meet(Outpost(storage), &at_home, HOME_DEVICE).await;
            assert_eq!(unread, None, "crash {after}");
            assert_eq!(all.len(), 1, "crash {after}: {all:?}");
            assert_eq!(at(&all, "edited"), Some(at_home[0].1));
            has_crashed
        });
        if !has_crashed {
            break;
        }
        crashes += 1;
    }
    // Two databases with their `-wal` are copied, and the table is written.
    assert!(crashes > 10, "{crashes}");
}

#[test]
fn an_index_that_cannot_be_read_loses_nothing() {
    let was: [(&'static str, &[u8]); 2] =
        [("edited", b"edited then"), ("deleted", b"deleted then")];
    let files = || -> Vec<File> { was.iter().map(|(name, c)| both(name, c)).collect() };
    let whole = go_index(&files(), Wal::Gone);
    let mut cases = vec![
        ("no index".to_owned(), Vec::new(), HOME_DEVICE),
        ("another home".to_owned(), whole.clone(), "ANOTHER"),
        ("no folder".to_owned(), whole[..0].to_vec(), HOME_DEVICE),
    ];
    // Each page in turn, of both databases.
    for db in 0..whole.len() {
        for page in 0..whole[db].1.len() / 4096 {
            let mut index = whole.clone();
            index[db].1[page * 4096..][..4096].fill(0xff);
            cases.push((
                format!("page {page} of {}", whole[db].0),
                index,
                HOME_DEVICE,
            ));
        }
        let mut index = whole.clone();
        let half = index[db].1.len() / 2;
        index[db].1.truncate(half);
        cases.push((format!("half of {}", whole[db].0), index, HOME_DEVICE));
    }
    assert!(cases.len() > 10);
    let with_wal = go_index(&files(), Wal::HasTheNewest);
    for (name, _) in &with_wal {
        if name.ends_with("-wal") {
            cases.push((
                format!("no permission for {name}"),
                with_wal.clone(),
                HOME_DEVICE,
            ));
        }
    }
    for (what, index, home_device) in cases {
        block_on(1, async move {
            let outpost = Outpost::new(&index);
            if let Some(name) = what.strip_prefix("no permission for ") {
                let path = Path::new("/go").join(name);
                outpost.0.user_set_mode(&path, 0).unwrap();
            }
            for (path, content) in was {
                outpost.has(path, content);
            }
            let at_home: [(&str, &[u8]); 1] = [("edited", b"edited, by the home")];
            let (all, unread) = meet(outpost, &at_home, home_device).await;
            assert!(unread.is_some(), "{what}: nobody is told");
            assert_eq!(at(&all, "edited"), Some(at_home[0].1), "{what}");
            assert_eq!(count(&all, b"edited then"), 1, "{what}: {all:?}");
            assert_eq!(at(&all, "deleted"), Some(was[1].1), "{what}");
        });
    }
}

/// A person hears why the index was not read only until a later opening can read it.
#[test]
fn an_index_that_can_be_read_later_is_no_error_any_more() {
    block_on(1, async {
        let outpost = Outpost::new(&[]);
        outpost.has("a", b"both had a");
        let its = Some(go("h", Some(HOME_DEVICE)));
        let o = Machine::start_on(outpost.0, "o", 2, &[("n", "h")], its);
        let unread = || o.engine.status("n", "h").unwrap().go_index_unread;
        o.until("it misses the index", || unread().is_some()).await;
        for (name, content) in go_index(&[both("a", b"both had a")], Wal::HasAll) {
            let path = Path::new("/go").join(name);
            o.storage.user_write(&path, &content, false).unwrap();
        }
        let marker = path_of(".attn/marker");
        o.storage.user_remove(&marker).unwrap();
        o.until("the folder has stopped", || {
            !o.engine.status("n", "h").unwrap().errors.is_empty()
        })
        .await;
        o.storage.user_write(&marker, b"", false).unwrap();
        o.until("it has read the index", || unread().is_none())
            .await;
        stop([o]).await;
    });
}
