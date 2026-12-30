//! Reads one fact from the index of the Go engine (F5): which files this machine and the home
//! both had, so that the first comparison of this engine can tell an edit from an old file.
//!
//! Only a private copy of the index is ever opened. The Go engine must have stopped.
//!
//! The Go engine is what attn 0.20.0 and older sync with. Its sources, such as
//! `lib/model/folder_sendrecv.go`, are in this repository at the tag `v0.1.14`.

mod device;

use std::io;
use std::path::{Path, PathBuf};

use attnsync_disk::{Disk, DiskFile};
use attnsync_store::{NfcPath, StoreError, read_copy};
use rusqlite::{Connection, OptionalExtension};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub use device::go_device_id;

/// Where the Go engine kept what it knew about a folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GoIndex {
    /// Holds `main.db` and a database for each folder.
    pub dir: PathBuf,
    /// The folder's id there.
    pub folder: String,
    /// The Go engine's id of the home ([`go_device_id`]).
    pub home_device: String,
}

/// A file that this machine and the home both had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Was {
    pub path: NfcPath,
    pub exec: bool,
    /// The SHA-256 of the SHA-256 of each block.
    blocks: [u8; 32],
    block_size: usize,
}

impl Was {
    /// The BLAKE3 hash of what is in `file`, if that is what both machines had. Its size and
    /// time do not say so: the Go engine can put the time of the home's file on one that a
    /// person has just edited here (`shortcutFile` in `lib/model/folder_sendrecv.go`).
    pub async fn hash_if_same(
        &self,
        file: &mut impl DiskFile,
        cancel: &CancellationToken,
    ) -> io::Result<Option<[u8; 32]>> {
        let (mut ours, mut blocks, mut block) =
            (blake3::Hasher::new(), Sha256::new(), Sha256::new());
        let (mut at, mut left) = (0, self.block_size);
        loop {
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let piece = file.read_at(at, left.min(PIECE)).await?;
            if piece.is_empty() {
                // The last block, unless the one before it was full. An empty file has one.
                if left < self.block_size || at == 0 {
                    blocks.update(block.finalize());
                }
                break;
            }
            ours.update(&piece);
            block.update(&piece);
            at += piece.len() as u64;
            left -= piece.len();
            if left == 0 {
                blocks.update(block.finalize_reset());
                left = self.block_size;
            }
        }
        let is_same = blocks.finalize()[..] == self.blocks;
        Ok(is_same.then(|| *ours.finalize().as_bytes()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unreadable {
    Cancelled,
    /// For a person.
    Because(String),
}

impl From<io::Error> for Unreadable {
    fn from(e: io::Error) -> Self {
        Self::Because(e.to_string())
    }
}

impl From<StoreError> for Unreadable {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Cancelled => Self::Cancelled,
            e => Self::Because(e.to_string()),
        }
    }
}

/// How the Go engine names its own machine.
const THIS_DEVICE: &str = "7777777-777777N-7777777-777777N-7777777-777777N-7777777-77777Q4";

/// A row with one of these is not what the machine has on its disk, or not what it would
/// send: unsupported, ignored, to be scanned again, changed on a receive-only folder, or
/// marked invalid by the other side.
const NOT_WHAT_IS_THERE: i64 = 1 | 2 | 4 | 8 | 64;

/// No larger than the smallest block.
const PIECE: usize = 128 << 10;

/// What the index says both machines had. Copies it into `scratch`, a folder that nobody else
/// uses, and removes that at the end. After any error the caller knows nothing about any file.
pub async fn read<D: Disk>(
    disk: &D,
    index: &GoIndex,
    scratch: &Path,
    tracker: &TaskTracker,
    cancel: &CancellationToken,
) -> Result<Vec<Was>, Unreadable> {
    clear(disk, scratch).await?;
    disk.make_dir(scratch).await?;
    let copies = Copies {
        disk,
        scratch: disk.resolve_root(scratch).await?,
        tracker,
        cancel,
    };
    let done = copies.read(index).await;
    // What is left over is cleared the next time.
    let _ = clear(disk, scratch).await;
    done
}

struct Copies<'a, D> {
    disk: &'a D,
    scratch: PathBuf,
    tracker: &'a TaskTracker,
    cancel: &'a CancellationToken,
}

impl<D: Disk> Copies<'_, D> {
    async fn read(&self, index: &GoIndex) -> Result<Vec<Was>, Unreadable> {
        let dir = self.disk.resolve_root(&index.dir).await?;
        let folder = index.folder.clone();
        let main = dir.join("main.db");
        let name = self.query(&main, "main.db", move |main| {
            let name = "SELECT database_name FROM folders WHERE folder_id = ?1";
            let name = main.query_row(name, [folder], |r| r.get::<_, Option<String>>(0));
            Ok(name.optional()?.flatten())
        });
        let Some(name) = name.await? else {
            return Err(Unreadable::Because("the folder is not in the index".into()));
        };
        let home = index.home_device.clone();
        let folder = dir.join(name);
        let both = self.query(&folder, "folder.db", move |db| {
            let ours = db
                .prepare("SELECT 1 FROM devices WHERE device_id = ?1")?
                .exists([&home])?;
            if ours {
                agreed(db, &home).map(Some)
            } else {
                Ok(None)
            }
        });
        let of_another = || Unreadable::Because("the index does not know the home".into());
        both.await?.ok_or_else(of_another)
    }

    async fn query<T: Send + 'static>(
        &self,
        database: &Path,
        copy: &str,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Unreadable> {
        let copy = self.scratch.join(copy);
        self.copy(database, &copy).await?;
        // What the Go engine wrote last can still be there. If it stopped well, there is none.
        match self.copy(&with_wal(database), &with_wal(&copy)).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            copied => copied?,
        }
        let backend = self.disk.db_backend();
        Ok(read_copy(&copy, backend, self.tracker, self.cancel.clone(), read).await?)
    }

    async fn copy(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut from = self.disk.open(from).await?;
        let mut to = self.disk.create_new(to).await?;
        let mut at = 0;
        loop {
            let piece = from.read_at(at, PIECE).await?;
            if piece.is_empty() {
                return Ok(());
            }
            to.write_at(at, &piece).await?;
            at += piece.len() as u64;
        }
    }
}

fn with_wal(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_owned();
    name.push("-wal");
    name.into()
}

async fn clear<D: Disk>(disk: &D, scratch: &Path) -> io::Result<()> {
    let left = match disk.read_dir(scratch).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        left => left?,
    };
    for entry in left {
        disk.remove_file(&scratch.join(entry.name)).await?;
    }
    disk.remove_empty_dir(scratch).await
}

/// The files of which both machines had the same version, and nothing said otherwise.
fn agreed(db: &Connection, home: &str) -> rusqlite::Result<Vec<Was>> {
    let mut rows = db.prepare(
        "SELECT n.name, here.blocklist_hash, i.fiprotobuf, j.fiprotobuf
         FROM files here
         JOIN files there ON there.name_idx = here.name_idx
         JOIN file_names n ON n.idx = here.name_idx
         JOIN fileinfos i ON i.sequence = here.sequence
         JOIN fileinfos j ON j.sequence = there.sequence
         WHERE here.device_idx = (SELECT idx FROM devices WHERE device_id = ?1)
           AND there.device_idx = (SELECT idx FROM devices WHERE device_id = ?2)
           AND here.version_idx = there.version_idx
           AND here.blocklist_hash = there.blocklist_hash
           AND here.local_flags & ?3 = 0 AND there.local_flags & ?3 = 0
           AND here.deleted = 0 AND there.deleted = 0
           AND here.type = 0 AND there.type = 0",
    )?;
    let mut rows = rows.query((THIS_DEVICE, home, NOT_WHAT_IS_THERE))?;
    let mut all = Vec::new();
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        let info =
            |column| Ok::<_, rusqlite::Error>(FileInfo::parse(row.get_ref(column)?.as_blob()?));
        // What we do not understand is compared by content.
        let (Ok(path), Ok(blocks), Some(here), Some(there)) =
            (NfcPath::parse(&name), row.get(1), info(2)?, info(3)?)
        else {
            continue;
        };
        if let (Some(exec), Some(block_size)) = (here.exec, here.block_size())
            && there.exec == here.exec
        {
            all.push(Was {
                path,
                exec,
                blocks,
                block_size,
            });
        }
    }
    Ok(all)
}

/// What counts of a `FileInfo` of `proto/dbproto/structs.proto`.
struct FileInfo {
    /// Whether the owner may execute the file. None if the machine did not know.
    exec: Option<bool>,
    raw_block_size: u64,
}

impl FileInfo {
    fn parse(info: &[u8]) -> Option<Self> {
        const PERMISSIONS: u64 = 4;
        const NO_PERMISSIONS: u64 = 8;
        const BLOCK_SIZE: u64 = 13;
        let (mut rest, mut permissions, mut is_unknown, mut raw_block_size) = (info, 0, false, 0);
        while !rest.is_empty() {
            let key = varint(&mut rest)?;
            match (key >> 3, key & 7) {
                (field, 0) => {
                    let value = varint(&mut rest)?;
                    match field {
                        PERMISSIONS => permissions = value,
                        NO_PERMISSIONS => is_unknown = value != 0,
                        BLOCK_SIZE => raw_block_size = value,
                        _ => {}
                    }
                }
                (_, 1) => rest = rest.get(8..)?,
                (_, 2) => {
                    let len = varint(&mut rest)?;
                    rest = rest.get(usize::try_from(len).ok()?..)?;
                }
                (_, 5) => rest = rest.get(4..)?,
                _ => return None,
            }
        }
        Some(Self {
            exec: (!is_unknown).then_some(permissions & 0o100 != 0),
            raw_block_size,
        })
    }

    /// As `FileInfo.BlockSize` in `lib/protocol/bep_fileinfo.go` has it.
    fn block_size(&self) -> Option<usize> {
        const LEAST: usize = 128 << 10;
        Some(usize::try_from(self.raw_block_size).ok()?.max(LEAST))
    }
}

fn varint(rest: &mut &[u8]) -> Option<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (byte, after) = rest.split_first()?;
        *rest = after;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}
