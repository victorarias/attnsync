//! A folder's home moves to another machine, or the move is taken back.
//!
//! The home ends its own role first ([`crate::Engine::freeze`]), so that no two machines have
//! it. Everything else happens while no engine has the folder open: [`ClosedFolder`].

use std::collections::BTreeMap;
use std::fmt;

use attnsync_disk::{Disk, FolderError, IgnoreList, open_table};
use attnsync_kernel::{Hash, Kind, RelPath};
use attnsync_link::Ignores;
use attnsync_store::{AcceptedOp, Role, Store, StoreError};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::audit::digest;
use crate::convert::{entry_kind, kind_of, nfc_path, rel_path};
use crate::ignores::PeerIgnores;
use crate::{EngineConfig, FolderSpec};

/// What the next home needs of the last one. The caller carries it there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frozen(attnsync_store::Frozen);

/// By which the next home can tell that it has what the last one had.
#[derive(Serialize, Deserialize)]
pub(crate) struct Proof {
    /// Over what the last home had when it froze, without what either of the two leaves out.
    pub digest: Hash,
    /// What the last home leaves out.
    pub ignores: Ignores,
}

#[derive(Serialize, Deserialize)]
struct Carried {
    follows: Vec<(String, u64)>,
    accepted: Vec<(String, u64, RelPath, Option<Kind>)>,
    proof: Vec<u8>,
}

impl Frozen {
    pub(crate) fn new(frozen: attnsync_store::Frozen) -> Self {
        Self(frozen)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let accepted = self.0.accepted.iter().map(|op| {
            let kind = op.kind.as_ref().map(kind_of);
            (op.outpost.clone(), op.op_id, rel_path(&op.path), kind)
        });
        let carried = Carried {
            follows: self.0.follows.clone(),
            accepted: accepted.collect(),
            proof: self.0.proof.clone(),
        };
        postcard::to_stdvec(&carried).expect("plain data")
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        let carried: Carried = postcard::from_bytes(bytes).map_err(|e| e.to_string())?;
        let accepted = carried.accepted.into_iter();
        let accepted = accepted.map(|(outpost, op_id, path, kind)| {
            Ok(AcceptedOp {
                outpost,
                op_id,
                path: nfc_path(&path)?,
                kind: kind.as_ref().map(entry_kind),
            })
        });
        Ok(Self(attnsync_store::Frozen {
            follows: carried.follows,
            accepted: accepted.collect::<Result<_, String>>()?,
            proof: carried.proof,
        }))
    }
}

impl Proof {
    pub fn to_bytes(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("plain data")
    }
}

#[derive(Debug)]
pub enum MoveError {
    /// This machine does not have what the last home had when it froze, or leaves out more
    /// names than it did then. The last home can go on ([`ClosedFolder::resume_home`]).
    NotTheSame,
    /// The table has another role, or is an outpost's that went down in the middle of a
    /// change. Nothing has changed.
    Refused(String),
    /// Nobody knows whether the step is done. It can be made again.
    Folder(FolderError),
}

impl fmt::Display for MoveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MoveError::NotTheSame => {
                f.write_str("this machine does not have all that the last home had")
            }
            MoveError::Refused(why) => f.write_str(why),
            MoveError::Folder(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for MoveError {}

impl From<StoreError> for MoveError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::InvalidArgument(why) => MoveError::Refused(why),
            e => MoveError::Folder(e.into()),
        }
    }
}

impl From<FolderError> for MoveError {
    fn from(e: FolderError) -> Self {
        MoveError::Folder(e)
    }
}

/// A folder that no engine has open. Its table refuses to be opened twice.
///
/// Each step is one commit. A step that is already done changes nothing. A machine that has
/// lost its table has no role to give up, and can open the folder in any.
pub struct ClosedFolder<'a, D: Disk> {
    pub cfg: &'a EngineConfig,
    pub spec: &'a FolderSpec,
    pub disk: &'a D,
    pub tracker: &'a TaskTracker,
    pub ctx: &'a CancellationToken,
}

impl<D: Disk> ClosedFolder<'_, D> {
    /// What [`crate::Engine::freeze`] answered, for someone who lost it. None if this machine
    /// has not frozen, or has gone on since.
    pub async fn frozen(&self) -> Result<Option<Frozen>, MoveError> {
        let Some(store) = self.open().await? else {
            return Ok(None);
        };
        let done = store.frozen().await;
        close(store, done.map(|frozen| frozen.map(Frozen))).await
    }

    /// This outpost becomes the home after the one that froze.
    pub async fn take_over(&self, frozen: Frozen) -> Result<(), MoveError> {
        let Some(store) = self.open().await? else {
            return Err(MoveError::NotTheSame);
        };
        let done = async {
            if store.meta().await?.role != Role::Home && !self.has_all(&store, &frozen).await? {
                return Err(MoveError::NotTheSame);
            }
            Ok(store.take_over(frozen.0).await?)
        };
        let done = done.await;
        close(store, done).await
    }

    /// This home, which has frozen, goes on. Refused once it has met the next one: the way
    /// back is then another move.
    pub async fn resume_home(&self) -> Result<(), MoveError> {
        let Some(store) = self.open().await? else {
            return Ok(());
        };
        let done = store.resume_home().await;
        close(store, done).await
    }

    /// This home is an outpost again, and knows what it had agreed on before it took over.
    pub async fn give_back(&self) -> Result<(), MoveError> {
        let Some(store) = self.open().await? else {
            return Ok(());
        };
        let done = store.give_back().await;
        close(store, done).await
    }

    async fn open(&self) -> Result<Option<Store>, FolderError> {
        let database = self.cfg.database(&self.spec.id);
        open_table(self.disk, &database, self.tracker, self.ctx.child_token()).await
    }

    /// Whether this outpost and the last home agree on all that the last home had. What a
    /// person has changed here since is not in the agreed list, and is no reason to refuse.
    async fn has_all(&self, store: &Store, frozen: &Frozen) -> Result<bool, MoveError> {
        let Ok(proof) = postcard::from_bytes::<Proof>(&frozen.0.proof) else {
            return Ok(false);
        };
        let root = self.disk.resolve_root(&self.spec.root).await;
        let root = root.map_err(StoreError::Io)?;
        let names = self.disk.fs_behavior(&root.join(".attn")).await;
        let names = names.map_err(StoreError::Io)?;
        let here = IgnoreList::new(self.spec.ignores.clone());
        let there = PeerIgnores::new(&proof.ignores);
        let agreed: BTreeMap<RelPath, Kind> = store
            .list_agreed()
            .await?
            .iter()
            .map(|row| (rel_path(&row.path), kind_of(&row.kind)))
            .filter(|(path, _)| !here.is_ignored_path(path.as_str(), names) && !there.hides(path))
            .collect();
        Ok(digest(agreed.iter()) == proof.digest)
    }
}

/// The table is free again before the caller hears how the step went.
async fn close<T, E: Into<MoveError>>(store: Store, done: Result<T, E>) -> Result<T, MoveError> {
    let closed = store.close().await;
    let done = done.map_err(Into::into)?;
    closed?;
    Ok(done)
}
