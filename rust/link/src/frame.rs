//! What two machines say to each other. A path is checked while its frame is
//! decoded, so nothing behind the decoder sees one that leaves the folder.

use std::time::SystemTime;

use attnsync_kernel::{Hash, Kind, RelPath};
use serde::{Deserialize, Serialize};

/// The first bytes of a stream, both ways. The last one is the version. Released
/// versions of attn speak version 1, so every change to what a frame looks like
/// on the stream needs a new one: machines are updated one after the other, and
/// an older one would read a newer frame as something else. The kernel's `Kind`,
/// `Hash` and `RelPath` are in frames too. A test holds the bytes of each kind of
/// frame.
///
/// Where two versions meet, no file changes, and the connection ends as
/// [`Ended::OtherVersion`](crate::Ended::OtherVersion), which tells the person to
/// update the older machine. attn connects only machines of the same build, so
/// its users see that notice instead.
pub(crate) const PREAMBLE: [u8; 10] = *b"attnsync\x00\x01";

/// A tripwire for a broken peer. The largest frames are a piece of a file
/// (128 KiB) and a part of a list (64 KiB and one entry). What else can grow with
/// the folder has its own limit, like [`MAX_PROBLEMS`].
pub const MAX_FRAME_BYTES: usize = 4 << 20;

/// Where [`changes`] ends a frame, so that a long list shares the stream with
/// the other folders.
const CHANGES_BYTES: usize = 64 << 10;

/// How many problems a [`Status`] names. A person starts with the first few, and
/// a folder can have one for each of its files.
pub const MAX_PROBLEMS: usize = 100;

/// A folder on this connection. The outpost picks the number in its `Hello`. Each of two
/// machines can be the home of a folder that the other has too, so a number alone could
/// mean two folders.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Port {
    pub of: Side,
    pub number: u16,
}

/// Whose number a port has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Side {
    /// The one that sends the frame.
    Sender,
    Receiver,
}

impl Port {
    /// A port that this side picks.
    pub fn mine(number: u16) -> Self {
        let of = Side::Sender;
        Self { of, number }
    }

    /// What the other side calls the same port.
    pub fn turned(self) -> Self {
        let of = match self.of {
            Side::Sender => Side::Receiver,
            Side::Receiver => Side::Sender,
        };
        Self { of, ..self }
    }
}

/// Drawn at random and never counted, so a table that is deleted or restored
/// cannot use one twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OpId(pub u64);

/// Never used twice on one connection, over all folders. The answer to a `Get` can
/// arrive when nobody waits for it any more, because the transfer or its folder
/// has ended. Whoever gets it drops it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct GetId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TermId(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Frame {
    Hello(Port, Hello),
    Welcome(Port, Welcome),
    /// This side serves the folder no longer, and why. The peer may say `Hello`
    /// again.
    Closed(Port, String),
    Folder(Port, Msg),
}

/// An outpost asks for a folder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub folder: String,
    /// The home's state that its agreed list was last true for.
    pub agreed: Option<(TermId, u64)>,
    pub ignores: Ignores,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    pub term: TermId,
    /// Whether the home knows the state that the outpost's agreed list is from.
    pub trusted: bool,
    pub ignores: Ignores,
}

/// What one side leaves out of the folder, and how its disk compares names. Each
/// side leaves out what the other one ignores too. Which of it may be deleted with
/// its folder is not said: that is for the machine that holds it to decide.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ignores {
    pub patterns: Vec<String>,
    pub case_sensitive: bool,
    pub normalization_sensitive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
    // From the home.
    /// What is new since the last `Changes` on this connection. The first ones
    /// are the whole list.
    Changes {
        put: Vec<Entry>,
        gone: Vec<RelPath>,
    },
    /// The `Changes` before it are complete up to here.
    At {
        counter: u64,
    },
    Answer {
        op: OpId,
        counter: u64,
        result: Result<(), Refusal>,
    },
    RecentAnswer {
        counter: u64,
        accepted: Vec<OpId>,
    },

    // From an outpost.
    /// Offers of an earlier connection whose answer never came.
    Recent {
        ops: Vec<OpId>,
    },
    Offer {
        op: OpId,
        change: Change,
    },
    Status(Status),

    // From both. Who needs a file asks for it, one piece at a time. A `Get` says
    // all that the other side needs, so that one keeps nothing about a transfer.
    Get {
        id: GetId,
        path: RelPath,
        hash: Hash,
        piece: u32,
    },
    Piece {
        id: GetId,
        piece: u32,
        hash: Hash,
        /// `serde_bytes` changes nothing on the stream, and is 4 times faster.
        #[serde(with = "serde_bytes")]
        bytes: Vec<u8>,
    },
    /// The file no longer holds that content.
    NotThere {
        id: GetId,
    },

    // The home asks an outpost that has nothing left to do whether it has the same.
    /// `digest` is over all that both sides sync, in the home's state `counter`.
    Audit {
        counter: u64,
        digest: Hash,
    },
    /// None if the home's next state came before the outpost was done with this one.
    AuditResult {
        counter: u64,
        same: Option<bool>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: RelPath,
    pub kind: Kind,
    pub size: u64,
    #[serde(with = "time")]
    pub mtime: SystemTime,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    Put {
        new: Entry,
        base: Option<Kind>,
        /// For a conflict copy: the path that it is a copy of.
        original: Option<RelPath>,
    },
    Delete {
        path: RelPath,
        base: Kind,
    },
    RenameCase {
        from: RelPath,
        to: RelPath,
        base: Kind,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    /// The home's path does not hold the offer's base.
    Changed,
    /// Another name there differs by case only.
    NameTaken {
        existing: RelPath,
    },
    /// The outpost no longer had the content when the home asked for it.
    SourceGone,
    NoSpace,
    Failed(String),
}

/// What an outpost says about itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    /// Made by [`Status::busy`].
    Busy {
        /// The newest state of the home of which it has everything, though it has changed
        /// something itself since.
        has: Option<u64>,
        left: u64,
        /// The first [`MAX_PROBLEMS`].
        problems: Vec<Problem>,
        problem_count: u64,
    },
    /// It compared with the home's state `at` and has nothing left to do.
    Idle { at: u64 },
}

impl Status {
    /// Names the first problems and counts them all.
    pub fn busy(has: Option<u64>, left: u64, problems: impl IntoIterator<Item = Problem>) -> Self {
        let mut problems = problems.into_iter();
        let named: Vec<Problem> = problems.by_ref().take(MAX_PROBLEMS).collect();
        Self::Busy {
            has,
            left,
            problem_count: (named.len() + problems.count()) as u64,
            problems: named,
        }
    }

    /// The newest state of the home of which the outpost has everything.
    pub fn has(&self) -> Option<u64> {
        match self {
            Self::Busy { has, .. } => *has,
            Self::Idle { at } => Some(*at),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub path: Option<RelPath>,
    pub what: String,
}

/// Whether it is before 1970, and how far from it. A file can be older, which
/// serde's own form cannot say.
mod time {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

    pub fn serialize<S: Serializer>(at: &SystemTime, s: S) -> Result<S::Ok, S::Error> {
        match at.duration_since(UNIX_EPOCH) {
            Ok(after) => (false, after),
            Err(e) => (true, e.duration()),
        }
        .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SystemTime, D::Error> {
        let (before, distance) = <(bool, Duration)>::deserialize(d)?;
        let at = if before {
            UNIX_EPOCH.checked_sub(distance)
        } else {
            UNIX_EPOCH.checked_add(distance)
        };
        at.ok_or_else(|| de::Error::custom("not a time"))
    }
}

/// A list of changes in as many messages as it needs. No change at all needs none.
pub fn changes(put: Vec<Entry>, gone: Vec<RelPath>) -> impl Iterator<Item = Msg> {
    let mut put = put.into_iter().peekable();
    let mut gone = gone.into_iter().peekable();
    std::iter::from_fn(move || {
        let mut room = CHANGES_BYTES;
        let mut fits = |bytes: usize| {
            let fits = room > 0;
            room = room.saturating_sub(bytes);
            fits
        };
        let put: Vec<Entry> =
            std::iter::from_fn(|| put.next_if(|e| fits(entry_bytes(e)))).collect();
        let gone: Vec<RelPath> =
            std::iter::from_fn(|| gone.next_if(|p| fits(p.as_str().len()))).collect();
        (!put.is_empty() || !gone.is_empty()).then_some(Msg::Changes { put, gone })
    })
}

/// About how long an entry is on the stream.
fn entry_bytes(entry: &Entry) -> usize {
    let kind = match &entry.kind {
        Kind::File { hash, .. } => hash.0.len(),
        Kind::Folder => 0,
        Kind::Symlink { target } => target.len(),
    };
    size_of::<Entry>() + entry.path.as_str().len() + kind
}
