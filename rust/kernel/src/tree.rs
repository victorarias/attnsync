use std::collections::BTreeMap;
use std::fmt;

use crate::{Kind, RelPath, Segment};

pub(crate) type DirMap = BTreeMap<Segment, Node>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Node {
    File { hash: crate::Hash, exec: bool },
    Symlink { target: String },
    Folder(DirMap),
}

impl Node {
    pub(crate) fn kind(&self) -> Kind {
        match self {
            Self::File { hash, exec } => Kind::File {
                hash: *hash,
                exec: *exec,
            },
            Self::Symlink { target } => Kind::Symlink {
                target: target.clone(),
            },
            Self::Folder(_) => Kind::Folder,
        }
    }

    pub(crate) fn from_kind(kind: Kind) -> Self {
        match kind {
            Kind::File { hash, exec } => Self::File { hash, exec },
            Kind::Symlink { target } => Self::Symlink { target },
            Kind::Folder => Self::Folder(DirMap::new()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TreeError {
    MissingParent { path: RelPath, parent: RelPath },
    NonFolderParent { path: RelPath, parent: RelPath },
    HasChildren { path: RelPath },
    AlreadyExists { path: RelPath },
    NotFound { path: RelPath },
    MoveIntoDescendant { from: RelPath, to: RelPath },
}

impl fmt::Display for TreeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingParent { path, parent } => {
                write!(f, "missing parent folder {parent} for {path}")
            }
            Self::NonFolderParent { path, parent } => {
                write!(f, "ancestor {parent} of {path} is not a folder")
            }
            Self::HasChildren { path } => write!(f, "folder {path} is not empty"),
            Self::AlreadyExists { path } => write!(f, "path {path} already exists"),
            Self::NotFound { path } => write!(f, "path {path} not found"),
            Self::MoveIntoDescendant { from, to } => {
                write!(f, "cannot move {from} into its own descendant {to}")
            }
        }
    }
}

impl std::error::Error for TreeError {}

/// A validated, prefix-closed directory tree.
///
/// Internally stored as a recursive trie (`BTreeMap<Segment, Node>`), so
/// prefix-closure is enforced by construction: every strict ancestor of every
/// entry is a `Folder`, and no `File` or `Symlink` can have descendants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tree {
    pub(crate) root: DirMap,
}

impl Tree {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a tree from `(RelPath, Kind)` entries, validating strict
    /// prefix-closure: every parent folder must appear in `entries` as
    /// `Kind::Folder`, and no duplicate paths or non-folder parents may appear.
    pub fn from_entries(
        entries: impl IntoIterator<Item = (RelPath, Kind)>,
    ) -> Result<Self, TreeError> {
        let mut sorted: Vec<(RelPath, Kind)> = entries.into_iter().collect();
        sorted.sort_by(|(a, _), (b, _)| {
            let da = a.as_str().matches('/').count();
            let db = b.as_str().matches('/').count();
            da.cmp(&db).then_with(|| a.cmp(b))
        });

        let mut tree = Self::new();
        for (path, kind) in sorted {
            tree.insert_strict(&path, kind)?;
        }
        Ok(tree)
    }

    /// Inserts `path` requiring every strict ancestor to already exist as a
    /// `Folder` and refusing to overwrite an existing entry.
    fn insert_strict(&mut self, path: &RelPath, kind: Kind) -> Result<(), TreeError> {
        let (dir, leaf) = self.parent_dir_mut(path, false)?;
        if dir.contains_key(&leaf) {
            return Err(TreeError::AlreadyExists { path: path.clone() });
        }
        dir.insert(leaf, Node::from_kind(kind));
        Ok(())
    }

    /// Inserts or replaces `path`, creating missing ancestor `Folder`s if
    /// needed.
    ///
    /// - Fails with [`TreeError::NonFolderParent`] if any strict ancestor is a
    ///   `File` or `Symlink`.
    /// - Fails with [`TreeError::HasChildren`] if replacing a non-empty
    ///   `Folder` with a non-folder.
    /// - Replacing an existing `Folder` with `Kind::Folder` is a no-op that
    ///   preserves its children.
    pub fn insert(&mut self, path: &RelPath, kind: Kind) -> Result<(), TreeError> {
        self.put(path, kind, true)
    }

    /// Replaces `path` (requiring every strict ancestor to already exist as a
    /// `Folder`). Refuses to replace a non-empty `Folder` with a non-folder.
    pub fn set(&mut self, path: &RelPath, kind: Kind) -> Result<(), TreeError> {
        self.put(path, kind, false)
    }

    fn put(&mut self, path: &RelPath, kind: Kind, create_parents: bool) -> Result<(), TreeError> {
        let (dir, leaf) = self.parent_dir_mut(path, create_parents)?;
        match dir.get(&leaf) {
            Some(Node::Folder(ch)) if !ch.is_empty() && kind != Kind::Folder => {
                return Err(TreeError::HasChildren { path: path.clone() });
            }
            Some(Node::Folder(_)) if kind == Kind::Folder => return Ok(()),
            _ => {}
        }
        dir.insert(leaf, Node::from_kind(kind));
        Ok(())
    }

    /// Removes `path`. Fails with [`TreeError::HasChildren`] if `path` is a
    /// non-empty `Folder`.
    pub fn remove(&mut self, path: &RelPath) -> Result<Option<Kind>, TreeError> {
        let Ok((dir, leaf)) = self.parent_dir_mut(path, false) else {
            return Ok(None);
        };
        if let Some(Node::Folder(ch)) = dir.get(&leaf)
            && !ch.is_empty()
        {
            return Err(TreeError::HasChildren { path: path.clone() });
        }
        Ok(dir.remove(&leaf).map(|n| n.kind()))
    }

    /// Removes `path` and its entire subtree if it is a `Folder`.
    pub fn remove_subtree(&mut self, path: &RelPath) -> bool {
        let Ok((dir, leaf)) = self.parent_dir_mut(path, false) else {
            return false;
        };
        dir.remove(&leaf).is_some()
    }

    /// Moves `from` (and its entire subtree if it is a `Folder`) to `to`.
    /// Fails cleanly (leaving `self` untouched) if `from` does not exist,
    /// `to` is under `from`, `to`'s parent is missing or not a folder, or
    /// `to` already exists (unless `from == to`).
    pub fn move_subtree(&mut self, from: &RelPath, to: &RelPath) -> Result<(), TreeError> {
        if self.get(from).is_none() {
            return Err(TreeError::NotFound { path: from.clone() });
        }
        if from == to {
            return Ok(());
        }
        if to.as_str().starts_with(from.as_str())
            && to.as_str().as_bytes().get(from.as_str().len()) == Some(&b'/')
        {
            return Err(TreeError::MoveIntoDescendant {
                from: from.clone(),
                to: to.clone(),
            });
        }
        if self.get(to).is_some() {
            return Err(TreeError::AlreadyExists { path: to.clone() });
        }
        if let Some(to_parent) = to.parent() {
            match self.get(&to_parent) {
                None => {
                    return Err(TreeError::MissingParent {
                        path: to.clone(),
                        parent: to_parent,
                    });
                }
                Some(Kind::Folder) => {}
                Some(_) => {
                    return Err(TreeError::NonFolderParent {
                        path: to.clone(),
                        parent: to_parent,
                    });
                }
            }
        }
        let (dir, leaf) = self.parent_dir_mut(from, false)?;
        let node = dir.remove(&leaf).expect("verified `from` exists");
        let (to_dir, to_leaf) = self.parent_dir_mut(to, false)?;
        to_dir.insert(to_leaf, node);
        Ok(())
    }

    pub fn get(&self, path: &RelPath) -> Option<Kind> {
        self.get_node(path).map(Node::kind)
    }

    pub fn contains(&self, path: &RelPath) -> bool {
        self.get_node(path).is_some()
    }

    pub fn is_empty(&self) -> bool {
        self.root.is_empty()
    }

    /// Returns all entries in deterministic top-down lexicographical order.
    pub fn entries(&self) -> Vec<(RelPath, Kind)> {
        let mut out = Vec::new();
        collect_entries(None, &self.root, &mut out);
        out
    }

    fn get_node(&self, path: &RelPath) -> Option<&Node> {
        let mut segs = path.segments();
        let first = Segment::parse(segs.next()?).ok()?;
        let mut cur = self.root.get(&first)?;
        for s in segs {
            let seg = Segment::parse(s).ok()?;
            match cur {
                Node::Folder(ch) => cur = ch.get(&seg)?,
                _ => return None,
            }
        }
        Some(cur)
    }

    fn parent_dir_mut(
        &mut self,
        path: &RelPath,
        create_parents: bool,
    ) -> Result<(&mut DirMap, Segment), TreeError> {
        let segs: Vec<Segment> = path
            .segments()
            .map(|s| Segment::parse(s).expect("RelPath segments are pre-validated"))
            .collect();
        let (last, parents) = segs.split_last().expect("RelPath has at least one segment");

        let mut dir = &mut self.root;
        let mut walked: Option<RelPath> = None;
        for seg in parents {
            let cur_path = RelPath::join_opt(walked.as_ref(), seg);
            if !dir.contains_key(seg) {
                if create_parents {
                    dir.insert(seg.clone(), Node::Folder(DirMap::new()));
                } else {
                    return Err(TreeError::MissingParent {
                        path: path.clone(),
                        parent: cur_path,
                    });
                }
            }
            match dir.get_mut(seg).expect("just verified present") {
                Node::Folder(ch) => {
                    dir = ch;
                    walked = Some(cur_path);
                }
                _ => {
                    return Err(TreeError::NonFolderParent {
                        path: path.clone(),
                        parent: cur_path,
                    });
                }
            }
        }
        Ok((dir, last.clone()))
    }
}

fn collect_entries(parent: Option<&RelPath>, dir: &DirMap, out: &mut Vec<(RelPath, Kind)>) {
    for (seg, node) in dir {
        let p = RelPath::join_opt(parent, seg);
        out.push((p.clone(), node.kind()));
        if let Node::Folder(ch) = node {
            collect_entries(Some(&p), ch, out);
        }
    }
}
