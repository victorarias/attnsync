// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use go::errors::{self, Error, PathError};
use go::filepath;
use parking_lot::Mutex;

use crate::notify::DoNotWatchFn;
use crate::util::{base, index_sep, indexrel, path_error};
use crate::watchpoint::Watchpoint;

pub(crate) static ERR_SKIP: LazyLock<Error> = LazyLock::new(|| errors::new("notify: skip"));

pub(crate) type WalkPathFunc<'a> = dyn FnMut(&Node, bool) -> Result<(), Error> + 'a;

pub(crate) type WalkFunc<'a> = dyn FnMut(&Node) -> Result<(), Error> + 'a;

fn errnotexist(name: &str) -> Error {
    Error::from_value(PathError {
        op: "Node".to_string(),
        path: name.to_string(),
        err: errors::ERR_NOT_EXIST.clone(),
    })
}

/// Go's `node`, a value holding two maps: clones share the maps, as copies
/// of a Go `node` do. `Default` is Go's `node{}` (nil maps).
#[derive(Clone, Default)]
pub(crate) struct Node {
    pub(crate) name: String,
    pub(crate) watch: Watchpoint,
    pub(crate) child: Children,
}

/// Go's `map[string]node`: clones share the map, `Default` is the nil map.
#[derive(Clone, Default)]
pub(crate) struct Children(Option<Arc<Mutex<HashMap<String, Node>>>>);

impl Children {
    /// Go's `make(map[string]node)`.
    pub(crate) fn make() -> Children {
        Children(Some(Arc::default()))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |m| m.lock().len())
    }

    /// Go's `child[name]`: the zero node when absent.
    pub(crate) fn get(&self, name: &str) -> Node {
        self.lookup(name).unwrap_or_default()
    }

    /// Go's `nd, ok := child[name]`.
    pub(crate) fn lookup(&self, name: &str) -> Option<Node> {
        self.0.as_ref()?.lock().get(name).cloned()
    }

    /// Go's `child[name] = nd`; like Go, it panics on the nil map.
    pub(crate) fn set(&self, name: String, nd: Node) {
        self.0
            .as_ref()
            .expect("assignment to entry in nil map")
            .lock()
            .insert(name, nd);
    }

    /// Go's `delete(child, name)`.
    pub(crate) fn delete(&self, name: &str) {
        if let Some(m) = &self.0 {
            m.lock().remove(name);
        }
    }

    /// The entries, for Go's `range child`.
    pub(crate) fn entries(&self) -> Vec<(String, Node)> {
        self.0.as_ref().map_or_else(Vec::new, |m| {
            m.lock()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
    }
}

pub(crate) fn newnode(name: &str) -> Node {
    Node {
        name: name.to_string(),
        watch: Watchpoint::make(),
        child: Children::make(),
    }
}

/// Go's `os.Open(name)` and `f.Readdirnames(-1)`. Names that are not UTF-8
/// are left out.
fn readdirnames(name: &str) -> Result<Vec<String>, Error> {
    let dir = std::fs::read_dir(name).map_err(|e| path_error("open", name, e))?;
    let mut names = Vec::new();
    for entry in dir {
        let entry = entry.map_err(|e| path_error("readdirent", name, e))?;
        if let Ok(n) = entry.file_name().into_string() {
            names.push(n);
        }
    }
    Ok(names)
}

impl Node {
    fn addchild(&self, name: &str, base: &str) -> Node {
        match self.child.lookup(base) {
            Some(child) => child,
            None => {
                let child = newnode(name);
                self.child.set(base.to_string(), child.clone());
                child
            }
        }
    }

    pub(crate) fn add(&self, name: &str) -> Node {
        let Some(mut i) = indexrel(&self.name, name) else {
            return Node::default();
        };
        let mut nd = self.clone();
        while let Some(j) = index_sep(&name[i..]) {
            nd = nd.addchild(&name[..i + j], &name[i..i + j]);
            i += j + 1;
        }
        nd.addchild(name, &name[i..])
    }

    pub(crate) fn add_dir(
        &self,
        f: &mut WalkFunc<'_>,
        do_not_watch: Option<&DoNotWatchFn>,
    ) -> Result<(), Error> {
        let mut stack = vec![self.clone()];
        while let Some(nd) = stack.pop() {
            match f(&nd) {
                Ok(()) => {}
                Err(err) if err == *ERR_SKIP => continue,
                Err(err) => {
                    return Err(Error::from_value(PathError {
                        op: "error while traversing".to_string(),
                        path: nd.name.clone(),
                        err,
                    }));
                }
            }
            // TODO(rjeczalik): tolerate open failures - add failed names to
            // AddDirError and notify users which names are not added to the tree.
            let names = readdirnames(&nd.name)?;
            for name in names {
                let name = filepath::join(&[nd.name.as_str(), name.as_str()]);
                if let Some(do_not_watch) = do_not_watch
                    && do_not_watch(&name)
                {
                    continue;
                }
                let fi =
                    std::fs::symlink_metadata(&name).map_err(|e| path_error("lstat", &name, e))?;
                if fi.file_type().is_dir() {
                    stack.push(nd.addchild(&name, &name[nd.name.len() + 1..]));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn get(&self, name: &str) -> Result<Node, Error> {
        let Some(mut i) = indexrel(&self.name, name) else {
            return Err(errnotexist(name));
        };
        let mut nd = self.clone();
        while let Some(j) = index_sep(&name[i..]) {
            match nd.child.lookup(&name[i..i + j]) {
                Some(child) => nd = child,
                None => return Err(errnotexist(name)),
            }
            i += j + 1;
        }
        match nd.child.lookup(&name[i..]) {
            Some(child) => Ok(child),
            None => Err(errnotexist(name)),
        }
    }

    pub(crate) fn del(&self, name: &str) -> Result<(), Error> {
        let Some(mut i) = indexrel(&self.name, name) else {
            return Err(errnotexist(name));
        };
        let mut nd = self.clone();
        let mut stack = vec![nd.clone()];
        while let Some(j) = index_sep(&name[i..]) {
            match nd.child.lookup(&name[i..i + j]) {
                Some(child) => nd = child,
                None => return Err(errnotexist(&name[..i + j])),
            }
            stack.push(nd.clone());
            i += j + 1;
        }
        if nd.child.lookup(&name[i..]).is_none() {
            return Err(errnotexist(name));
        }
        nd.child.delete(&name[i..]);
        let mut name = name[i..].to_string();
        let mut i = stack.len();
        while i != 0 {
            nd = stack[i - 1].clone();
            let child = nd.child.get(&name);
            if child.watch.len() > 1 || child.child.len() != 0 {
                break;
            }
            // Go sets the child copy's maps to nil here, which changes nothing.
            nd.child.delete(&name);
            name = base(&nd.name).to_string();
            i -= 1;
        }
        Ok(())
    }

    pub(crate) fn walk(
        &self,
        f: &mut WalkFunc<'_>,
        do_not_watch: Option<&DoNotWatchFn>,
    ) -> Result<(), Error> {
        let mut stack = vec![self.clone()];
        while let Some(nd) = stack.pop() {
            match f(&nd) {
                Ok(()) => {}
                Err(err) if err == *ERR_SKIP => continue,
                Err(err) => return Err(err),
            }
            for (name, nd) in nd.child.entries() {
                if name.is_empty() {
                    // Node storing inactive watchpoints has empty name, skip it
                    // form traversing. Root node has also an empty name, but it
                    // never has a parent node.
                    continue;
                }
                if let Some(do_not_watch) = do_not_watch
                    && do_not_watch(&nd.name)
                {
                    continue;
                }
                stack.push(nd);
            }
        }
        Ok(())
    }

    pub(crate) fn walk_path(&self, name: &str, f: &mut WalkPathFunc<'_>) -> Result<(), Error> {
        let Some(mut i) = indexrel(&self.name, name) else {
            return Err(errnotexist(name));
        };
        let mut nd = self.clone();
        while let Some(j) = index_sep(&name[i..]) {
            match f(&nd, false) {
                Ok(()) => {}
                Err(err) if err == *ERR_SKIP => return Ok(()),
                Err(err) => return Err(err),
            }
            match nd.child.lookup(&name[i..i + j]) {
                Some(child) => nd = child,
                None => return Err(errnotexist(&name[..i + j])),
            }
            i += j + 1;
        }
        match f(&nd, false) {
            Ok(()) => {}
            Err(err) if err == *ERR_SKIP => return Ok(()),
            Err(err) => return Err(err),
        }
        match nd.child.lookup(&name[i..]) {
            Some(child) => nd = child,
            None => return Err(errnotexist(name)),
        }
        match f(&nd, true) {
            Ok(()) => Ok(()),
            Err(err) if err == *ERR_SKIP => Ok(()),
            Err(err) => Err(err),
        }
    }
}

pub(crate) struct Root {
    pub(crate) nd: Node,
}

impl Root {
    fn addroot(&self, name: &str) -> Node {
        let vol = filepath::volume_name(name);
        if !vol.is_empty() {
            return match self.nd.child.lookup(vol) {
                Some(root) => root,
                None => self.nd.addchild(vol, vol),
            };
        }
        self.nd.clone()
    }

    fn root(&self, name: &str) -> Result<Node, Error> {
        let vol = filepath::volume_name(name);
        if !vol.is_empty() {
            return match self.nd.child.lookup(vol) {
                Some(nd) => Ok(nd),
                None => Err(errnotexist(name)),
            };
        }
        Ok(self.nd.clone())
    }

    pub(crate) fn add(&self, name: &str) -> Node {
        self.addroot(name).add(name)
    }

    #[allow(dead_code)] // unused in Go as well
    pub(crate) fn add_dir(
        &self,
        dir: &str,
        f: &mut WalkFunc<'_>,
        do_not_watch: Option<&DoNotWatchFn>,
    ) -> Result<(), Error> {
        self.add(dir).add_dir(f, do_not_watch)
    }

    pub(crate) fn del(&self, name: &str) -> Result<(), Error> {
        let nd = self.root(name)?;
        nd.del(name)
    }

    pub(crate) fn get(&self, name: &str) -> Result<Node, Error> {
        let mut nd = self.root(name)?;
        if nd.name != name {
            nd = nd.get(name)?;
        }
        Ok(nd)
    }

    pub(crate) fn walk(
        &self,
        name: &str,
        f: &mut WalkFunc<'_>,
        do_not_watch: Option<&DoNotWatchFn>,
    ) -> Result<(), Error> {
        let nd = self.get(name)?;
        nd.walk(f, do_not_watch)
    }

    pub(crate) fn walk_path(&self, name: &str, f: &mut WalkPathFunc<'_>) -> Result<(), Error> {
        let nd = self.root(name)?;
        nd.walk_path(name, f)
    }
}
