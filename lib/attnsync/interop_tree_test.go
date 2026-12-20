// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package attnsync_test

import (
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	stfs "github.com/victorarias/syncthing/lib/fs"
	"github.com/victorarias/syncthing/lib/ignore"
)

// treeEntry is what the comparison sees of one path: its kind, permission
// bits, and its content (hash of a file, target of a symlink).
type treeEntry struct {
	Kind    string
	Perm    fs.FileMode
	Size    int64
	Content string
}

// statKey changes whenever a file's content can have changed.
type statKey struct {
	ino, size, mtime, ctime int64
}

// tree reads one folder as the engines sync it: paths the configured ignore
// patterns exclude, and Syncthing's internal names, are left out. Hashes are
// kept per path and redone only when the file's inode, size, mtime or ctime
// changed, so a comparison after the first reads only what moved.
type tree struct {
	root    string
	matcher *ignore.Matcher
	hashes  map[string]cachedHash
}

type cachedHash struct {
	key statKey
	sum string
}

func newTree(root string, patterns []string) (*tree, error) {
	m := ignore.New(stfs.NewFilesystem(stfs.FilesystemTypeBasic, root))
	if err := m.ParseMemory(patterns); err != nil {
		return nil, err
	}
	return &tree{root: root, matcher: m, hashes: map[string]cachedHash{}}, nil
}

func (t *tree) read() (map[string]treeEntry, error) {
	entries := map[string]treeEntry{}
	var stale []string
	keys := map[string]statKey{}
	err := filepath.WalkDir(t.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == t.root {
			return nil
		}
		rel, err := filepath.Rel(t.root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if stfs.IsInternal(rel) || t.matcher.Match(rel).IsIgnored() {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		entry := treeEntry{Perm: info.Mode().Perm()}
		switch {
		case info.IsDir():
			entry.Kind = "dir"
		case info.Mode()&fs.ModeSymlink != 0:
			entry.Kind = "symlink"
			if entry.Content, err = os.Readlink(path); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			entry.Kind, entry.Size = "file", info.Size()
			st := info.Sys().(*syscall.Stat_t)
			key := statKey{int64(st.Ino), info.Size(), st.Mtim.Nano(), st.Ctim.Nano()}
			keys[rel] = key
			if cached, ok := t.hashes[rel]; ok && cached.key == key {
				entry.Content = cached.sum
			} else {
				stale = append(stale, rel)
			}
		default:
			entry.Kind = info.Mode().Type().String()
		}
		entries[rel] = entry
		return nil
	})
	if err != nil {
		return nil, err
	}
	sums, err := t.hash(stale)
	if err != nil {
		return nil, err
	}
	for rel := range t.hashes {
		if _, ok := keys[rel]; !ok {
			delete(t.hashes, rel)
		}
	}
	for i, rel := range stale {
		t.hashes[rel] = cachedHash{key: keys[rel], sum: sums[i]}
		entry := entries[rel]
		entry.Content = sums[i]
		entries[rel] = entry
	}
	return entries, nil
}

// interopHashers is the hashing parallelism; 16 workers hash the 14 GB
// production notebook in about 3.5 s on ai-sandbox (22 cores).
const interopHashers = 16

func (t *tree) hash(rels []string) ([]string, error) {
	sums := make([]string, len(rels))
	errs := make([]error, len(rels))
	next := make(chan int)
	var wg sync.WaitGroup
	for range interopHashers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				sums[i], errs[i] = hashFile(filepath.Join(t.root, filepath.FromSlash(rels[i])))
			}
		}()
	}
	for i := range rels {
		next <- i
	}
	close(next)
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return sums, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

// diffTrees names the first differences between two trees, or returns "".
func diffTrees(aName string, a map[string]treeEntry, bName string, b map[string]treeEntry) string {
	var diffs []string
	var paths []string
	for rel := range a {
		paths = append(paths, rel)
	}
	for rel := range b {
		if _, ok := a[rel]; !ok {
			paths = append(paths, rel)
		}
	}
	slices.Sort(paths)
	for _, rel := range paths {
		x, inA := a[rel]
		y, inB := b[rel]
		switch {
		case !inA:
			diffs = append(diffs, fmt.Sprintf("%s only in %s", rel, bName))
		case !inB:
			diffs = append(diffs, fmt.Sprintf("%s only in %s", rel, aName))
		case x != y:
			diffs = append(diffs, fmt.Sprintf("%s differs: %s %+v, %s %+v", rel, aName, x, bName, y))
		}
	}
	if len(diffs) == 0 {
		return ""
	}
	const shown = 10
	if len(diffs) > shown {
		return fmt.Sprintf("%d differences, first %d: %s", len(diffs), shown, strings.Join(diffs[:shown], "; "))
	}
	return fmt.Sprintf("%d differences: %s", len(diffs), strings.Join(diffs, "; "))
}
