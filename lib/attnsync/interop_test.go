// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package attnsync_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/victorarias/syncthing/lib/attnsync"
	"github.com/victorarias/syncthing/lib/protocol"
)

// Deadlines are tripwires, set well past the durations measured on the
// production notebook (INTEROP.md lists the receipts).
const (
	interopInitialDeadline  = 5 * time.Minute
	interopScenarioDeadline = 2 * time.Minute
)

// TestInterop proves that an engine in this process and an engine in the peer
// program (ATTNSYNC_PEER_BIN, by default the Go one) sync a copy of a real
// notebook (ATTNSYNC_INTEROP_NOTEBOOK) to byte-identical trees, in both role
// assignments. INTEROP.md specifies the peer program and the scenarios.
func TestInterop(t *testing.T) {
	source := os.Getenv("ATTNSYNC_INTEROP_NOTEBOOK")
	if source == "" {
		t.Skip("ATTNSYNC_INTEROP_NOTEBOOK names no notebook folder to copy")
	}
	bin := interopPeerBinary(t)
	for _, peerRole := range []string{"outpost", "home"} {
		t.Run("peer-"+peerRole, func(t *testing.T) { runInterop(t, source, bin, peerRole) })
	}
}

func interopPeerBinary(t *testing.T) string {
	if bin := os.Getenv("ATTNSYNC_PEER_BIN"); bin != "" {
		return bin
	}
	bin := filepath.Join(t.TempDir(), "attnsync-peer")
	out, err := exec.Command("go", "build", "-o", bin, "github.com/victorarias/syncthing/cmd/attnsync-peer").CombinedOutput()
	if err != nil {
		t.Fatalf("build the Go peer: %v\n%s", err, out)
	}
	return bin
}

type interopHarness struct {
	t       *testing.T
	wake    chan struct{}
	sides   [2]interopSide // home, outpost
	trees   [2]*tree
	local   *localSide
	remote  *remoteSide
	work    string
	streams int
	last    [2]interopSnapshot
	timings []string
}

var interopRoles = [2]string{"home", "outpost"}

func runInterop(t *testing.T, source, bin, peerRole string) {
	cache, err := os.UserCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(cache, "attnsync-interop")
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	work, err := os.MkdirTemp(base, "run-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(work); err != nil {
			t.Errorf("remove %s: %v", work, err)
		}
	})
	h := &interopHarness{t: t, wake: make(chan struct{}, 1), work: work}

	// One copy of the live notebook, then the second from the first, so both
	// sides start identical even while the source changes.
	started := time.Now()
	cfgs := map[string]interopConfig{}
	for i, role := range interopRoles {
		dir := filepath.Join(work, role)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		from := source
		if i == 1 {
			from = cfgs["home"].FolderPath
		}
		folder := filepath.Join(dir, "notebook")
		if out, err := exec.Command("cp", "-a", "--reflink=always", from, folder).CombinedOutput(); err != nil {
			t.Fatalf("copy %s: %v\n%s", from, err, out)
		}
		// attn writes the marker when it prepares a folder (notebook_sync.go prepareNotebookFolder).
		marker := filepath.Join(folder, ".attn", "notebook-sync")
		if err := os.MkdirAll(filepath.Dir(marker), 0o700); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(marker); os.IsNotExist(err) {
			if err := os.WriteFile(marker, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		cfgs[role] = interopConfig{
			IndexDir:     filepath.Join(dir, "notebook-sync", "index"),
			FolderPath:   folder,
			FolderID:     "notebook-interop-home-notebook",
			DeviceID:     protocol.NewDeviceID([]byte("attn-daemon:interop-" + role)).String(),
			PeerDeviceID: protocol.NewDeviceID([]byte("attn-daemon:interop-" + interopRoles[1-i])).String(),
			Role:         role,
			TrashDir:     filepath.Join(dir, "notebook-trash"),
		}
		if h.trees[i], err = newTree(folder, attnsync.Configuration(protocol.LocalDeviceID).Defaults.Folder.IgnorePatterns); err != nil {
			t.Fatal(err)
		}
	}
	h.timing("copy both folders", time.Since(started))

	started = time.Now()
	var before [2]map[string]treeEntry
	for i := range before {
		if before[i], err = h.trees[i].read(); err != nil {
			t.Fatal(err)
		}
	}
	if diff := diffTrees("home", before[0], "outpost", before[1]); diff != "" {
		t.Fatalf("the copies differ before sync: %s", diff)
	}
	baseline := conflictCopies(before[0])
	h.timing("hash both copies", time.Since(started))

	started = time.Now()
	conn, peerEnd := interopStreamPair(t)
	peerCfg := cfgs[peerRole]
	peerConfigPath := filepath.Join(work, peerRole+".json")
	data, err := json.Marshal(peerCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(peerConfigPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	h.remote = startRemote(t, bin, peerConfigPath, peerCfg, peerEnd, h.wake)
	localRole := interopRoles[0]
	if peerRole == localRole {
		localRole = interopRoles[1]
	}
	h.local = startLocal(t, cfgs[localRole], h.wake)
	for i, role := range interopRoles {
		if role == peerRole {
			h.sides[i] = h.remote
		} else {
			h.sides[i] = h.local
		}
	}
	h.local.serve(conn)

	var scanned [2]time.Duration
	synced := h.await("initial sync", interopInitialDeadline, func() error {
		err := h.converged(func(side interopSide, files map[string]treeEntry) error {
			if got := conflictCopies(files); !slices.Equal(got, baseline) {
				return fmt.Errorf("conflict copies %v, want %v", got, baseline)
			}
			return nil
		})
		for i := range scanned {
			if scanned[i] == 0 && h.last[i].ScanComplete {
				scanned[i] = time.Since(started)
			}
		}
		return err
	})
	for i, role := range interopRoles {
		h.timing(fmt.Sprintf("initial scan complete on %s (%s)", role, h.sides[i].Where()), scanned[i])
	}
	h.timing("initial sync converged", synced)

	after, err := h.trees[0].read()
	if err != nil {
		t.Fatal(err)
	}
	targets := pickTargets(t, after)
	for i, actor := range interopRoles {
		files := targets.files[4*i : 4*i+4]
		h.scenario("edit on "+actor, func() expectation { return h.edit(i, files[0]) })
		h.scenario("new file on "+actor, func() expectation { return h.create(i) })
		h.scenario("delete on "+actor, func() expectation { return h.remove(i, files[1]) })
		h.scenario("rename file on "+actor, func() expectation { return h.renameFile(i, files[2]) })
		h.scenario("rename directory on "+actor, func() expectation { return h.renameDir(i, targets.dirs[i]) })
	}
	for i, winner := range interopRoles {
		h.conflict(winner+" wins a conflict", i, targets.files[3+4*i])
	}
	t.Logf("timings, peer is %s:\n%s", peerRole, strings.Join(h.timings, "\n"))
}

func (h *interopHarness) timing(name string, d time.Duration) {
	line := fmt.Sprintf("  %-45s %v", name, d.Round(time.Millisecond))
	h.timings = append(h.timings, line)
	h.t.Log(line)
}

// await re-evaluates check after every event from either engine until it
// holds. The deadline is a tripwire: no healthy run comes near it.
func (h *interopHarness) await(name string, deadline time.Duration, check func() error) time.Duration {
	h.t.Helper()
	started := time.Now()
	tripwire := time.NewTimer(deadline)
	defer tripwire.Stop()
	for {
		err := check()
		if err == nil {
			return time.Since(started)
		}
		select {
		case <-h.wake:
		case <-h.remote.exited:
			h.t.Fatalf("%s: the peer exited; last check: %v", name, err)
		case <-tripwire.C:
			h.t.Fatalf("%s: not reached within %v: %v\nhome %+v\noutpost %+v", name, deadline, err, h.last[0], h.last[1])
		}
	}
}

// expectation checks one side's tree after a scenario, beyond both trees
// being equal.
type expectation func(side interopSide, files map[string]treeEntry) error

// converged holds when both engines are idle with nothing needed, each has
// the other's whole index, both trees meet expect, and the trees are equal.
func (h *interopHarness) converged(expect expectation) error {
	for i, side := range h.sides {
		s, err := side.Snapshot()
		if err != nil {
			return err
		}
		h.last[i] = s
	}
	for i, role := range interopRoles {
		s, other := h.last[i], h.last[1-i]
		switch {
		case !s.ScanComplete:
			return fmt.Errorf("%s has not completed its scan", role)
		case s.State != "idle":
			return fmt.Errorf("%s is %s", role, s.State)
		case s.Error != nil:
			return fmt.Errorf("%s: %s", role, *s.Error)
		case len(s.Errors) != 0:
			return fmt.Errorf("%s file errors: %+v", role, s.Errors)
		case s.NeedFiles != 0 || s.NeedItems != 0 || s.NeedDeletes != 0:
			return fmt.Errorf("%s needs %d files, %d items, %d deletes", role, s.NeedFiles, s.NeedItems, s.NeedDeletes)
		case s.LocalSequence != other.PeerSequence:
			return fmt.Errorf("%s is at sequence %d, %s has %d of it", role, s.LocalSequence, interopRoles[1-i], other.PeerSequence)
		}
	}
	var files [2]map[string]treeEntry
	for i, side := range h.sides {
		var err error
		if files[i], err = h.trees[i].read(); err != nil {
			return err
		}
		if expect != nil {
			if err := expect(side, files[i]); err != nil {
				return fmt.Errorf("%s: %w", side.Role(), err)
			}
		}
	}
	if diff := diffTrees("home", files[0], "outpost", files[1]); diff != "" {
		return errors.New(diff)
	}
	return nil
}

func (h *interopHarness) scenario(name string, act func() expectation) {
	h.t.Helper()
	started := time.Now()
	expect := act()
	h.await(name, interopScenarioDeadline, func() error { return h.converged(expect) })
	h.timing(name, time.Since(started))
}

func (h *interopHarness) root(i int) string { return h.sides[i].Config().FolderPath }

func (h *interopHarness) read(i int, rel string) []byte {
	h.t.Helper()
	data, err := os.ReadFile(filepath.Join(h.root(i), filepath.FromSlash(rel)))
	if err != nil {
		h.t.Fatal(err)
	}
	return data
}

func (h *interopHarness) write(i int, rel string, data []byte) {
	h.t.Helper()
	full := filepath.Join(h.root(i), filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(full, data, 0o644); err != nil {
		h.t.Fatal(err)
	}
}

func sum(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func hasContent(files map[string]treeEntry, rel string, data []byte) error {
	entry, ok := files[rel]
	switch {
	case !ok:
		return fmt.Errorf("%s is missing", rel)
	case entry.Kind != "file" || entry.Content != sum(data):
		return fmt.Errorf("%s is not the expected content", rel)
	}
	return nil
}

func absent(files map[string]treeEntry, rel string) error {
	if _, ok := files[rel]; ok {
		return fmt.Errorf("%s is still there", rel)
	}
	return nil
}

// trashed checks the receiver's trash can kept the previous content, as
// attn's versioning configuration promises.
func (h *interopHarness) trashed(side interopSide, rel string, data []byte) error {
	got, err := os.ReadFile(filepath.Join(side.Config().TrashDir, filepath.FromSlash(rel)))
	if err != nil {
		return fmt.Errorf("trash: %w", err)
	}
	if sum(got) != sum(data) {
		return fmt.Errorf("trash holds other content for %s", rel)
	}
	return nil
}

func (h *interopHarness) edit(actor int, rel string) expectation {
	old := h.read(actor, rel)
	edited := append(slices.Clone(old), []byte("\ninterop: edited on "+interopRoles[actor]+"\n")...)
	h.write(actor, rel, edited)
	return func(side interopSide, files map[string]treeEntry) error {
		if err := hasContent(files, rel, edited); err != nil {
			return err
		}
		if side.Role() != interopRoles[actor] {
			return h.trashed(side, rel, old)
		}
		return nil
	}
}

func (h *interopHarness) create(actor int) expectation {
	rel := "interop-new-on-" + interopRoles[actor] + "/note.md"
	data := []byte("# New on " + interopRoles[actor] + "\n")
	h.write(actor, rel, data)
	return func(_ interopSide, files map[string]treeEntry) error { return hasContent(files, rel, data) }
}

func (h *interopHarness) remove(actor int, rel string) expectation {
	old := h.read(actor, rel)
	if err := os.Remove(filepath.Join(h.root(actor), filepath.FromSlash(rel))); err != nil {
		h.t.Fatal(err)
	}
	return func(side interopSide, files map[string]treeEntry) error {
		if err := absent(files, rel); err != nil {
			return err
		}
		if side.Role() != interopRoles[actor] {
			return h.trashed(side, rel, old)
		}
		return nil
	}
}

func (h *interopHarness) renameFile(actor int, rel string) expectation {
	data := h.read(actor, rel)
	ext := path.Ext(rel)
	to := strings.TrimSuffix(rel, ext) + "-renamed-on-" + interopRoles[actor] + ext
	h.rename(actor, rel, to)
	return func(_ interopSide, files map[string]treeEntry) error {
		if err := absent(files, rel); err != nil {
			return err
		}
		return hasContent(files, to, data)
	}
}

func (h *interopHarness) renameDir(actor int, dir string) expectation {
	entries, err := os.ReadDir(filepath.Join(h.root(actor), filepath.FromSlash(dir)))
	if err != nil {
		h.t.Fatal(err)
	}
	contents := map[string][]byte{}
	for _, entry := range entries {
		contents[entry.Name()] = h.read(actor, dir+"/"+entry.Name())
	}
	to := dir + "-renamed-on-" + interopRoles[actor]
	h.rename(actor, dir, to)
	return func(_ interopSide, files map[string]treeEntry) error {
		if err := absent(files, dir); err != nil {
			return err
		}
		for name, data := range contents {
			if err := hasContent(files, to+"/"+name, data); err != nil {
				return err
			}
		}
		return nil
	}
}

func (h *interopHarness) rename(actor int, from, to string) {
	h.t.Helper()
	root := h.root(actor)
	if err := os.Rename(filepath.Join(root, filepath.FromSlash(from)), filepath.Join(root, filepath.FromSlash(to))); err != nil {
		h.t.Fatal(err)
	}
}

// conflict changes rel differently on both sides while they are apart. The
// winner's change carries the later modification time, so the loser keeps its
// own change as the conflict copy, named after the winner's short device ID.
func (h *interopHarness) conflict(name string, winner int, rel string) {
	h.t.Helper()
	started := time.Now()
	loser := 1 - winner
	h.disconnect()
	var before [2]int64
	for i, side := range h.sides {
		s, err := side.Snapshot()
		if err != nil {
			h.t.Fatal(err)
		}
		before[i] = s.LocalSequence
	}
	old := h.read(winner, rel)
	won := append(slices.Clone(old), []byte("\ninterop: "+interopRoles[winner]+" wins\n")...)
	lost := append(slices.Clone(old), []byte("\ninterop: "+interopRoles[loser]+" loses\n")...)
	at := time.Now().Truncate(time.Second)
	for _, change := range []struct {
		side  int
		data  []byte
		mtime time.Time
	}{{winner, won, at.Add(2 * time.Second)}, {loser, lost, at.Add(time.Second)}} {
		h.write(change.side, rel, change.data)
		full := filepath.Join(h.root(change.side), filepath.FromSlash(rel))
		if err := os.Chtimes(full, change.mtime, change.mtime); err != nil {
			h.t.Fatal(err)
		}
	}
	h.await(name+": both sides scan their change while apart", interopScenarioDeadline, func() error {
		for i, side := range h.sides {
			s, err := side.Snapshot()
			if err != nil {
				return err
			}
			h.last[i] = s
			if s.LocalSequence <= before[i] || s.State != "idle" {
				return fmt.Errorf("%s is %s at sequence %d, before the change %d", side.Role(), s.State, s.LocalSequence, before[i])
			}
		}
		return nil
	})
	h.connect()
	ext := path.Ext(rel)
	prefix := strings.TrimSuffix(rel, ext) + ".sync-conflict-"
	suffix := "-" + h.sides[winner].Device().Short().String() + ext
	h.await(name, interopScenarioDeadline, func() error {
		return h.converged(func(_ interopSide, files map[string]treeEntry) error {
			if err := hasContent(files, rel, won); err != nil {
				return err
			}
			var copies []string
			for path := range files {
				if strings.HasPrefix(path, prefix) {
					copies = append(copies, path)
				}
			}
			if len(copies) != 1 {
				return fmt.Errorf("conflict copies of %s: %v, want one", rel, copies)
			}
			if !strings.HasSuffix(copies[0], suffix) {
				return fmt.Errorf("conflict copy %s is not named after the winner (%s)", copies[0], suffix)
			}
			return hasContent(files, copies[0], lost)
		})
	})
	h.timing(name, time.Since(started))
}

// disconnect ends the stream on both sides: the peer first, then this process.
func (h *interopHarness) disconnect() {
	h.t.Helper()
	if _, err := h.remote.call("disconnect", ""); err != nil {
		h.t.Fatal(err)
	}
	h.local.disconnect()
}

// connect gives both sides a new stream: the peer dials a unix socket the
// harness listens on.
func (h *interopHarness) connect() {
	h.t.Helper()
	h.streams++
	socket := filepath.Join(h.work, fmt.Sprintf("bep-%d.sock", h.streams))
	ln, err := net.Listen("unix", socket)
	if err != nil {
		h.t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- conn
	}()
	if _, err := h.remote.call("connect", socket); err != nil {
		h.t.Fatal(err)
	}
	conn, ok := <-accepted
	if !ok {
		h.t.Fatal("the peer's connection was not accepted")
	}
	h.local.serve(conn)
}

func conflictCopies(files map[string]treeEntry) []string {
	var copies []string
	for rel := range files {
		if attnsync.IsConflict(rel) {
			copies = append(copies, rel)
		}
	}
	slices.Sort(copies)
	return copies
}

type interopTargets struct {
	files []string // eight files in distinct directories
	dirs  []string // two directories that hold only files
}

// pickTargets chooses real notebook files and directories to change, spread
// over the tree, each in its own directory so no scenario touches another's.
func pickTargets(t *testing.T, files map[string]treeEntry) interopTargets {
	t.Helper()
	writable := func(rel string) bool {
		if rel == "." {
			return true
		}
		entry, ok := files[rel]
		return ok && entry.Perm&0o200 != 0
	}
	children := map[string][]string{}
	for rel := range files {
		children[path.Dir(rel)] = append(children[path.Dir(rel)], rel)
	}
	var dirs, candidates []string
	for rel, entry := range files {
		switch {
		case entry.Kind == "dir" && writable(rel) && writable(path.Dir(rel)):
			kids := children[rel]
			ok := len(kids) >= 2 && len(kids) <= 20
			for _, kid := range kids {
				ok = ok && files[kid].Kind == "file" && writable(kid)
			}
			if ok {
				dirs = append(dirs, rel)
			}
		case entry.Kind == "file" && writable(rel) && writable(path.Dir(rel)) && entry.Size > 0 && entry.Size <= 1<<20 && !attnsync.IsConflict(rel):
			candidates = append(candidates, rel)
		}
	}
	slices.Sort(dirs)
	slices.Sort(candidates)
	if len(dirs) < 2 {
		t.Fatalf("the notebook has %d directories of 2 to 20 files; the rename scenarios need 2", len(dirs))
	}
	picked := interopTargets{dirs: []string{dirs[len(dirs)/3], dirs[2*len(dirs)/3]}}
	used := map[string]bool{}
	inPicked := func(rel string) bool {
		for _, dir := range picked.dirs {
			if strings.HasPrefix(rel, dir+"/") {
				return true
			}
		}
		return false
	}
	step := max(1, len(candidates)/16)
	for i := 0; len(picked.files) < 8 && i < len(candidates)*step; i += step {
		rel := candidates[i%len(candidates)]
		if used[path.Dir(rel)] || inPicked(rel) {
			continue
		}
		used[path.Dir(rel)] = true
		picked.files = append(picked.files, rel)
	}
	if len(picked.files) < 8 {
		t.Fatalf("found %d files in distinct directories; the scenarios need 8", len(picked.files))
	}
	t.Logf("targets: files %v, directories %v", picked.files, picked.dirs)
	return picked
}
