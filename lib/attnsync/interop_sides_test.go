// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package attnsync_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/victorarias/syncthing/lib/attnsync"
	"github.com/victorarias/syncthing/lib/config"
	"github.com/victorarias/syncthing/lib/events"
	"github.com/victorarias/syncthing/lib/protocol"
)

// interopConfig is the peer program's configuration file (INTEROP.md).
type interopConfig struct {
	IndexDir     string `json:"index_dir"`
	FolderPath   string `json:"folder_path"`
	FolderID     string `json:"folder_id"`
	DeviceID     string `json:"device_id"`
	PeerDeviceID string `json:"peer_device_id"`
	Role         string `json:"role"`
	TrashDir     string `json:"trash_dir"`
}

// interopEventMask is the set attn's daemon subscribes to; the peer program
// streams the same set.
const interopEventMask = events.StateChanged | events.LocalIndexUpdated | events.RemoteIndexUpdated | events.FolderErrors |
	events.RemoteDownloadProgress | events.ClusterConfigReceived | events.DeviceConnected | events.DeviceDisconnected

// interopEngineConfig mirrors notebookEngineConfig in attn's
// internal/daemon/notebook_sync.go for one folder and one peer. It is the
// same function as engineConfig in cmd/attnsync-peer; keep them identical.
func interopEngineConfig(cfg interopConfig, id, other protocol.DeviceID) config.Configuration {
	c := attnsync.Configuration(id)
	device := c.Defaults.Device.Copy()
	device.DeviceID = other
	c.Devices = append(c.Devices, device)
	folder := c.Defaults.Folder.Copy()
	folder.ID, folder.Path, folder.Type, folder.Paused = cfg.FolderID, cfg.FolderPath, config.FolderTypeSendReceive, false
	folder.RescanIntervalS = 3600
	folder.FSWatcherEnabled = true
	folder.Versioning.Type = "trashcan"
	folder.Versioning.FSPath = cfg.TrashDir
	folder.Versioning.Params = map[string]string{"cleanoutDays": strconv.Itoa(30)}
	folder.Devices = []config.FolderDeviceConfiguration{{DeviceID: id}, {DeviceID: other}}
	c.Folders = append(c.Folders, folder)
	return c
}

// interopSnapshot carries attnsync.FolderSnapshot as the peer protocol
// encodes it.
type interopSnapshot struct {
	State         string  `json:"state"`
	Changed       string  `json:"changed"`
	NeedFiles     int64   `json:"need_files"`
	NeedBytes     int64   `json:"need_bytes"`
	Error         *string `json:"error"`
	ScanComplete  bool    `json:"scan_complete"`
	LocalSequence int64   `json:"local_sequence"`
	PeerSequence  int64   `json:"peer_sequence"`
	NeedItems     int64   `json:"need_items"`
	NeedDeletes   int64   `json:"need_deletes"`
	Errors        []struct {
		Path  string `json:"path"`
		Error string `json:"error"`
	} `json:"errors"`
}

// interopSide is one engine of the pair, in this process or in the peer.
type interopSide interface {
	Role() string
	Where() string
	Config() interopConfig
	Device() protocol.DeviceID
	Snapshot() (interopSnapshot, error)
}

// notify wakes a waiter without blocking: one pending wake stands for any
// number of events, since the waiter re-evaluates everything it checks.
func notify(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

type localSide struct {
	cfg    interopConfig
	id     protocol.DeviceID
	other  protocol.DeviceID
	engine *attnsync.Engine

	mu         sync.Mutex
	connCancel context.CancelFunc
	connDone   chan error
}

func startLocal(t *testing.T, cfg interopConfig, wake chan<- struct{}) *localSide {
	t.Helper()
	id, other := interopDevice(t, cfg.DeviceID), interopDevice(t, cfg.PeerDeviceID)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})).With("in-process", cfg.Role)
	engine, err := attnsync.New(cfg.IndexDir, interopEngineConfig(cfg, id, other), id, logger)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- engine.Serve(ctx) }()
	<-engine.Ready()
	sub, err := engine.SubscribeContext(ctx, interopEventMask)
	if err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for {
			select {
			case _, ok := <-sub.C():
				if !ok {
					return
				}
			case <-sub.Overflow():
			}
			notify(wake)
		}
	}()
	l := &localSide{cfg: cfg, id: id, other: other, engine: engine}
	t.Cleanup(func() {
		l.disconnect()
		stop()
		if err := <-served; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("in-process %s engine: %v", cfg.Role, err)
		}
		sub.Unsubscribe()
		<-drained
	})
	return l
}

func (l *localSide) Role() string              { return l.cfg.Role }
func (l *localSide) Where() string             { return "in-process" }
func (l *localSide) Config() interopConfig     { return l.cfg }
func (l *localSide) Device() protocol.DeviceID { return l.id }

func (l *localSide) Snapshot() (interopSnapshot, error) {
	s, err := l.engine.Snapshot(l.cfg.FolderID, l.other)
	if err != nil {
		return interopSnapshot{}, err
	}
	out := interopSnapshot{State: s.State, Changed: s.Changed.UTC().Format(time.RFC3339Nano), NeedFiles: int64(s.NeedFiles), NeedBytes: s.NeedBytes,
		ScanComplete: s.ScanComplete, LocalSequence: s.LocalSequence, PeerSequence: s.PeerSequence, NeedItems: int64(s.NeedItems), NeedDeletes: int64(s.NeedDeletes)}
	if s.Error != nil {
		msg := s.Error.Error()
		out.Error = &msg
	}
	for _, e := range s.Errors {
		out.Errors = append(out.Errors, struct {
			Path  string `json:"path"`
			Error string `json:"error"`
		}{e.Path, e.Err})
	}
	return out, nil
}

func (l *localSide) serve(conn net.Conn) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	l.mu.Lock()
	l.connCancel, l.connDone = cancel, done
	l.mu.Unlock()
	go func() { done <- l.engine.ServeConn(ctx, conn, l.other) }()
}

func (l *localSide) disconnect() {
	l.mu.Lock()
	cancel, done := l.connCancel, l.connDone
	l.connCancel, l.connDone = nil, nil
	l.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// peerLine is any line the peer program writes to stdout.
type peerLine struct {
	Kind     string           `json:"kind"`
	ID       int64            `json:"id"`
	Cmd      string           `json:"cmd"`
	Error    *string          `json:"error"`
	Snapshot *interopSnapshot `json:"snapshot"`
	Type     string           `json:"type"`
	Folder   string           `json:"folder"`
	Time     string           `json:"time"`
	DeviceID string           `json:"device_id"`
	Conn     int64            `json:"conn"`
}

// interopCallTripwire bounds one command round trip to the peer; see INTEROP.md.
const interopCallTripwire = 2 * time.Minute

type remoteSide struct {
	cfg   interopConfig
	id    protocol.DeviceID
	cmd   *exec.Cmd
	stdin io.WriteCloser

	ready  chan struct{}
	exited chan struct{} // closed when stdout ends: the peer is gone

	mu      sync.Mutex
	nextID  int64
	pending map[int64]chan peerLine
	slowest time.Duration
}

// startRemote runs the peer program with stream as its fd 3.
func startRemote(t *testing.T, bin, configPath string, cfg interopConfig, stream *os.File, wake chan<- struct{}) *remoteSide {
	t.Helper()
	cmd := exec.Command(bin, configPath)
	cmd.ExtraFiles = []*os.File{stream}
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	r := &remoteSide{cfg: cfg, id: interopDevice(t, cfg.DeviceID), cmd: cmd, stdin: stdin, ready: make(chan struct{}), exited: make(chan struct{}), pending: map[int64]chan peerLine{}}
	go r.read(t, stdout, wake)
	t.Cleanup(func() {
		r.shutdown(t)
		t.Logf("slowest peer command round trip: %v", r.slowest)
	})
	select {
	case <-r.ready:
	case <-r.exited:
		t.Fatalf("peer %s exited before it was ready", cfg.Role)
	}
	return r
}

func (r *remoteSide) read(t *testing.T, stdout io.Reader, wake chan<- struct{}) {
	defer func() {
		close(r.exited)
		notify(wake)
	}()
	lines := bufio.NewScanner(stdout)
	lines.Buffer(make([]byte, 64*1024), 16<<20)
	readyOnce := sync.Once{}
	for lines.Scan() {
		var line peerLine
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			fmt.Fprintf(os.Stderr, "peer %s: undecodable line %q: %v\n", r.cfg.Role, lines.Text(), err)
			continue
		}
		switch line.Kind {
		case "ready":
			readyOnce.Do(func() { close(r.ready) })
		case "reply":
			r.mu.Lock()
			reply, ok := r.pending[line.ID]
			delete(r.pending, line.ID)
			r.mu.Unlock()
			if ok {
				reply <- line
			}
		case "conn_ended":
			if line.Error != nil {
				fmt.Fprintf(os.Stderr, "peer %s: stream %d ended: %s\n", r.cfg.Role, line.Conn, *line.Error)
			}
			notify(wake)
		default:
			notify(wake)
		}
	}
}

func (r *remoteSide) call(cmd, socket string) (peerLine, error) {
	r.mu.Lock()
	r.nextID++
	id := r.nextID
	reply := make(chan peerLine, 1)
	r.pending[id] = reply
	r.mu.Unlock()
	data, _ := json.Marshal(map[string]any{"id": id, "cmd": cmd, "socket": socket})
	start := time.Now()
	if _, err := r.stdin.Write(append(data, '\n')); err != nil {
		return peerLine{}, err
	}
	tripwire := time.NewTimer(interopCallTripwire)
	defer tripwire.Stop()
	select {
	case line := <-reply:
		elapsed := time.Since(start)
		r.mu.Lock()
		r.slowest = max(r.slowest, elapsed)
		r.mu.Unlock()
		if line.Error != nil {
			return line, fmt.Errorf("peer %s %s: %s", r.cfg.Role, cmd, *line.Error)
		}
		return line, nil
	case <-r.exited:
		return peerLine{}, fmt.Errorf("peer %s exited during %s", r.cfg.Role, cmd)
	case <-tripwire.C:
		return peerLine{}, fmt.Errorf("peer %s did not answer %s within %v", r.cfg.Role, cmd, interopCallTripwire)
	}
}

func (r *remoteSide) shutdown(t *testing.T) {
	data, _ := json.Marshal(map[string]any{"id": 0, "cmd": "shutdown"})
	_, err := r.stdin.Write(append(data, '\n'))
	r.stdin.Close()
	if err == nil {
		tripwire := time.NewTimer(interopCallTripwire)
		defer tripwire.Stop()
		select {
		case <-r.exited:
		case <-tripwire.C:
			t.Errorf("peer %s did not shut down within %v; killing pid %d", r.cfg.Role, interopCallTripwire, r.cmd.Process.Pid)
			_ = r.cmd.Process.Kill()
		}
	}
	if err := r.cmd.Wait(); err != nil {
		t.Errorf("peer %s: %v", r.cfg.Role, err)
	}
}

func (r *remoteSide) Role() string              { return r.cfg.Role }
func (r *remoteSide) Where() string             { return "peer" }
func (r *remoteSide) Config() interopConfig     { return r.cfg }
func (r *remoteSide) Device() protocol.DeviceID { return r.id }

func (r *remoteSide) Snapshot() (interopSnapshot, error) {
	line, err := r.call("snapshot", "")
	if err != nil {
		return interopSnapshot{}, err
	}
	if line.Snapshot == nil {
		return interopSnapshot{}, fmt.Errorf("peer %s snapshot reply has no snapshot", r.cfg.Role)
	}
	return *line.Snapshot, nil
}

// interopStreamPair returns two connected ends of a unix stream socket.
func interopStreamPair(t *testing.T) (net.Conn, *os.File) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	mine := os.NewFile(uintptr(fds[0]), "bep-stream")
	conn, err := net.FileConn(mine)
	mine.Close()
	if err != nil {
		t.Fatal(err)
	}
	return conn, os.NewFile(uintptr(fds[1]), "bep-stream-peer")
}

func interopDevice(t *testing.T, s string) protocol.DeviceID {
	t.Helper()
	id, err := protocol.DeviceIDFromString(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
