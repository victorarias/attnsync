// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Command attnsync-peer runs one attnsync Engine over one notebook folder in
// its own process, for the interop harness in lib/attnsync. Its interface is
// specified in lib/attnsync/INTEROP.md; a peer written in another language
// implements the same interface.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/victorarias/attnsync/lib/attnsync"
	"github.com/victorarias/attnsync/lib/config"
	"github.com/victorarias/attnsync/lib/events"
	"github.com/victorarias/attnsync/lib/protocol"
)

// peerConfig is the JSON file named by the single argument.
type peerConfig struct {
	IndexDir     string `json:"index_dir"`
	FolderPath   string `json:"folder_path"`
	FolderID     string `json:"folder_id"`
	DeviceID     string `json:"device_id"`
	PeerDeviceID string `json:"peer_device_id"`
	Role         string `json:"role"`
	TrashDir     string `json:"trash_dir"`
}

// eventMask is the set attn's daemon subscribes to (internal/daemon/notebook_sync.go).
const eventMask = events.StateChanged | events.LocalIndexUpdated | events.RemoteIndexUpdated | events.FolderErrors |
	events.RemoteDownloadProgress | events.ClusterConfigReceived | events.DeviceConnected | events.DeviceDisconnected

type command struct {
	ID     int64  `json:"id"`
	Cmd    string `json:"cmd"`
	Socket string `json:"socket,omitempty"`
}

type snapshot struct {
	State         string      `json:"state"`
	Changed       string      `json:"changed"`
	NeedFiles     int64       `json:"need_files"`
	NeedBytes     int64       `json:"need_bytes"`
	Error         *string     `json:"error"`
	ScanComplete  bool        `json:"scan_complete"`
	LocalSequence int64       `json:"local_sequence"`
	PeerSequence  int64       `json:"peer_sequence"`
	NeedItems     int64       `json:"need_items"`
	NeedDeletes   int64       `json:"need_deletes"`
	Errors        []fileError `json:"errors"`
}

type fileError struct {
	Path  string `json:"path"`
	Error string `json:"error"`
}

type peer struct {
	cfg    peerConfig
	id     protocol.DeviceID
	other  protocol.DeviceID
	engine *attnsync.Engine

	out sync.Mutex // serializes stdout lines

	conn     sync.Mutex // guards the fields below
	serial   int64
	cancel   context.CancelFunc
	finished chan struct{}
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: attnsync-peer CONFIG.json")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "attnsync-peer:", err)
		os.Exit(1)
	}
}

func run(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg peerConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	id, err := protocol.DeviceIDFromString(cfg.DeviceID)
	if err != nil {
		return fmt.Errorf("device_id: %w", err)
	}
	other, err := protocol.DeviceIDFromString(cfg.PeerDeviceID)
	if err != nil {
		return fmt.Errorf("peer_device_id: %w", err)
	}
	// attn logs the engine at warn level (internal/daemon/notebook_sync.go).
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})).With("peer", cfg.Role)
	engine, err := attnsync.New(cfg.IndexDir, engineConfig(cfg, id, other), id, logger)
	if err != nil {
		return err
	}
	p := &peer{cfg: cfg, id: id, other: other, engine: engine}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- engine.Serve(ctx) }()
	select {
	case <-engine.Ready():
	case err := <-served:
		return fmt.Errorf("engine stopped before it was ready: %v", err)
	}
	sub, err := engine.SubscribeContext(ctx, eventMask)
	if err != nil {
		return err
	}
	forwarded := make(chan struct{})
	go func() {
		defer close(forwarded)
		p.forward(sub)
	}()

	stream := os.NewFile(3, "bep-stream")
	conn, err := net.FileConn(stream)
	stream.Close()
	if err != nil {
		return fmt.Errorf("fd 3: %w", err)
	}
	p.emit(map[string]any{"kind": "ready", "device_id": id.String()})
	p.serve(conn)

	commands := bufio.NewScanner(os.Stdin)
	commands.Buffer(make([]byte, 64*1024), 1<<20)
	for commands.Scan() {
		var c command
		if err := json.Unmarshal(commands.Bytes(), &c); err != nil {
			p.emit(map[string]any{"kind": "reply", "id": c.ID, "error": "decode command: " + err.Error()})
			continue
		}
		if c.Cmd == "shutdown" {
			break
		}
		reply := map[string]any{"kind": "reply", "id": c.ID}
		if err := p.handle(c, reply); err != nil {
			reply["error"] = err.Error()
		}
		p.emit(reply)
	}
	// Shutdown, or stdin closed: the harness is gone, so stop either way.
	p.disconnect()
	stop()
	err = <-served
	sub.Unsubscribe()
	<-forwarded
	if errors.Is(err, context.Canceled) {
		err = nil
	}
	reply := map[string]any{"kind": "reply", "cmd": "shutdown"}
	if err != nil {
		reply["error"] = err.Error()
	}
	p.emit(reply)
	return nil
}

// engineConfig mirrors notebookEngineConfig in attn's internal/daemon/notebook_sync.go
// for one folder shared with one peer. The home and the outpost build the same
// configuration; only the device IDs differ.
func engineConfig(cfg peerConfig, id, other protocol.DeviceID) config.Configuration {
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

func (p *peer) handle(c command, reply map[string]any) error {
	reply["cmd"] = c.Cmd
	switch c.Cmd {
	case "snapshot":
		s, err := p.engine.Snapshot(p.cfg.FolderID, p.other)
		if err != nil {
			return err
		}
		reply["snapshot"] = encodeSnapshot(s)
		return nil
	case "scan":
		return p.engine.Scan(p.cfg.FolderID)
	case "disconnect":
		p.disconnect()
		return nil
	case "connect":
		p.conn.Lock()
		busy := p.cancel != nil
		p.conn.Unlock()
		if busy {
			return errors.New("a stream is already being served")
		}
		conn, err := net.Dial("unix", c.Socket)
		if err != nil {
			return err
		}
		p.serve(conn)
		return nil
	default:
		return fmt.Errorf("unknown command %q", c.Cmd)
	}
}

// serve runs ServeConn on conn until it ends or disconnect cancels it, then
// reports conn_ended.
func (p *peer) serve(conn net.Conn) {
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	p.conn.Lock()
	p.serial++
	serial := p.serial
	p.cancel, p.finished = cancel, finished
	p.conn.Unlock()
	go func() {
		defer close(finished)
		err := p.engine.ServeConn(ctx, conn, p.other)
		p.conn.Lock()
		if p.serial == serial {
			p.cancel, p.finished = nil, nil
		}
		p.conn.Unlock()
		cancel()
		ended := map[string]any{"kind": "conn_ended", "conn": serial}
		if err != nil {
			ended["error"] = err.Error()
		}
		p.emit(ended)
	}()
}

func (p *peer) disconnect() {
	p.conn.Lock()
	cancel, finished := p.cancel, p.finished
	p.conn.Unlock()
	if cancel != nil {
		cancel()
		<-finished
	}
}

func (p *peer) forward(sub events.Subscription) {
	for {
		select {
		case ev, ok := <-sub.C():
			if !ok {
				return
			}
			folder := ""
			if data, ok := ev.Data.(map[string]any); ok {
				folder, _ = data["folder"].(string)
			} else if data, ok := ev.Data.(map[string]string); ok {
				folder = data["folder"]
			}
			p.emit(map[string]any{"kind": "event", "type": ev.Type.String(), "folder": folder, "time": ev.Time.UTC().Format(time.RFC3339Nano)})
		case <-sub.Overflow():
			p.emit(map[string]any{"kind": "overflow"})
		}
	}
}

func (p *peer) emit(line map[string]any) {
	data, err := json.Marshal(line)
	if err != nil {
		panic(err)
	}
	p.out.Lock()
	defer p.out.Unlock()
	os.Stdout.Write(append(data, '\n'))
}

func encodeSnapshot(s attnsync.FolderSnapshot) snapshot {
	out := snapshot{
		State: s.State, Changed: s.Changed.UTC().Format(time.RFC3339Nano),
		NeedFiles: int64(s.NeedFiles), NeedBytes: s.NeedBytes,
		ScanComplete: s.ScanComplete, LocalSequence: s.LocalSequence, PeerSequence: s.PeerSequence,
		NeedItems: int64(s.NeedItems), NeedDeletes: int64(s.NeedDeletes), Errors: []fileError{},
	}
	if s.Error != nil {
		msg := s.Error.Error()
		out.Error = &msg
	}
	for _, e := range s.Errors {
		out.Errors = append(out.Errors, fileError{Path: e.Path, Error: e.Err})
	}
	return out
}
