// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Command attnsync-realindex is the Go side of the real-index engine check
// (rust/lib/attnsync/src/real_index_test.rs); build it with
// go build ./cmd/attnsync-realindex and name it in ATTNSYNC_REAL_INDEX_GO. Reads the peer configuration
// file, opens the Go engine on it exactly as cmd/attnsync-peer does, waits
// for the first scan and prints the snapshot as the peer program encodes it.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/victorarias/syncthing/lib/attnsync"
	"github.com/victorarias/syncthing/lib/config"
	"github.com/victorarias/syncthing/lib/events"
	"github.com/victorarias/syncthing/lib/protocol"
)

type peerConfig struct {
	IndexDir     string `json:"index_dir"`
	FolderPath   string `json:"folder_path"`
	FolderID     string `json:"folder_id"`
	DeviceID     string `json:"device_id"`
	PeerDeviceID string `json:"peer_device_id"`
	Role         string `json:"role"`
	TrashDir     string `json:"trash_dir"`
}

type fileError struct {
	Path  string `json:"path"`
	Error string `json:"error"`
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

func main() {
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "realindex:", err)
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
		return err
	}
	id, err := protocol.DeviceIDFromString(cfg.DeviceID)
	if err != nil {
		return err
	}
	other, err := protocol.DeviceIDFromString(cfg.PeerDeviceID)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	engine, err := attnsync.New(cfg.IndexDir, engineConfig(cfg, id, other), id, logger)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- engine.Serve(ctx) }()
	<-engine.Ready()
	sub := engine.Subscribe(events.AllEvents)
	var s attnsync.FolderSnapshot
	deadline := time.After(10 * time.Minute)
	for {
		s, err = engine.Snapshot(cfg.FolderID, other)
		if err == nil && s.ScanComplete && s.State == "idle" {
			break
		}
		select {
		case <-sub.C():
		case <-deadline:
			return fmt.Errorf("no first scan: %+v, %v", s, err)
		}
	}
	sub.Unsubscribe()
	cancel()
	<-served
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
	return json.NewEncoder(os.Stdout).Encode(out)
}
