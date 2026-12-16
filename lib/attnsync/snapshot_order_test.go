// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package attnsync

import (
	"fmt"
	"testing"
	"time"

	"github.com/victorarias/syncthing/internal/db"
	"github.com/victorarias/syncthing/lib/model"
	"github.com/victorarias/syncthing/lib/protocol"
)

type indexState struct {
	local, peer int64
	need        int
}

// changingModel answers each read from before until it has answered changeAfter
// reads, then from after: one index change landing between two of Snapshot's reads.
type changingModel struct {
	model.Model
	before, after indexState
	changeAfter   int
	reads         int
}

func (m *changingModel) read() indexState {
	m.reads++
	if m.reads > m.changeAfter {
		return m.after
	}
	return m.before
}

func (m *changingModel) ScanComplete(string) (bool, error) {
	m.read()
	return true, nil
}

func (m *changingModel) Sequence(_ string, device protocol.DeviceID) (int64, error) {
	s := m.read()
	if device == protocol.LocalDeviceID {
		return s.local, nil
	}
	return s.peer, nil
}

func (m *changingModel) Completion(protocol.DeviceID, string) (model.FolderCompletion, error) {
	return model.FolderCompletion{NeedItems: m.read().need}, nil
}

func (m *changingModel) State(string) (string, time.Time, error) {
	m.read()
	return "idle", time.Time{}, nil
}

func (m *changingModel) NeedSize(string, protocol.DeviceID) (db.Counts, error) {
	return db.Counts{Files: m.read().need}, nil
}

func (m *changingModel) FolderErrors(string) ([]model.FileError, error) {
	m.read()
	return nil, nil
}

func TestSnapshotNeverPairsANeedWithASequenceItDidNotCount(t *testing.T) {
	id, peer := protocol.NewDeviceID([]byte("order-local")), protocol.NewDeviceID([]byte("order-peer"))
	changes := []struct {
		name          string
		before, after indexState
	}{
		{"the folder records the files it pulled", indexState{local: 0, peer: 16, need: 16}, indexState{local: 32, peer: 16, need: 0}},
		{"the peer's index arrives", indexState{local: 0, peer: 0, need: 0}, indexState{local: 0, peer: 16, need: 16}},
	}
	for _, change := range changes {
		reads := 0
		for changeAfter := 0; changeAfter == 0 || changeAfter <= reads; changeAfter++ {
			t.Run(fmt.Sprintf("%s after read %d", change.name, changeAfter), func(t *testing.T) {
				m := &changingModel{before: change.before, after: change.after, changeAfter: changeAfter}
				snapshot, err := (&Engine{ID: id, model: m}).Snapshot("notebook", peer)
				if err != nil {
					t.Fatal(err)
				}
				reads = m.reads
				counted := change.after
				if snapshot.NeedItems == change.before.need {
					counted = change.before
				}
				if snapshot.LocalSequence < counted.local || snapshot.PeerSequence > counted.peer {
					t.Fatalf("snapshot local %d, peer %d, need %d; the need was read from local %d, peer %d",
						snapshot.LocalSequence, snapshot.PeerSequence, snapshot.NeedItems, counted.local, counted.peer)
				}
			})
		}
	}
}
