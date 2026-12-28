# Interop harness

The harness proves that two sync engines speak the same protocol and reach the
same files. One engine runs in the test process (the Go engine, through
`attnsync.New`); the other runs in a separate **peer program**. Today the peer is
the Go one in `cmd/attnsync-peer`. The Rust engine has a peer program too
(`rust/attnsync-peer`). It takes the same settings and commands, but its engine
has its own protocol, so it only speaks with itself. Its tests are in
`rust/attnsync-peer/tests/`. "The Rust peer" below says what differs. One of the
tests, `differential.rs`, runs two Go peers beside two Rust peers, does the same
to the files of both pairs, and compares what is there in the end. `shadow.rs`
does so on a copy of a real folder and measures both; `scripts/shadow` starts it,
by hand only.

```
                      go test (lib/attnsync/interop_test.go)
 ┌──────────────────────────────────────────────┐        ┌───────────────────────────┐
 │ in-process Engine (Go)      harness          │ stdin  │ peer program              │
 │  folder: <work>/<role>/notebook  ──────────▶ │ ─────▶ │  one Engine (Go or Rust)  │
 │  ServeConn(conn) ◀─── BEP over a unix ──────────────▶ │  ServeConn(fd 3)          │
 │                       stream socket          │ ◀───── │  folder: <work>/<role>/…  │
 │  events ──▶ wake ◀── events, replies         │ stdout │                           │
 └──────────────────────────────────────────────┘        └───────────────────────────┘
```

## Running it

```
ATTNSYNC_INTEROP_NOTEBOOK=/home/victor/attn-notebook-attn-3518f01e go test ./lib/attnsync -run Interop -v
```

| Variable | Meaning |
|---|---|
| `ATTNSYNC_INTEROP_NOTEBOOK` | Notebook folder to copy. Unset: the test skips. Read only; the harness never writes to it. |
| `ATTNSYNC_PEER_BIN` | Peer program to run. Unset: the test builds `cmd/attnsync-peer` into a temporary directory. |

The test runs twice: `TestInterop/peer-outpost` (home in process, outpost in the
peer) and `TestInterop/peer-home` (home in the peer, outpost in process). A run
takes about 400 s with the Go peer, inside `go test`'s default 10 minute timeout;
pass `-timeout 30m` for a slower peer.

### Data

Each role assignment copies the notebook with `cp -a --reflink=always` into
`$XDG_CACHE_HOME/attnsync-interop/run-*/home/notebook` (by default
`~/.cache/…`), then copies that copy to `…/outpost/notebook`, so both sides
start byte-identical even while the live source changes. The cache directory
must be on the same btrfs filesystem as the source, or the reflink copy fails.
Each side gets a fresh empty index directory (`…/<role>/notebook-sync/index`)
and trash directory (`…/<role>/notebook-trash`). The run directory is removed
when the test ends.

## Configuration, mirrored from attn

attn's daemon builds one engine configuration for the home and for the outpost
alike; only the device IDs differ. The harness and the peer build the same
configuration (`interopEngineConfig` in `interop_sides_test.go` and
`engineConfig` in `cmd/attnsync-peer/main.go`, kept identical). Citations are
to attn at `1cd50f91c0` (`~/projects/victor/attn`).

| Setting | Value | Source |
|---|---|---|
| Base configuration | `attnsync.Configuration(id)`: no GUI, discovery, relays or NAT; one connection per device; `MaxConflicts -1`; `FSWatcherDelayS 1`; marker `.attn/notebook-sync`; ignores `/.attn`, `.*.tmp.*`, `.seed-transfer-*`, `(?d).DS_Store` | `internal/daemon/notebook_sync.go:489`; this repo `lib/attnsync/attnsync.go:46-63` |
| Device ID | `protocol.NewDeviceID([]byte("attn-daemon:" + daemonID))`; the harness uses daemon IDs `interop-home` and `interop-outpost` | `notebook_sync.go:154-156` |
| Peer device | `cfg.Defaults.Device.Copy()` with the peer's ID | `notebook_sync.go:492-496` |
| Folder | `cfg.Defaults.Folder.Copy()`, type `sendreceive`, not paused, `RescanIntervalS 3600`, both devices | `notebook_sync.go:498-510` |
| Folder ID | `notebook-<home daemon ID>-<folder key>`; the harness uses `notebook-interop-home-notebook` | `internal/daemon/notebook_folders.go:66-70` |
| Watcher | enabled, delay 1 s (the default; only attn's test harness overrides it) | `notebook_sync.go:502-505`, `61-69`; `internal/daemon/daemon.go:551` |
| Versioning | `trashcan`, `FSPath <data root>/notebook-trash`, `cleanoutDays 30` | `notebook_sync.go:38`, `506-508` |
| Marker | `.attn/notebook-sync` written in the folder before the engine serves it (the harness writes it if the copy lacks it) | `notebook_sync.go:449-455` |
| Index | `<data root>/notebook-sync/index`, fresh | `notebook_sync.go:158`, `552` |
| Logger | text, warn level | `notebook_sync.go:551` |
| Events watched | `StateChanged LocalIndexUpdated RemoteIndexUpdated FolderErrors RemoteDownloadProgress ClusterConfigReceived DeviceConnected DeviceDisconnected` | `notebook_sync.go:580` |
| Stream | the home opens an SSH channel to the outpost (`outposts.go:499`, `notebook_sync.go:1211-1234`); the outpost accepts it (`outpost_copy.go:85-89`, `notebook_sync.go:1167-1188`); both pass it to `ServeConn` | |

Where the harness differs from attn, on purpose:

- **Start-up sequence.** On a first start attn opens the engine with the folder
  paused, then reconfigures it twice (`notebook_sync.go:278-292`, `647-658`).
  The harness opens it with the final configuration, which is what attn does
  on every later start (folders already prepared, `notebook_sync.go:392-409`).
- **Starting data.** attn's outpost starts its first sync from an empty folder
  (it moves an existing one aside, `notebook_sync.go:428-439`). The harness
  starts both sides from identical copies, as specified for the initial-sync
  scenario: each side scans 14 GB, then both reconcile 45,000 concurrent
  versions of identical files.
- **Transport.** A unix stream socket instead of attn's SSH bulk channel. The
  engine sees an authenticated byte stream either way.

## The peer program

A peer program implements this interface. Nothing in it is specific to Go.

### Invocation

```
attnsync-peer CONFIG.json
```

`CONFIG.json` is one JSON object:

| Field | Type | Meaning |
|---|---|---|
| `index_dir` | string, absolute | Index (database) directory; empty or absent at start. |
| `folder_path` | string, absolute | The notebook folder. |
| `folder_id` | string | Folder ID, the same on both sides. |
| `device_id` | string | This engine's device ID in Syncthing's canonical form (56 base32 characters with check digits, grouped by `-`, as `DeviceID.String()` writes). |
| `peer_device_id` | string | The other engine's device ID, same form. |
| `role` | `"home"` or `"outpost"` | Used only to label logs; the engine configuration does not depend on it. |
| `trash_dir` | string, absolute | Trash can versioning directory (`Versioning.FSPath`). |

The peer builds the configuration of the table above from these fields. Unknown
fields are ignored.

### File descriptors

| fd | Direction | Content |
|---|---|---|
| 0 | harness → peer | Commands, one JSON object per line. End of input means shut down. |
| 1 | peer → harness | Replies and notifications, one JSON object per line (UTF-8, `\n`-terminated, no other output). |
| 2 | peer → harness | Free-form logs; the harness copies them to its own stderr. |
| 3 | both | One end of a connected unix stream socket: the first BEP stream. The peer serves it with `ServeConn` as soon as it is ready. |

### Lines the peer writes

Every line has `"kind"`.

| kind | Fields | When |
|---|---|---|
| `ready` | `device_id` (string) | Once, after the engine is ready (`Engine.Ready`) and subscribed to events; the peer then serves fd 3. |
| `event` | `type` (string), `folder` (string, `""` when the event has none), `time` (RFC 3339 with nanoseconds, UTC) | For each engine event of the types in "Events watched" above, in the order the engine emits them. `type` is the Syncthing event name (`StateChanged`, `LocalIndexUpdated`, …). |
| `overflow` | none | The engine dropped events for this subscriber. The harness treats it as "something changed". |
| `conn_ended` | `conn` (integer, 1 for fd 3, then 2, 3, … for each `connect`), `error` (string, absent when `ServeConn` returned no error) | When a `ServeConn` returns, for any reason. |
| `reply` | `id`, `cmd`, `error` (string, absent on success), plus per-command fields | One per command, in command order. The shutdown reply has `cmd` `"shutdown"` and is the last line. |

### Commands

`{"id": <integer>, "cmd": <name>, ...}`; the reply carries the same `id`.

| cmd | Arguments | Effect | Reply fields |
|---|---|---|---|
| `snapshot` | none | `Engine.Snapshot(folder_id, peer_device_id)` | `snapshot`: object below |
| `scan` | none | `Engine.Scan(folder_id)`: replies once every change made before the command is in the index. The Rust peer does not have it: `wait_path` says when it has seen a change. | none |
| `disconnect` | none | Cancels the current `ServeConn` and waits for it to return (its `conn_ended` line comes first). No-op when nothing is served. | none |
| `connect` | `socket`: path of a listening unix stream socket | Dials `socket` and serves the connection with `ServeConn`. Replies once dialled; an error if a stream is still being served. | none |
| `shutdown` | none | Ends any stream, stops the engine, waits for it, replies, exits with status 0. | none |

The `snapshot` object holds `attnsync.FolderSnapshot`:

| Field | Type | From |
|---|---|---|
| `state` | string (`idle`, `scanning`, `syncing`, `error`, …) | `State` |
| `changed` | string, RFC 3339 nanoseconds UTC | `Changed` |
| `need_files`, `need_bytes` | integer | `NeedFiles`, `NeedBytes` |
| `error` | string or `null` | `Error` (the folder's health) |
| `scan_complete` | boolean | `ScanComplete` |
| `local_sequence`, `peer_sequence` | integer | `LocalSequence`, `PeerSequence` |
| `need_items`, `need_deletes` | integer | `NeedItems`, `NeedDeletes` |
| `errors` | array of `{"path": string, "error": string}`, `[]` when none | `Errors` |

Example exchange:

```
peer> {"device_id":"WUPEVLB-…","kind":"ready"}
peer> {"folder":"notebook-interop-home-notebook","kind":"event","time":"2026-12-20T14:30:01.5Z","type":"StateChanged"}
 you> {"id":7,"cmd":"snapshot"}
peer> {"cmd":"snapshot","id":7,"kind":"reply","snapshot":{"state":"idle","changed":"…","need_files":0,"need_bytes":0,"error":null,"scan_complete":true,"local_sequence":45390,"peer_sequence":45388,"need_items":0,"need_deletes":0,"errors":[]}}
 you> {"id":8,"cmd":"disconnect"}
peer> {"conn":1,"error":"context canceled","kind":"conn_ended"}
peer> {"cmd":"disconnect","id":8,"kind":"reply"}
 you> {"id":9,"cmd":"connect","socket":"/home/victor/.cache/attnsync-interop/run-1/bep-1.sock"}
peer> {"cmd":"connect","id":9,"kind":"reply"}
```

### The Rust peer

`rust/attnsync-peer` keeps the interface above, with these differences:

| Part | Difference |
|---|---|
| `device_id`, `peer_device_id` | Any text. The first 7 characters of `device_id` name conflict copies, so they may not have what a file name may not have. |
| `role` | Decides what the engine does: `home` or `outpost`. |
| `more_folders` | Optional setting: a list of `{"folder_id", "folder_path"}`, each with its own `go` if it needs one. All folders share one stream. |
| `go` | Optional setting, for a folder that the Go engine synced before: `{"home", "index"}`. `home` names the machine that was the home then, any text, the same on both sides. `index` is for the outpost: `{"dir", "folder", "home_device"}`, a copy of the Go engine's index directory, the folder's ID in it, and the home's device ID in it. |
| `folder` | Optional in every command: the ID of the folder it is about. Without it, the command is about `folder_id`. |
| fd 3 | Optional. If there is none, the peer waits for `connect`. If it is no socket, the peer ends with an error on fd 2. |
| `ready` | Also has `has_stream`: whether the peer got a stream as fd 3. |
| `event` | Always `StateChanged` with an empty `folder` and no `time`: something in a snapshot may have changed. |
| `conn_ended` | `error` is always there and says how the stream ended. |
| `snapshot` | `state` (`idle`, `syncing`, or `away` when there is no live stream), `need_items`, `error`, `errors` and `audits`. `idle` on the home means that both sides are in sync. `audits` lists what the last audits found, as `{"what", "count", "paths"}`. |
| `audit_failed` | A kind of line that only this peer has, with `folder` and `what`. It comes once for each new entry in `audits`. `what` is `unnoticed` (`count` entries had changed and the system had not said so, `paths` names the first 100, and they sync now) or `differs` (both sides had nothing left to do and do not have the same, and nothing is repaired). |

It has two more commands:

| cmd | Arguments | Effect | Reply fields |
|---|---|---|---|
| `wait_path` | `path`, `hash` (64 hexadecimal digits, or absent) | Waits until this machine has the content `hash` at `path`, or nothing there if `hash` is absent. An `error` says why that will not happen. Without a stream it answers for what is here, and otherwise waits. Its reply can come after those of later commands. | `conflict`: the conflict copy that has the content, if somebody else changed the file |
| `conflicts` | none | Lists the conflict copies in the folder | `conflicts`: a list of `{"path", "original"}` |

## Scenarios

Every scenario ends when both sides have **converged**, checked again after each
event from either engine (no sleeps, no polling):

1. each snapshot has `scan_complete`, state `idle`, no folder error and no file
   errors, and nothing needed (`need_files`, `need_items`, `need_deletes` all 0);
2. each side's `local_sequence` equals the `peer_sequence` the other side reports;
3. the scenario's expectation holds on both trees;
4. the two folder trees are identical: the same paths, kinds, permission bits,
   and file contents (SHA-256), leaving out what the configured ignore patterns
   exclude and Syncthing's internal names (`.stfolder`, `.stignore`, `.stversions`).
   Hashes are cached per path and redone when inode, size, mtime or ctime change.

Targets are real notebook files of at most 1 MiB, writable, each in its own
directory, spread over the sorted tree, and two directories of 2 to 20 files.

| Scenario | Action, on the acting side | Expectation, both sides |
|---|---|---|
| initial sync | start both engines on the identical copies, connect | no conflict copies beyond those already in the notebook |
| edit on home / outpost | append a line to a file | new content; the receiver's trash holds the old content |
| new file on home / outpost | create `interop-new-on-<side>/note.md` | file present with its content |
| delete on home / outpost | remove a file | file absent; the receiver's trash holds it |
| rename file on home / outpost | rename to `<stem>-renamed-on-<side><ext>` | old name absent, new name has the content |
| rename directory on home / outpost | rename to `<dir>-renamed-on-<side>` | old directory absent, every file under the new name |
| home wins / outpost wins a conflict | disconnect; write different content to the same file on both sides, the winner's with an mtime one second later; wait until both have scanned their change; reconnect | the file has the winner's content; exactly one `<stem>.sync-conflict-<date>-<time>-<winner short ID><ext>` exists, with the loser's content |

Syncthing resolves concurrent changes by newer modification time
(`lib/protocol/bep_fileinfo.go` `WinsConflict`); the loser moves its own version
aside, naming the copy after the device that modified the winning version
(`lib/model/folder_sendrecv.go` `moveForConflict`, `conflictName`). So in each role
assignment the outpost produces the conflict copy once and the home once.

## Measured durations and deadlines

Measured on ai-sandbox (22 cores, 62 GB RAM, btrfs), Go peer on both sides,
production notebook `attn-notebook-attn-3518f01e` on 2026-12-20: 14 GB, 45,388
files, 5,230 directories, no symlinks, no conflict copies. Two full runs, four
role assignments; the table gives the range.

| Step | Measured | Deadline |
|---|---|---|
| copy both folders (reflink) | 4.0–4.6 s | none (a command) |
| hash both copies before start | 6.6–8.6 s | none |
| initial scan complete, each side | 19.1–20.8 s | within the initial deadline |
| initial sync converged (from start) | 2 min 7 s – 2 min 14 s | 5 min |
| edit, new file, delete, rename file, rename directory, on the home | 3.0–3.7 s | 2 min each |
| edit, new file, rename file, on the outpost | 2.7–3.5 s | 2 min each |
| delete, rename directory, on the outpost | 8.7–9.1 s | 2 min each |
| conflict (disconnect to converged), either winner | 5.1–5.6 s | 2 min each, for each of its two waits |
| peer command round trip, slowest | 7.1 ms | 2 min |
| whole test, both assignments | 382–399 s | `go test` timeout |

The initial deadline is 2.2 times the slowest measured initial sync, bounded so
a stuck first assignment still fails inside `go test`'s default timeout. The
scenario deadline is 13 times the slowest scenario. If a healthy peer reaches
either, remeasure and update this table.

Deletes and directory renames made on the outpost take about 9 s in both
placements, against 3 s on the home: Syncthing's watch aggregator holds
removals for up to 6 times the 1 s watch delay while other changes are
pending (`lib/watchaggregator/aggregator.go` `isOld`, `notifyTimeout`). Since it
happens identically whichever process runs the outpost, it is engine
behaviour, not a harness artefact; a Rust engine converted file for file shows
the same.
