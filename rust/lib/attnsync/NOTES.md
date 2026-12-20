# attnsync (st-attnsync): where it differs from Go

`attnsync.go` is converted, with `attnsync_test.go`, `dropped_folder_test.go`,
`import_test.go`, `pull_shutdown_test.go` and `snapshot_order_test.go`. The
`interop_*_test.go` harness stays in Go: it drives a peer program, and
`rust/cmd/attnsync-peer` is the Rust one (`ATTNSYNC_PEER_BIN`).

## API

- `new(index_path, cfg, id, Option<&Logger>) -> Result<Arc<Engine>, Error>`
  (Go's `*Engine` is shared: `serve` runs on one thread while others call
  `serve_conn`, `snapshot` and `configure`). `Engine.id` is Go's `ID`.
  `VERSION` is Go's `Version`.
- `ready()` returns the model's `Receiver<Infallible>`, which disconnects
  when the model has started (Go's `<-chan struct{}`).
- **ServeConn's stream.** Go takes a `net.Conn`. The go crate has no `net`, so
  this crate defines `Conn` (`read`, `write`, `close` from any thread,
  `remote_addr`), the part of `net.Conn` ServeConn uses, and implements it for
  `UnixStream` (close is `shutdown(Both)`, as protocol's `Closer`).
  `serve_conn(&ctx, conn: impl Conn, peer)` takes ownership as Go does; the
  hello exchange and the protocol connection's reader, writer and closer share
  it through one `Arc`. A unix stream's remote address is `UnixAddr` (network
  "unix", its path or ""), as Go's `*net.UnixAddr`. `Conn` belongs in the go
  crate with protocol's `Closer` and `Addr` once it has `net`.
- `FolderSnapshot` holds Go's embedded `FolderState` in the field
  `folder_state` and derefs to it, so `s.state` reads as Go's `s.State`.
  Counts Go keeps as `int` are `i64`.
- `snapshot` returns only the error when a read fails; Go also returns the
  partly filled snapshot, which no caller reads.

## Tests

- **No slog default.** `TestCallerOwnedStreamAndMemoryIgnores` also checks that
  the engine leaves `slog.Default()` alone; Rust has no default logger, so that
  assertion is dropped.
- **Log capture.** Go captures logs with `slog.NewJSONHandler` and
  `slog.NewTextHandler`; the go crate has neither, so `attnsync_test::Capture`
  writes each record and its attributes as a text line. The tests only look
  for words in it.
- **Event payloads.** The model logs Go's `map[string]any` payloads as
  `serde_json::Value` objects; `attnsync_test::event_field` reads a string
  field from those or from string maps.
- **synctest.** `TestEngineShutdownLeavesNoBackgroundWork` and
  `TestShutdownDuringAPullLeavesNoBackgroundWork` run in a Go synctest bubble,
  which also fails if a goroutine the engine started outlives the test. Rust
  threads give no signal of their end to code that did not start them, and
  counting them would need polling, so the Rust tests check that shutdown
  (during a pull, for the second) returns and the streams end, without the
  leak check.
- **Imports.** `TestImportLeavesTheProcessIdle` (with its `testdata/importprobe`)
  is not converted: Rust runs no package initialisers, so linking the crate
  cannot start background work. `TestImportLinksNoMetricsLibrary` lists the
  normal dependencies with `cargo tree` instead of `go list -deps`.
- **Snapshot order.** Go's fake embeds a nil `model.Model` and builds
  `&Engine{ID, model}`. The Rust fake implements every `Model` method, the
  ones Snapshot does not call as `unimplemented!()` (lib/model's mocks are
  stubs), and the engine's other fields are real but unused.
- `net.Pipe` is `UnixStream::pair()`.

## Real-index engine check

`real_index_test.rs` is not a conversion. With `ATTNSYNC_REAL_INDEX_ENGINE=1` it
copies this machine's `~/.attn/notebook-sync/index` (`cp -a`) and reflinks
the notebook folder into `~/.cache/attnsync-real-index-*`, copies both again
for the Go engine, configures the folder as attn's `notebookEngineConfig`
does for an outpost (device IDs from `~/.attn/daemon-id` and
`enrollment.json`, folder from `notebook-sync/state.json`; trash in the work
directory), opens the Rust engine, waits for the first scan and checks the
local sequence continues from the stored one. With `ATTNSYNC_REAL_INDEX_GO`
naming a Go program that reads the peer configuration file and prints the
peer's snapshot JSON, it runs the Go engine on the second copy and requires
both snapshots to agree. Without the variable it returns at once.
