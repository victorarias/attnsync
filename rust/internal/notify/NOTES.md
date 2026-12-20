# notify (attnsync-notify): where it differs from Go

Converted from `internal/notify` (attn's vendored fork of rjeczalik/notify):
the watchpoint tree (`node`, `tree*`, `watchpoint*`, `util`), event types,
the inotify backend (linux) and the FSEvents backend (macOS).

## Not converted

- Other platforms and backends: `*_fen*`, `*_kqueue`, `*_readdcw`,
  `watchpoint_readdcw.go`, `event_stub.go` and `watcher_notimplemented.go`
  (neither linux nor macOS), `event_trigger.go` and `watcher_trigger.go`
  (kqueue/FEN builds only), `debug_debug.go` (the `debug` build tag).
- `doc.go` is the doc comment of `lib.rs`.
- Go items nothing uses: `sep`, `min`, `max` (util.go), `dbgcallstack`
  (debug.go), the `rec` placeholder channel (watchpoint.go).
- Tests: this fork has no `_test.go` files. `src/notify_test.rs` is new and
  goes through the public functions: a recursive inotify watch reports
  `IN_CREATE`/`IN_DELETE` in a subdirectory, a plain watch reports `CREATE` and
  `REMOVE`, `stop` ends delivery to its channel only, a missing path fails
  with a not-exist error. Not covered by a committed test: a directory created
  under a recursive watch gets its own watch asynchronously (the tree's
  `internal` thread) with nothing to wait on, so that was checked by a manual
  run (create `new/deeper`, then a file in it is reported).
- The FSEvents files (`event_fsevents.rs`, `watcher_fsevents.rs`,
  `watcher_fsevents_cgo.rs`) are **unrun**: this was built on linux, and they
  only pass `cargo clippy --target aarch64-apple-darwin -p attnsync-notify --all-targets`.

## Names

- Go's `event` struct is `Event_` beside the exported `Event`. A private Go
  name whose Rust form collides with an exported one or a keyword takes a
  trailing underscore: `all` → `ALL_`, `watch` → `watch_`, `unwatch` →
  `unwatch_`, `loop` → `loop_`, `ref` → `ref_`, `self` → `self_`.
- Go's `-1` index results (`indexrel`, `indexSep`, `lastIndexSep`) are
  `Option<usize>`.

## Types

- `Event` is `pub struct Event(pub u32)` with `|`, `&`, `^`, `!`; Go's `a &^ b`
  is `a & !b`. Its `Display` (Go's `String()`) lists names in table order;
  Go ranges over maps, so its order varies between calls.
- `EventInfo` is a trait (`Any + Send + Sync`): `event()`, `path() -> &str`,
  `sys() -> Option<&dyn Any>`. Channels carry `Arc<dyn EventInfo>`
  (`go::chan::Sender<Arc<dyn EventInfo>>`). `sys()` is a `libc::inotify_event`
  on linux (`len` 0; the name is in `path`) and an `FSEvent` on macOS.
- Go's `ei.(isDirer)` is a downcast to the crate's `Event_`. Only the
  watchers' events reach the tree, so it cannot fail, as in Go.
- Go's maps are reference types and `node` copies share them; the tree
  relies on that. `Watchpoint` and `Children` are `Option<Arc<Mutex<…>>>`:
  clones share the map, `None` is the nil map (reads give zero values, writes
  panic as Go's do). A watchpoint is keyed by channel identity
  (`Sender::same_channel`), held in a `Vec` since a `Sender` cannot be hashed.
- `DoNotWatchFn` is `dyn Fn(&str) -> bool`, taken as `Option<&DoNotWatchFn>`;
  it is only called during `watch_with_filter`.
- `Watch` with a nil channel panics in Go; a Rust reference cannot be nil.
- Go's `Prepare` is a function variable on darwin and a function elsewhere;
  here `prepare()` is a function on both.

## Concurrency

- `go func(ei)` per event in both trees' `dispatch` is a thread per event, as
  the recipe maps `go`. A failed spawn panics (Go's goroutines cannot fail).
  As in Go, events can reach channels out of order.
- `close(t.c)` in the trees' `Close` is a `go::sync::Done`: the watcher holds
  its own `Sender`, so dropping the tree's would not end `dispatch`. Once
  closed, `dispatch` takes what is buffered and returns, as Go's `range`
  does. Nothing outside Go's tests calls `Close`.
- inotify: the struct's `buffer` and `epes` are locals of `loop_` and
  `epollinit`; the descriptors are atomics written under the map's lock (Go
  reads them unlocked); the struct keeps a `Weak` to itself so `lazyinit`
  can hand the goroutines an `Arc`. The finalizer is `Drop`.
- FSEvents: Go leaves `fsevents.watches` unlocked (the tree's lock covers
  it); here it is a `Mutex` because the trait methods take `&self`. A
  watch's `prev` is a `Mutex` and `flushed` an `AtomicBool`, so the stream
  callback (on the serial dispatch queue) can share the watch; the callback
  holds a `Weak` to it. `Close` clears the map; Go sets it to nil, after which
  a `Watch` would panic.

## Bytes and C

- inotify names that are not UTF-8 are decoded lossily; `AddDir` skips
  directory entries whose names are not UTF-8, so such directories are not
  watched. `canonical` splices the path as bytes, as Go does, and fails if
  the result is not UTF-8. A path with a NUL byte fails with `EINVAL`, as Go's.
- Kept from Go: the epoll descriptor and the wake-up pipe are created without
  `CLOEXEC` (`unix.Pipe` is `pipe2(p, 0)`), so child processes inherit them.
- FSEvents: the stream path is made with `CFStringCreateWithCString` (a copy)
  instead of `CFStringCreateWithCStringNoCopy` over a `C.CString`. As in Go,
  the CFString, the CFArray and the streams are never released. CoreFoundation
  is linked explicitly beside CoreServices.

## Debug output

- `NOTIFY_DEBUG` turns it on as in Go, with Go's `log` line format on
  stdout. Go also points the process-wide `log` at stdout; here only these
  lines go there. `%p` of a channel prints the address of the Rust handle,
  and a nil error prints as `None`.
