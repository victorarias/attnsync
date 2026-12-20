# model (attnsync-model): where it differs from Go

Converted from `lib/model` and `lib/model/mocks`: the model, the four
folder types and their puller, the index handler, progress and summary
services, and the test support. Linux and macOS (`folder_sendrecv_unix.rs`).

## Not converted

- `folder_sendrecv_windows.go` (no Windows target).
- Windows-only tests, which skip elsewhere: TestOSWindowsRemove,
  TestOSWindowsRemoveAll, TestInWritableDirWindowsRename (`utils_test.go`),
  TestRequestSymlinkWindows (`requests_test.go`),
  TestPullSymlinkOverExistingWindows (`folder_sendrecv_test.go`).
- Benchmarks (no stable Rust bench harness): BenchmarkIndex_*,
  BenchmarkIndexUpdate_*, BenchmarkRequestOut, BenchmarkRequestInSingleFile,
  BenchmarkTree_* (`model_test.go`), BenchmarkJobQueueBump,
  BenchmarkJobQueuePushPopDone10k, BenchmarkUnifySubs, BenchmarkDiff.
- Ignored tests, converted in full: TestVersionRestore
  (`#[ignore = "incompatible with fakefs"]`, Go's `t.Skip`), and the four
  `t.Skip("flaky")` tests in `requests_test.go` (`#[ignore = "flaky"]`).
  The four flaky ones pass with `--ignored`; TestVersionRestore fails there
  ("not found expected"), as Go's skip reason predicts.

## Ownership and polymorphism

```
Arc<dyn Model> ── ModelImpl (Go's *model)
                   ├─ supervisor: suture::Supervisor          (embedded)
                   ├─ folder_runners: Arc<ServiceMap<String, Arc<dyn Service>>>
                   ├─ index_handlers: Arc<ServiceMap<DeviceID, Arc<IndexHandlerRegistry>>>
                   ├─ progress_emitter: Arc<ProgressEmitter>
                   └─ mut_: RwLock<ModelState>   (every field Go guards with m.mut)

Arc<dyn Service> ── SendReceiveFolder { folder: Arc<Folder>, queue, ... }
                 ├─ SendOnlyFolder    { folder: Arc<Folder> }
                 ├─ ReceiveOnlyFolder      { send_receive_folder: Arc<SendReceiveFolder> }
                 └─ ReceiveEncryptedFolder { send_receive_folder: Arc<SendReceiveFolder> }
Folder (Go's *folder) ── model: Weak<ModelImpl>, puller: OnceLock<Weak<dyn Puller>>
```

- **The model.** Go's `model` struct is `pub(crate) struct ModelImpl`
  (config's `WrapperImpl` precedent). `pub trait Model: suture::Service +
  protocol::Model + Any`; `new_model(...) -> Arc<dyn Model>`. Tests reach
  the concrete type by upcasting to `Arc<dyn Any + Send + Sync>` and
  downcasting (Go's `.(*model)`).
- **Self handles.** Every shared struct that hands itself out from `&self`
  (to goroutines, timers, the supervisor, subscriptions) keeps
  `me: Weak<Self>`, built with `Arc::new_cyclic`, and a `me()` that
  upgrades it: ModelImpl, Folder, the four folder types, ProgressEmitter,
  FolderSummaryServiceImpl, IndexHandler, FakeConnection. Children hold the
  model as `Weak<ModelImpl>` so the model and its folders do not keep each
  other alive; closures capture a Weak.
- **Folder polymorphism.** Go embeds `*folder` in each folder type and
  promotes its methods; the `service` interface is
  `pub(crate) trait Service: suture::Service + Any` in model.rs with one
  required method, `folder(&self) -> &Folder`, and default methods that
  delegate to the folder (the promoted methods). Each folder type overrides
  what Go overrides (`bring_to_front`, `jobs`, `override`, `revert`).
  Go's exported/unexported same-name pairs (`Revert`/`revert`,
  `Override`/`override`) are the trait method plus an inherent method of
  the same name. Go's `f.puller` (the type's own `pull`) is
  `Folder.puller: OnceLock<Weak<dyn Puller>>`, set once by each constructor;
  `trait Puller { fn pull(&self, ctx) -> (bool, Option<Error>) }`.
- **Registration.** Go's `init()` calls that fill `folderFactories` are the
  `FOLDER_FACTORIES` LazyLock map in model.rs.
- **Runners and handlers.** `ServiceMap` (Go's `serviceMap`) locks itself
  and is shared with the supervisor as `Arc<ServiceMap<K, S>>`; the model's
  `folder_runners` and `index_handlers` sit outside `mut_` as constant
  Arcs (callers still take `mut_` where Go does). `each()` iterates a
  snapshot so the callback may call back into the map. Values implement the
  helper trait `ServiceMapValue`.
- **Locking convention.** Methods Go names `*Locked`/`*RLocked` take the
  guarded state explicitly: `st: &mut ModelState` / `st: &ModelState`.
  `cc_mut` is a `Mutex<()>` taken before `mut_`. `folder_restart_muts`
  (a sync.Map in Go) is `SyncMutexMap`, outside the lock.
- **Connections.** Held as `Arc<dyn protocol::Connection>` in
  `ModelState.connections`; per-connection closed signals are
  `Arc<go::sync::Done>`.

## Deviations from Go

### Across the crate

- `(T, bool)` "found" pairs are `Option<T>` (current_folder_file,
  current_global_file, handle_auto_accepts' cfg). Multi-returns that hand
  values back together with an error are tuples with `Option<Error>`
  (ccHandleFolders, processNeeded, pullerIteration, scanSubdirs*,
  deleteQueue.handle/flush, readOffsetIntoBuf, Puller::pull, finalClose,
  LoadIgnores/CurrentIgnores, State).
- Event payloads: Go's `map[string]string` is `HashMap<String, String>`
  (ItemStarted, DeviceConnected), `map[string]any` a `serde_json::Value`
  object (state changed, index updated, ItemFinished, FolderErrors,
  RemoteIndexUpdated, FolderCompletion, LocalIndexUpdated), failure messages
  `String`; typed payloads keep their struct (ClusterConfigReceived,
  FolderSummary, DownloadProgress). Readers use `data_as` with those types
  and panic on a mismatch, as Go's type assertions do.
- `io.WriterAt` parameters are `&dyn Fn(&[u8], i64) -> Result<usize, Error>`.
- `slog.Any` of a device ID or a slice logs it as a string; `%v`/`%#v` of
  a folder config prints with `{:?}`. Nil maps come back as empty maps.
- The CPU count (Go's GOMAXPROCS / NumCPU) is `available_parallelism`.

### model.rs

- Go's `model` is `ModelImpl`; `ConnectionStats()` and
  `FolderCompletion::map` (Go `map[string]any`) return
  `HashMap<String, serde_json::Value>`.
- `read_offset_into_buf`: Rust's `File::read_at` returns only the error at
  EOF, not Go's count beside it, so the count comes from the file size minus
  the offset; `Request` still hashes just the bytes read.
- `new_limited_request_response`: the waiter thread holds a clone of the
  `closed` channel instead of the response, so the response stays unshared
  and `Request` fills its data through `Arc::get_mut`.
- `ensure_index_handler`: where Go passes a nil `*deviceDownloadState`,
  Rust passes a fresh unshared default state, which behaves the same.
- `RedactedError` does not unwrap: Go embeds `error`, which promotes only
  `Error()`.
- The encryption token file is base64 in JSON as Go writes `[]byte`;
  serde_json does not HTML-escape `<>&` in the folder ID as Go's encoder does.
- A nil remote address is "" in connection stats and OnHello, and `<nil>`
  in AddConnection's log line.
- `RemoteFolderState` is pub because `FolderCompletion` carries it.

### folder.rs

- Fields moved under the lock Go actually uses: `tempPullErrors` lives in
  `Folder.errors_mut` (`FolderErrors.temp_pull_errors`).
  `Folder.local_flags` is an `AtomicU32` (the receive-only types set it
  after `new_folder`); `pull_pause` is a `Mutex<Duration>`;
  `warned_kqueue` an `AtomicBool`.
- `ScanBatch.skip_in_find_rename` is an `Arc<Mutex<HashSet>>` because the
  batch's flush closure clears it.
- `fs.NewMtimeOption(f.db, ...)`: `db::DB` is not an `fs::Database`
  (Rust traits are nominal), so folder.rs has the forwarding adapter
  `MtimeDatabase(Arc<dyn db::DB>)`.
- `Reschedule` draws from attnsync-rand's `READER.int63n` instead of
  `math/rand`'s global source.
- Negative rescan, version-cleanup and keep-temporaries intervals become 0
  (`Duration` cannot be negative).
- monitorWatch: the fs crate disconnects the watch error channel when ctx
  ends (Go's stays open), which means "stop listening", not an error.
- The kqueue folder-summary check treats a missing summary as under the
  threshold where Go would panic; it never runs on Linux or macOS.

### folder_sendrecv.rs, folder_sendrecv_unix.rs, sharedpullerstate.rs, blockpullreorderer.rs

- SendReceiveFolder's config tweaks (copiers, puller_max_pending_kib) are
  applied to the config before `new_folder` rather than after.
- `ShuffleFn` takes `&mut [usize]`: Go only ever shuffles the chunk-index
  slice with it.
- processNeeded's rename buckets are keyed by the hex of `BlocksHash`; Go's
  `string(bytes)` would not be valid UTF-8. `blockHash` debug attributes are
  hex too.
- Owner and group names are looked up with private `getpwnam_r`/`getgrnam_r`
  helpers (Go's `user.Lookup`/`LookupGroup`); lib/fs has only lookups by ID.
- Symlink targets are decoded with `from_utf8_lossy`.
- dbUpdaterRoutine's `changedDirs`, `found` and `lastFile`, which its
  flush function shares, live in an `Arc<Mutex<DbUpdaterState>>`;
  pullerIteration's `changed` is an `AtomicI64`.
- `SharedPullerState.file` lives in its RwLock state because
  finalizeEncrypted mutates it; pullBlock reads the name, block size and
  availability under the read lock.
- `MAX_BATCH_SIZE_FILES`/`MAX_BATCH_SIZE_BLOCKS` (fileinfobatch.rs) are
  `usize`; `FileInfoBatch::flush` with no flush function panics with a
  message (Go calls a nil func).

### indexhandler.rs, folder_summary.rs, service_map.rs

- The context-done wake-up in indexHandler.Serve takes the condvar lock
  before notifying (Go broadcasts without it), so the wake-up cannot be lost.
- Folder-summary services capture a weak reference to the service and return
  `ERR_DO_NOT_RESTART` once it is gone.
- `ServiceMap::add` and `remove` hold the map's own lock while they call the
  supervisor.

### mocks

- Every fake has counterfeiter's five accessors as `x_calls` (a stub taking
  the argument tuple), `x_call_count`, `x_args_for_call`, `x_returns` and
  `x_returns_on_call`, written in `mocks/fake.rs` because protocol's
  `fake_accessors!` is private. Fakes whose result protocol's `Zero`
  covers are `protocol::mocks::FakeMethod`; the rest are `Fake<A, R>`,
  which stores `Ret<R>` and zeroes through the local `ZeroValue` trait,
  because the orphan rule forbids implementing protocol's `Zero` for types
  like `Result<db::Counts, Error>`. If protocol gains generic `Zero` impls,
  `Ret` and `ZeroValue` can go. Drive fakes through the accessors.
- `local_files`, `local_files_sequenced` and `all_global_files` return a
  `Seq` (an FnOnce, not Send), which a fake cannot store, so their fakes
  hold `(Vec<item>, Option<Error>)` and the method builds the Seq from it.
- An unconfigured `Request` fake panics: Go returns a nil response, and
  there is no nil `Arc`.
- The `usage_reporting_stats` fake records a copy of the `Report`; a stub's
  edits never reach the caller's report.

## Tests

- Go's `testing.TB` is `testutils_test::T` (cleanups run on drop,
  `temp_dir`, `context`). Go runs a package's tests one at a time and
  these share package-level state (the default folder's fake filesystem,
  cached by URI), so `T::new()` takes a process-wide turn held until the
  `T` drops: tests with a `T` run one at a time, the rest in parallel. A
  test must never create two `T`s.
- Go's test helper `newModel` is `new_test_model` so it does not shadow
  the crate's `new_model`; `testModel` derefs to `ModelImpl`;
  `TestModel.stopped` is `Arc<Done>` because the serving thread closes it.
  `alwaysChanged` keys the filesystem by type and URI (Go compares
  interface values).
- `t.Error`/`t.Errorf` became assertions that stop the test. Errors raised
  on other threads (fake connection callbacks, goroutines) go to
  `requests_test::TErrors`, which fails the test when it ends.
- `testing.Short()` does not exist: TestAutoAcceptNewFolderPremutationsNoPanic,
  TestRequestReceiveEncrypted and TestCcCheckEncryption always run,
  TestRequestIndexSenderPause always waits the long 2 s. TestPullCaseOnlySymlink
  loses its Windows skip.
- `lib/testutil` and `internal/timeutil` have no crates: `BlockingRW`,
  `NoopRW`, `NoopCloser`, a buffered `io.Pipe` and
  `StrictlyMonotonicNanos` are written locally. `go::slog` has no JSON
  handler, so `utils_test.rs` has a small buffer handler for
  `slog.NewJSONHandler`.
- Wrapping filesystems (`modtimeTruncatingFS`, `RestoreDeniedFilesystem`)
  pass every method through by hand (no struct embedding).
- Go's type assertions on test values: `new_state_with_conns` also returns
  the fake connections (Go's `c.(*fakeConnection)`), and
  `requests_test::runner_as` downcasts a folder runner.
- A folder's config cannot change after it is built:
  `setup_send_receive_folder_with` writes `ignore_perms`,
  `disable_sparse_files` or `copy_ownership_from_parent` into the config
  first, and tests parse ignore patterns into the folder's matcher instead of
  replacing it. TestSetPlatformData builds its folder with
  `bare_send_receive_folder`, which fills the fields Go leaves zero with
  inert values.
- Go's nil channels are unbuffered channels whose receiver stays alive;
  closed signal channels are `Done`; TestPullCtxCancel passes the folder's
  filesystem where Go passes nil, and progressemitter_test builds
  `SharedPullerState` with an unused fake filesystem and `new_fake_connection`
  with a `mocks::Model`.
- TestCopyOwner's 2 s watchdog starts after setup (about 1.2 s in a debug
  build) and still covers the copier/finisher steps; it aborts on timeout.
- service_map_test's parallel subtests run one after the other.
