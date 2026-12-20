# model (st-model): where it differs from Go

Phase 1 skeleton: every type, field, constant, static and signature of
`lib/model` (and `lib/model/mocks`) is here; bodies over about 10 lines are
`todo!("<go file>:<go func>")`. `folder_sendrecv_windows.go` is not
converted. The Windows-only tests in `utils_test.go` (TestOSWindowsRemove,
TestOSWindowsRemoveAll, TestInWritableDirWindowsRename) are not converted.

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

- `(T, bool)` "found" pairs are `Option<T>` (current_folder_file,
  current_global_file, handle_auto_accepts' cfg). Multi-returns that hand
  values back together with an error are tuples with `Option<Error>`
  (ccHandleFolders, processNeeded, pullerIteration, scanSubdirs*,
  deleteQueue.handle/flush, readOffsetIntoBuf, Puller::pull, finalClose,
  LoadIgnores/CurrentIgnores, State).
- Fields moved under the lock Go actually uses: `tempPullErrors` lives in
  `Folder.errors_mut` (`FolderErrors.temp_pull_errors`);
  `SharedPullerState.file` lives in its RwLock state because
  finalizeEncrypted mutates it.
- `Folder.local_flags` is an `AtomicU32` (the receive-only types set it
  after `new_folder`); `pull_pause` is a `Mutex<Duration>`;
  `warned_kqueue` an `AtomicBool`.
- `ScanBatch.skip_in_find_rename` is an `Arc<Mutex<HashSet>>` because the
  batch's flush closure clears it.
- SendReceiveFolder's config tweaks (copiers, puller_max_pending_kib) are
  applied to the config before `new_folder` rather than after.
- `io.WriterAt` parameters are `&dyn Fn(&[u8], i64) -> Result<usize, Error>`.
- `MAX_BATCH_SIZE_FILES`/`MAX_BATCH_SIZE_BLOCKS` are `usize`.
- `RemoteFolderState` is pub because `FolderCompletion` carries it.
- `ConnectionStats()` (Go `map[string]any`) returns
  `HashMap<String, serde_json::Value>`; `FolderCompletion::map` likewise.
- `fs.NewMtimeOption(f.db, ...)`: `db::DB` is not an `fs::Database`
  (Rust traits are nominal), so folder.rs has the forwarding adapter
  `MtimeDatabase(Arc<dyn db::DB>)`.
- Test helpers: Go's `testing.TB` is `testutils_test::T` (cleanups run on
  drop, `temp_dir`, `context`); Go's test helper `newModel` is
  `new_test_model` so it does not shadow the crate's `new_model`;
  `testModel` derefs to `ModelImpl`. `alwaysChanged` keys the filesystem
  by type and URI (Go compares interface values).
- Mocks: `mocks::Model` has one `protocol::mocks::FakeMethod` per method.
  `local_files`, `local_files_sequenced` and `all_global_files` return a
  `Seq` (an FnOnce, not Send), which a fake cannot store, so their fakes
  hold `(Vec<item>, Option<Error>)` and the method builds the Seq from it.

## AWAIT markers

None remain. stats, scanner, watchaggregator and internal/db/sqlite landed
while this skeleton was written; the code uses the real crates
(`sqlite` is a dev-dependency for the tests).

## Needs from other crates

- protocol mocks: `fake_accessors!` is crate-private, so model's mocks will
  write counterfeiter's accessors (XCalls, XReturns, ...) by hand unless
  protocol exports the macro. `FakeMethod::invoke` needs `R: Zero`;
  the mock fillers implement `protocol::mocks::Zero` for model's own
  result types (FolderCompletion, Availability, ...).
