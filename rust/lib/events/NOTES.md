# events (attnsync-events): where it differs from Go

All of `events.go`, `debug.go` and `mocks/buffered_subscription.go` are
converted; every Go test except the benchmarks passes.

- **Payloads.** Go's `Data any` is `Data = Option<Arc<dyn EventData>>`, where
  `EventData` is any `Any + Send + Sync + Debug` type; `None` is nil. Log with
  `l.log(DEVICE_CONNECTED, events::data(v))` and read back with
  `ev.data_as::<T>()` (Go's `ev.Data.(T)`). The debug log prints a payload
  with `Debug` where Go prints `%v`.
- **JSON.** `EventType` serializes as its name (Go `MarshalText`) and
  deserializes from it (Go `UnmarshalJSON`). `Event` deserializes with Go's
  field names; its payload becomes the decoded `serde_json::Value` (Go:
  `map[string]any` and the like). `Event` does not serialize: only the REST
  API, out of scope, marshals events, and it would need every payload type to
  be serializable.
- Event type constants are `STARTING` … `UPGRADE_RESTART_SCHEDULED` and
  `ALL_EVENTS` on an `EventType(i64)` newtype with `|`, `|=` and `&`.
- `Logger` is a trait extending `suture::Service`; `new_logger(Option<&Logger>)`
  returns `Arc<dyn Logger>`; `Subscription` and `BufferedSubscription` are
  traits handed out as `Arc<dyn …>`. `C()`/`Overflow()` return
  `&Receiver`s; the noop subscription's are `never()` channels (Go: nil).
  `Poll` returns `Result<Event, Error>`. `NoopLogger` is `NOOP_LOGGER`.
- Closing a subscription's channel is dropping its sender, kept in the
  subscription under a lock. Unsubscribing twice is a no-op (Go panics on
  the second `close`).
- The serving loop's state (`subs`, `nextSubscriptionIDs`, `nextGlobalID`)
  sits behind a mutex the serving thread holds while it runs; subscription
  setup closures get it as an argument where Go's closure reaches into the
  logger.
- `runningTests` is `cfg!(test)`; `runtime.Gosched` is `thread::yield_now`.
- `Error(err)` takes `Option<&Error>` and returns `Option<String>`.
- `BufferedSubscription` guards its ring with `syncutil::TimeoutCond`'s lock.
- `TestOverflowSignalsTheFinalDroppedEvent` runs in real time: Go runs it in
  a `synctest` bubble, which Rust has no equivalent of. It waits on the
  overflow and event channels, not on sleeps; the 15 ms send timeout passes
  for real.
- The counterfeiter fake is `mocks::BufferedSubscription` behind feature
  `mocks`; `Invocations()` records `Invocation` values for Go's
  `[]interface{}` argument lists.
