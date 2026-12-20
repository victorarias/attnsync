# suture: what is ported and where it differs

A port of github.com/thejerf/suture/v4 v4.0.6, file for file:
`supervisor.go`, `events.go`, `messages.go`, `service.go`,
`errors_after_13.go`, and `doc.go` as the `lib.rs` doc comment.

## Not converted

- `shim.go` (`AsService`, `DeprecatedService`) and its test `TestShim`:
  nothing in the engine uses old-style services.
- `errors_before_13.go`: built only for Go before 1.13.
- `Spec.Sprint`: unused in the engine. A recovered panic's message is the
  `&str`/`String` payload of `panic!`.
- The `stopSupervisor` and `panicSupervisor` messages: nothing sends them.
- Tests that need a nil `*Supervisor` or a nil context, which Rust cannot
  express: `TestFailureToConstruct`, `TestNilSupervisorAdd`,
  `TestNilSupervisorPanicsAsExpected`, `TestPassNoContextToSupervisor`.
  `TestEverMultistarted` is skipped in Go and not converted.
- `ExampleNew_simple` is the test `example_new_simple`, with its printed
  output checked by assertions.

## Differences

- A service's log name is `Service::name()`: Go's `String()` where the
  service has one, otherwise the Rust type name (Go prints `%#v`).
  `HasSupervisor` is `Service::supervisor()`.
- Events are one enum, `Event`, with `event_type()`, `map()` (keys as in
  Go, values as `go::slog::Value`) and `Display` (Go's `String()`).
  `EventStopTimeout` prints the service's name where Go prints the service
  with `%s` (the same text for a service with `String()`).
- With `pass_through_panics`, a panicking service ends the process with exit
  status 2 once the panic message has printed, as an unrecovered Go panic
  does. Without it, the stack trace in `EventServicePanic` is captured where
  the supervisor catches the panic, not where it was raised.
- `DefaultJitter` draws from a small splitmix64 generator instead of
  `math/rand`; only the range, [d, 1.5d), is promised.
- The default event hook prints to stderr in the format of Go's `log.Print`.
- `services()` on a supervisor that is not running returns an empty list
  (Go returns nil). `unstopped_service_report()` returns the report alone;
  Go's error result is always nil.
- Calling `serve` on a supervisor that is already serving panics without
  touching it; Go first replaces the supervisor's context, which leaves later
  calls on the running supervisor waiting on a context nobody cancels.
- After a removed service stops, the thread reporting it to the supervisor
  gives up if the supervisor has stopped meanwhile; Go's goroutine blocks
  forever.
- The backoff timer is cleared once it fires, so the loop waits on it once,
  as it does on Go's `time.After` channel.
- A service still waiting in the restart queue when the supervisor stops is
  treated as stopped; Go would call a nil cancel function there.

## Tests

The Go tests that sleep or poll (`TestFailures`' 10 ms window,
`TestServiceAndTreeTermination`'s 250 µs, `TestRemoveAndWait`'s 10 ms
release, `TestDoNotPropagate`'s 1 ms polling) sleep the same in Rust.
