# syncutil (attnsync-syncutil): where it differs from Go

- `TimeoutCond<T>` owns its lock: Go's `L sync.Locker` field is `l: Mutex<T>`
  holding the data the lock guards, and `new` takes that data. Callers lock
  `c.l`, call `broadcast()` while holding the guard, and pass the guard to
  `TimeoutCondWaiter::wait`, which unlocks it while waiting and hands it back
  locked with the result: `(guard, ok) = waiter.wait(guard)`.
- Go guards the broadcast channel with `L`; here it has a small lock of its
  own, because the caller holds `L`'s guard. The broadcast channel is a
  `go::sync::Done`, the timeout a `go::time::Timer`, as in Go.
- The unused test helper `testClock` is converted with `allow(dead_code)`.
  `TestTimeoutCond` sleeps in its broadcaster as the Go test does.
