# semaphore (attnsync-semaphore): where it differs from Go

- `New` returns `Arc<Semaphore>` (Go `*Semaphore`). `MultiSemaphore` holds
  `Option<Arc<Semaphore>>`s for Go's possibly-nil pointers. Sizes are `i64`.
- `sync.Cond` is a `Condvar` on the semaphore's mutex. As in Go, the
  context-cancel path in `take_with_context` notifies without holding the
  mutex, so a cancel that lands between `take_inner`'s context check and its
  wait is only noticed at the next `give`/`set_capacity`; kept as in Go.
- `take_with_context` runs `take_inner` on a scoped thread (Go: a
  goroutine) so it can borrow the semaphore and context.
- The tests read `available()` where Go reads the `available` field.
