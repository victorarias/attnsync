# rand (attnsync-rand): where it differs from Go

`random.go` and `securesource.go` are converted with their tests.

- Go's `math/rand` methods that `SecureSource` gets through
  `mathrand.New(defaultSecureSource)` (`Intn`, `Int63`, `Shuffle`, ...) are
  written out on `SecureSource` with math/rand's algorithms, so the same
  source bits give the same results.
- The secure source reads `getrandom` through a 4 KiB buffered reader under
  a mutex, as Go reads `crypto/rand.Reader` through `bufio`.
- `Reader` is `READER: LazyLock<SecureSource>`; `read(p)` fills all of `p`
  (Go: `io.ReadFull`). `intn` takes `i64`.
