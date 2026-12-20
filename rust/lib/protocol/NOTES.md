# protocol (attnsync-protocol): where it differs from Go

Every `.go` file is converted except the Windows ones
(`nativemodel_windows.go`, `nativemodel_windows_test.go`; no Windows target)
and `benchmark_test.go` and the `Benchmark*` functions (no stable Rust bench
harness). `nativemodel_unix.rs` covers Linux and the BSDs,
`nativemodel_darwin.rs` macOS. Every other Go test passes.

## Interop with Go

`interop_test.rs` checks the wire against the Go implementation. A throwaway
Go program (not committed) built against this repository's `lib/protocol`
sent a ClusterConfig, a representative Index (file with blocks, version
vector and unix ownership, directory, symlink, deleted file, non-ASCII name)
and a Close through a real `NewConnection`, uncompressed and with
`CompressionAlways`, into `testdata/go_never.bin` and `go_always.bin`.
Go's compressed stream LZ4-compresses the Index.

- Rust reads both Go streams through a real connection and gets the same
  messages and the peer's Close.
- Rust writes the uncompressed stream byte for byte as Go does.
- Rust's own streams are pinned in `testdata/rust_never.bin` and
  `rust_always.bin` (its Index is LZ4-compressed too). The Go program read
  both through a real `NewConnection` and received the same ClusterConfig,
  Index (`reflect.DeepEqual`) and Close. If Rust's output changes, the test
  fails; regenerate with `ST_PROTOCOL_UPDATE_TESTDATA=1` and have Go read the
  new files again.

## API

- Go's `proto.Message` type switches are a crate-private `Message` enum over
  the bep messages.
- **Model and Connection.** `Model` methods take
  `conn: &Arc<dyn Connection>` and the message by value (Go passes
  pointers the model may keep). `Connection` methods take messages by value
  and contexts by reference. `ClusterConfig(config, passwords)` takes
  `&HashMap`; a nil map is an empty one. `Closed()` returns a
  `Receiver<Infallible>` that disconnects on close. `RequestResponse` is a
  trait with `data() -> &[u8]`.
- **NewConnection.** `new_connection(device_id, reader, writer, closer, model,
  conn_info, compress, key_gen, loggers)` takes `Box<dyn Read + Send>`,
  `Box<dyn Write + Send>` and `Box<dyn Closer>` for Go's `io.Reader`,
  `io.Writer` and `io.Closer`. `key_gen` is `Arc<KeyGenerator>`: where Go
  passes nil, pass `new_key_generator()`.
- **Go's interfaces from `io` and `net`.** `Closer` (`close(&self)`, so another
  thread can end a blocked read; implemented for `TcpStream` and
  `UnixStream` by shutdown) and `Addr` (`Display` plus `network()`;
  implemented for `SocketAddr` as `"tcp"`) are defined here, as is a
  crate-private `read_full` (Go's `io.ReadFull`). They belong in the `go`
  crate; move them there when it has `io`/`net`.
- `ConnectionInfo::remote_addr()` is `Option<Arc<dyn Addr>>` (Go's nil
  `net.Addr`); `String()` is `string()`; `Type()` is `r#type()`;
  `Priority()` is `i64`.
- `ExchangeHello(c, h)` takes `&C` where `C: Closer + Sync` and `&C` is
  `Read + Write`, so it works on `TcpStream`/`UnixStream` (Go's
  `net.Conn`).
- **Connection identity.** Go's connection-wrapping model holds the
  connection, a cycle the GC breaks. Here it holds a `Weak` reference to the
  raw connection and builds a fresh `Arc<dyn Connection>` for each model
  call. Compare connections with `connection_id()`, not `Arc::ptr_eq`.
- **Wire enums.** `Compression`, `FolderType`, `FolderStopReason`,
  `FileInfoType`, `ErrorCode` and `FileDownloadProgressUpdateType` are
  `i32` newtypes with Go's constant names (`COMPRESSION_ALWAYS`, ...), so
  unknown wire values survive as in Go. `FlagLocal` is a `u32` newtype with
  bit operators.
- `Vector::update`, `merge` and `drop_others` consume the vector and return
  the result. Go's `Update` changes the receiver's backing array in place
  for an existing counter, which `TestCopy` relied on; the Rust test uses the
  return value. `Ordering`'s variants are re-exported at the crate root as in
  Go (`protocol::Equal`, ...).
- `FileInfo.truncated` is public so other crates can build a `FileInfo` with
  `..Default::default()`. Only `file_info_from_db_truncated` sets it.
- `CloseTimeout` is `close_timeout()`/`set_close_timeout()`.
- `Statistics` serializes with Go's JSON names.
- The fakes are `mocks::Connection` and `mocks::ConnectionInfo` behind
  feature `mocks`. Counterfeiter's `XCalls`, `XCallCount`, `XArgsForCall`,
  `XReturns` and `XReturnsOnCall` are `x_calls` (a stub taking the argument
  tuple), `x_call_count`, `x_args_for_call`, `x_returns` and
  `x_returns_on_call`, generated over one `FakeMethod` helper.
  `Invocations()` is not converted. `mocked_connection_info_test.go` (Go's
  private copy to avoid an import loop) is an alias of `mocks::ConnectionInfo`.

## Behaviour

- **Statistics/Close lock.** `startTime` has its own small lock, written
  while `startStopMut` is held. Go reads it under `startStopMut` in `Close`
  and `Statistics`, which can deadlock while `internalClose` holds that lock
  waiting for a dispatcher that is calling `Close` from the model.
- **LZ4.** `lz4_flex` stands in for `pierrec/lz4`. Both read each other's
  blocks (see Interop), but the compressed bytes can differ. Go's
  literal-only block in `TestLZ4CompressionUpdate` matches exactly.
  `lz4_flex` refuses any output buffer smaller than its worst case, so a
  block that must fit a smaller buffer (the 3.125% saving rule) is compressed
  into a pooled scratch buffer and copied. A block that does not fit is "not
  compressible", as with pierrec. The error texts of the lz4 and protobuf
  decoders differ from Go's.
- **Buffer pool.** `BufferPool` keeps per-bucket free lists that never
  shrink, where Go's `sync.Pool` is emptied by the GC. `get` zero-fills. The
  decompression buffer also goes back to the pool.
- **Encryption.** The key generator caches are LRU where Go's are 2Q (same
  sizes). AES-SIV uses `aes-siv` with miscreant's header layout (`[nonce]`,
  or `[additional data, nonce]`, with an empty nonce), so encrypted names and
  block hashes match Go's; `TestKeyDerivation` checks Go's bytes. XChaCha20
  output is nonce‖ciphertext‖tag, as in Go.
- **Base32.** Go's encoder accepts nonzero trailing bits; the device ID and
  encrypted name encodings here do too.
- `device_from_wire` panics on an ID under 32 bytes, as Go does.
- Go skips three encryption tests under Go 1.20's race detector; that does
  not apply here.

## Tests

- `lib/testutil` has no crate yet. `testutil_test.rs` has the parts these
  tests use: `NoopCloser`, `BlockingRW`, `NoopRW`, a buffered `io.Pipe`, and
  `Cleanup` for `t.Cleanup`. `TestVersion14Hello` and `TestOldHelloMsgs` use
  a Unix socket pair for `net.Pipe`.
- Tests that set `CloseTimeout` hold a lock, because Rust runs tests in
  parallel threads of one process.
- `TestStressBufferPool` always runs (Go skips it with `-short`).
- Go's `time.After` deadlines are kept as failure deadlines; no test sleeps
  to pass.
