# attnsync-peer (st-attnsync-peer): where it differs from Go

`cmd/attnsync-peer/main.go` is converted file for file and implements
`lib/attnsync/INTEROP.md`: the same configuration file, fd 3 stream, JSON-line
commands and replies, event names and fields. Build it with
`cargo build --release -p st-attnsync-peer` and point the Go harness at
`target/release/attnsync-peer` with `ATTNSYNC_PEER_BIN`.

- **Logs.** Go logs with `slog.NewTextHandler(os.Stderr, warn)`. The go crate has
  no text handler, so `TextHandler` here writes Go's `time=… level=… msg=…
  key=value` lines (quoting as Go does for empty values, spaces, `=`, `"` and
  control characters). The harness only copies stderr through.
- **Error texts** from JSON decoding (`config: …`, `decode command: …`) are
  serde_json's, not encoding/json's. A command line that fails to decode
  still replies with the `id` it holds, as Go keeps fields decoded before the
  error. Dialling a socket reports `dial unix PATH: connect: REASON`, Go's
  form.
- **fd 3.** Go's `net.FileConn` checks that fd 3 is a socket; here the stream
  is adopted with `from_raw_fd` and checked with `local_addr`.
- Lines are `BTreeMap`s, so keys come out sorted as encoding/json sorts a
  map's keys.
- Event folders are read from the model's payloads: JSON objects
  (`serde_json::Value`, Go's `map[string]any`) or string maps
  (`map[string]string`).
