# protoutil (attnsync-protoutil): where it differs from Go

`protoutil.go` is converted; Go has no tests for it.

- `marshal_to(buf, &impl prost::Message)` encodes with prost, which writes
  the same bytes as Go's deterministic `proto.MarshalOptions` for the bep and
  dbproto messages (see `internal/gen/bep/NOTES.md`). It fails with
  `ERR_BUFFER_TOO_SMALL` ("buffer too small") where Go would.
