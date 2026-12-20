# contract (attnsync-ur-contract): where it differs from Go

- The anonymous struct types inside `Report` are named after their fields:
  `FolderUses`, `DeviceUses`, `Announce`, `Relays`, `FolderUsesV3`,
  `DeviceUsesV3`, `GuiStats` (Go field `GUIStats`), `BlockStats`,
  `IgnoreStats`, `Database`. Go's `metric` and `since` tags are kept as
  doc comments on each field; `since` is also the `since_fields!` list that
  drives `ClearForVersion` (Go's reflection over the tag).
- JSON is serde with Go's names, `omitempty`/`omitzero` as
  `skip_serializing_if`, and maps as `BTreeMap` so keys come out sorted as
  Go writes them. Checked against Go: the empty report, a filled one, one
  cleared for version 2, and a `FailureReport` encode byte for byte the
  same. Decoding matches keys exactly, where Go's `encoding/json` also
  accepts other letter cases.
- Rust `Vec`s and maps are never nil, so `New()` is `Report::default()`
  without `structutil.FillNil` (the crate no longer depends on structutil),
  and `Validate`'s two nil-slice fixes have nothing to do.
- `Value()` returns the JSON `String`; `Scan(value any)` takes `&[u8]` (Go
  fails on a non-`[]byte` value, which the Rust type rules out).
- `FailureData.Extra` is a `BTreeMap`; Go writes `null` for a nil map where
  Rust writes `{}`.
- `clear` keeps Go's `error` result, though with integer tags it cannot fail.
