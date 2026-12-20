# config (st-config): where it differs from Go

All of `lib/config` and `lib/config/mocks` is converted. Every Go test
passes except the ones listed at the end. Reading every file in
`lib/config/testdata` and writing it back gives byte-identical XML, JSON and
error texts to Go's, and so does a JSON round trip (checked against the Go
package with a scratch program, not committed).

## Temporary: osutil

`lib/osutil` is not converted yet. `Wrapper::save` calls a private
stand-in module `tmp_osutil` at the end of `wrapper.rs` (marked
`TEMP-OSUTIL`). It writes the file in place, not atomically, and does not
convert line endings. When osutil exists, change `tmp_osutil::` to
`osutil::` in `save` and delete the module. Save needs
`osutil::create_atomic(path) -> Result<AtomicWriter, Error>` with
`AtomicWriter: io::Write` and `close(self) -> Result<(), Error>`, and
`osutil::line_endings_writer(w: impl io::Write) -> impl io::Write`.

## Extra files

- `encoding.rs` stands in for the reflection-driven parts of Go's
  `encoding/xml` and `encoding/json`:
  - An XML printer that follows Go's: Go's indentation, no self-closing tags,
    Go's escaping (`&#34;`, `&#39;`, `&#xA;` ...).
  - A small XML DOM parsed with quick-xml.
  - The `xml_struct!` and `text_marshaler!` macros, which list each
    struct's XML tags next to its definition, as `structutil!` does for
    defaults.
  - Go's `ParseInt`, `ParseFloat` and `ParseBool` rules for XML text.
  - Go's decode-into-an-existing-value for JSON (see below).
- `net.rs` has Go's `net.JoinHostPort`, `net.SplitHostPort` and the
  part of `url.Parse` this package uses.

Both could move into the `go` crate if another package needs them.

## JSON

- Serde derive with Go's field names. `json:"-"` fields and the logger are
  `#[serde(skip)]`. Every struct is `#[serde(default)]`, as a missing
  field in Go keeps its zero value.
- Go decodes into an existing value. Here the existing value is serialized to
  a `serde_json::Value`, the input is merged into it, and the result is
  deserialized:
  - objects merge;
  - arrays merge element by element and take the input's length;
  - `null` empties an array and leaves anything else alone.
  Skipped fields come back as their defaults. Merging `versioning` first
  applies the versioning defaults, as Go's `UnmarshalJSON` does.
- Field names match case-sensitively; Go also accepts other cases.
- Floats are written as Go writes them (`10`, not `10.0`). There is no
  HTML escaping. An empty slice is written as `[]` where Go writes `null`
  for a nil one.
- JSON syntax error texts are serde_json's, not Go's. XML syntax errors use
  Go's "XML syntax error on line N: ..." form, but the message after it is
  quick-xml's.

## Types and API

- Enums (`PullOrder`, `FolderType`, `AuthMode` ...) are newtypes with
  constants such as `PULL_ORDER_RANDOM`, as in the protocol crate.
  `FilesystemType` is a `Cow<'static, str>` newtype like fs's.
  `FolderType` constants share protocol's values.
- Fields named `Type` and `Match` are `r#type` and `r#match`.
- Go's `New` is `config::new(my_id)`. `ReadXML` returns
  `(Configuration, original_version)`.
- Lookups that return `(value, ok)` return `Option`. `Configuration::device`
  and `folder` return `Option<(T, index)>`.
- `Versioning.Params` is a `BTreeMap`, so params are always written sorted,
  which is what Go's XML marshalling does.
- `ModTimeWindow` returns a `Duration` and saturates at zero. Its Android
  branch is not converted.
- `UnixSocketPermissions` returns `u32`.
- Go's `prepare` and `Prepare` are one function,
  `Configuration::prepare`.
- The per-instance logger field is `sl: InstanceLogger`. Its equality
  compares handler pointers, which is what Go's `reflect.DeepEqual` does on
  the `*slog.Logger`.
- A device's ignored folders with equal times are ordered by ID. Go builds
  them from a map, so its order for equal times is random.
- `Wrapper` is a trait extending `suture::Service`. `wrap` and `load`
  return `Arc<dyn Wrapper>`. Go's variadic logger argument is an
  `Option<&Logger>`.
- `Committer` is a trait with `Display` for Go's `String()`. A committer
  that is also a `Verifier` returns itself from `as_verifier`, which
  replaces Go's type assertion.
- `Waiter` is a trait, returned as `Arc<dyn Waiter>`. A modify that changes
  nothing returns a no-op waiter.
- `ModifyFunction` is `Box<dyn FnOnce(&mut Configuration) + Send>`.
- `Unsubscribe` finds the committer by `Arc` pointer.
- Go's reflection helper `copyMatchingTag` is written out at each of its
  three call sites: `FolderConfiguration::requires_restart_only`,
  `OptionsConfiguration::requires_restart_only` and
  `ensureZeroForNodefault`.
- Default slices count an empty `Vec` as nil, as the structutil notes say.

## Substitutions for Go libraries

- `golang.org/x/crypto/bcrypt` is the `bcrypt` crate. It writes `$2a$`
  hashes, as Go does, and returns Go's error texts.
- `os.Hostname` is `gethostname`.
- `net.Listen` for free-port probing is `TcpListener::bind`. An empty host
  becomes `0.0.0.0`.
- `runtime.GOMAXPROCS(-1)` is `available_parallelism`.
- `net.LookupSRV` has no std equivalent and always fails, so
  `StunServers` falls back to the default STUN servers. Nothing in the
  engine looks up SRV records.

## Mocks

`mocks::Wrapper`, behind feature `mocks`, is the counterfeiter fake.
Unset returns are zero values, and waiters are no-op waiters (Go's nil
waiter would panic). A `Modify` call's function goes to the stub, or is
dropped, and is not recorded in the call's arguments.

## Tests not converted or changed

- `TestCopyMatching` tests the reflection helper `copyMatchingTag`, which
  does not exist here.
- `TestIssue1262` and `TestWindowsLineEndings` are converted but only run
  on Windows, as in Go.
- `TestSharesRemovedOnDeviceRemoval` is `#[ignore]`, as it is skipped in Go
  ("to fix: test hangs").
- `TestPrepare` and `TestDeviceConfigObservedNotNil` check that nil slices
  become non-nil. Rust `Vec`s are never nil, so they check what prepare
  fills in instead.
- `TestOverriddenValues` does not unset `STNOUPGRADE`: nothing in this
  package reads it, and changing the environment while other tests run is
  unsound in Rust.
- Benchmarks are not converted.
