# structutil (attnsync-structutil): where it differs from Go

Go walks a struct's fields by reflection and reads their `default:"…"` tags.
Rust has neither, so (as CONVERSION.md says for struct tags) each struct
lists its tags next to its definition with the `structutil!` macro:

```rust
structutil::structutil!(OptionsConfiguration {
    defaults { raw_listen_addresses = "default", max_send_kbps = "0" }
    nested { some_struct_field }        // untagged struct fields SetDefaults recurses into
    fill_nil { devices, folders }       // fields FillNil visits
});
```

The macro implements `SetDefaults`, `FillNilSlices` and `FillNil`; the
functions `set_defaults`, `fill_nil_slices`, `fill_nil` and
`fill_nil_except_deprecated` call them, as Go's functions do.

- **Field types.** A tagged field's type implements `FieldDefault`, Go's type
  switch: `String`, `i64`/`i32` (Go `int`, `int32`, `int64`), `f64`/`f32`,
  `bool` (`v == "true"`), and `Vec<String>`/`Option<Vec<String>>`, which
  `SetDefaults` skips and `FillNilSlices` fills from the comma-separated
  default. A type with Go's `ParseDefault` implements `ParseDefault` and
  gets `FieldDefault` from `field_default_by_parse_default!(T)`. A field
  type Go would panic on (`panic(f.Type())`) does not compile. Go lists
  `uint32` and `uint64` in its int case but then panics in `SetInt`; they
  have no `FieldDefault` either. Parse failures panic as in Go; the float
  parse uses Rust's `str::parse`, and the integer parse `go::strconv::atoi`,
  so the panic text names `Atoi` where Go's names `ParseInt`.
- **Nil.** Rust `Vec`s and maps are never nil. In `FillNilSlices` an empty
  `Vec<String>` counts as nil; use `Option<Vec<String>>` where nil and empty
  differ (the converted test does, for its "non-nil but empty" case).
  `FillNil` turns `None` into the default value for every `Option<T>` it
  visits (Go's nil pointers, and nil-able slices and maps modelled as
  `Option`), then walks into it; it walks `Box`, the elements of `Vec`,
  and structs listed with the macro. Maps, strings and scalars have nothing
  to fill. `Vec<Option<T>>` elements are filled, where Go skips slices of
  pointers.
- `FillNilExceptDeprecated` skips fields whose name starts with
  `deprecated` (Go: `Deprecated`).
- Go's channel fields have no counterpart: the channel parts of
  `TestFillNil` and `TestFillNilDoesNotBulldozeSetFields` are left out.
