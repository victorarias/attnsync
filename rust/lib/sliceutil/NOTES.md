# sliceutil (attnsync-sliceutil): where it differs from Go

- `RemoveAndZero` takes the `Vec` by value and returns it shorter, as Go
  returns the shortened slice. Go zeroes the vacated last slot so the garbage
  collector can free the element; Rust drops the removed element instead.
  The test checks that drop (with an `Rc`) where Go checks the backing
  array.
- `Map` takes `&[E]` and a function of `&E` (Go passes elements by value),
  so a method such as `BlockInfo::to_wire(&self)` can be passed directly.
- Indexes are `usize`.
