# glob/compiler (attnsync-glob-compiler): where it differs from Go

`compiler.go` and its tests are converted. The test's failure messages print
the matchers with `Debug` instead of `debug.Graphviz` (not converted).

- Go's exported `Compile` only forwards to the unexported `compile`; snake
  case gives both the same name, so they are one `pub fn compile`.
- Type switches on matchers are `match`es on `Matcher` (see
  `internal/glob/match/NOTES.md`). Go's "could not compile tree: unknown node
  type" cannot occur with the `Kind` enum; a node whose value does not fit
  its kind panics, as Go's type assertion does.
- `appendIfUnique`'s `reflect.DeepEqual` is `==` on nodes, the same comparison
  now that nodes carry no parent link. Reused child nodes are cloned into
  the new tree instead of being re-parented.
- `commonChildren`'s loop runs `i` over the shortest child list and derives
  `j`; Go's `j >= 0` is the range bound.
