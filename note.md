Every push now checks the new Rust sync engine against the Go engine that it will replace. Two machines with the Go engine and two with the new one get the same few hundred made-up edits, deletes, moves and copies, and both pairs must end with the same files.

```mermaid
flowchart LR
  seed[one seed] --> ops[the same edits,<br/>deletes, moves, copies]
  ops --> go[Go home and outpost]
  ops --> ours[new home and outpost]
  go --> cmp{the same files?<br/>every version kept once?}
  ours --> cmp
```

If only one machine changed a file, it must be the same on both pairs, bit for bit. If both machines changed it, the engines differ on purpose: Go gives the name to the newer version, the new engine to the home's. So the check looks at the file and its conflict copies together. No version may be lost, and none may be there twice. For the new engine it also checks that the home's version has the name, and that an edit wins over a delete.

Some cases end in different ways for other reasons. For example, if one side only makes a file executable and the other edits it, Go drops the first change without a trace and the new engine keeps both. Those cases are in a list of their own, with what each engine does and why, and the check fails if one of them changes.

The check found three faults of the Go engine on its way here. The new engine has none of them, and the list pins that:

- Go loses a file. One machine deletes a folder while the other, not connected, replaces it by a file with the same name. After they connect, the file is gone from both, without a conflict copy and without a copy in the trash.
- Go never finishes if its trash holds a file `a` and it has to put `a/b` there.
- Go never finishes if one machine deletes a file while the other puts an empty folder in its place, and Go notices the delete later.

The Go engine is not repaired, because the new one replaces it.

The check takes some minutes, so it runs in CI and not in the land gate. Each push also tries five new sets of operations on Linux and on macOS, so it goes on looking for cases that nobody has thought of.
