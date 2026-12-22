# A change from a peer swaps in, and nothing a person wrote is lost

The Rust engine can now apply one change to a folder: replace, create, delete or rename. Nothing calls it yet; the next landing (`LocalFolder`) does. Plan: seed `s-6qh3xd`.

```mermaid
flowchart LR
  D[new content] --> S[.attn/stage]
  S --> N[note the change in the table]
  N --> X[swap in one step]
  X --> T[settle]
  T -->|expected content| Trash[trash, 30 days]
  T -->|someone saved in between| C[conflict copy, or back at its path]
```

- **`settle.rs` alone decides where content goes**, both live and after a crash. Recovery runs the same code, so there is no second set of rules.
- A save that lands between the check and the swap is kept: as a conflict copy on a replace, back at its path on a delete.
- After `kill -9` or a power cut the file holds the old or the new content, whole.
- After a rename between folders, the source folder is synced first. Otherwise btrfs can keep the file under both names after a power cut.

Trade-off: a change that has begun always finishes, its hash included. Stopping in the middle of a very large file therefore waits for that.

**Known bugs in this landing**, found in review. No program calls this code yet, and the fixes land with `LocalFolder`:

- A case-only rename onto the name of a file that was just deleted fails, and the folder cannot open again.
- On a disk that tells `Note.md` from `note.md`, a create can put one beside the other. It must be refused.
- A change in a folder that its owner may not write in also removes the write bits of the group and others.
