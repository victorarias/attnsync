# The Rust engine keeps a home and its outposts the same

`rust/engine` is new. One machine is the **home** of a folder, and the others are its **outposts**. An outpost holds a connection to the home, compares what both sides have with what they last agreed on, and takes or offers what is different. Nothing uses it yet: slice 4 of seed `s-f1fr76` adds the program.

```mermaid
sequenceDiagram
    participant O as Outpost
    participant H as Home
    O->>H: Hello: the folder, and what we last agreed on
    H->>O: Welcome, then all that the home has
    O->>O: compares three lists
    O->>H: Offer: a file, and what it replaces
    H->>O: Get piece 0, 1, 2 …
    H->>O: Answer: taken, or changed here since
    O->>H: Status: nothing left to do
```

- **A conflict loses nothing.** If both sides changed a file, the home keeps the name and the outpost's version becomes a conflict copy beside it.
- **A lost answer makes no conflict.** An outpost asks about its open offers first when it connects again.
- **A large file goes on where it stopped,** and a small file does not wait for large ones.
- **A folder says "in sync" only if both sides have looked** since the last change.

The simulation (`rust/sim`) runs this engine on three machines while people edit, disks fail, links break and machines crash or sleep. Afterwards all must have the same files, and no edit may be gone. 14,000 runs with fresh seeds pass on this commit.

The commits below it fix the disk, the table and the wire in places where those runs or the readers of this slice broke them.

Known and open, for slice 4: two places where tasks on several threads can take another order than on the one thread of the simulation. A folder can stay away until the next connection, or a connection can end and come back. Neither loses a file.
