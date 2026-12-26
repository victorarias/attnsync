After a power cut, a file could stay on the disk under two names. This closes the last known way to that which people can meet in ordinary use.

The engine brings a new file into the folder by moving it out of a folder of its own, the stage. If the power goes at the wrong moment, btrfs keeps the file under both names. The engine knew this, but looked for the second name only where it had put the file. If somebody had moved the file before the engine was back, this happened:

```mermaid
sequenceDiagram
    participant E as Engine
    participant D as Disk
    participant P as Person
    E->>D: moves b.md from the stage into the folder
    Note over D: The power goes.<br/>The file has both names
    P->>D: moves b.md to notes/b.md, and edits it
    E->>D: starts, and looks at b.md: nothing there
    Note over E,D: Before: the name in the stage becomes a conflict copy.<br/>It is the same file as notes/b.md
    Note over E,D: Now: looks in the whole folder, finds notes/b.md,<br/>and removes the name in the stage
```

Nothing was lost before, but there was a conflict copy too many, and an edit of one of the two files changed the other.

- The search runs only after the engine died in the middle of a change. It takes about 2 seconds for 39,000 files.
- The same search makes sure that names are safe on the disk before anything is decided. A second case needed that: a moved folder got a deleted file back after a later power cut.
- Known limit: the two names stay if somebody moves the file once more during these seconds, or has moved it out of the folder.

One of 87,500 random runs found this. The runs that check power cuts now aim at it too, and allow no exception any more.
