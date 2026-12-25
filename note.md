A restored backup of the home no longer deletes files on the other machines. This is in the Rust engine only, which nobody runs yet. It will replace the Go engine.

One machine is the home of a folder, and the others are its outposts. The home counts the changes in its table. An outpost remembers the last count at which both had the same files, so that it can later tell "the home deleted this" from "the home never had this".

That memory is wrong when the home goes back to a backup. The table counts up again from an older number, and the same number now means something else:

```mermaid
sequenceDiagram
    participant H as Home
    participant O as Outpost
    H->>O: term A, count 50: both have note.md
    Note over H: the disk is replaced, a backup of count 41 is put back
    Note over H: other changes bring it to count 50 again
    O->>H: we agreed on A, 50
    Note over H: before: "right, so note.md was deleted here"
    Note over H: now: "A ended at 41 here, I do not know your 50"
    H->>O: compare the contents, and delete nothing
```

The home now begins a new term each time it opens the folder. It writes down at which count the term before it ended. It accepts what an outpost remembers only if that term is still in its list and the outpost's count is not past the end. Otherwise the two compare their files by content, which can bring a deleted file back but never loses one.

An ordinary restart costs nothing: the outpost's count is not past the end, so nothing is compared again and no file is sent again.

The home keeps the last 8,192 terms. A folder that fails and opens again waits longer each time, so even one that fails all day long fills that list only in about two days. An outpost that was away for longer compares by content.

What this does not do yet: moving the home to another machine. That uses the same list of terms and comes next.
