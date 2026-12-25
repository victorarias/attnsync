A machine that was switched off while the other ones went from the Go engine to the new one now catches up cleanly: it takes the home's edits and deletes, and only files that somebody edited on it get a conflict copy.

## What went wrong without this

The new engine compares three things: what a machine has, what the home has, and what both last agreed on. A machine that starts it for the first time has no agreed list. So it cannot tell "the home edited this" from "I edited this", and it plays safe:

| While the machine was off, the home | Without the list | Now |
|---|---|---|
| edited a file | both versions stay, one as a conflict copy | the home's version |
| deleted a file or a folder | it comes back everywhere | it is deleted here too |
| did nothing, but somebody edited the file here | both versions stay | both versions stay |

## Where the list comes from

The Go engine's index knows which files this machine and the home both had. The new crate `attnsync-changeover` copies the index, checks the copy and reads only that.

```mermaid
flowchart TD
    I["Copy of the Go index"] --> Q{"Both machines had<br/>this version?"}
    Q -- "no, or not sure" --> C["Compare by content"]
    Q -- yes --> R{"Do the bytes on the disk<br/>still have that hash?"}
    R -- no --> C
    R -- yes --> A["It is on the agreed list"]
    A --> H{"Has the home's first scan<br/>a row for each of its files?"}
    H -- no --> C
    H -- yes --> T["Edits and deletes of the home are taken"]
```

**The bytes decide, not size and time.** The Go engine can put the time of the home's file on a file that somebody has just edited here. With the time as the proof, that edit would be overwritten.

**If the home cannot read a file, it does not say "deleted".** Its new table has no row for a file that nobody may read, whose name collides with another one, or that a program writes to without a pause. An outpost would take that for a delete. So the home trusts no list of the Go engine while there is such a file, and all is compared by content. For the same reason a folder is not open before one whole scan of it has ended.

**If the index cannot be read,** or belongs to another home, all is compared by content too. The folder syncs, and its state says why the index was not used.

## How we know

Beside the tests, it ran on copies of a real index and folder with 38,969 files (15 GB). The home had edited 210 files, deleted 210 and a folder of 26, and added 50.

| The copy | The home's 210 edits and 236 deletes | Conflict copies |
|---|---|---|
| as it was | all taken | 60, one for each file that was edited on both or only on the late machine |
| with 60 files in doubt | all but 30 deletes in doubt, which come back | 90: the 60, and 30 edits in doubt |
| the index is of another home | the edits, no delete | 280: the 60, and 220 of the home's edits |
| the index is damaged | the edits, no delete | 280 |

No content was lost in any of the four, and the index was the same afterwards, byte for byte.

**What it costs:** one extra read of the files on the list, once, at the first start: 56 s to 359 s for the 15 GB, on a busy machine. The first scan of the same files took about as long. Until then the folder does not say that it is in sync.

**A limit.** If an editor has a file away for a moment (we measured up to 70 ms) just while the home scans for the very first time, the other machine puts its copy into its trash. The next scan of the home brings the file back.
