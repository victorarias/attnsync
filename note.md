# New files that wait go to their paths together

In a first copy many new files wait one behind the other at the outpost. Each went to its path alone, with about six syncs, and nearly all of the time went into those. Now up to 16 that stand next to each other in the folder's queue share the two commits of the table and the syncs of the folders. Each keeps its own note, so a file that cannot go to its path does not stop the others.

First copy of 46,000 small files and 30 large ones, two runs each in turns, on ai-sandbox at load 3 to 5, the receiving machine:

| | CPU s | Memory after it, MiB | Peak memory, MiB | The copy, s |
| --- | --- | --- | --- | --- |
| Before | 233, 240 | 73 | 88 | 382, 401 |
| Now | 81, 78 | 77, 77 | 80, 80 | 130, 127 |
| Go | 187, 189 | 95, 89 | 133, 122 | 116, 121 |

The rows of "before" are from the same night, at another load.

**What it costs.** Until a batch is over its files are at their paths without a row in the table. After a crash in that moment a file that the person has deleted, moved or saved over by rename counts as one that never came. It was one file at a time before. 99 of 100 batches take 44 ms at most; Go leaves up to 1,000 files or 2 s in that state. `MAX_TOGETHER` in `rust/disk/src/folder.rs` has the whole receipt.

**How it was checked.** 4,000 new runs of each of the three heavy simulation tests, five planted faults that the tests catch, a read by an outside reader whose five findings were each checked in the code, and the Orchestrator's review.
