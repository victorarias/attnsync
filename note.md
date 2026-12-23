# One machine works end to end: `LocalFolder` watches, scans and applies

`LocalFolder` runs the watcher, the scans and the changes from peers on one task, so none of them sees another half done. No program uses it yet; the merge and the link come next. Plan: seed `s-6qh3xd`.

- **A delete has to last.** A row goes only after its file has been gone for 100 ms, or for 20 s once more than 10 are missing. So a save that leaves the name free for a moment is no delete, and `rm -rf` of the whole folder does not reach the peers as thousands of deletes: the marker goes, and the folder stops.
- **A table belongs to one folder.** They share a random id. A table that meets another folder refuses it instead of recording everything as deleted.
- **A busy program holds up nothing.** A log that never rests only keeps the table from being called current.
- A replaced file keeps its permissions. New ones get the umask default.
- A failed write to the table stops the folder with an error.
- **The three bugs named in the landing before this one are fixed**: a case-only rename onto a name just deleted, two names that differ only by case, and the lost write bits of a read-only folder.

Trade-offs: peers hear of a mass delete 20 s late. An `rm -rf` that falls silent while at most 10 files are gone can still record those deletes, and so can one that spends over 20 s in an ignored folder. A write through an open `mmap`, or through another hard link of a file, is only found by the next scan of that name, at the latest after an hour.

The table's first schema changed in place. No build has used it.
