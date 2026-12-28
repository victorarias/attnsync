A machine that receives a new file now makes the disk confirm its writes five times instead of six. Each confirmation makes the machine wait for the disk, so a first copy of many small files gets faster.

A new file first goes to a private folder, the stage, and moves to its real place once it is complete. Before, the engine confirmed the file and then also the stage folder, which only made the file's temporary name safe. Nothing needs that name. If the power goes and takes it, the engine's own note of the move reads as "this did not happen", and the file is fetched again.

```mermaid
flowchart LR
    A[Write the file in the stage] --> B[Confirm the file]
    B -.->|no longer needed| X[Confirm the stage folder]
    B --> C[Note the move in the table]
    C --> D[Move the file to its place]
    D --> E[Confirm both folders]
    E --> F[Record the file in the table]
```

One rule had to change with it. A disk gives the number of a lost file to the next file that is made. After a power loss, a file that a person made at the same path could get that number, and the engine would have taken it for an edited version of the file that never arrived. It would then have replaced the version on the home machine. The engine now looks only at what the file contains.

This has a small price. Say a file has just arrived, the engine dies before it has recorded that, and a person edits the file in place before the engine starts again. That edit is now kept as a conflict copy beside the home's version. Nothing is lost.

Power cuts in a virtual machine, on ext4 and btrfs, show that a moved file is always either in its old place or complete in its new one.
