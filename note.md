The simulation no longer blames an engine for what a power cut did. Nothing changes for people who use attnsync; this makes a red test mean what it says.

The simulation runs whole machines with pretend disks, people and power cuts, and holds each engine to a promise: whatever it takes out of a person's folder can be found in the trash. To check that, it compared the folder before and after. That is wrong in one case. A file has just arrived, the disk has not made it safe yet, and the power goes. The disk then forgets the file, and the check said that the engine had taken it.

The pretend disk now remembers what the folder held in the moment the power went.

```mermaid
flowchart LR
    A[Last look at the folder] -->|gone here: the engine took it, so it must be in the trash| B[The moment the power goes]
    B -->|gone here: the power cut undid it| C[The folder after the cut]
```

The check did not get weaker. A file that an engine really loses in the same moment as the power cut is still found, and so is one that the power cut happens to bring back. In 3,000 random runs the old check was wrong about five times.
