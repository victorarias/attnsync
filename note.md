The simulation that tests the sync engine no longer raises four false alarms. No engine code changes: only the judge, the part of the simulation that decides whether a run broke a promise, and its tests.

CI on main went red with the first one, on Linux and macOS, with the same seed.

## A silent link that speaks for a moment

An outpost needs 60 s to notice that its link is silent. Until then it may say that it has nothing left to do. When the link speaks, even for 1 ms, those 60 s begin again. The judge went on counting from the first silence.

```mermaid
sequenceDiagram
    participant H as Home
    participant O as Outpost
    Note over H,O: the link is silent
    O->>H: dials again, compares: nothing to do
    Note over H,O: silent again within 2 ms
    H->>H: a person edits a file
    Note over O: may say "nothing to do" for another 60 s
    Note over H,O: the old judge allowed 60 s from the first silence, which were over
```

Now both sides' 60 s count from the last moment in which the link carried something, by a new dial or because it resumed.

## A machine that was the home for a while

A folder's home moves from one machine to another, and the move is rolled back while the new home is cut off. What was made there can reach the old home through a third machine, and a person can replace it there. The machine that was cut off does not know that. When it comes back, it keeps its version beside the newer one, as a conflict copy. That is right: the newer version keeps the name, and nothing is lost.

The judge accepted this copy only while the third machine still held the old version. In the seed that failed, that machine had just been restored from a backup. The opposite happens too: a person deletes such a file on the machine that comes back, before that machine has compared. The home still has the file, and the machine does not know that it was agreed, so the file comes back.

Or a person replaces a file on the machine while it is the home, and the old version is still on its way to a third machine when the move is rolled back.

Now the judge notes, at the rollback, which files came to the machine during the move or were replaced on it. It accepts a return of those only, and only until the machine is in sync.

## How we know that the judge is still strict

- The same 200 seeds with each of 28 planted faults: the old and the new judge give the same verdict in all 5,600 runs. In one of them, one of four messages is missing.
- Two tests plant a fault next to the second excuse: a machine that keeps a replaced version it did know, and a conflict in which the newer version loses its name. The judge catches both.
- Four seeds are in the corpus, which every later run replays: `20bc3082e1b1b4e4` (CI on main), `64d773ab2b86399b` (1 failure in 10,000 fresh runs of the real engine with home moves), `b276faa62af8e84d` and `6007b457b1b73dde` (about 1 in 40,000 fresh runs of the small test engine).
