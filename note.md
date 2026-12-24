# The simulation can move the home

Nothing changes yet for anyone who uses attnsync. The simulation that tests the sync engine can now do what the engine will learn next: give the role of the home to another machine, and take it back.

One machine of a folder is the home. The others, the outposts, compare with it. Each outpost remembers what it and the home last agreed on. That list tells a deleted file from a new one: a file that was agreed on, and that the home no longer has, was deleted there.

After a move, an outpost meets a home that it did not make that list with. If the new home trusts a list that it should not, it takes files for deleted that it only never had, and they go away on every machine. If it trusts too little, deleted files come back.

```mermaid
stateDiagram-v2
    state "Machine A is the home" as A
    state "A has stopped as the home, B is not one yet" as F
    state "Machine B is the home" as B
    A --> F: B has everything
    F --> B: B takes over
    F --> A: roll back
    B --> A: roll back, B first gives the home back
```

In a random run, people now edit on every machine while the home moves, once or several times. Some moves are rolled back, with the target cut off. Backups of a whole machine come back at bad moments. After each step, judges look at every disk: is anything lost, does a deleted file come back, does a machine trust a list that it should not?

The case that is easiest to get wrong:

1. A is the home. A backup of A is made at change 41.
2. Outpost C agrees with A on everything up to change 50.
3. A breaks and comes back from the backup. It is at change 41 again.
4. The home moves from A to B. C connects to B.

C's list speaks of nine changes that neither A nor B knows. So B must not trust it, and compares the files themselves.

A small engine, written only for the simulation, does all this today. Mistakes were built into it on purpose, one at a time, and the judges find each one. The real engine follows in three steps: homes that count their terms, the move itself, and the changeover from the Go engine (plan `s-0s7rx7`).

One combination is left out. If a backup of B, made while B was still fetching files, comes back between the two steps of a move, B can take over without files that it never had. The step that brings the move will close this.

The judges also got stricter for the real engine. Two files with the same text no longer hide the loss of the second one, and a new executable bit no longer hides lost text.
