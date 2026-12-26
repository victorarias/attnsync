# The simulation's judge no longer blames the engine for three things

The simulation runs the real sync engine on made-up disks and links, and a **judge** checks that no file is lost and that nothing comes back that a person had replaced. In 105,000 random runs with home moves, five failed. In all five the engine was right and the judge was wrong. Only the judge, its tests and the corpus of seeds change here.

```mermaid
sequenceDiagram
    participant H as Home
    participant O as Outpost
    H->>O: sends version 1 (slow disk)
    Note over H: a person replaces it with version 2
    Note over H: the home loses its table
    O->>O: version 1 is written now
    Note over O: the judge blamed the engine here
```

| What the judge blamed | Why it is no fault | What is excused now, and no more |
|---|---|---|
| An old version arrives after the home lost its table | It was sent before the loss | What the home has held since that outpost was last in sync with it, until the two are in sync again |
| Bytes are gone after a folder went back to a backup | The backup took the last copy, after its executable bit had given way | Those bytes, with either bit, until a person makes them again |
| An old version comes back after a move was rolled back | A person had replaced it at the home in the moment in which it froze, before it could see that | What was replaced up to 50 ms before the freeze ended. A freeze took 14 ms at most in 3,812 |

**Does it hide real faults?** The old and the new judge looked at the same runs of an engine with planted faults. Of 5,438 runs that the old judge failed, the new one passes 7. In those, the old version could really have been on its way, or was replaced just before the freeze. No run fails that passed before.

The five seeds are in the corpus and run in every check from now on.
