Until now a folder had one home for good. Now the home can move to another machine, and the move can be taken back, also when the new home cannot be reached.

The engine only gives the steps. attn (a later change) calls them, carries the answer from one machine to the other, and starts the engines again with the new roles.

```mermaid
sequenceDiagram
    participant A as old home
    participant Caller as attn
    participant B as next home
    Caller->>A: freeze for B
    Note over A: waits until B has all that A has
    Note over A: one commit: A is no home any more,<br/>and notes what A and B agree on
    A-->>Caller: Frozen: past terms, answered offers, a hash of its list
    Caller->>B: take_over(Frozen)
    Note over B: makes the same hash over what it agreed on.<br/>Another hash: refused
    Note over B: one commit: B is the home and knows A's terms
    Caller->>A: open as an outpost of B
```

**No file is sent again.** Before this, an outpost could trust only the home that it knew. B now knows each term of A and where it ended, so a third machine that slept through the move goes on from its own list. A test moves the home twice with a 300,000 byte file in the folder and a sleeping third machine, and no copy of it goes over the wire again.

**A target that lacks something is refused.** Say B's disk is put back from a backup between the two steps. Its list then gives another hash than A's, `take_over` says so, and A can go on with `resume_home`.

**Taking it back.** A goes on as the home, and B becomes an outpost again as soon as it can be reached. A does not know what others agreed on with B, so those compare by content:

| On a third machine that had met B | After the move is taken back |
|---|---|
| a file that nobody changed | stays, and is not sent |
| a file that somebody changed on one side | both versions stay, one as a conflict copy |
| a file that somebody deleted on one side | comes back |

**When a step fails.** Each step is one commit and can be made again. If the disk fails just as A freezes, or if somebody asks A twice, the answer is `Unknown`, not "the home goes on", and the table says which it was.

**For whoever calls it:** one move of a folder at a time, and A's folder stays closed until nobody will take the move back any more.

**A limit.** If all machines leave out a name for a while, and the home moves meanwhile to a machine without its newest file, then a third machine can put its own file into the trash once the name syncs again. The old home's file replaces it when that machine is back.

The simulation moves homes and takes moves back in its random runs, with crashes, lost tables and backups. The full checks ran 4,000 fresh seeds on this commit without a failure. Two readers, one of them DeepSeek, went through it twice.
