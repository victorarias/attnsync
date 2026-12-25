This changes only tests. The simulation's judge can now tell a file that was still on its way after a rollback from a file that an engine brought back by mistake.

## One rule instead of four exceptions

When the home moves to another machine and the move is undone, a file that the other machine had sent can still arrive afterwards. If a person has deleted or edited that file meanwhile, the old version comes back as a copy. That is right: the machine that gets it has no list that says what became of the file.

The judge had a separate exception for each case in which this was seen, and random runs kept finding one more. Now it asks one question:

```mermaid
flowchart TD
    A["An old version arrives at a machine"] --> B{"Did the other home<br/>have it while it<br/>was the home?"}
    B -- no --> F["Fault"]
    B -- yes --> C{"Did a person replace it<br/>during the move?"}
    C -- no --> F
    C -- yes --> D{"Does the old home still<br/>have these bytes?"}
    D -- yes --> F
    D -- no --> E["Fine: it was on its way"]
```

The two readers tried to get faults past earlier forms of the rule and found four ways. Each is closed, and its script is a test with a planted fault.

**A limit we accept:** the judge sees that an old version arrives, not who sent it. If the old home itself sent one by a fault, between the rollback and the moment when all agree again, the judge would not notice.

It ran on 40,000 random runs of the small test engine, 39,813 of them with a move or its undoing, without a false alarm. On 28 planted faults with 200 runs each, it gives the same verdict as before, but for one message of several in one run.

## A slow disk is no hang

The two tests with real disks and threads had 300 s for the whole run. On a disk that was busy with other work, they reached that although nothing was wrong. Now each wait for a sign of life has the 300 s for itself. The longest healthy wait of 1,836 took 23 s, and a planted hang still trips it.
