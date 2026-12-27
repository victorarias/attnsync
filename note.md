The test that compares attnsync with the Go engine now says why a connection died, and fails at once.

The test starts two real programs of attnsync, a home and an outpost, and lets them sync over one stream. In CI on
macOS they once fell silent. The test waited its 600 seconds and could only say that some files had not arrived. The
same operations have passed 33 more times on macOS, so that one failure is all there is to learn from, and it said
too little. **The cause is still not known** (`s-wdp446`). A green run after this landing does not show that the
stall is gone.

```mermaid
flowchart LR
  A[no news for 30 s] --> B[look once: what both programs do,<br/>what waits in their sockets]
  B --> C{does a connection end<br/>that nobody asked to end?}
  C -- yes --> D[fail now, with the reason]
  C -- no --> E[wait on, to 600 s as before]
```

- Only the test ends the stream between two attnsync programs. Any other end is now a failure in itself. Before the test
  ends a stream, it asks both programs for one more answer, so that an end from before cannot hide behind its own.
- The failure shows the reason, the time on two clocks, the last state of both sides, and the longest time that the machine
  itself stood still. The last one tells a stalled machine from a stalled program.
- The look at 30 seconds decides nothing. It comes before the 60 seconds after which a silent connection ends, so it sees
  the connection while it still stands. It is made on macOS only.

A program that was frozen on purpose now fails the run like this after 72 seconds instead of 600:

```
a connection of Attnsync ended, and nobody asked for it
now: at 72.5 s (72.5 s on the wall clock)
connections that ended: [
    "at 72.5 s (72.5 s on the wall clock), outpost: \"Silent\"",
]
```

The operations of the failed run stay in the corpus, so every CI run plays them again. The engine itself did not change.

An outside reader (DeepSeek v4.1 Flash) read the change. It found that an end just before the test's own could be missed.
That was repaired after its read (the extra answer above) and checked with a planted end: missed before, found after.
