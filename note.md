A folder's home can now move to another machine while people keep writing there. Before, the move waited for a quiet moment that often never came, and ended after five minutes without moving.

The home may only stop at a state that the next home has in full. Every edit sent to it made a new state, so the two kept chasing each other:

```mermaid
sequenceDiagram
  participant H as Home, wants to stop
  participant N as Next home, somebody writes
  Note over H,N: before
  N->>H: I have state 823
  N->>H: and here is a new edit
  Note over H: takes it, is at 824 now, cannot stop at 823
  Note over H,N: now
  N->>H: I have state 823
  N->>H: and here is a new edit
  H->>N: not now
  Note over H: is still at 823, stops
  Note over N: becomes the home, and has the edit already
```

Two things changed:

- The next home says which state it has also while it is still busy.
- A home that waits to stop takes nothing new. Whoever sent an edit keeps it and sends it again by itself, to whichever machine is the home then. Nobody sees an error.

Measured on copies of a folder with 36,000 files, 20 moves each, until the home could stop:

| Somebody writes at the next home | Before | Now, longest |
|---|---|---|
| not at all | 1.2 s | 1.3 s |
| every second | up to 300 s, then given up | 2.6 s |
| at random, every second on average | not measured | 2.8 s |
| every 5 seconds | not measured | 1.4 s |

The price: while the home waits, edits from other machines stay where they are and show as still to sync. If a move waited for minutes and then failed, they can take up to a minute more.

Two versions of the engine from before and after this change do not understand each other. No release contains it yet.
