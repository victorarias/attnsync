This changes only the simulation's tests. A run now says which kinds of home moves it had.

The home of a folder can move to another machine, and the move can be undone. The random runs do this all the time, but until now they counted only how often. Three kinds matter most, because in each of them a machine meets a home that does not know its past:

| What a run counts now | In 432 runs of the real engine |
|---|---|
| the home moves on after it had moved before | 192 |
| a move is undone after another machine had met the new home | 479 |
| a machine meets the new home with a list that is newer than what that home knows | 0, and 5 in 4,200 others |

The last kind is rare in random runs, so the real engine has a test of its own for it. Only the small test engine had one:

```mermaid
sequenceDiagram
    participant H as Home
    participant T as Next home
    participant O as Outpost
    Note over H: A backup is made
    O->>H: an edit, and both agree on it
    Note over H: It goes back to the backup.<br/>The edit is gone there
    H->>T: the home moves
    O->>T: "I agreed with the home on this edit"
    Note over T: This is newer than what<br/>the last home knew: not trusted
    T->>O: compare by content
    Note over T,O: The edit stays
```

If the next home believed the outpost, the edit would be taken for something that the home had replaced, and would be gone. With that fault planted into the engine, the new test fails.

No run does anything else than before: the same 432 runs give the same numbers in all that was counted already.
