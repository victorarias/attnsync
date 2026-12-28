A first copy of a large folder now costs the receiving machine about a third less CPU. Copying 46,000 small notes and 30 large files took 377 CPU seconds, and now takes 233 to 240. The Go engine takes 193 to 199 for the same copy, so more work follows.

The receiving machine decides what to fetch by comparing two lists: what it has, and what the home has. Its own writes counted as news, so it read both lists again each time files arrived. The more notes a folder has, the longer each reading takes.

```mermaid
flowchart LR
  A[A file arrives as planned] --> B{Do others still wait?}
  B -- yes --> C[Go on with the same plan]
  B -- no --> D[Compare again]
  E[A person changes something here] --> D
  F[The home sends a change] --> D
  G[A folder arrives, a delete, a conflict copy] --> D
```

| First copy of 46,000 notes and 30 large files | Before | Now |
| --- | --- | --- |
| Comparisons | 443 | 22 and 24 |
| CPU seconds, receiving machine | 377 | 233 and 240 |

Measured on one Linux machine with made-up files. The new numbers are from two runs, and the old one is from a single run earlier the same night.

What a person does during a long copy still does not wait for its end. A new note, an edit, a delete or a renamed folder on either side starts a new comparison, and changes go ahead of the older files.

The other direction has not changed: a machine that sends its own 46,000 notes to the home still compares about 350 times.

The test that compares this engine with the Go engine also says more when Go's files differ. It prints what Go has in its trash and which versions it knows. A run on `main` ended once with a file missing on both Go machines, and nothing said where it had gone.
