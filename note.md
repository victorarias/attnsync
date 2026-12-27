# Both engines, side by side on a copy of a real folder

`scripts/shadow` answers two questions before the Rust engine replaces the Go one: do both end with the same files on a real folder, and what does each cost? A person starts it by hand, on copies only. Nothing schedules it.

```mermaid
flowchart LR
  C[copy of the folder] --> G[Go pair: home and outpost]
  C --> R[attnsync pair: home and outpost]
  G --> S[first sync, idle, edits, moved folder]
  R --> S
  S --> H{same files by hash?}
  C --> A[attnsync after Go]
  I[copy of the Go index] --> A
  A --> H
```

## What it found

Three runs on fresh copies of a folder with 46,372 files, folders and links ended with the same files in every stage. A build with a planted fault, in which the outpost learned nothing from the Go index, failed in the changeover: a file that only the home had edited got a conflict copy.

| Three runs | Go | attnsync |
|---|---|---|
| first sync, seconds | 190 to 368 | 484 to 870 |
| CPU seconds for it, both machines | 353 to 421 | 396 to 548 |
| memory of the outpost after it, MiB | 110 to 116 | 335 to 398 |
| memory of the home after it, MiB | 209 to 214 | 65 to 68 |
| bytes sent for 51 MB of files moved while apart | 0.3 MB | 40.9 MB |

Other work ran on the machine, so the times are rough. The costs of the first sync and of moved files are the subject of a later step (seed `s-t0yqfc`).

## What moved

The made-up people of `differential.rs` are now in `tests/people`, and both tests use them. Seed 0 still draws the same 418 acts. The peer program takes a setting `go` for a folder that the Go engine synced before (`INTEROP.md`).
