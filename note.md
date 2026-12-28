# The Rust engine holds less memory and runs on fewer threads

A machine that has just copied a large folder now gives the memory back. After a first copy of 20,000 made-up files, the outpost (the machine that receives) held 138 MiB. It now holds 39. With 46,000 files it holds 73 MiB, where the Go engine holds 106.

| Outpost, after the first copy of 20,000 files | Before | Now | Go engine |
|---|---|---|---|
| Memory at rest | 138 MiB | 39 MiB | 72 MiB |
| Threads at rest | 30 | 8 | 26 |

The machine was busy with other work, and most of these are single runs. Memory and threads hardly changed between runs. The time did, so this note claims nothing about it.

## Why

The engine had already freed that memory. On Linux, the C library gives threads pools of their own, and each pool keeps what its thread once needed. The engine ran on one thread for each processor, 22 here, so up to 22 pools each kept a share.

```mermaid
flowchart LR
  subgraph Before
    A[22 engine threads] --> B[many pools, each keeps freed memory]
  end
  subgraph Now
    C[2 engine threads] --> D[one pool, used again by all]
  end
```

Now the engine runs on two threads and one pool. Files and tables have threads of their own, as before, so a slow disk holds up neither of the two. One engine thread would be too few: while it compares two large folders, nobody would answer the other machine.

Both settings are in one function of the engine, so that attn's helper program gets them later too, and not only the test program. On macOS only the number of threads changes. Memory there is not measured.

The test for threads at rest now names every thread. Before, it could fail by chance on a busy machine, because the test program read its commands on threads that came and went.

This engine is not used by attn yet. It still needs more processor time than the Go engine for a large first copy, and that is the next work.
