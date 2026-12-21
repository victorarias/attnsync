# Simulation harness for the attnsync engine, and landing through land

First child of the attnsync plot (s-0s7rx7): the verification foundation, built before any engine code (D2).

## What lands

- **Traits** `Disk`, `Link`, `Clock` in `rust/disk`, `rust/link`, `rust/clock`. Engine code reaches the disk, the peer, and time only through them. `rust/clippy.toml` rejects the escapes: real fs, clocks, sleeps, untracked spawns, HashMap/HashSet/RandomState.
- **`rust/sim`**:
  - an in-memory disk with pessimistic POSIX durability (file fsync, folder fsync), crash before or after any write, power loss of every unsynced write, torn writes, failed writes (a failed fsync loses its bytes, as on Linux);
  - a link that is cut at any byte and loses what is still in flight;
  - a paused, seeded tokio runtime;
  - a driver that checks every in-sync claim against the disks, convergence, a ledger of every content written and deleted, and that no task outlives its engine;
  - a corpus of failing seeds replayed on every run.
- **Proof**: a one-way copier passes 64 fixed seeds and 20,000 fresh ones. The same copier with a planted bug fails, prints its seed and replays identically. The four planted bugs: a file dropped by a crash between two writes; in-sync while a file differs; a task left running; a task that spins.
- **Landing**: `land.toml`, `scripts/gate.sh` (by changed path; for `rust/`: fmt, clippy, tests with fixed seeds and the corpus, about 2 s warm), and a `rust` CI job on ubuntu and macos with 2,000 fresh seeds drawn from the commit.

Engine crates stay empty. Nothing about the wire or the table is decided.

## Review (D9: code-review skill twice, one adversarial reader)

Fixed in this landing:
1. A seed did not replay its clocks: `Sim` was built before the paused runtime, so clocks started from real time. Now built inside it, and the trace digest includes the time of every disk op.
2. Workload writes synced the whole folder, so they made the engine's pending names durable and hid a missing folder fsync. They now persist only their own entry.
3. The ledger skipped deletes. A deleted path still present at the end now fails as "deleted file present".
4. Case-insensitive disks let a folder move into itself (`d` → `D/sub`). The guards compare folded names.
5. clippy gaps: `elapsed`, `JoinSet`/`Handle`/`Runtime`/`Builder` spawns, `thread::Builder::spawn`, `block_on`, `RandomState`.
6. With outpost writers, a claim made just before an outpost's write would read as false. The workload now writes on the home only, until the two-way engine defines when the home can know.
7. An engine spinning without awaiting time hung the run. A poll tripwire (receipt: the copier peaks at 9 polls per instant over 4,064 seeds) now fails it with the replay line.
8. A cut delivered every byte the writer had been told was sent. A cut now loses a seeded suffix of what is in flight.
9. A failed fsync followed by a successful retry made the data durable. Its bytes now stay lost until rewritten (Linux).
10. A power loss could leave a renamed folder under two names, which then shared children. The name in the folder synced last wins.
11. Claims were checked once per step. They are now also checked every 100 ms of simulated time during waits.

Declined, with reasons:
- A stalled link with no error: half-open connections belong to the wire child's fault list.
- A digest of the run in each corpus file: driver changes would churn every file. The README says a kept seed's run may change; the planted-bug seeds are re-checked every run.
- Banning `rand`, `getrandom` and `uuid`: they are not dependencies, and adding one is reviewed.
