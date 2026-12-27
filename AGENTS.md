This repository lands on `main` with `land`, with no pull request.
Before you land a change, run `land guide` and follow it.

# attnsync

The Go engine (`lib/`, `internal/`, `cmd/`) and, in `rust/`, the Rust engine
being built to replace it (plot `s-0s7rx7` in attn's garden).

## Checks

- `scripts/gate.sh` is the land gate: a fast filter, by changed path. For
  `rust/` it runs `scripts/rust-checks.sh gate`: format, clippy with the static
  rules of `rust/clippy.toml`, the tests with the fixed simulation seeds and
  the corpus. For Go it builds.
- CI on every push to `main` (`.github/workflows/engine.yml`) runs the Go
  tests and `scripts/rust-checks.sh ci` on Linux and macOS, with fresh
  simulation seeds drawn from the commit, and `cargo-mutants` on `rust/kernel/`
  whenever `rust/kernel/` changes. The `ci` checks also compare this engine
  with the Go one on the same operations
  (`rust/attnsync-peer/tests/differential.rs`), which takes too long for the
  gate. Nothing is scheduled.
- `scripts/shadow` compares the two engines on a copy of a real folder, and
  measures what each costs. By hand only; it explains itself.
- A failing simulation seed prints the command that replays it
  (`ATTNSYNC_SIM_SEED=0x… cargo test …`). Its fix lands with the seed in
  `rust/corpus/sim/<system>/`, which every later run replays.

## Rust

- The engine reaches the disk, the peer and the clock only through the traits
  in `rust/disk`, `rust/link` and `rust/clock`, so the simulation
  (`rust/sim`, its crate docs explain it) runs the real engine code. clippy
  enforces it; a real implementation allows itself a call with
  `#[expect(clippy::disallowed_methods, reason = "…")]`.
- Every task goes on the engine's `TaskTracker`, and ends when its
  `CancellationToken` is cancelled. The simulation fails a run otherwise.
