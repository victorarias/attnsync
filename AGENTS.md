This repository lands on `main` with `land`, with no pull request.
Before you land a change, run `land guide` and follow it.

# attnsync

attn's sync engine, in `rust/`. [README.md](README.md) says what it does and what
each crate is for.

## Checks

- `scripts/gate.sh` is the land gate. For a change in `rust/` it runs
  `scripts/rust-checks.sh gate`: format, clippy with the static rules of
  `rust/clippy.toml`, and the tests with the fixed simulation seeds and the
  corpus.
- CI on every push to `main` (`.github/workflows/engine.yml`) runs
  `scripts/rust-checks.sh ci` on Linux and macOS, with fresh simulation seeds
  drawn from the commit, and `cargo-mutants` on `rust/kernel/` whenever
  `rust/kernel/` changes. Nothing is scheduled.
- A failing simulation seed prints the command that replays it
  (`ATTNSYNC_SIM_SEED=0x… cargo test …`). Its fix lands with the seed in
  `rust/corpus/sim/<system>/`, which every later run replays.

## Rules

- The engine reaches the disk, the peer and the clock only through the traits
  in `rust/disk`, `rust/link` and `rust/clock`, so the simulation
  (`rust/sim`, its crate docs explain it) runs the real engine code. clippy
  enforces it; a real implementation allows itself a call with
  `#[expect(clippy::disallowed_methods, reason = "…")]`.
- Every task goes on the engine's `TaskTracker`, and ends when its
  `CancellationToken` is cancelled. The simulation fails a run otherwise.
- Released versions of attn speak the protocol. A changed frame needs a new
  version, see `PREAMBLE` in `rust/link/src/frame.rs`.
- Released versions of attn wrote the tables of `rust/store`. A changed table
  must still open theirs.
- `rust/changeover` stays for as long as a machine can still update from attn
  0.20.0 or older.
- attn requires this repository by commit. A change reaches attn's users once
  attn's `Cargo.toml` files name the new commit.
