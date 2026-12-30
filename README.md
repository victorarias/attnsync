# attn's sync engine

attnsync keeps folders the same on several machines. It is a Rust library that
[attn](https://github.com/SolenesInc/attn) builds into its daemon, to sync the
Notebook between a home and its outposts.

One machine is the home of a folder, and the others are its outposts. An outpost
compares its folder with the home's and with what both had when they last agreed.
Then it takes what the home has, or offers what it has itself. When both changed a
file, the home's version keeps the name, and the outpost's stays beside it as
`name.sync-conflict-….ext`. A file that the engine replaces or deletes goes to a
trash folder first.

## Embed the engine

The library is `attnsync-engine` in `rust/engine`. attn requires it by
commit, with the crates whose types it takes: `disk`, `link`, `clock` and
`kernel`.

```toml
attnsync-engine = { git = "https://github.com/victorarias/attnsync", rev = "…" }
```

`rust/attnsync-peer/src/main.rs` is a small program around one engine, for the
tests. Read it as the example. The documentation of `Engine` has the details.

- `Engine::open` takes the folders, each with the role this machine has in it. The
  folder must hold a marker file, which the embedder creates once. A folder
  without its marker is taken for one that is not mounted, and nothing in it
  changes.
- `Engine::serve` carries all folders shared with one peer over one ordered byte
  stream, until the stream ends. The embedder makes the connection, and is the
  one that authenticates the peer and encrypts the stream. The engine opens no
  listener and dials nobody.
- `Engine::status` says whether a folder is in sync and what is wrong, and
  `Engine::events` when to ask again.
- `Engine::freeze` ends the home's role, so that another machine can take it.

A change to what two machines say to each other needs a new version in
`rust/link/src/frame.rs`. Machines with different versions do not sync.

## The crates

| In `rust/` | What it is |
|---|---|
| `engine` | The home, the outpost, and the transfer of files between them |
| `kernel` | The comparison of three trees, with no disk, clock or network |
| `disk`, `link`, `clock` | The engine's only ways to files, to a peer, and to time and random numbers |
| `store` | The table of each folder, in SQLite |
| `changeover` | Reads what the engine before this one knew, on a machine's first start |
| `sim` | Runs the real engine on disks, links and clocks that fail, from one seed |
| `corpus` | Seeds that once failed, which every check runs again |
| `attnsync-peer` | One engine in a process of its own, for tests with two of them |

## Check a change

```sh
scripts/rust-checks.sh gate
```

It checks the format, runs clippy, and runs all tests with fixed seeds. CI runs the
same on Linux and macOS with new seeds. [AGENTS.md](AGENTS.md) has the rules for
changes.

## The engine before this one

Up to version 0.20.0, attn synced with a Go engine that was made from Syncthing
v2.1.6. It lived in this repository. The tag `v0.1.14` is its last version, and all
tags stay. `rust/changeover` still reads the index that it left on a machine, for
updates from those versions of attn.

[LICENSE](LICENSE) is the Mozilla Public License 2.0. [AUTHORS](AUTHORS) names the
authors of Syncthing, whose work is in the history of this repository.
