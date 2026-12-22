# Slice 3 Part (a): Store agreed-term & ctime/racy updates, WAL truncation sync, ignores, and two-pass scanner

Part of seed `s-6qh3xd` (*attnsync on one machine: table, scan, swap, trash*, plot `s-0s7rx7`). Unwired until Part 3b (stage/swap/trash/recovery) and Part 3c (`LocalFolder` + watcher + C420/C421).

## Summary of Changes
- **`rust/store`**:
  - Added `sync_wal_file` (fsync / macOS `F_FULLFSYNC` on Native, `VfsDisk::open_file` + `sync` on Vfs) inside `run_wal_checkpoint_truncate` so `-wal` truncation on open/checkpoint/close survives power loss (fixes pre-existing WAL-truncation corruption on `main`).
  - Added `ctime_sec`/`ctime_nsec`/`racy` to `paths`, `to_path`/`agreed_from`/`agreed_term`/`agreed_counter`/`accepted_outpost`/`accepted_op_id`/`bump_counter` to `intents`, `switch_agreed_term`, `MAX(agreed_counter, stamp)`, `full_snapshot`, `complete_rename_intent`, `rename_path_prefix`, and regenerated `rust/store/tests/fixtures/schema_v1.db`.
  - Enforced pending-intent guards (`switch_agreed_term` and `apply_scan_batch` refuse while intents are pending; `insert_intent` refuses overlapping pending intents), delete-before-upsert ordering with duplicate-path refusal, prepared statements per batch, and single-source-of-truth intent completion (`complete_intent` and `complete_rename_intent` read `agreed_stamp`, `agreed_from`, `accepted`, `bump_counter` strictly from the stored intent).
- **`rust/disk`**:
  - Configurable `IgnoreList` / `IgnoreRule { pattern, deletable_junk }` (engine hardcodes only root-anchored `.attn`).
  - Two-pass scanner (`scan_full`, `scan_scoped`) committing each scan in ONE atomic SQLite transaction after a single health check (ai-sandbox btrfs 35,000-row release receipt: insert 3.06 s, update 3.48 s, delete+insert 6.71 s), `ctime`-only racy detection, Linux NFD->NFC normalization with RO parent lifting, fold-key collision protection across existing store rows, ignored-path preservation (never deleting ignored rows), single-file I/O error tolerance, topmost deleted-subtree re-check before commit, and `RealDisk` scan integration test (`scan_real.rs`).
- **`rust/sim`**:
  - Enforced `owner_searchable` (`0o100`) and `owner_readable` (`0o400`) on `MemDisk`/VFS, `ctime` update on `remove`, and per-field durability on `user_set_mode`/`user_set_mtime`.

## Review Record (D9 Risky Class + Cross-Vendor)
1. **Gemini 4 Neon** (`~/.local/state/neon/slice3a-review-20261222-005238.jsonl`), **Every-Surface Reviewer** (`1aff40d3-bbdd-4966-be3c-4ceb6f328e99`), and **Extra-Machinery Reviewer** (`be737e02-4629-410d-84fe-41ef4e295111`): caught `scan_scoped` ignored-path ancestor deletion (P0), 3-way `agreed_from` rename, `DiscardRows` same-term reset, empty `agreed_term` / `check_ready`, `collapse_scopes` segment ordering, `normalize_entry_on_disk` RO restore ordering, `unstable_paths`, special-file errors, `NfcPath` 255-byte limit, and `MemDisk` permission parity — all fixed in `53a80dc91`.
2. **Orchestrator (Claude Opus, cross-vendor D9) + 2 Claude probe readers**: found 12 defects (#5 WAL truncation fsync on `main`, #1 ignored-not-deleted, #2 single-tx scan commit + 35k receipt, #3/#4 pending-intent guards, #6 delete-before-upsert + overlap refusal, #7 `insert_intent` overlap guard, #8 stored-intent completion, #9 fold-key collision protection, #10 `ctime`-only `racy`, #11 single-file EIO tolerance, #12 topmost delete re-check + special-file/EIO handling) — all 12 fixed with failing-first tests in `559c68dcc`, `8b583da1e`, and `0d8713b5f`, cleared to land by Orchestrator.

## Verification
- `scripts/gate.sh`: fmt + Linux clippy + macOS `aarch64-apple-darwin` cross-clippy + 123 tests across `attnsync-store`, `attnsync-disk` (btrfs), `attnsync-kernel`, and `attnsync-sim` — 100% pass.
