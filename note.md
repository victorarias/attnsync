Slice 1 of `s-6qh3xd` (attnsync on one machine):

- Finalized the `Disk` and `Watch` traits in `rust/disk` with `resolve_root`, `fs_behavior`, `exact_name`, `rename_case`, `set_writable`, `Space { available, total }`, `Meta.owner_writable`, `Watch::barrier`, `Watch::degraded`, standardized `ELOOP` symlink errors (`symlink_error` / `is_symlink_error`), and distinct `swap_unsupported_error` / `is_swap_unsupported`.
- Implemented `RealDisk` in `rust/disk/src/real.rs` using `rustix` syscalls (`renameat2` / `renameatx_np` `EXCHANGE` & `NOREPLACE`, `O_NOFOLLOW` + `O_NONBLOCK`, macOS `F_FULLFSYNC` & `F_GETPATH`, Linux `openat(parent, ".")`, `fstatvfs` with `f_frsize`), a bounded 2-thread disk pool with async `Semaphore` backpressure, and `notify` with `follow_symlinks(false)`, deduplicated `BTreeSet` queues, cookie `barrier()`, and `degraded()` error tracking.
- Added real-disk F3 kernel-call proofs in `rust/disk/tests/kernel_calls.rs` (btrfs on ai-sandbox, ext4 & APFS in CI).
- Extended `MemDisk` in `rust/sim` with Unicode normalization-insensitive names (APFS), read-only parent/file enforcement (including cross-parent read-only dir move/swap `EACCES`), case/norm-only `rename_case`, `swap_supported`, `Space`, symlink-following canonical `resolve_root`, `watch_lag_us` + `barrier()`, `drop_new_dir_children` (Linux inotify parity), `degraded()` + `Overflow`, dropped-future cancellation outcomes, and `ELOOP` parity.

Unwired: will be used by `rust/store` (Slice 2) and the one-machine scanner/watcher/swap/trash engine (Slice 3).
