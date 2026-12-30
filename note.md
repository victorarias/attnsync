Large bursts of file edits and deletes now sync more than twice as fast as before and stay ahead of the Go engine on quiet disks, while keeping the same crash and power-loss guarantees on every file.

Previously, only newly created files went to disk in groups. Every incoming edit or delete ran one file at a time with its own intent record, directory syncs, trash directory checks, and completion commit (9 to 10 disk syncs and 2 table writes per edit; 7 syncs and 2 table writes per delete). At the same time, the outpost threw away its sync plan after every leaf delete (triggering dozens of full table comparisons during a mass delete) and sorted queued work by exact sub-second modification time, scattering files from the same folder across batches.

### How the work flows now

The outpost keeps its plan across consecutive leaf deletes in a lane until the deletes finish or another action comes next. Within each whole second, queued work is sorted with edits of existing files ahead of new files and then by parent folder, so a fresh save jumps ahead while files written in the same second stay grouped by kind and folder.

The folder actor (`LocalFolder`) drains up to 16 queued leaf writes of the same kind (creates, replaces, or deletes) and hands them to `apply_writes`. Groups never mix kinds because deletes require syncing the source parent folder before the stage directory, while creates require the stage directory before the target parent. Read-only parents, folders, and colliding or overlapping paths still run separately.

Each group preserves the same durability order as a single file:

```mermaid
flowchart LR
    A["1. Check & stage<br/>(one health/parent check per dir)"] --> B["2. Make stage durable<br/>(creates/replaces) +<br/>one intent batch commit"]
    B --> C["3. Per-file swap or<br/>rename to stage"]
    C --> D["4. Sync unique source<br/>dirs, then stage dir"]
    D --> E["5. Two-pass trash dirs,<br/>then per-file classify,<br/>stamp+sync, rename"]
    E --> F["6. Sync stage dir,<br/>then unique trash dirs,<br/>then one completion commit"]
```

For each displaced file, content classification (BLAKE3 hash), mtime stamping with sync, and rename to trash run file by file, keeping the window for an open writer to one file. Trash ancestor directories are cached only for the life of one group and prepared in two passes (creating or checking all ancestors first, then syncing unique parents shallowest-first) so concurrent folders sharing a trash root cannot skip a parent sync. A home waiting to freeze re-checks its freeze state after downloading each file so in-flight transfers do not queue behind a home move.

### Measured before and after

Measured back-to-back against the Go engine on 10,000 made-up 3 kB files across 200 folders (two processes over loopback):

| Workload | Go engine | Before (`07eb28fb8`) | After |
| --- | --- | --- | --- |
| 300 edits, Linux btrfs (0.51 ms sync, 3 trials) | 6.72, 3.02, 2.82 s | 3.19, 5.79, 3.15 s | 1.56, 1.36, 1.50 s |
| 2,000 deletes excl. 20 s delay, Linux btrfs | 8.34 s | 18.15 s | 5.57 s |
| 300 edits, macOS APFS (0.73 ms sync, 3 trials) | 3.26, 2.95, 3.27 s | 2.88, 3.21, 2.50 s | 1.18, 1.40, 1.35 s |
| 2,000 deletes excl. 20 s delay, macOS APFS | 12.55 s | 12.02 s | 5.25 s |
| Single edit median (Linux / macOS) | 2.29 s / 2.31 s | 0.17 s / 0.22 s | 0.17 s / 0.22 s |
| 5 edits right after 2,000 deletes (Linux / macOS) | 2.69 s / 2.81 s | 0.31–0.39 s / 0.53 s | 0.33–0.58 s / 0.44 s |
| First copy of 10,000 files, Linux btrfs | 22.06 s (44.1 s outpost CPU) | 32.65 s (22.1 s outpost CPU) | 24.19 s (14.5 s outpost CPU) |

In simulation across 25 folders, total disk and table syncs dropped to 2.98 per grouped edit and 1.63 per grouped delete (3.15 and 1.83 at four folders deep). Memory (17 to 26 MiB RSS) and thread counts (8 per side) did not change.

### Trade-offs and boundaries

- Because up to 16 leaf writes share a completion commit, a crash before completion can leave up to 16 newly edited or deleted files without their updated table row until recovery runs (the same window creates already had). Nothing a person saved is lost: in-place edits are matched by inode number, mid-batch saves become conflict copies or are put back at their path, and deletes clear cleanly if a new file replaced the path.
- Under heavy disk contention (6.64 ms median sync, 33 ms p90), 2,000 deletes took 13.22 s excluding the 20 s mass-delete delay versus Go's 8.11 s (while 300 edits remained faster than Go at 1.52–2.11 s vs 2.89–3.01 s).
- On a 4.3 ms/sync disk, 2,000 deletes four folders deep calculate to 15.74 s (0.74 s over a 15 s target) because every sync remains a full sync and trash ancestor directories are cached only per group.
