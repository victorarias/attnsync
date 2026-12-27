A change that makes the Rust sync engine use more of the machine while nothing happens now fails before it lands.

The engine that is to replace the Go one has to cost no more than Go does. Time and processor seconds depend on what else the machine is doing, so a gate cannot judge them. Counts do not: the simulation runs the real engine on one thread and in simulated time, and gives the same number in every run.

| What is counted | Where it stands today | Where it fails |
| --- | --- | --- |
| The engine's own threads at rest, with two folders | 7, and those of the async runtime | land gate |
| Timers that wait while two connected machines are idle | 4 at the home, 3 at the outpost | land gate |
| Timers armed in ten idle minutes | 90 and 60, all for the pings | land gate |
| Disk syncs for each small file received | 6.06 | land gate, above 6.1 |
| Allocations for each scanned file | 57.4 when it is read, 24.2 when it is unchanged | land gate and CI, above 58.0 and 24.8 |
| Memory, open files and log after 10,000 edits, against 1,000 | no growth beyond 4 KB of noise | CI. The land gate makes 2,000 edits |

The 10,000 edits run on two engines that sync with each other. A leak of about 4 bytes for each edit is found. The memory that SQLite takes for itself is counted there too, but not in the allocations of a scan.

The six syncs for each file are no goal. They are what a first copy waits for, and a later change is to lower them. The number then goes down in the test as well.
