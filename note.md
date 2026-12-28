A large file that somebody is still writing, such as a video that is being copied or a download, is now read once it is finished, and not again after every write.

Until now the engine read the whole file each time it changed. A file of 1 GiB that takes three seconds to write was read about six times over, and only the last reading was of any use. While it read, a small note saved beside it had to wait: up to 1 second, where it now takes 0.2.

```mermaid
flowchart LR
  W[a file changes] --> S{larger than 16 MiB?}
  S -- no --> R[read it now]
  S -- yes --> Q{written to in the last second?}
  Q -- no --> R
  Q -- yes --> P{does somebody wait for it, or has it gone on for a minute?}
  P -- yes --> R
  P -- no --> L[look again in a second; everything else goes on] --> S
```

The rest of the folder does not wait. Two things end the wait early. If somebody needs the answer now, because the other machine wants to change the same file or the folder's home is about to move, the file is read at once. And a program that never stops writing, such as a log, gets its file read after a minute.

What you can notice on the other machines: a large file arrives about a second after its last write. A growing log is up to a minute old there in its first minute, and those machines say "in sync" meanwhile, since they have all that they were told of. If you rename a large file within a second of its last write, the old name goes there about a second before the new one comes. A finished file that you move has no such gap, also when a camera gave it a date in the future.

This is one of the steps to bring the new engine to the cost of the Go engine. Sending is not there yet: with 500 small files and one of 1 GiB it takes 5.0 seconds of processor time on average, and Go takes 4.0 (two runs of each, 2026-12-28, with other work on the machine).
