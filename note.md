# Two machines on real disks

Slice 4 of the Rust engine (attn seed `s-f1fr76`). Nothing that runs today uses the Rust engine.

**What is new**

- `attnsync-peer` runs one engine in a process of its own. Tests drive two of them over a socket: a large file goes on where the connection broke, a refused offer sends no file bytes, a note does not wait for 700 MB of large files, and a lost answer makes no conflict.
- A file whose content a machine has already is not sent again. A moved video costs its name.
- `wait_path` tells a caller when a file has arrived, or why it will not. `conflicts` lists the conflict copies.

**What it found**

- The older of two connections could win.
- An outpost could say "in sync" while its own edit waited for a stuck link.
- A slow disk let a whole file pile up in memory.
- A file could show the time 1970 on another machine, if someone renamed it just as it landed.
- A caller that dropped a connection could leave the peer "away".

**Know before you build on it**

- The table's first version changed in place. No table is in use yet.
- Files that are moved while two machines are apart are sent again. The engine looks for a copy in the folder, not in the trash.
- A copy from the own disk starts from the beginning after each broken connection.
