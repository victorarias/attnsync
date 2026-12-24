Two machines that sync a folder can now find out that "in sync" was wrong.

Until now "in sync" rested on one thing: the operating system reports every change to a file. If it misses one, nobody notices, and the two machines quietly hold something else. The new sync engine now checks itself once an hour. Nobody uses this engine yet. It will replace the current one in attn.

## Two checks

```mermaid
sequenceDiagram
    participant Disk as Files on the outpost
    participant Outpost
    participant Home
    Note over Home,Outpost: both say "in sync"
    Disk-->>Outpost: a change that the system never reported
    Note over Outpost: the hourly scan finds it
    Outpost->>Outpost: audit error: nobody reported notes/plan.md
    Outpost->>Home: here is the change
    Note over Home,Outpost: in sync again
    Home->>Outpost: one hash of all that I have. Do you have the same?
    Outpost->>Home: yes
```

**On each machine.** The engine scans the whole folder every hour anyway. It now asks of each change that this scan finds: did the system report it? If not, the folder shows an error with the names, up to 100 of them, and how many there are. The change itself still syncs, because a person may have made it. The next hourly check ends the error, or says it again.

**Between the machines.** The home sends one hash of everything that both sides sync. The outpost compares it with its own. If they differ, the folder shows an error and stops saying "in sync". Nothing is repaired, because the engine cannot know which side is right. It asks again after an hour.

A save that the system is still about to report is no error. The system shows a change a moment before it reports it, on a busy machine up to a tenth of a second. So the engine waits 10 seconds before it calls anything an error. Then it writes a small file of its own, to see that the system still reports anything at all. "In sync" does not wait for this.

## What it does not see

- Damage to a file that keeps its size, its times and its identity. To find that, the engine would have to read every file each hour.
- macOS reports a write only when the file is closed. A log that a program keeps open and writes to is therefore an audit error in every hour in which it grows. "In sync" was not true for it. How loudly attn shows this is still to be decided.

## A deleted file that came back

Random runs found an older fault, about once in 19,000. The engine puts a new file in a folder. A few milliseconds later a person deletes that folder and saves a file under its name. The engine then forgot that the file had ever arrived, and fetched it again from the other machine. Nothing was lost, but what was deleted came back. That is fixed.

## A table that a failed write could damage

Each machine keeps a table of what both sides agreed on. The random runs found that it could break, once in about 90,000 runs. The disk refuses a write, and the engine opens the table again. Linux then says that the next write went well, although the first one never reached the disk. If the power goes in that moment, the table is damaged. The engine now writes those bytes again before it trusts them. The files that people keep were never at risk.

A table that cannot be read shows an error on the folder. The engine sends nothing and changes no file until someone deals with it.

## Ignore rules with accents

An ignore rule and a file name can write the same accented letter in two ways. On Linux the engine then synced a file that it should have ignored.
