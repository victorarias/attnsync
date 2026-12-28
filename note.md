Takes back the last speed-up. It saved one wait for the disk for each file that arrives, and its price was higher than it said.

Say a file arrives on your laptop, and attnsync stops in the middle of putting it in place, before it could write down that it did. You edit the file, or just make it executable. When attnsync starts again, it has to decide: is this the file that came, with your edit in it, or something of yours that it has never seen?

```mermaid
flowchart TD
    A[attnsync starts again and finds your edited file] --> B{What does it go by?}
    B -->|its content: the last version| C[Looks unknown: treated as a conflict, and moved away from its path for a while]
    B -->|the disk's number for the file: now, again| D[It is the file that came. Your edit goes to the others]
```

Nothing was lost, but a file that you had just touched could be gone from its place for a while. A random run of the simulation on main found this case. It is kept as a test now, with one that stops attnsync at each possible point and edits the file there.

Going by the number is only safe if a power cut cannot free that number for another file, and that is what the wait for the disk is for. The next change does this wait once for many files instead of once for each.
