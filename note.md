# The disk and the table can do what two machines need

The Rust engine for two machines comes with the next landing. It asks more of `rust/disk` and `rust/store` than one machine did. Nothing uses the new parts yet, and no table is in use yet, so the first schema changed in place.

- **A folder says "changed" before it touches the disk**, not after. Otherwise the home could claim "in sync" for a moment in which the two folders differ.
- **An apply looks first.** If a person has edited the file, the engine changes nothing and answers `TargetChanged`. Before, a delete took the file away for a moment and put it back.
- **The table remembers what an outpost offered**, so a lost answer is no guess after a restart.
- **What two machines agreed on is stated only inside a folder that they also agreed on.** The table refuses anything else.
- **A file or a whole folder can step aside as a conflict copy**, and a crash leaves it moved or not moved, never half. The copy knows its original, also when its name had to be cut.

One limit stays: after a crash or a respelling, a conflict copy whose name was cut to 255 bytes can lose the full name of its original. Its content is safe.
