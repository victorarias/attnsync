The attnsync repository holds one engine now, the one in Rust. attn has used only this one since [c0192ad578](https://land-feed.caketroll.cloud/SolenesInc/attn/c0192ad), and [69b411de67](https://land-feed.caketroll.cloud/SolenesInc/attn/69b411d) took the last use of the Go module out of attn.

**What is gone.** The Go engine with its tests and its CI job, and the two comparisons that ran both engines side by side. The Go sources can still be read at the tag `v0.1.14`, and all tags stay.

**What is kept from the comparisons.** The 44 cases in which the two engines did different things run on, for the Rust engine alone: two people change the same names while their machines are apart, and the test says what both machines must have afterwards. An example: one machine renames a folder while the other edits a file in it. Each case runs twice, with the newer files on either side.

**What stays for updates.** `rust/changeover` still reads the index that the Go engine left on disk. attn needs it for as long as someone updates from attn 0.20.0 or older.

README.md and AGENTS.md now describe the Rust engine.
