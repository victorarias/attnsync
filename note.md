Closes the macOS compile-check gap in `scripts/rust-checks.sh gate` after `44df3457e` broke `rust (macos-latest)` CI:

- On Linux hosts with the `aarch64-apple-darwin` rustup target installed, `scripts/rust-checks.sh gate` now runs `cargo clippy --workspace --all-targets --locked --target aarch64-apple-darwin --target-dir target/cross-clippy -- -D warnings`.
- Because `cargo clippy` never links, tiny stub `cc`/`ar` scripts under `target/cross-clippy/stub` satisfy `libsqlite3-sys`'s bundled build script in milliseconds without needing a macOS SDK (0.16s warm no-op, ~1.4s after an edit).
- Verified directly that re-introducing `RenameFlags::EXCL` under `#[cfg(target_os = "macos")]` fails the gate immediately with `E0599`.
