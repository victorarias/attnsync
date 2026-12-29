A test of the store now also passes on macOS. It makes a table in a temporary folder, breaks a write with a panic, and looks whether the table is as it was before the write.

On macOS the temporary folder lies behind a symbolic link, and the store refuses a path that has one in it. That refusal is on purpose, so the test now asks for the real path first, as the two tests beside it do. The engine is unchanged.
