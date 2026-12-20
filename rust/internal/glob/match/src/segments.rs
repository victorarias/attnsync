// Go keeps pools of segment slices (sync.Pool, one per power-of-two
// capacity from 16 to 1024) and hands the one-element slices below out
// shared. Here a segment list is an owned Vec: acquiring one allocates and
// releasing one is dropping it, so the pools, their sizing helpers and
// releaseSegments are not converted (see NOTES.md).

pub(crate) fn acquire_segments(c: usize) -> Vec<usize> {
    Vec::with_capacity(c)
}

pub(crate) fn segments0() -> Vec<usize> {
    vec![0]
}

/// Go's `segmentsByRuneLength[n]`, n from 1 to 4.
pub(crate) fn segments_by_rune_length(n: usize) -> Vec<usize> {
    vec![n]
}
