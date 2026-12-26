# Corpus

Seeds and cases that once failed, replayed by every landing and every CI run
(D4). A seed stays here for good, after its bug is fixed.

- `sim/<system>/<seed>`: a simulation seed in 16 hex digits, replayed by
  `check_corpus` in that system's tests. The file says what the seed caught.
  The simulation prints the file to add when a seed fails. A change to what
  the driver draws from the seed changes the run a kept seed makes; the seed
  stays as one more regression seed, and the planted-bug seeds are checked to
  still catch their bug.
- `sim/differential/<seed>`: the same, for `attnsync-peer/tests/differential.rs`.
  The seed gives the operations. The engines are real programs, so what they do
  at the same time can differ from run to run.
