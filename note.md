# Hold `Has` back across older offers and abort uploads on freeze

## Why

An offer accepted at counter `N` and deleted locally at counter `N+1` before
`say_what_is_there` sends counter `N` is coalesced into one `At(N+1)` step on
the wire ahead of `Answer(op, N, Ok)`. Previously:

- The outpost compared `agreed == home` at `At(N+1)` and reported `Has(N+1)`
  while `op` was still unanswered; the home could freeze at `N+1` without the
  file, then `Answer(op, N, Ok)` put the file into the outpost's agreed list
  and `ClosedFolder::take_over` (`has_all` in `moves.rs`) failed with
  `MoveError::NotTheSame`.
- Guarding `Has` against older in-flight offers also meant a slow upload at the
  next home could hold up a freeze unless the home aborts in-flight offer
  fetches when freezing begins.

## What changed

- **`rust/engine/src/folder.rs` & `rust/engine/src/home.rs`**: `Folder::freezes`
  is now `watch::Sender<usize>` with `wait_freezing()`. `home.rs` selects
  `biased; () = self.folder.wait_freezing() => return Ok(Err(Refusal::Changed))`
  against `content_of(...)`, dropping the fetch immediately while `Kept::drop`
  preserves the partial in `open.partials` so a cancelled freeze resumes from
  `partial.next_piece`.
- **`rust/engine/src/outpost.rs`**: Tracks `(id, sent_at)` in `self.offers` and
  holds back `self.agreed_at = Some(at)` while any offer has `sent_at < at`.
  Offers sent once the outpost has already seen `at` can only be accepted at
  `>= at + 1`, so they cannot affect a freeze at `at` and do not need to drain
  when thousands of files wait to be offered.
- **`rust/sim/tests/small/mod.rs` & `rust/corpus/sim/small-moves/9ac149eace9bb692`**:
  Advances the model home's view when a local edit undoes an accepted offer
  before the scan, requires `table.offers.is_empty()` in `has_all` (preserving
  `SAYS_IT_HAS_WHAT_IT_OFFERED`), and records the CI seed that exposed the race.
- **`rust/sim/tests/folders.rs`**: Adds three real-engine simulation tests for
  the coalesced accept+delete freeze race, slow-line upload abort + partial
  resume on freeze, and freezing with 5,000 offers waiting.

## Verification

- **Coalesced accept+delete race (`a_home_freezes_cleanly_when_an_accepted_offer_is_deleted_in_one_step`)**:
  fails with `MoveError::NotTheSame` at `a4a382565`; passes with the fix.
- **Slow upload during freeze (`a_home_freezes_without_waiting_for_a_slow_upload`, 4 MiB over 32 KiB/s)**:
  freeze took `3.978 s` at `a4a382565` (cancelled-freeze resume failed, sending
  `8,395,622 B`), `108.047 s` (failed) with the outpost guard alone, and
  `3.979 s` (passed; cancelled-freeze resume sent `5,247,823 B`) with both.
- **5,000 waiting files (`a_home_freezes_with_thousands_of_offers_waiting`)**:
  plain `offers.is_empty()` took `21.528 s` on a 100 KiB/s link (`1.611 s`
  fast disk/link, `10.698 s` 30 ms disk); `!before_at` (`sent_at >= at`) took
  `1.024 s` (`1.082 s` fast disk/link, `10.175 s` 30 ms disk).
- **Model & corpus**: `0x9ac149eace9bb692` still fails with the home view bump
  alone and passes with both fixes; all 54 `two_way` tests and
  `scripts/rust-checks.sh gate` pass.
