# watchaggregator (attnsync-watchaggregator): where it differs from Go

All of `lib/watchaggregator` is converted, and every Go test passes.

## API

- `aggregate(&ctx, in_: Receiver<fs::Event>, out: Sender<Vec<String>>,
  folder_cfg, cfg: Arc<dyn config::Wrapper>, ev_logger: Arc<dyn events::Logger>)`
  starts the main loop on its own thread, as Go's `Aggregate` does.
- Event payloads read from the event logger: `ItemStarted`'s
  `map[string]string` must be a `HashMap<String, String>`, and
  `ItemFinished`'s `map[string]any` a `serde_json::Value` object (what the
  events crate already uses for Go's `map[string]any`). As in Go, any other
  payload type panics.

## Structure

- The main loop owns the aggregator (`&mut self`), so there are no locks
  around its state. Go's `aggregator` is also the `config.Committer`, called
  from the config wrapper's goroutine. Here that part is `ConfigCommitter`,
  which holds the folder ID, the update channel's sender, the context and the
  folder description for `Display`. It records the description of a new
  configuration as it hands that configuration to the loop. Go reads the
  loop's `folderCfg` there, which is a data race.
- The event tree owns its events and subdirectories; Go holds pointers.
  `actOnTimer` takes the tree out of the aggregator while it walks it
  (`mem::take`), because the walk also updates the counts.
- `notify` is a free function on its own thread that gets the aggregator's
  name, channels, context and notify delay as arguments. Go's goroutine reads
  `a.notifyDelay` when it is done sending, so it may see a newer value.
- `maxFiles`/`maxFilesPerDir` are constants that are 32/8 under `cfg(test)`,
  which is what Go's `TestMain` sets.
- Event times are `Instant`s, since they are only used for elapsed time.
- A negative `FSWatcherDelayS`/`FSWatcherTimeoutS` gives a zero duration.
  Go keeps it as a negative duration, which a timer treats the same way.

## Channels

- When the watch channel `in_` disconnects (the watch ended; Go never closes
  it), the loop stops receiving from it. Go's receive would block for ever.
- When the event subscription's channel closes, the loop stops receiving
  from it. Go keeps receiving `!ok` in a busy loop until the context ends.

## Tests

- The scenario tests keep Go's sleeps and timing windows. `t.Errorf`s are
  gathered and asserted at the end of each scenario.
