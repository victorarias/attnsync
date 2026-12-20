# stats (attnsync-stats): where it differs from Go

Converted from `lib/stats`.

## Differences

- The references take a `db::Typed` by value (Go takes `*db.Typed`;
  `Typed` is cheap to clone).
- `get_last_connection_duration` returns `std::time::Duration`; a stored
  negative value reads as zero. Only connection durations are ever stored.
