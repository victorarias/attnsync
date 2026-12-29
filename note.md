A program can now hold the sync engine inside itself and survive a fault in it. Until now a panic in one of the engine's tasks ended in silence: the folder went on looking as it did before, and nothing synced.

Now the first panic stops the whole engine, and the engine says so. attn needs this, because it is about to run the engine inside its daemon, first in its tests only. A daemon also runs terminals and agents, and must not go down with a sync.

```mermaid
sequenceDiagram
  participant T as a task of the engine
  participant E as the engine
  participant H as the host, such as attn's daemon
  T->>E: panics
  E->>E: stops its other tasks
  E->>H: events() fires, failed() says what the panic said
  H->>H: shows the error, and opens another engine later
```

What the host finds:

- `Engine::failed()` holds the text of the first panic. What is on the disk and in the tables is as after a crash, and the next engine goes on from there.
- A host whose own panic hook ends the process can ask `is_catching()` in that hook, and leave the panics that the engine catches to the engine.
- A panic in the middle of work on a table closes that table. Nobody goes on with what the work left behind.
- A folder that is still opening says `Opening`, and no longer shows an error for that moment.
- After the engine has stopped, each folder says that the engine has stopped, and never that it is in sync.

One case showed up only in review: a folder that panicked while it opened was opened again and again, and panicked each time. That stops the engine too now.

The engine does not start itself again. The host decides when, because it knows what else goes on.
