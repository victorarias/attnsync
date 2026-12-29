A program that has the engine inside it can now say how often the engine looks through a whole folder on its own. Nothing changes for a folder that syncs today: that stays once an hour.

The engine normally hears of a change from the operating system, and the hourly look finds whatever it was not told of. On a busy Mac the system can hold such a message back for minutes. A test of attn with this engine in it would then wait for up to an hour. attn already asks its Go engine for a look every 5 seconds in such tests, and can now ask this engine for the same.

With so short a time the engine finds the change, but does not report that the system had missed it: that report comes 10 seconds after a look, and the next look has begun by then.
