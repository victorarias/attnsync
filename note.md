A Go test no longer fails because the machine is busy. Only tests change.

`TestCancelBeforeProtocolPromotion` allowed a cancel 100 ms of real time. CI on main took 118 ms and went red. On a busy machine it takes up to 384 ms, and the fault that it guards against takes at least 1 s.

| | Before | Now |
|---|---|---|
| Both sides end after a cancel | checked, within 100 ms | checked, without a clock |
| Closing a connection that was never started does not wait | seen only through those 100 ms | own test, `TestCloseBeforeStart`, on a fake clock that may not move at all |

With the fault put back, the new test says "Close waited 10s". Without it, it passes 200 of 200 times, and 50 of 50 with the race detector.

One thing is given up: if `ServeConn` itself stopped closing the connection, the old test would take 1 s longer, and no test would fail.
