# Two machines can talk, and a simulation judges what they do

First slice of attnsync between two machines. Nothing runs it yet: the engine that uses it comes in the third slice (seed s-f1fr76).

**The connection** (`rust/link`). The home and an outpost send frames on one stream. The side that needs a file asks for its pieces, so an offer that the home refuses costs no bytes, and a small message waits for at most one piece of a large file.

**The judge** (`rust/sim`). People now write, delete, move and rename on three machines at once, while links break or go silent. A run fails if:

- the home says "in sync" and an engine's own write made that false
- something a person wrote is gone, or something they replaced comes back
- a file vanishes for a while, or the home's version loses its name in a conflict
- the machines do not agree within two minutes

A small engine with 17 planted faults proves that each kind is caught.

**Not covered yet:** crashes in these runs. The small engine keeps its state in memory. The real engine brings them.
