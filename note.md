# A large file costs less to send and to scan

A piece of a file is read in one trip to the disk threads (open, look, read, look) and not in four. The scan reads a large file in steps of 1 MiB. A read does not fill its buffer with zeroes first. Sending 500 small files and one of 1 GiB now costs the sender about as much CPU as the Go engine needs; it was about a quarter more.

The simulated disk takes a large read in two parts, so that others can write in the middle. If Go loses a version that somebody has just made (s-mf868n), the comparison of both engines ends that seed and plays the next; this engine is judged first, in that round too.

Checked: 4,000 fresh runs of each heavy simulation test on c0f6b2f43, the disk tests on a real disk, and planted faults for the comparison and the scan.
