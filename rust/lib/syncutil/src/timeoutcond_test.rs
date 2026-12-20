// Conversion of lib/syncutil/timeoutcond_test.go.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use go::sync::WaitGroup;
use go::time::Time;

use crate::TimeoutCond;

#[test]
fn test_timeout_cond() {
    // WARNING this test relies heavily on threads not being stalled at particular points.
    // As such, it's pretty unstable on the build server. It has been left in as it still
    // exercises the deadlock detector, and one of the two things it tests is still functional.
    // See the comments in runLocks

    // Low values to avoid being intrusive in continuous testing. Can be
    // increased significantly for stress testing.
    const ITERATIONS: i64 = 100;
    const ROUTINES: usize = 10;

    const TIME_MULT: u32 = 2;

    let c = Arc::new(TimeoutCond::new(()));

    // Start a routine to periodically broadcast on the cond.

    {
        let c = c.clone();
        std::thread::spawn(move || {
            let d = Duration::from_millis(1) * ROUTINES as u32 * TIME_MULT / 2;
            println!("Broadcasting every {}", go::time::format_duration(d));
            for _ in 0..ITERATIONS {
                std::thread::sleep(d);

                let g = c.l.lock().unwrap();
                c.broadcast();
                drop(g);
            }
        });
    }

    // Start several routines that wait on it with different timeouts.

    let results = Arc::new(Mutex::new([[0i64; 2]; ROUTINES]));
    let wg = WaitGroup::new();
    for i in 0..ROUTINES {
        let c = c.clone();
        let results = results.clone();
        wg.go("waiter", move || {
            let d = Duration::from_millis(1) * i as u32 * TIME_MULT;
            println!("Routine {i} waits for {}", go::time::format_duration(d));
            let (succ, fail) = run_locks(ITERATIONS, &c, d);
            results.lock().unwrap()[i] = [succ, fail];
        });
    }

    wg.wait();

    // Print a table of routine number: successes, failures.

    for (i, v) in results.lock().unwrap().iter().enumerate() {
        println!("{i:4}: {:4} {:4}", v[0], v[1]);
    }
}

fn run_locks(iterations: i64, c: &TimeoutCond<()>, d: Duration) -> (i64, i64) {
    let (mut succ, mut fail) = (0, 0);
    for _ in 0..iterations {
        let mut g = c.l.lock().unwrap();

        // The thread may be stalled, so we can't test the 'succeeded late' case reliably.
        // Therefore make sure that we start t0 before starting the timeout, and only test
        // the 'failed early' case.

        let t0 = Instant::now();
        let w = c.setup_wait(d);

        let res;
        (g, res) = w.wait(g);
        let waited = t0.elapsed();

        // Allow 20% slide in either direction, and a five milliseconds of
        // scheduling delay... In tweaking these it was clear that things
        // worked like the should, so if this becomes a spurious failure
        // kind of thing feel free to remove or give significantly more
        // slack.

        assert!(
            res || waited >= d * 8 / 10,
            "Wait failed early, {waited:?} < {d:?}"
        );
        if res && waited > d * 11 / 10 + Duration::from_millis(5) {
            // Ideally this would be t.Errorf
            println!(
                "WARNING: Wait succeeded late, {waited:?} > {d:?}. This is probably a thread scheduling issue"
            );
        }

        w.stop();

        if res {
            succ += 1;
        } else {
            fail += 1;
        }
        drop(g);
    }
    (succ, fail)
}

#[allow(dead_code)]
struct TestClock {
    time: Mutex<Time>,
}

#[allow(dead_code)]
impl TestClock {
    fn new() -> TestClock {
        TestClock {
            time: Mutex::new(go::time::now()),
        }
    }

    fn now(&self) -> Time {
        let mut t = self.time.lock().unwrap();
        let now = *t;
        *t = t.add(Duration::from_nanos(1));
        now
    }

    fn wind(&self, d: Duration) {
        let mut t = self.time.lock().unwrap();
        *t = t.add(d);
    }
}
