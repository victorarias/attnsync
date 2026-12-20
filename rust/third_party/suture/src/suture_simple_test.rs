use std::sync::{Arc, Mutex};

use go::chan::{Receiver, Sender, bounded, select};
use go::context::{self, Context};
use go::errors::Error;

use crate::{Service, new_simple};

struct Incrementor {
    current: Mutex<i64>,
    next: (Sender<i64>, Receiver<i64>),
    stop: (Sender<bool>, Receiver<bool>),
}

impl Service for Incrementor {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        loop {
            let mut current = self.current.lock().unwrap();
            select! {
                send(self.next.0, *current) -> _ => *current += 1,
                recv(ctx.done()) -> _ => {
                    // This message on stop is just to synchronize this test
                    // with the example code; most services would just return.
                    println!("Stopping the service");
                    self.stop.0.send(true).unwrap();
                    return Ok(());
                }
            }
        }
    }
}

/// Go's `ExampleNew_simple`, with its printed output turned into assertions.
#[test]
fn example_new_simple() {
    let supervisor = new_simple("Supervisor");
    let service = Arc::new(Incrementor {
        current: Mutex::new(0),
        next: bounded(0),
        stop: bounded(0),
    });
    supervisor.add(service.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    supervisor.serve_background(ctx);

    assert_eq!(service.next.1.recv().unwrap(), 0);
    assert_eq!(service.next.1.recv().unwrap(), 1);
    cancel.cancel();

    // We sync here just to guarantee the "Stopping the service".
    assert!(service.stop.1.recv().unwrap());
}
