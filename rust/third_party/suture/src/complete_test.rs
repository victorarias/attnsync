use std::sync::{Arc, Mutex};

use go::chan::{Receiver, Sender, bounded};
use go::context::{self, Context};
use go::errors::Error;

use crate::{ERR_DO_NOT_RESTART, Service, new_simple};

const JOB_LIMIT: i64 = 2;

struct IncrementorJob {
    current: Mutex<i64>,
    next: (Sender<i64>, Receiver<i64>),
}

impl Service for IncrementorJob {
    fn serve(&self, _ctx: Context) -> Result<(), Error> {
        loop {
            let mut current = self.current.lock().unwrap();
            if self.next.0.send(*current + 1).is_ok() {
                *current += 1;
                if *current >= JOB_LIMIT {
                    println!("Stopping the service");
                    return Err(ERR_DO_NOT_RESTART.clone());
                }
            }
        }
    }
}

#[test]
fn test_complete_job() {
    let supervisor = new_simple("Supervisor");
    let service = Arc::new(IncrementorJob {
        current: Mutex::new(0),
        next: bounded(0),
    });
    supervisor.add(service.clone());

    let (ctx, my_cancel) = context::with_cancel(&context::background());
    supervisor.serve_background(ctx);

    assert_eq!(service.next.1.recv().unwrap(), 1);
    assert_eq!(service.next.1.recv().unwrap(), 2);

    my_cancel.cancel();
}
