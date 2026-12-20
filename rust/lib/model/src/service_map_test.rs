// Conversion of lib/model/service_map_test.go.
//
// Go's parallel subtests run one after the other here, each named in its
// assertion messages.

use std::sync::Arc;
use std::time::Duration;

use go::context::Context;
use go::errors::Error;
use go::sync::Done;

use crate::new_service_map;

#[test]
fn test_service_map() {
    let (ctx, cancel) = go::context::with_cancel(&go::context::background());
    go::defer!(cancel.cancel());
    let sup = suture::new_simple("TestServiceMap");
    let _ = sup.serve_background(ctx);

    {
        // SimpleAddRemove
        let sm = new_service_map::<String, Arc<DummyService>>(events::NOOP_LOGGER.clone(), None);
        sup.add(sm.clone());

        // Add two services. They should start.

        let d1 = new_dummy_service();
        let d2 = new_dummy_service();

        sm.add("d1".to_string(), d1.clone());
        sm.add("d2".to_string(), d2.clone());

        d1.started.wait();
        d2.started.wait();

        // Remove them. They should stop.

        assert!(
            sm.remove(&"d1".to_string()),
            "SimpleAddRemove: Remove failed"
        );
        assert!(
            sm.remove(&"d2".to_string()),
            "SimpleAddRemove: Remove failed"
        );

        d1.stopped.wait();
        d2.stopped.wait();
    }

    {
        // OverwriteImpliesRemove
        let sm = new_service_map::<String, Arc<DummyService>>(events::NOOP_LOGGER.clone(), None);
        sup.add(sm.clone());

        let d1 = new_dummy_service();
        let d2 = new_dummy_service();

        // Add d1, it should start.

        sm.add("k".to_string(), d1.clone());
        d1.started.wait();

        // Add d2, with the same key. The previous one should stop as we're
        // doing a replace.

        sm.add("k".to_string(), d2.clone());
        d1.stopped.wait();
        d2.started.wait();

        assert!(
            sm.remove(&"k".to_string()),
            "OverwriteImpliesRemove: Remove failed"
        );

        d2.stopped.wait();
    }

    {
        // IterateWithRemoveAndWait
        let sm = new_service_map::<String, Arc<DummyService>>(events::NOOP_LOGGER.clone(), None);
        sup.add(sm.clone());

        // Add four services.

        let d1 = new_dummy_service();
        let d2 = new_dummy_service();
        let d3 = new_dummy_service();
        let d4 = new_dummy_service();

        sm.add("keep1".to_string(), d1.clone());
        sm.add("remove2".to_string(), d2.clone());
        sm.add("keep3".to_string(), d3.clone());
        sm.add("remove4".to_string(), d4.clone());

        d1.started.wait();
        d2.started.wait();
        d3.started.wait();
        d4.started.wait();

        // Remove two of them from within the iterator.

        let _ = sm.each(|k, _v| {
            if k.starts_with("remove") {
                let _ = sm.remove_and_wait(k, Duration::ZERO);
            }
            Ok(())
        });

        // They should have stopped.

        d2.stopped.wait();
        d4.stopped.wait();

        // They should not be in the map anymore.

        assert!(
            sm.get(&"remove2".to_string()).is_none(),
            "IterateWithRemoveAndWait: Service still in map"
        );
        assert!(
            sm.get(&"remove4".to_string()).is_none(),
            "IterateWithRemoveAndWait: Service still in map"
        );

        // The other two should still be running.

        assert!(
            sm.get(&"keep1".to_string()).is_some(),
            "IterateWithRemoveAndWait: Service not in map"
        );
        assert!(
            sm.get(&"keep3".to_string()).is_some(),
            "IterateWithRemoveAndWait: Service not in map"
        );
    }
}

pub(crate) struct DummyService {
    pub(crate) started: Done,
    pub(crate) stopped: Done,
}

pub(crate) fn new_dummy_service() -> Arc<DummyService> {
    Arc::new(DummyService {
        started: Done::new(),
        stopped: Done::new(),
    })
}

impl suture::Service for DummyService {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.started.close();
        go::defer!(self.stopped.close());
        let _ = ctx.done().recv();
        Ok(())
    }
}
