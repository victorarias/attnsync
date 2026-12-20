// Conversion of lib/semaphore/semaphore_test.go.

use go::chan;

use crate::new;

#[test]
fn test_zero_byte_semaphore() {
    // A semaphore with zero capacity is just a no-op.

    let s = new(0);

    // None of these should block or panic
    s.take(123);
    s.take(456);
    s.give(1 << 30);
}

#[test]
fn test_byte_semaphore_cap_change_up() {
    // Waiting takes should unblock when the capacity increases

    let s = new(100);

    s.take(75);
    assert_eq!(s.available(), 25, "bad state after take");

    let (gotit_tx, gotit) = chan::bounded::<()>(0);
    {
        let s = s.clone();
        std::thread::spawn(move || {
            s.take(75);
            drop(gotit_tx);
        });
    }

    s.set_capacity(155);
    let _ = gotit.recv();
    assert_eq!(s.available(), 5, "bad state after both takes");
}

#[test]
fn test_byte_semaphore_cap_change_down1() {
    // Things should make sense when capacity is adjusted down

    let s = new(100);

    s.take(75);
    assert_eq!(s.available(), 25, "bad state after take");

    s.set_capacity(90);
    assert_eq!(s.available(), 15, "bad state after adjust");

    s.give(75);
    assert_eq!(s.available(), 90, "bad state after give");
}

#[test]
fn test_byte_semaphore_cap_change_down2() {
    // Things should make sense when capacity is adjusted down, different case

    let s = new(100);

    s.take(75);
    assert_eq!(s.available(), 25, "bad state after take");

    s.set_capacity(10);
    assert_eq!(s.available(), 0, "bad state after adjust");

    s.give(75);
    assert_eq!(s.available(), 10, "bad state after give");
}

#[test]
fn test_byte_semaphore_give_more() {
    // We shouldn't end up with more available than we have capacity...

    let s = new(100);

    s.take(150);
    assert_eq!(s.available(), 0, "bad state after large take");

    s.give(150);
    assert_eq!(s.available(), 100, "bad state after large take + give");

    s.take(150);
    s.set_capacity(125);
    // available was zero before, we're increasing capacity by 25
    assert_eq!(s.available(), 25, "bad state after setcap");

    s.give(150);
    assert_eq!(
        s.available(),
        125,
        "bad state after large take + give with adjustment"
    );
}
