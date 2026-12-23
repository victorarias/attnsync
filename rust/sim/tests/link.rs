//! The simulated link's cut, stated from outside: what the far end receives.

use std::sync::Arc;

use attnsync_link::Link;
use attnsync_sim::{Life, block_on, connect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A silent link tells neither side anything, not even that the other one is
/// gone. When it speaks again, what was sent arrives.
#[test]
fn a_silent_link_reports_nothing_until_it_speaks_again() {
    block_on(0, async {
        let (a, b) = (Arc::new(Life::default()), Arc::new(Life::default()));
        let (near, far, conn) = connect(64 * 1024, 0, &a, &b);
        let (_near_read, mut w) = near.split();
        let (mut r, _far_write) = far.split();
        conn.silence();
        w.write_all(b"hello").await.unwrap();
        let mut got = [0; 5];
        {
            let read = r.read_exact(&mut got);
            tokio::pin!(read);
            tokio::select! {
                biased;
                _ = &mut read => panic!("a silent link delivered"),
                () = tokio::task::yield_now() => {}
            }
        }
        conn.resume();
        r.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello");

        // The cut comes with the next byte, and nobody tells the writer.
        conn.silence();
        conn.cut_after(0, 0);
        w.write_all(b"lost").await.expect("no error yet");
        w.write_all(b"lost").await.expect("no error yet");
        conn.resume();
        assert!(r.read_exact(&mut got).await.is_err());
        assert!(w.write_all(b"more").await.is_err());
    });
}

/// As over TCP, a write that returned is not a byte delivered: a cut loses
/// what is still in flight from some point on. The far end gets a prefix of
/// what was sent, never other bytes, then an error.
#[test]
fn a_cut_delivers_a_prefix_and_can_lose_bytes_already_written() {
    let sent: Vec<u8> = (0..=255).cycle().take(1000).collect();
    let mut lost = 0;
    for seed in 0..64 {
        let got = block_on(seed, async {
            let (a, b) = (Arc::new(Life::default()), Arc::new(Life::default()));
            let (near, far, conn) = connect(64 * 1024, seed, &a, &b);
            let (_, mut w) = near.split();
            let (mut r, _) = far.split();
            w.write_all(&sent).await.unwrap();
            conn.cut();
            let mut got = Vec::new();
            assert!(r.read_to_end(&mut got).await.is_err());
            got
        });
        assert_eq!(got[..], sent[..got.len()], "seed {seed}");
        if got.len() < sent.len() {
            lost += 1;
        }
    }
    assert!(lost > 0, "no cut lost bytes in flight");
}
