//! The simulated link's cut, stated from outside: what the far end receives.

use std::sync::Arc;

use attnsync_link::Link;
use attnsync_sim::{Life, block_on, connect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
