use std::io::{self, Write};
use std::sync::{Arc, Once};

use go::chan::{self, Receiver};
use go::context;
use go::errors::Error;
use go::sync::Done;

use crate::bep_clusterconfig::{
    COMPRESSION_NEVER, ClusterConfig, FOLDER_STOP_REASON_PAUSED, FOLDER_STOP_REASON_RUNNING,
    Folder, FolderStopReason,
};
use crate::bep_fileinfo::FileInfo;
use crate::bep_index_updates::Index;
use crate::common_test::new_test_model;
use crate::protocol::{ERR_CLOSED, RawConnection};
use crate::protocol_test::{C0_ID, C1_ID, close_and_wait, get_raw_connection, new_test_connection};
use crate::testutil_test::{Cleanup, PipeWriter, pipe};

/// gatedWriter blocks every write until release is closed, and closes
/// writing when the first write arrives.
struct GatedWriter {
    w: PipeWriter,
    once: Once,
    writing: Arc<Done>,
    release: Arc<Done>,
}

#[derive(Clone)]
struct Gate {
    writing: Arc<Done>,
    release: Arc<Done>,
}

fn new_gate() -> Gate {
    Gate {
        writing: Arc::new(Done::new()),
        release: Arc::new(Done::new()),
    }
}

impl Gate {
    fn writer(&self, w: PipeWriter) -> GatedWriter {
        GatedWriter {
            w,
            once: Once::new(),
            writing: self.writing.clone(),
            release: self.release.clone(),
        }
    }
}

impl Write for GatedWriter {
    fn write(&mut self, p: &[u8]) -> io::Result<usize> {
        self.once.call_once(|| self.writing.close());
        self.release.wait();
        self.w.write(p)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }
}

/// orderingPair connects a sender to a receiver whose model reports each
/// ClusterConfig and Index it receives, in order, on events. The pair is
/// closed when the returned Cleanup drops.
fn ordering_pair(
    sender_writer: impl FnOnce(PipeWriter) -> Box<dyn Write + Send>,
) -> (Arc<RawConnection>, Receiver<String>, Cleanup) {
    let (tx, events) = chan::bounded(16);
    let receiver = new_test_model();
    {
        let tx = tx.clone();
        *receiver.cc_fn.lock() = Some(Arc::new(move |cc: &ClusterConfig| {
            let _ = tx.send(describe_cluster_config(cc));
        }));
    }
    *receiver.index_fn.lock() = Some(Arc::new(move |folder: &str, _: &[FileInfo]| {
        let _ = tx.send(format!("index {folder}"));
    }));

    let mut cleanup = Cleanup::default();
    let (ar, aw) = pipe();
    let (br, bw) = pipe();
    let sender = get_raw_connection(&new_test_connection(
        *C0_ID,
        ar.clone(),
        sender_writer(bw.clone()),
        new_test_model(),
        COMPRESSION_NEVER,
    ));
    sender.start();
    {
        let (sender, ar, bw) = (sender.clone(), ar.clone(), bw.clone());
        cleanup.add(move || close_and_wait(&sender, &[&ar, &bw]));
    }
    let recv = new_test_connection(*C1_ID, br, aw, receiver, COMPRESSION_NEVER);
    crate::protocol::Connection::start(&*recv);
    cleanup.add(move || close_and_wait(&get_raw_connection(&recv), &[&ar, &bw]));
    (sender, events, cleanup)
}

/// describeClusterConfig names each folder with its state, for example
/// "cc F:running G:paused".
fn describe_cluster_config(cc: &ClusterConfig) -> String {
    let mut parts = vec!["cc".to_string()];
    for f in &cc.folders {
        let state = if f.stop_reason != FOLDER_STOP_REASON_RUNNING {
            "paused"
        } else {
            "running"
        };
        parts.push(format!("{}:{}", f.id, state));
    }
    parts.join(" ")
}

fn cluster_config_with(folder: &str, stop: FolderStopReason) -> ClusterConfig {
    ClusterConfig {
        folders: vec![Folder {
            id: folder.into(),
            stop_reason: stop,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn no_passwords() -> std::collections::HashMap<String, String> {
    std::collections::HashMap::new()
}

#[test]
fn test_cluster_configs_reach_the_wire_in_order() {
    let gate = new_gate();
    let g = gate.clone();
    let (sender, events, _cleanup) = ordering_pair(move |w| Box::new(g.writer(w)));

    // v0 occupies the writer; v1 to v3 queue behind it. ClusterConfig must
    // not block while the writer is stuck.
    sender.cluster_config(
        cluster_config_with("v0", FOLDER_STOP_REASON_RUNNING),
        &no_passwords(),
    );
    gate.writing.wait();
    for v in 1..=3 {
        sender.cluster_config(
            cluster_config_with(&format!("v{v}"), FOLDER_STOP_REASON_RUNNING),
            &no_passwords(),
        );
    }
    gate.release.close();

    let mut seen: Vec<String> = Vec::new();
    let mut last: i64 = -1;
    while last != 3 {
        let ev = events.recv().unwrap();
        seen.push(ev.clone());
        let v: i64 = match ev
            .strip_prefix("cc v")
            .and_then(|s| s.strip_suffix(":running"))
            .and_then(|s| s.parse().ok())
        {
            Some(v) => v,
            None => panic!("unexpected message {ev:?}; received so far {seen:?}"),
        };
        assert!(
            v > last,
            "ClusterConfig v{v} written after v{last}; received {seen:?}"
        );
        last = v;
    }
    println!("received {seen:?}");
}

#[test]
fn test_index_waits_for_the_cluster_config_that_announces_its_folder() {
    let (sender, events, _cleanup) = ordering_pair(|w| Box::new(w));

    let expect = |want: &str| {
        let got = events.recv().unwrap();
        assert_eq!(got, want, "received {got:?}, want {want:?}");
    };

    sender.cluster_config(ClusterConfig::default(), &no_passwords());
    expect("cc");

    // The index is queued before any ClusterConfig names F.
    let (index_tx, index_err) = chan::bounded::<Result<(), Error>>(1);
    {
        let sender = sender.clone();
        std::thread::spawn(move || {
            let _ = index_tx.send(sender.index(
                &context::background(),
                Index {
                    folder: "F".into(),
                    ..Default::default()
                },
            ));
        });
    }

    // Announcing F as paused is not enough.
    sender.cluster_config(
        cluster_config_with("F", FOLDER_STOP_REASON_PAUSED),
        &no_passwords(),
    );
    expect("cc F:paused");
    if let Ok(err) = index_err.try_recv() {
        panic!("Index returned ({err:?}) before F was announced running");
    }

    sender.cluster_config(
        cluster_config_with("F", FOLDER_STOP_REASON_RUNNING),
        &no_passwords(),
    );
    expect("cc F:running");
    expect("index F");
    index_err.recv().unwrap().unwrap();
}

#[test]
fn test_index_waiting_for_its_folder_ends_with_the_connection() {
    let (sender, _events, _cleanup) = ordering_pair(|w| Box::new(w));
    sender.cluster_config(ClusterConfig::default(), &no_passwords());

    let (index_tx, index_err) = chan::bounded::<Result<(), Error>>(1);
    {
        let sender = sender.clone();
        std::thread::spawn(move || {
            let _ = index_tx.send(sender.index(
                &context::background(),
                Index {
                    folder: "F".into(),
                    ..Default::default()
                },
            ));
        });
    }
    sender.internal_close(go::errors::new("manual close"));
    let res = index_err.recv().unwrap();
    assert!(
        res == Err(ERR_CLOSED.clone()),
        "Index returned {res:?}, want {}",
        *ERR_CLOSED
    );
}
