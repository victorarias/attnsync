// Conversion of lib/model/indexhandler_test.go (package model_test).
//
// Go's `io.Pipe` and `testutil.NoopCloser` have no shared Rust version
// (protocol's copies are private to its tests), so this file has its own:
// the pipe is buffered, which Go's is not; the test only needs the bytes
// written on one end to arrive on the other.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use go::errors::{self, Error};
use parking_lot::{Condvar, Mutex};
use protocol::{BlockInfo, ClusterConfig, FileInfo, Index, IndexUpdate};

use crate::new_file_info_batch;

#[test]
fn test_indexhandler_concurrency() {
    // Verify that sending a lot of index update messages using the
    // FileInfoBatch works and doesn't trigger the race detector.
    let (ctx, cancel) = go::context::with_cancel(&go::context::background());
    go::defer!(cancel.cancel());

    let (ar, aw) = pipe();
    let (br, bw) = pipe();
    let ci = Arc::new(protocol::mocks::ConnectionInfo::default());

    let m1 = Arc::new(crate::mocks::Model::default());
    let c1 = protocol::new_connection(
        protocol::EMPTY_DEVICE_ID,
        Box::new(ar),
        Box::new(bw),
        Box::new(NoopCloser),
        m1,
        ci.clone(),
        protocol::COMPRESSION_NEVER,
        protocol::new_key_generator(),
        &[],
    );
    c1.start();
    let c1d = c1.clone();
    go::defer!(c1d.close(errors::EOF.clone()));

    let m2 = Arc::new(crate::mocks::Model::default());
    let c2 = protocol::new_connection(
        protocol::EMPTY_DEVICE_ID,
        Box::new(br),
        Box::new(aw),
        Box::new(NoopCloser),
        m2.clone(),
        ci,
        protocol::COMPRESSION_NEVER,
        protocol::new_key_generator(),
        &[],
    );
    c2.start();
    let c2d = c2.clone();
    go::defer!(c2d.close(errors::EOF.clone()));

    let foo = ClusterConfig {
        folders: vec![protocol::Folder {
            id: "foo".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    c1.cluster_config(foo.clone(), &HashMap::new());
    c2.cluster_config(foo, &HashMap::new());
    let _ = c1.index(
        &ctx,
        Index {
            folder: "foo".to_string(),
            ..Default::default()
        },
    );
    let _ = c2.index(
        &ctx,
        Index {
            folder: "foo".to_string(),
            ..Default::default()
        },
    );

    const MSGS: i64 = 500;
    const FILES: i64 = 1000;

    let recvd_entries = Arc::new(AtomicI64::new(0));
    let recvd_batches = Arc::new(AtomicI64::new(0));
    let errors_seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let wg = go::sync::WaitGroup::new();
    {
        let recvd_entries = recvd_entries.clone();
        let recvd_batches = recvd_batches.clone();
        let errors_seen = errors_seen.clone();
        let wg = wg.clone();
        m2.index_update_calls(move |(_, idx_up)| {
            let batch = recvd_batches.load(Ordering::SeqCst);
            for j in 0..FILES {
                let n = &idx_up.files[j as usize].name;
                if *n != format!("f{batch}-{j}") {
                    errors_seen.lock().push(format!("wrong filename {n}"));
                }
                recvd_entries.fetch_add(1, Ordering::SeqCst);
            }
            recvd_batches.fetch_add(1, Ordering::SeqCst);
            wg.done();
            Ok(())
        });
    }

    let c1b = c1.clone();
    let ctxb = ctx.clone();
    let mut b1 = new_file_info_batch(Some(Box::new(move |fs: &[FileInfo]| {
        c1b.index_update(
            &ctxb,
            IndexUpdate {
                folder: "foo".to_string(),
                files: fs.to_vec(),
                ..Default::default()
            },
        )
    })));
    let mut sent_entries = 0;
    for i in 0..MSGS {
        for j in 0..FILES {
            b1.append(FileInfo {
                name: format!("f{i}-{j}"),
                blocks: vec![BlockInfo {
                    hash: vec![0; 32],
                    ..Default::default()
                }],
                ..Default::default()
            });
            sent_entries += 1;
        }
        wg.add(1);
        if let Err(err) = b1.flush() {
            panic!("{err}");
        }
    }

    // Every sent IndexUpdate should be matched by a corresponding index
    // message on the other side. Use the waitgroup to wait for this to
    // complete, as otherwise the Close below can race with the last
    // outgoing index message and the count between sent and received is
    // wrong.
    wg.wait();

    c1.close(errors::EOF.clone());
    c2.close(errors::EOF.clone());
    let _ = c1.closed().recv();
    let _ = c2.closed().recv();

    let errs = errors_seen.lock().clone();
    assert!(errs.is_empty(), "{errs:?}");
    let recvd = recvd_entries.load(Ordering::SeqCst);
    assert_eq!(
        recvd, sent_entries,
        "didn't receive all expected messages {recvd} {sent_entries}"
    );
}

/// Go's `testutil.NoopCloser`.
struct NoopCloser;

impl protocol::Closer for NoopCloser {
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Go's `io.Pipe`, buffered (see the file comment).
fn pipe() -> (PipeReader, PipeWriter) {
    let p = Arc::new(Pipe {
        st: Mutex::new(PipeState::default()),
        cv: Condvar::new(),
    });
    (PipeReader(p.clone()), PipeWriter(p))
}

struct Pipe {
    st: Mutex<PipeState>,
    cv: Condvar,
}

#[derive(Default)]
struct PipeState {
    buf: VecDeque<u8>,
}

struct PipeReader(Arc<Pipe>);

struct PipeWriter(Arc<Pipe>);

impl Read for PipeReader {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        let mut st = self.0.st.lock();
        while st.buf.is_empty() {
            self.0.cv.wait(&mut st);
        }
        let n = p.len().min(st.buf.len());
        for (dst, src) in p.iter_mut().zip(st.buf.drain(..n)) {
            *dst = src;
        }
        Ok(n)
    }
}

impl Write for PipeWriter {
    fn write(&mut self, p: &[u8]) -> io::Result<usize> {
        self.0.st.lock().buf.extend(p);
        self.0.cv.notify_all();
        Ok(p.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
