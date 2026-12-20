// Conversion of lib/scanner/blockqueue.go.

use std::sync::Arc;

use fs::Filesystem;
use go::chan::{Receiver, Sender, select};
use go::context::Context;
use go::errors::{self, Error};
use go::sync::{Done, WaitGroup};
use protocol::{BlockInfo, FileInfo};

use crate::blocks::{Counter, blocks};
use crate::walk::{ScanResult, handle_error};

fn l() -> slogutil::Adapter {
    slogutil::adapter(None)
}

/// HashFile hashes the files and returns a list of blocks representing the file.
pub fn hash_file(
    ctx: &Context,
    fs: &dyn Filesystem,
    path: &str,
    block_size: i64,
    counter: Option<&dyn Counter>,
) -> Result<Vec<BlockInfo>, Error> {
    let fd = fs
        .open(path)
        .inspect_err(|err| l().debugln(&[&"open:", err]))?;
    go::defer!(let _ = fd.close());

    // Get the size and modtime of the file before we start hashing it.

    let fi = fd
        .stat()
        .inspect_err(|err| l().debugln(&[&"stat before:", err]))?;
    let size = fi.size();
    let mod_time = fi.mod_time();

    // Hash the file. This may take a while for large files.

    let blocks = blocks(ctx, &mut &*fd, block_size, size, counter)
        .inspect_err(|err| l().debugln(&[&"blocks:", err]))?;

    // Recheck the size and modtime again. If they differ, the file changed
    // while we were reading it and our hash results are invalid.

    let fi = fd
        .stat()
        .inspect_err(|err| l().debugln(&[&"stat after:", err]))?;
    if size != fi.size() || !mod_time.equal(&fi.mod_time()) {
        return Err(errors::new("file changed during hashing"));
    }

    Ok(blocks)
}

/// The parallel hasher reads FileInfo structures from the inbox, hashes the
/// file to populate the Blocks element and sends it to the outbox. A number of
/// workers are used in parallel. The outbox will become closed when the inbox
/// is closed and all items handled.
///
/// The outbox closes when the last holder of the hasher lets go of it: the
/// workers, then closeWhenDone.
struct ParallelHasher {
    fs: Arc<dyn Filesystem>,
    outbox: Sender<ScanResult>,
    inbox: Receiver<FileInfo>,
    counter: Option<Arc<dyn Counter>>,
    done: Option<Arc<Done>>,
    wg: WaitGroup,
}

pub(crate) fn new_parallel_hasher(
    ctx: &Context,
    fs: Arc<dyn Filesystem>,
    workers: i64,
    outbox: Sender<ScanResult>,
    inbox: Receiver<FileInfo>,
    counter: Option<Arc<dyn Counter>>,
    done: Option<Arc<Done>>,
) {
    let ph = Arc::new(ParallelHasher {
        fs,
        outbox,
        inbox,
        counter,
        done,
        wg: WaitGroup::new(),
    });

    ph.wg.add(workers);
    for _ in 0..workers {
        let ph = ph.clone();
        let ctx = ctx.clone();
        std::thread::Builder::new()
            .name("scanner hasher".into())
            .spawn(move || ph.hash_files(&ctx))
            .expect("spawning hasher");
    }

    std::thread::Builder::new()
        .name("scanner hasher closer".into())
        .spawn(move || ph.close_when_done())
        .expect("spawning hasher closer");
}

impl ParallelHasher {
    fn hash_files(&self, ctx: &Context) {
        go::defer!(self.wg.done());

        loop {
            select! {
                recv(self.inbox) -> f => {
                    let Ok(mut f) = f else {
                        return;
                    };

                    l().debugln(&[&"started hashing:", &f]);

                    if f.is_directory() || f.is_deleted() {
                        panic!("Bug. Asked to hash a directory or a deleted file.");
                    }

                    let blocks = match hash_file(ctx, &*self.fs, &f.name, f.block_size(), self.counter.as_deref()) {
                        Ok(blocks) => blocks,
                        Err(err) => {
                            handle_error(ctx, "hashing", &f.name, &err, &self.outbox);
                            continue;
                        }
                    };

                    f.blocks_hash = protocol::blocks_hash(&blocks);
                    f.blocks = blocks;

                    // The size we saw when initially deciding to hash the file
                    // might not have been the size it actually had when we hashed
                    // it. Update the size from the block list.

                    f.size = f.blocks.iter().map(|b| b.size).sum();

                    l().debugln(&[&"completed hashing:", &f]);
                    select! {
                        send(self.outbox, ScanResult { file: f, ..Default::default() }) -> _ => {}
                        recv(ctx.done()) -> _ => return,
                    }
                }
                recv(ctx.done()) -> _ => return,
            }
        }
    }

    fn close_when_done(&self) {
        self.wg.wait();
        // In case the hasher aborted on context, wait for filesystem
        // walking/progress routine to finish.
        for _ in self.inbox.iter() {}
        if let Some(done) = &self.done {
            done.close();
        }
        // Go's close(ph.outbox): this is the last holder of the hasher.
    }
}
