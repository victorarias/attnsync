// Conversion of lib/model/queue.go.

use go::time::Time;
use parking_lot::Mutex;

pub(crate) struct JobQueue {
    pub(crate) mut_: Mutex<JobQueueState>,
}

/// The fields of `jobQueue` that Go guards with `mut`.
#[derive(Default)]
pub(crate) struct JobQueueState {
    pub(crate) progress: Vec<String>,
    pub(crate) queued: Vec<JobQueueEntry>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct JobQueueEntry {
    pub(crate) name: String,
    pub(crate) size: i64,
    pub(crate) modified: i64,
}

pub(crate) fn new_job_queue() -> JobQueue {
    JobQueue {
        mut_: Mutex::new(JobQueueState::default()),
    }
}

impl JobQueue {
    pub(crate) fn push(&self, file: &str, size: i64, modified: Time) {
        // The range of UnixNano covers a range of reasonable timestamps.
        self.mut_.lock().queued.push(JobQueueEntry {
            name: file.to_string(),
            size,
            modified: modified.unix_nano(),
        });
    }

    pub(crate) fn pop(&self) -> Option<String> {
        todo!("queue.go:jobQueue.Pop")
    }

    pub(crate) fn bring_to_front(&self, filename: &str) {
        let _ = filename;
        todo!("queue.go:jobQueue.BringToFront")
    }

    pub(crate) fn done(&self, file: &str) {
        let mut q = self.mut_.lock();
        if let Some(i) = q.progress.iter().position(|p| p == file) {
            q.progress.remove(i);
        }
    }

    /// Jobs returns a paginated list of file currently being pulled and files queued
    /// to be pulled. It also returns how many items were skipped.
    pub(crate) fn jobs(&self, page: i64, perpage: i64) -> (Vec<String>, Vec<String>, i64) {
        let _ = (page, perpage);
        todo!("queue.go:jobQueue.Jobs")
    }

    pub(crate) fn reset(&self) {
        let mut q = self.mut_.lock();
        q.progress = Vec::new();
        q.queued = Vec::new();
    }

    pub(crate) fn len_queued(&self) -> usize {
        self.mut_.lock().queued.len()
    }

    pub(crate) fn len_progress(&self) -> usize {
        self.mut_.lock().progress.len()
    }
}
