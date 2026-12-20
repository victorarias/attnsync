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
        let mut q = self.mut_.lock();

        if q.queued.is_empty() {
            return None;
        }

        let f = q.queued.remove(0).name;
        q.progress.push(f.clone());

        Some(f)
    }

    pub(crate) fn bring_to_front(&self, filename: &str) {
        let mut q = self.mut_.lock();

        if let Some(i) = q.queued.iter().position(|cur| cur.name == filename)
            && i > 0
        {
            // Shift the elements before the selected element one step to
            // the right, overwriting the selected element, and put the
            // selected element at the front
            q.queued[..=i].rotate_right(1);
        }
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
        let q = self.mut_.lock();

        let mut to_skip = (page - 1) * perpage;
        let plen = q.progress.len() as i64;
        let qlen = q.queued.len() as i64;

        let tot = plen + qlen;
        if tot <= to_skip {
            return (Vec::new(), Vec::new(), tot);
        }

        if plen >= to_skip + perpage {
            let progress = q.progress[to_skip as usize..(to_skip + perpage) as usize].to_vec();
            return (progress, Vec::new(), to_skip);
        }

        let mut progress = Vec::new();
        if plen > to_skip {
            progress = q.progress[to_skip as usize..plen as usize].to_vec();
            to_skip = 0;
        } else {
            to_skip -= plen;
        }

        let n = if qlen - to_skip < perpage - progress.len() as i64 {
            qlen - to_skip
        } else {
            perpage - progress.len() as i64
        };
        let queued: Vec<String> = (0..n)
            .map(|i| q.queued[(i + to_skip) as usize].name.clone())
            .collect();

        (progress, queued, (page - 1) * perpage)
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
