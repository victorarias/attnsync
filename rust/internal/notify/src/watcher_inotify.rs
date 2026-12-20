// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::collections::HashMap;
use std::ffi::{CString, c_void};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Weak};

use go::chan::{Receiver, Sender};
use go::errors::{self, Errno, Error};
use go::filepath;
use go::sync::WaitGroup;
use parking_lot::RwLock;

use crate::event::{ALL, CREATE, Event, Event_, REMOVE, RENAME, WRITE};
use crate::event_inotify::{
    IN_CREATE, IN_DELETE, IN_DELETE_SELF, IN_MODIFY, IN_MOVE_SELF, IN_MOVED_FROM, IN_MOVED_TO,
};
use crate::watcher::Watcher;
use crate::watchpoint::Chan;

const SIZEOF_INOTIFY_EVENT: usize = std::mem::size_of::<libc::inotify_event>();

/// eventBufferSize defines the size of the buffer given to read(2) function. One
/// should not depend on this value, since it was arbitrary chosen and may be
/// changed in the future.
const EVENT_BUFFER_SIZE: usize = 64 * (SIZEOF_INOTIFY_EVENT + libc::PATH_MAX as usize + 1);

/// consumersCount defines the number of consumers in producer-consumer based
/// implementation. Each consumer is run in a separate goroutine and has read
/// access to watched files map.
const CONSUMERS_COUNT: i64 = 2;

const INVALID_DESCRIPTOR: i32 = -1;

/// watched is a pair of file path and inotify mask used as a value in
/// watched files map.
struct Watched {
    path: String,
    mask: u32,
}

/// The last OS error as Go's `syscall.Errno`.
fn errno() -> Error {
    Error::from(std::io::Error::last_os_error())
}

fn is_eintr(err: &Error) -> bool {
    err.downcast_ref::<Errno>() == Some(&Errno(libc::EINTR))
}

/// inotify implements Watcher interface.
///
/// Go's embedded RWMutex is `m`'s lock; it also serializes lazyinit, Close
/// and the loop's shutdown. The descriptors are atomics written under it.
/// The epoll events and the read buffer are locals of epollinit and loop.
pub(crate) struct Inotify {
    m: RwLock<HashMap<i32, Watched>>, // watch descriptor to watched object
    fd: AtomicI32,                    // inotify file descriptor
    pipefd: [AtomicI32; 2],           // pipe's read and write descriptors
    epfd: AtomicI32,                  // epoll descriptor
    wg: WaitGroup,                    // wait group used to close main loop
    c: Chan,                          // event dispatcher channel
    this: Weak<Inotify>,              // for the goroutines lazyinit starts
}

/// NewWatcher creates new non-recursive inotify backed by inotify.
pub(crate) fn new_watcher(c: Chan) -> Arc<dyn Watcher> {
    Arc::new_cyclic(|this| Inotify {
        m: RwLock::new(HashMap::new()),
        fd: AtomicI32::new(INVALID_DESCRIPTOR),
        pipefd: [
            AtomicI32::new(INVALID_DESCRIPTOR),
            AtomicI32::new(INVALID_DESCRIPTOR),
        ],
        epfd: AtomicI32::new(INVALID_DESCRIPTOR),
        wg: WaitGroup::new(),
        c,
        this: this.clone(),
    })
}

/// Go's finalizer.
impl Drop for Inotify {
    fn drop(&mut self) {
        let _ = self.epollclose();
        let fd = self.fd.load(Ordering::SeqCst);
        if fd != INVALID_DESCRIPTOR {
            unsafe { libc::close(fd) };
        }
    }
}

impl Watcher for Inotify {
    /// Watch implements notify.watcher interface.
    fn watch(&self, path: &str, e: Event) -> Result<(), Error> {
        self.watch_(path, e)
    }

    /// Rewatch implements notify.watcher interface.
    fn rewatch(&self, path: &str, _: Event, newevent: Event) -> Result<(), Error> {
        self.watch_(path, newevent)
    }

    /// Unwatch implements notify.watcher interface. It looks for watch descriptor
    /// related to registered path and if found, calls inotify_rm_watch(2) function.
    /// This method is allowed to return EINVAL error when concurrently requested to
    /// delete identical path.
    fn unwatch(&self, path: &str) -> Result<(), Error> {
        let mut iwd = INVALID_DESCRIPTOR;
        {
            let m = self.m.read();
            for (&iwdkey, wd) in m.iter() {
                if wd.path == path {
                    iwd = iwdkey;
                    break;
                }
            }
        }
        if iwd == INVALID_DESCRIPTOR {
            return Err(errors::new(format!(
                "notify: path {path} is already watched"
            )));
        }
        let fd = self.fd.load(Ordering::SeqCst);
        remove_inotify_watch(fd, iwd)?;
        self.m.write().remove(&iwd);
        Ok(())
    }

    /// Close implements notify.watcher interface. It removes all existing watch
    /// descriptors and wakes up producer goroutine by sending data to the write end
    /// of the pipe. The function waits for a signal from producer which means that
    /// all operations on current monitoring instance are done.
    fn close(&self) -> Result<(), Error> {
        let mut m = self.m.write();
        let fd = self.fd.load(Ordering::SeqCst);
        if fd == INVALID_DESCRIPTOR {
            return Ok(());
        }
        let mut err = None;
        for &iwd in m.keys() {
            if let Err(e) = remove_inotify_watch(fd, iwd)
                && err.is_none()
            {
                err = Some(e);
            }
        }
        m.clear();
        let byte = [0u8];
        let n = unsafe {
            libc::write(
                self.pipefd[1].load(Ordering::SeqCst),
                byte.as_ptr().cast::<c_void>(),
                1,
            )
        };
        if n == -1 {
            let errwrite = errno();
            if err.is_none() {
                err = Some(errwrite);
            }
            drop(m);
        } else {
            drop(m);
            self.wg.wait();
        }
        err.map_or(Ok(()), Err)
    }
}

impl Inotify {
    /// Go's `watch` (named `watch_` beside the `Watch` method): adds a new
    /// watcher to the set of watched objects or modifies the existing
    /// one. If called for the first time, this function initializes inotify filesystem
    /// monitor and starts producer-consumers goroutines.
    fn watch_(&self, path: &str, e: Event) -> Result<(), Error> {
        if e & !(ALL | Event(libc::IN_ALL_EVENTS)) != Event(0) {
            return Err(errors::new("notify: unknown event"));
        }
        self.lazyinit()?;
        let cpath = CString::new(path).map_err(|_| Error::from_value(Errno(libc::EINVAL)))?;
        let iwd = unsafe {
            libc::inotify_add_watch(self.fd.load(Ordering::SeqCst), cpath.as_ptr(), encode(e))
        };
        if iwd == -1 {
            return Err(errno());
        }
        let mut m = self.m.write();
        match m.get_mut(&iwd) {
            None => {
                m.insert(
                    iwd,
                    Watched {
                        path: path.to_string(),
                        mask: e.0,
                    },
                );
            }
            Some(wd) => {
                wd.path = path.to_string();
                wd.mask = e.0;
            }
        }
        Ok(())
    }

    /// lazyinit sets up all required file descriptors and starts 1+consumersCount
    /// goroutines. The producer goroutine blocks until file-system notifications
    /// occur. Then, all events are read from system buffer and sent to consumer
    /// goroutines which construct valid notify events. This method uses
    /// Double-Checked Locking optimization.
    fn lazyinit(&self) -> Result<(), Error> {
        if self.fd.load(Ordering::SeqCst) == INVALID_DESCRIPTOR {
            let _m = self.m.write();
            if self.fd.load(Ordering::SeqCst) == INVALID_DESCRIPTOR {
                let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
                if fd == -1 {
                    return Err(errno());
                }
                self.fd.store(fd, Ordering::SeqCst);
                if let Err(err) = self.epollinit() {
                    let _ = self.epollclose(); // Ignore errors.
                    unsafe { libc::close(fd) };
                    self.fd.store(INVALID_DESCRIPTOR, Ordering::SeqCst);
                    return Err(err);
                }
                let this = self.this.upgrade().expect("inotify watcher in use");
                let (esch, esch_rx) = go::chan::bounded::<Vec<Event_>>(0);
                let looper = this.clone();
                std::thread::Builder::new()
                    .name("notify inotify loop".to_string())
                    .spawn(move || looper.loop_(esch))
                    .expect("notify: spawning the inotify loop");
                self.wg.add(CONSUMERS_COUNT);
                for _ in 0..CONSUMERS_COUNT {
                    let sender = this.clone();
                    let esch_rx = esch_rx.clone();
                    std::thread::Builder::new()
                        .name("notify inotify send".to_string())
                        .spawn(move || sender.send(esch_rx))
                        .expect("notify: spawning an inotify consumer");
                }
            }
        }
        Ok(())
    }

    /// epollinit opens an epoll file descriptor and creates a pipe which will be
    /// used to wake up the epoll_wait(2) function. Then, file descriptor associated
    /// with inotify event queue and the read end of the pipe are added to epoll set.
    /// Note that `fd` member must be set before this function is called.
    fn epollinit(&self) -> Result<(), Error> {
        let epfd = unsafe { libc::epoll_create1(0) };
        if epfd == -1 {
            return Err(errno());
        }
        self.epfd.store(epfd, Ordering::SeqCst);
        let mut pipefd = [INVALID_DESCRIPTOR; 2];
        if unsafe { libc::pipe(pipefd.as_mut_ptr()) } == -1 {
            return Err(errno());
        }
        self.pipefd[0].store(pipefd[0], Ordering::SeqCst);
        self.pipefd[1].store(pipefd[1], Ordering::SeqCst);
        let fd = self.fd.load(Ordering::SeqCst);
        let mut epes = [
            libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: fd as u64,
            },
            libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: pipefd[0] as u64,
            },
        ];
        if unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fd, &mut epes[0]) } == -1 {
            return Err(errno());
        }
        if unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, pipefd[0], &mut epes[1]) } == -1 {
            return Err(errno());
        }
        Ok(())
    }

    /// epollclose closes the file descriptor created by the call to epoll_create(2)
    /// and two file descriptors opened by pipe(2) function.
    fn epollclose(&self) -> Result<(), Error> {
        let mut err = None;
        let epfd = self.epfd.load(Ordering::SeqCst);
        if epfd != INVALID_DESCRIPTOR {
            if unsafe { libc::close(epfd) } == 0 {
                self.epfd.store(INVALID_DESCRIPTOR, Ordering::SeqCst);
            } else {
                err = Some(errno());
            }
        }
        for pfd in &self.pipefd {
            let fd = pfd.load(Ordering::SeqCst);
            if fd != INVALID_DESCRIPTOR {
                if unsafe { libc::close(fd) } == 0 {
                    pfd.store(INVALID_DESCRIPTOR, Ordering::SeqCst);
                } else if err.is_none() {
                    err = Some(errno());
                }
            }
        }
        err.map_or(Ok(()), Err)
    }

    /// Go's `loop` (a keyword in Rust): blocks until either inotify or pipe file
    /// descriptor is ready for I/O.
    /// All read operations triggered by filesystem notifications are forwarded to
    /// one of the event's consumers. If pipe fd became ready, loop function closes
    /// all file descriptors opened by lazyinit method and returns afterwards.
    fn loop_(&self, esch: Sender<Vec<Event_>>) {
        let mut buffer = vec![0u8; EVENT_BUFFER_SIZE]; // inotify event buffer
        let mut epes = [libc::epoll_event { events: 0, u64: 0 }];
        let fd = self.fd.load(Ordering::SeqCst);
        loop {
            let n = unsafe {
                libc::epoll_wait(self.epfd.load(Ordering::SeqCst), epes.as_mut_ptr(), 1, -1)
            };
            if n != -1 {
                let efd = epes[0].u64 as i32;
                if efd == fd {
                    let _ = esch.send(self.read(&mut buffer));
                    epes[0].u64 = 0;
                } else if efd == self.pipefd[0].load(Ordering::SeqCst) {
                    let _m = self.m.write();
                    if unsafe { libc::close(fd) } == -1 {
                        let err = errno();
                        if !is_eintr(&err) {
                            panic!("notify: close(2) error {err}");
                        }
                    }
                    self.fd.store(INVALID_DESCRIPTOR, Ordering::SeqCst);
                    if let Err(err) = self.epollclose()
                        && !is_eintr(&err)
                    {
                        panic!("notify: epollclose error {err}");
                    }
                    drop(esch); // close(esch)
                    return;
                }
            } else {
                let err = errno();
                if is_eintr(&err) {
                    continue;
                }
                // We should never reach this line.
                panic!("notify: epoll_wait(2) error {err}");
            }
        }
    }

    /// read reads events from an inotify file descriptor. It does not handle errors
    /// returned from read(2) function since they are not critical to watcher logic.
    fn read(&self, buffer: &mut [u8]) -> Vec<Event_> {
        let mut es = Vec::new();
        let n = unsafe {
            libc::read(
                self.fd.load(Ordering::SeqCst),
                buffer.as_mut_ptr().cast::<c_void>(),
                buffer.len(),
            )
        };
        if n < 0 || (n as usize) < SIZEOF_INOTIFY_EVENT {
            return es;
        }
        let nmin = n as usize - SIZEOF_INOTIFY_EVENT;
        let mut pos = 0;
        while pos <= nmin {
            let sys = unsafe {
                std::ptr::read_unaligned(buffer.as_ptr().add(pos).cast::<libc::inotify_event>())
            };
            pos += SIZEOF_INOTIFY_EVENT;
            let mut path = String::new();
            if sys.len > 0 {
                let endpos = pos + sys.len as usize;
                let name = &buffer[pos..endpos];
                let end = name.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                path = String::from_utf8_lossy(&name[..end]).into_owned();
                pos = endpos;
            }
            es.push(Event_ {
                sys: libc::inotify_event {
                    wd: sys.wd,
                    mask: sys.mask,
                    cookie: sys.cookie,
                    len: 0,
                },
                path,
                event: Event(0),
            });
        }
        es
    }

    /// send is a consumer function which sends events to event dispatcher channel.
    /// It is run in a separate goroutine in order to not block loop method when
    /// possibly expensive write operations are performed on inotify map.
    fn send(&self, esch: Receiver<Vec<Event_>>) {
        for es in esch.iter() {
            for e in self.transform(es).into_iter().flatten() {
                let _ = self.c.send(Arc::new(e));
            }
        }
        self.wg.done();
    }

    /// transform prepares events read from inotify file descriptor for sending to
    /// user. It removes invalid events and these which are no longer present in
    /// inotify map. This method may also split one raw event into two different ones
    /// when system-dependent result is required.
    fn transform(&self, es: Vec<Event_>) -> Vec<Option<Event_>> {
        let mut es: Vec<Option<Event_>> = es.into_iter().map(Some).collect();
        let mut multi = Vec::new();
        let m = self.m.read();
        for slot in es.iter_mut() {
            let Some(e) = slot.as_mut() else { continue };
            if e.sys.mask & (libc::IN_IGNORED | libc::IN_Q_OVERFLOW) != 0 {
                *slot = None;
                continue;
            }
            let wd = match m.get(&e.sys.wd) {
                Some(wd) if e.sys.mask & encode(Event(wd.mask)) != 0 => wd,
                _ => {
                    *slot = None;
                    continue;
                }
            };
            if e.path.is_empty() {
                e.path = wd.path.clone();
            } else {
                e.path = filepath::join(&[wd.path.as_str(), e.path.as_str()]);
            }
            multi.push(decode(Event(wd.mask), e));
            if e.event == Event(0) {
                *slot = None;
            }
        }
        drop(m);
        es.extend(multi);
        es
    }
}

/// encode converts notify system-independent events to valid inotify mask
/// which can be passed to inotify_add_watch(2) function.
fn encode(mut e: Event) -> u32 {
    if e & CREATE != Event(0) {
        e = (e ^ CREATE) | IN_CREATE | IN_MOVED_TO;
    }
    if e & REMOVE != Event(0) {
        e = (e ^ REMOVE) | IN_DELETE | IN_DELETE_SELF;
    }
    if e & WRITE != Event(0) {
        e = (e ^ WRITE) | IN_MODIFY;
    }
    if e & RENAME != Event(0) {
        e = (e ^ RENAME) | IN_MOVED_FROM | IN_MOVE_SELF;
    }
    e.0
}

/// decode uses internally stored mask to distinguish whether system-independent
/// or system-dependent event is requested. The first one is created by modifying
/// `e` argument. decode method sets e.event value to 0 when an event should be
/// skipped. System-dependent event is set as the function's return value which
/// can be nil when the event should not be passed on.
fn decode(mask: Event, e: &mut Event_) -> Option<Event_> {
    let mut syse = None;
    let sysmask = mask.0 & e.sys.mask;
    if sysmask != 0 {
        syse = Some(Event_ {
            sys: libc::inotify_event {
                wd: e.sys.wd,
                mask: e.sys.mask,
                cookie: e.sys.cookie,
                len: 0,
            },
            event: Event(sysmask),
            path: e.path.clone(),
        });
    }
    let imask = encode(mask);
    e.event = if mask & CREATE != Event(0) && imask & (IN_CREATE | IN_MOVED_TO).0 & e.sys.mask != 0
    {
        CREATE
    } else if mask & REMOVE != Event(0) && imask & (IN_DELETE | IN_DELETE_SELF).0 & e.sys.mask != 0
    {
        REMOVE
    } else if mask & WRITE != Event(0) && imask & IN_MODIFY.0 & e.sys.mask != 0 {
        WRITE
    } else if mask & RENAME != Event(0)
        && imask & (IN_MOVED_FROM | IN_MOVE_SELF).0 & e.sys.mask != 0
    {
        RENAME
    } else {
        Event(0)
    };
    syse
}

/// if path was removed, notify already removed the watch and returns EINVAL error
fn remove_inotify_watch(fd: i32, iwd: i32) -> Result<(), Error> {
    if unsafe { libc::inotify_rm_watch(fd, iwd) } == -1 {
        let err = errno();
        if err.downcast_ref::<Errno>() != Some(&Errno(libc::EINVAL)) {
            return Err(err);
        }
    }
    Ok(())
}
