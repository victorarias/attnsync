// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

// Go reaches CoreServices through cgo; this declares the same C API by hand.
// Go's C helper EventStreamCreate (which sets context->info) is inlined in
// Stream::start.

use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char, c_void};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Once, OnceLock};

use go::errors::{self, Error, SyscallError};
use parking_lot::Mutex;

use crate::event_fsevents::FS_EVENTS_EVENT_IDS_WRAPPED;
use crate::watcher_fsevents::FSEvent;

type CFIndex = isize;
type CFAllocatorRef = *const c_void;
type CFStringRef = *const c_void;
type CFArrayRef = *const c_void;
type CFStringEncoding = u32;
type CFTimeInterval = f64;
type Boolean = u8;
type FSEventStreamRef = *mut c_void;
type ConstFSEventStreamRef = *const c_void;
type FSEventStreamEventId = u64;
type FSEventStreamCreateFlags = u32;
type FSEventStreamEventFlags = u32;
type DispatchQueueT = *mut c_void;

const K_CF_STRING_ENCODING_UTF8: CFStringEncoding = 0x0800_0100;
const K_FS_EVENT_STREAM_CREATE_FLAG_NO_DEFER: FSEventStreamCreateFlags = 0x0000_0002;
const K_FS_EVENT_STREAM_CREATE_FLAG_FILE_EVENTS: FSEventStreamCreateFlags = 0x0000_0010;

#[repr(C)]
struct FSEventStreamContext {
    version: CFIndex,
    info: *mut c_void,
    retain: Option<unsafe extern "C" fn(*const c_void) -> *const c_void>,
    release: Option<unsafe extern "C" fn(*const c_void)>,
    copy_description: Option<unsafe extern "C" fn(*const c_void) -> CFStringRef>,
}

type FSEventStreamCallback = extern "C" fn(
    ConstFSEventStreamRef,
    *mut c_void,
    usize,
    *mut c_void,
    *const FSEventStreamEventFlags,
    *const FSEventStreamEventId,
);

#[link(name = "CoreServices", kind = "framework")]
unsafe extern "C" {
    fn FSEventsGetCurrentEventId() -> FSEventStreamEventId;
    fn FSEventStreamCreate(
        allocator: CFAllocatorRef,
        callback: FSEventStreamCallback,
        context: *mut FSEventStreamContext,
        paths_to_watch: CFArrayRef,
        since_when: FSEventStreamEventId,
        latency: CFTimeInterval,
        flags: FSEventStreamCreateFlags,
    ) -> FSEventStreamRef;
    fn FSEventStreamSetDispatchQueue(stream_ref: FSEventStreamRef, q: DispatchQueueT);
    fn FSEventStreamStart(stream_ref: FSEventStreamRef) -> Boolean;
    fn FSEventStreamStop(stream_ref: FSEventStreamRef);
    fn FSEventStreamInvalidate(stream_ref: FSEventStreamRef);
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFAllocatorDefault: CFAllocatorRef;
    fn CFStringCreateWithCString(
        alloc: CFAllocatorRef,
        c_str: *const c_char,
        encoding: CFStringEncoding,
    ) -> CFStringRef;
    fn CFArrayCreate(
        allocator: CFAllocatorRef,
        values: *const *const c_void,
        num_values: CFIndex,
        call_backs: *const c_void,
    ) -> CFArrayRef;
}

// libdispatch, part of libSystem.
unsafe extern "C" {
    fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> DispatchQueueT;
}

/// Go's `var Prepare = sync.OnceFunc(...)`.
pub fn prepare() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| SINCE.store(unsafe { FSEventsGetCurrentEventId() }, Ordering::SeqCst));
}

// Default arguments for FSEventStreamCreate function.
const LATENCY: CFTimeInterval = 0.0;
const FLAGS: FSEventStreamCreateFlags =
    K_FS_EVENT_STREAM_CREATE_FLAG_FILE_EVENTS | K_FS_EVENT_STREAM_CREATE_FLAG_NO_DEFER;
static SINCE: AtomicU64 = AtomicU64::new(0);

/// A dispatch queue handle, shared by every stream.
struct Queue(DispatchQueueT);

// SAFETY: a dispatch queue may be used from any thread.
unsafe impl Send for Queue {}
unsafe impl Sync for Queue {}

/// global dispatch queue which all streams are registered with
fn queue() -> DispatchQueueT {
    static QUEUE: OnceLock<Queue> = OnceLock::new();
    QUEUE
        .get_or_init(|| {
            let name = c"com.github.rjeczalik.notify";
            // DISPATCH_QUEUE_SERIAL is NULL.
            Queue(unsafe { dispatch_queue_create(name.as_ptr(), std::ptr::null()) })
        })
        .0
}

// Errors returned when FSEvents functions fail.
static ERR_CREATE: LazyLock<Error> = LazyLock::new(|| {
    Error::from_value(SyscallError {
        syscall: "FSEventStreamCreate".to_string(),
        err: errors::new("NULL"),
    })
});
static ERR_START: LazyLock<Error> = LazyLock::new(|| {
    Error::from_value(SyscallError {
        syscall: "FSEventStreamStart".to_string(),
        err: errors::new("false"),
    })
});

extern "C" fn gostream(
    _: ConstFSEventStreamRef,
    info: *mut c_void,
    n: usize,
    paths: *mut c_void,
    flags: *const FSEventStreamEventFlags,
    ids: *const FSEventStreamEventId,
) {
    if n == 0 {
        return;
    }
    let Some(f) = STREAM_FUNCS.get(info as usize) else {
        return;
    };
    let paths = paths as *const *const c_char;
    let mut ev = Vec::with_capacity(n);
    for i in 0..n {
        // SAFETY: FSEvents passes n paths, flags and ids.
        let flags = unsafe { *flags.add(i) };
        if flags & FS_EVENTS_EVENT_IDS_WRAPPED.0 != 0 {
            SINCE.store(unsafe { FSEventsGetCurrentEventId() }, Ordering::SeqCst);
        } else {
            ev.push(FSEvent {
                path: unsafe { CStr::from_ptr(*paths.add(i)) }
                    .to_string_lossy()
                    .into_owned(),
                flags,
                id: unsafe { *ids.add(i) },
            });
        }
    }
    f(ev);
}

/// StreamFunc is a callback called when stream receives file events.
pub(crate) type StreamFunc = Arc<dyn Fn(Vec<FSEvent>) + Send + Sync>;

static STREAM_FUNCS: LazyLock<StreamFuncRegistry> = LazyLock::new(|| StreamFuncRegistry {
    mu: Mutex::new(StreamFuncs {
        m: HashMap::new(),
        i: 0,
    }),
});

struct StreamFuncRegistry {
    mu: Mutex<StreamFuncs>,
}

struct StreamFuncs {
    m: HashMap<usize, StreamFunc>,
    i: usize,
}

impl StreamFuncRegistry {
    fn get(&self, id: usize) -> Option<StreamFunc> {
        self.mu.lock().m.get(&id).cloned()
    }

    fn add(&self, f: StreamFunc) -> usize {
        let mut r = self.mu.lock();
        r.i += 1;
        let i = r.i;
        r.m.insert(i, f);
        i
    }

    fn delete(&self, id: usize) {
        self.mu.lock().m.remove(&id);
    }
}

/// An FSEventStreamRef; null is Go's `nilstream`.
struct StreamRef(FSEventStreamRef);

// SAFETY: the stream is only started and stopped under its Watch's lock.
unsafe impl Send for StreamRef {}

/// Stream represents a single watch-point which listens for events scheduled on the global dispatch queue.
pub(crate) struct Stream {
    path: String,
    ref_: StreamRef,
    info: usize,
}

/// NewStream creates a stream for given path, listening for file events and
/// calling fn upon receiving any.
pub(crate) fn new_stream(path: &str, f: StreamFunc) -> Stream {
    Stream {
        path: path.to_string(),
        ref_: StreamRef(std::ptr::null_mut()),
        info: STREAM_FUNCS.add(f),
    }
}

impl Stream {
    /// Start creates a FSEventStream for the given path and schedules on the global dispatch queue.
    /// It's a nop if the stream was already started.
    pub(crate) fn start(&mut self) -> Result<(), Error> {
        if !self.ref_.0.is_null() {
            return Ok(());
        }
        let cpath = CString::new(self.path.as_str()).map_err(|_| ERR_CREATE.clone())?;
        unsafe {
            let p = CFStringCreateWithCString(
                kCFAllocatorDefault,
                cpath.as_ptr(),
                K_CF_STRING_ENCODING_UTF8,
            );
            let path = CFArrayCreate(kCFAllocatorDefault, &p, 1, std::ptr::null());
            let mut ctx = FSEventStreamContext {
                version: 0,
                info: self.info as *mut c_void,
                retain: None,
                release: None,
                copy_description: None,
            };
            let r = FSEventStreamCreate(
                std::ptr::null(),
                gostream,
                &mut ctx,
                path,
                SINCE.load(Ordering::SeqCst),
                LATENCY,
                FLAGS,
            );
            if r.is_null() {
                return Err(ERR_CREATE.clone());
            }
            FSEventStreamSetDispatchQueue(r, queue());
            if FSEventStreamStart(r) == 0 {
                FSEventStreamInvalidate(r);
                return Err(ERR_START.clone());
            }
            self.ref_ = StreamRef(r);
        }
        Ok(())
    }

    /// Stop stops underlying FSEventStream and unregisters it from the global dispatch queue.
    pub(crate) fn stop(&mut self) {
        if self.ref_.0.is_null() {
            return;
        }
        unsafe {
            FSEventStreamStop(self.ref_.0);
            FSEventStreamInvalidate(self.ref_.0);
        }
        self.ref_ = StreamRef(std::ptr::null_mut());
        STREAM_FUNCS.delete(self.info);
    }
}
