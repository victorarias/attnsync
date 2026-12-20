//! Go's `context`: cancellation trees with deadlines and `AfterFunc`.
//!
//! A [Context] is cheap to clone. Values (`context.WithValue`) are not
//! supported; nothing in the engine uses them.

use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

use crossbeam_channel::Receiver;

use crate::errors::{self, Error};
use crate::sync::Done;
use crate::time::Timer;

/// `context.Canceled`.
pub static CANCELED: LazyLock<Error> = LazyLock::new(|| errors::new("context canceled"));
/// `context.DeadlineExceeded`.
pub static DEADLINE_EXCEEDED: LazyLock<Error> =
    LazyLock::new(|| errors::new("context deadline exceeded"));

static NEVER: LazyLock<Receiver<Infallible>> = LazyLock::new(crossbeam_channel::never);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Go's `context.Context`.
#[derive(Clone)]
pub struct Context(Arc<Node>);

enum Node {
    Background,
    Todo,
    Cancel(Box<CancelCtx>),
    WithoutCancel,
}

struct CancelCtx {
    id: u64,
    /// The cancelable ancestor this context is registered with.
    parent: Option<Weak<Node>>,
    deadline: Option<Instant>,
    done: Done,
    state: Mutex<CancelState>,
}

#[derive(Default)]
struct CancelState {
    err: Option<Error>,
    children: HashMap<u64, Arc<Node>>,
    after_funcs: HashMap<u64, Arc<AfterFuncInner>>,
    timer: Option<Timer>,
}

type AfterFn = Box<dyn FnOnce() + Send>;

struct AfterFuncInner {
    f: Mutex<Option<AfterFn>>,
}

impl AfterFuncInner {
    fn take(&self) -> Option<AfterFn> {
        self.f.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

/// Go's `context.Background()`.
pub fn background() -> Context {
    static BG: LazyLock<Context> = LazyLock::new(|| Context(Arc::new(Node::Background)));
    BG.clone()
}

/// Go's `context.TODO()`.
pub fn todo() -> Context {
    static TODO: LazyLock<Context> = LazyLock::new(|| Context(Arc::new(Node::Todo)));
    TODO.clone()
}

impl Context {
    /// Go's `ctx.Done()`; never ready for a context that cannot be canceled.
    pub fn done(&self) -> &Receiver<Infallible> {
        match &*self.0 {
            Node::Cancel(c) => c.done.chan(),
            _ => &NEVER,
        }
    }

    /// Go's `ctx.Err()`: `None` until done, then [CANCELED] or
    /// [DEADLINE_EXCEEDED].
    pub fn err(&self) -> Option<Error> {
        match &*self.0 {
            Node::Cancel(c) => c.lock().err.clone(),
            _ => None,
        }
    }

    /// Go's `ctx.Deadline()`.
    pub fn deadline(&self) -> Option<Instant> {
        match &*self.0 {
            Node::Cancel(c) => c.deadline,
            _ => None,
        }
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.0 {
            Node::Background => f.write_str("context.Background"),
            Node::Todo => f.write_str("context.TODO"),
            Node::WithoutCancel => f.write_str("context.WithoutCancel"),
            Node::Cancel(c) => write!(f, "context.WithCancel(err: {:?})", c.lock().err),
        }
    }
}

impl CancelCtx {
    fn lock(&self) -> std::sync::MutexGuard<'_, CancelState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Cancels `node` and its descendants with `err`, runs its after-funcs.
fn cancel_node(node: &Arc<Node>, remove_from_parent: bool, err: &Error) {
    let Node::Cancel(c) = &**node else { return };
    let (children, after_funcs, timer) = {
        let mut st = c.lock();
        if st.err.is_some() {
            return;
        }
        st.err = Some(err.clone());
        (
            std::mem::take(&mut st.children),
            std::mem::take(&mut st.after_funcs),
            st.timer.take(),
        )
    };
    c.done.close();
    if let Some(t) = timer {
        t.stop();
    }
    for child in children.values() {
        cancel_node(child, false, err);
    }
    for af in after_funcs.values() {
        if let Some(f) = af.take() {
            std::thread::Builder::new()
                .name("context.AfterFunc".to_string())
                .spawn(f)
                .expect("spawning a thread");
        }
    }
    if remove_from_parent
        && let Some(Node::Cancel(p)) = c.parent.as_ref().and_then(Weak::upgrade).as_deref()
    {
        p.lock().children.remove(&c.id);
    }
}

/// Go's `context.CancelFunc`.
#[derive(Clone)]
pub struct CancelFunc(Arc<Node>);

impl CancelFunc {
    /// Cancels the context; later calls do nothing.
    pub fn cancel(&self) {
        cancel_node(&self.0, true, &CANCELED);
    }
}

impl fmt::Debug for CancelFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("context.CancelFunc")
    }
}

fn new_cancel_ctx(parent: &Context, deadline: Option<Instant>) -> Arc<Node> {
    let registered_parent = match &*parent.0 {
        Node::Cancel(_) => Some(parent.0.clone()),
        _ => None,
    };
    let node = Arc::new(Node::Cancel(Box::new(CancelCtx {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        parent: registered_parent.as_ref().map(Arc::downgrade),
        // A context without a deadline of its own reports its parent's.
        deadline: deadline.or(parent.deadline()),
        done: Done::new(),
        state: Mutex::new(CancelState::default()),
    })));
    if let Some(p) = registered_parent {
        let Node::Cancel(pc) = &*p else {
            unreachable!()
        };
        let parent_err = {
            let mut st = pc.lock();
            match &st.err {
                Some(err) => Some(err.clone()),
                None => {
                    let Node::Cancel(c) = &*node else {
                        unreachable!()
                    };
                    st.children.insert(c.id, node.clone());
                    None
                }
            }
        };
        if let Some(err) = parent_err {
            cancel_node(&node, false, &err);
        }
    }
    node
}

/// Go's `context.WithCancel(parent)`.
pub fn with_cancel(parent: &Context) -> (Context, CancelFunc) {
    let node = new_cancel_ctx(parent, None);
    (Context(node.clone()), CancelFunc(node))
}

/// Go's `context.WithDeadline(parent, d)`.
pub fn with_deadline(parent: &Context, deadline: Instant) -> (Context, CancelFunc) {
    if parent.deadline().is_some_and(|cur| cur < deadline) {
        return with_cancel(parent);
    }
    let node = new_cancel_ctx(parent, Some(deadline));
    let now = Instant::now();
    if deadline <= now {
        cancel_node(&node, true, &DEADLINE_EXCEEDED);
        return (Context(node.clone()), CancelFunc(node));
    }
    let weak = Arc::downgrade(&node);
    let timer = crate::time::after_func(deadline - now, move || {
        if let Some(n) = weak.upgrade() {
            cancel_node(&n, true, &DEADLINE_EXCEEDED);
        }
    });
    let Node::Cancel(c) = &*node else {
        unreachable!()
    };
    let mut st = c.lock();
    if st.err.is_none() {
        st.timer = Some(timer);
    } else {
        timer.stop();
    }
    drop(st);
    (Context(node.clone()), CancelFunc(node))
}

/// Go's `context.WithTimeout(parent, d)`.
pub fn with_timeout(parent: &Context, timeout: Duration) -> (Context, CancelFunc) {
    let deadline = Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(1 << 32));
    with_deadline(parent, deadline)
}

/// Go's `context.WithoutCancel(parent)`: never done, whatever the parent does.
pub fn without_cancel(_parent: &Context) -> Context {
    Context(Arc::new(Node::WithoutCancel))
}

/// The stop function `context.AfterFunc` returns.
pub struct AfterFuncStop {
    inner: Arc<AfterFuncInner>,
    registered: Option<(Weak<Node>, u64)>,
}

impl AfterFuncStop {
    /// Go's `stop()`: true if this call kept `f` from running.
    pub fn stop(&self) -> bool {
        let stopped = self.inner.take().is_some();
        if stopped
            && let Some((node, id)) = &self.registered
            && let Some(Node::Cancel(c)) = node.upgrade().as_deref()
        {
            c.lock().after_funcs.remove(id);
        }
        stopped
    }
}

impl fmt::Debug for AfterFuncStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("context.AfterFunc stop")
    }
}

/// Go's `context.AfterFunc(ctx, f)`: runs `f` on its own thread once `ctx` is
/// done (at once if it already is).
pub fn after_func(ctx: &Context, f: impl FnOnce() + Send + 'static) -> AfterFuncStop {
    let inner = Arc::new(AfterFuncInner {
        f: Mutex::new(Some(Box::new(f))),
    });
    let Node::Cancel(c) = &*ctx.0 else {
        return AfterFuncStop {
            inner,
            registered: None,
        };
    };
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let already_done = {
        let mut st = c.lock();
        if st.err.is_some() {
            true
        } else {
            st.after_funcs.insert(id, inner.clone());
            false
        }
    };
    if already_done {
        if let Some(f) = inner.take() {
            std::thread::Builder::new()
                .name("context.AfterFunc".to_string())
                .spawn(f)
                .expect("spawning a thread");
        }
        return AfterFuncStop {
            inner,
            registered: None,
        };
    }
    AfterFuncStop {
        inner,
        registered: Some((Arc::downgrade(&ctx.0), id)),
    }
}
