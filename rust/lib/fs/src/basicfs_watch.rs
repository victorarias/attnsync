// Conversion of lib/fs/basicfs_watch.go.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use go::chan::{self, Receiver, Sender, select};
use go::context::Context;
use go::errors::Error;
use notify::EventInfo;

use crate::basicfs::BasicFilesystem;
use crate::basicfs_watch_errors::reached_max_user_watches;
use crate::basicfs_watch_eventtypes::{PERM_EVENT_MASK, RM_EVENT_MASK, SUB_EVENT_MASK};
use crate::filesystem::{Event, EventType, Filesystem, Matcher, NON_REMOVE, REMOVE};
use crate::logger::logger;

/// Notify does not block on sending to channel, so the channel must be buffered.
/// The actual number is magic.
/// Not meant to be changed, but must be changeable for tests
pub(crate) static BACKEND_BUFFER: AtomicUsize = AtomicUsize::new(500);

pub(crate) fn prepare_watch() {
    notify::prepare();
}

pub(crate) type NotifyChan = (Sender<Arc<dyn EventInfo>>, Receiver<Arc<dyn EventInfo>>);

impl BasicFilesystem {
    pub(crate) fn watch(
        &self,
        name: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        let (watch_path, roots) = self.watch_paths(name)?;

        let (out_tx, out_rx) = chan::bounded::<Event>(0);
        let backend_buffer = BACKEND_BUFFER.load(Ordering::Relaxed);
        let backend_chan: NotifyChan = chan::bounded(backend_buffer);

        let mut event_mask = SUB_EVENT_MASK;
        if !ignore_perms {
            event_mask |= PERM_EVENT_MASK;
        }

        // Go also skips names that are not valid UTF-8; a Rust `&str` always is.
        let f = self
            .self_
            .upgrade()
            .expect("BasicFilesystem outside its Arc");
        let (filter_fs, filter_roots, filter_ignore) = (f.clone(), roots.clone(), ignore.clone());
        let abs_should_ignore = move |abs_path: &str| -> bool {
            match filter_fs.unrooted_checked(abs_path, &filter_roots) {
                Err(_) => true,
                Ok(rel) => filter_ignore.match_(&rel).can_skip_dir(),
            }
        };
        if let Err(err) = notify::watch_with_filter(
            &watch_path,
            &backend_chan.0,
            Some(&abs_should_ignore),
            &[event_mask],
        ) {
            notify::stop(&backend_chan.0);
            let mut err = err;
            if reached_max_user_watches(&err) {
                err = go::errors::new(
                    "failed to set up inotify handler. Please increase inotify limits, see https://docs.syncthing.net/users/faq.html#inotify-limits",
                );
            }
            return Err(err);
        }

        let (err_tx, err_rx) = chan::bounded::<Error>(0);
        let ctx = ctx.clone();
        let name = name.to_string();
        std::thread::Builder::new()
            .name("fs-watchLoop".to_string())
            .spawn(move || {
                f.watch_loop(
                    &ctx,
                    &name,
                    &roots,
                    backend_chan,
                    backend_buffer,
                    out_tx,
                    err_tx,
                    ignore,
                );
            })
            .expect("spawn watch loop");

        Ok((out_rx, err_rx))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn watch_loop(
        &self,
        ctx: &Context,
        name: &str,
        roots: &[String],
        backend_chan: NotifyChan,
        backend_buffer: usize,
        out_chan: Sender<Event>,
        err_chan: Sender<Error>,
        ignore: Arc<dyn Matcher>,
    ) {
        let (backend_tx, backend_rx) = backend_chan;
        let l = || slogutil::adapter(Some(&logger(self)));
        loop {
            // Detect channel overflow
            if backend_rx.len() == backend_buffer {
                while backend_rx.try_recv().is_ok() {}
                // When next scheduling a scan, do it on the entire folder as events have been lost.
                let _ = out_chan.send(Event {
                    name: name.to_string(),
                    type_: NON_REMOVE,
                });
                l().debugln(&[
                    &self.type_(),
                    &self.uri(),
                    &"Watch: Event overflow, send \".\"",
                ]);
            }

            select! {
                recv(backend_rx) -> ev => {
                    let Ok(ev) = ev else {
                        // The backend never closes the channel; Go would
                        // block here forever. Wait for cancellation.
                        let _ = ctx.done().recv();
                        notify::stop(&backend_tx);
                        return;
                    };
                    let ev_path = ev.path();

                    let rel_path = match self.unrooted_checked(ev_path, roots) {
                        Ok(rel_path) => rel_path,
                        Err(err) => {
                            let err = Error::from_value(err);
                            select! {
                                send(err_chan, err.clone()) -> _ => {
                                    l().debugln(&[&self.type_(), &self.uri(), &"Watch: Sending error", &err]);
                                }
                                recv(ctx.done()) -> _ => {}
                            }
                            notify::stop(&backend_tx);
                            l().debugln(&[&self.type_(), &self.uri(), &"Watch: Stopped due to", &err]);
                            return;
                        }
                    };

                    if ignore.match_(&rel_path).is_ignored() {
                        l().debugln(&[&self.type_(), &self.uri(), &"Watch: Ignoring", &rel_path]);
                        continue;
                    }
                    let ev_type = self.event_type(ev.event());
                    select! {
                        send(out_chan, Event { name: rel_path.clone(), type_: ev_type }) -> _ => {
                            l().debugln(&[&self.type_(), &self.uri(), &"Watch: Sending", &rel_path, &ev_type]);
                        }
                        recv(ctx.done()) -> _ => {
                            notify::stop(&backend_tx);
                            l().debugln(&[&self.type_(), &self.uri(), &"Watch: Stopped"]);
                            return;
                        }
                    }
                }
                recv(ctx.done()) -> _ => {
                    notify::stop(&backend_tx);
                    l().debugln(&[&self.type_(), &self.uri(), &"Watch: Stopped"]);
                    return;
                }
            }
        }
    }

    fn event_type(&self, notify_type: notify::Event) -> EventType {
        if (notify_type & RM_EVENT_MASK).0 != 0 {
            return REMOVE;
        }
        NON_REMOVE
    }
}
