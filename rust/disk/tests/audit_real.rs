//! The hourly audit on the host's own filesystem and watcher: it names what the system did
//! not report, and never what was only just written.
#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the test is the people who write on the real disk"
)]

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant, Random, RealClock};
use attnsync_disk::{
    Disk, FolderConfig, FolderStatus, IgnoreList, LocalFolder, RealDisk, TrashConfig, Unnoticed,
    Watch,
};
use attnsync_kernel::MachineTag;
use attnsync_store::Role;
use tempfile::TempDir;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const HOUR: Duration = Duration::from_secs(60 * 60);
const ROUNDS: usize = 40;
const FOLDERS: usize = 40;
/// What the people do in one round. It takes longer than the scan.
const SAVES: usize = 300;
/// Far past the slowest round, so that one that hangs says where.
const TRIPWIRE: Duration = Duration::from_secs(60);

/// The real clock, and the test can move it on.
#[derive(Clone)]
struct Jumps(watch::Sender<Duration>);

impl Clock for Jumps {
    fn now(&self) -> SystemTime {
        RealClock.now()
    }

    fn instant(&self) -> Instant {
        RealClock.instant() + *self.0.borrow()
    }

    async fn sleep_until(&self, deadline: Instant) {
        let mut ahead = self.0.subscribe();
        loop {
            let real = deadline - *ahead.borrow_and_update();
            tokio::select! {
                () = RealClock.sleep_until(real) => return,
                _ = ahead.changed() => {}
            }
        }
    }
}

/// People save files: in place, through a new name, and some that are soon gone.
fn save(root: &Path, n: usize) {
    let dir = root.join(format!("d{}", n * 7 % FOLDERS));
    let content = format!("{n}");
    match n % 4 {
        0 | 1 => std::fs::write(dir.join("a.md"), content).unwrap(),
        2 => {
            std::fs::write(dir.join("new"), content).unwrap();
            std::fs::rename(dir.join("new"), dir.join("b.md")).unwrap();
        }
        _ => {
            std::fs::write(dir.join("c.md"), content).unwrap();
            std::fs::remove_file(dir.join("c.md")).unwrap();
        }
    }
}

/// Changes a file so that the watcher does not hear of it before the handle is closed.
/// Linux reports it only for the folder of the name that was opened, which is outside, and
/// macOS only at the close.
fn change_unheard(outside: &Path, n: usize) -> File {
    let mut file = OpenOptions::new().append(true).open(outside).unwrap();
    write!(file, "{n}").unwrap();
    file
}

#[tokio::test]
async fn an_audit_names_what_nobody_reported_and_nothing_else() {
    let tmp = TempDir::new().unwrap();
    let base = std::fs::canonicalize(tmp.path()).unwrap();
    let root = base.join("folder");
    std::fs::create_dir_all(root.join(".attn")).unwrap();
    std::fs::write(root.join(".attn/marker"), "").unwrap();
    for n in 0..FOLDERS {
        std::fs::create_dir(root.join(format!("d{n}"))).unwrap();
    }
    std::fs::create_dir(root.join("quiet")).unwrap();
    std::fs::write(root.join("quiet/plan.md"), "").unwrap();
    let outside = base.join("another name");
    std::fs::hard_link(root.join("quiet/plan.md"), &outside).unwrap();

    let clock = Jumps(watch::Sender::new(Duration::ZERO));
    let tracker = TaskTracker::new();
    let folder = LocalFolder::open(
        RealDisk::new(),
        clock.clone(),
        FolderConfig {
            root: root.clone(),
            marker: ".attn/marker".into(),
            database: base.join("folder.sqlite"),
            trash: TrashConfig::new(base.join("trash")),
            ignores: IgnoreList::empty(),
            machine: MachineTag::parse("here").unwrap(),
            initial_role: Role::Home,
            random: Random::system(),
        },
        &tracker,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    folder.wait_scan_current().await.unwrap();
    let mut status = folder.status();
    let measured = RealDisk::new().watch(&root).await.unwrap();

    let (go, rounds) = mpsc::channel::<usize>();
    let (began, begin) = mpsc::channel();
    let (rested, rest) = mpsc::channel();
    let people = std::thread::spawn({
        let root = root.clone();
        move || {
            for round in rounds {
                save(&root, round * SAVES);
                began.send(()).unwrap();
                (1..SAVES).for_each(|n| save(&root, round * SAVES + n));
                rested.send(()).unwrap();
            }
        }
    });
    let mut last = None;
    let mut barriers = Vec::new();
    for round in 0..ROUNDS {
        folder.wait_scan_current().await.unwrap();
        let open = change_unheard(&outside, round);
        go.send(round).unwrap();
        begin.recv().unwrap();
        clock.0.send_modify(|ahead| *ahead += HOUR);
        let is_new = |s: &FolderStatus| match s {
            FolderStatus::Running { unnoticed, .. } => unnoticed.is_some() && *unnoticed != last,
            FolderStatus::Stopped { .. } => panic!("the folder has stopped: {s:?}"),
        };
        let found = tokio::select! {
            now = status.wait_for(is_new) => now.unwrap().clone(),
            () = RealClock.sleep_until(RealClock.instant() + TRIPWIRE) => {
                panic!("round {round}: the audit finds nothing")
            }
        };
        let FolderStatus::Running { unnoticed, .. } = found else {
            unreachable!()
        };
        last = unnoticed;
        let Unnoticed { paths, .. } = last.as_ref().unwrap();
        let paths: Vec<&str> = paths.iter().map(|p| p.as_str()).collect();
        assert_eq!(paths, ["quiet/plan.md"], "round {round}");
        let asked = RealClock.instant();
        measured.barrier().await.unwrap();
        barriers.push(RealClock.instant() - asked);
        drop(open);
        rest.recv().unwrap();
    }
    drop(go);
    people.join().unwrap();

    // Nothing is wrong any more, so the next audit ends the error.
    folder.wait_scan_current().await.unwrap();
    clock.0.send_modify(|ahead| *ahead += HOUR);
    let is_over = |s: &FolderStatus| {
        matches!(
            s,
            FolderStatus::Running {
                unnoticed: None,
                ..
            }
        )
    };
    tokio::select! {
        now = status.wait_for(is_over) => drop(now.unwrap()),
        () = RealClock.sleep_until(RealClock.instant() + TRIPWIRE) => {
            panic!("the error does not end")
        }
    }
    folder.close().await.unwrap();

    // Past the capture of the test runner: CI on macOS is where this number comes from.
    barriers.sort_unstable();
    let (middle, most) = (barriers[ROUNDS / 2], barriers[ROUNDS - 1]);
    let line = format!("a barrier right after a full scan: {middle:?}, at most {most:?}\n");
    std::io::stderr().write_all(line.as_bytes()).unwrap();
}
