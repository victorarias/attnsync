//! The engine on three simulated machines: people write on all of them, connections
//! break and go silent, machines crash and sleep, and disks fail.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use attnsync_clock::Random;
use attnsync_disk::{Disk, IgnoreRule};
use attnsync_engine::{
    ClosedFolder, Engine, EngineConfig, FolderSpec, FreezeRefused, Frozen, MoveError, RESCAN_EVERY,
    RoleSpec, SyncState, TIMING,
};
use attnsync_kernel::{CONFLICT_MARKER, Hash, Kind, MachineTag};
use attnsync_link::{Ended, Problem};
use attnsync_sim::{
    Act, ENGINE_DIR, Fault, FaultKind, HOME, Item,
    Kind::{Diverged, FalseInSync, NotConverged},
    Machine, MachineId, MemDisk, NewRole, Outcome, Plan, SimClock, SimLink, Step, StorageConfig,
    System, TRASH, Table, Tables, Turn, check_all, check_corpus, is_thorough, play, seeds,
};
use attnsync_store::{EntryKind, PathRow, Role, Store};
use tokio_util::sync::CancellationToken;

const CORPUS: &str = "engine";
const HOUR_CORPUS: &str = "engine-hour";
const CORPUS_MOVES: &str = "engine-moves";

/// The fixed seeds. CI adds fresh ones. A run takes 0.2 s, ten times as long as one of
/// the small engine. So each test takes only one in so many of them, of the fresh ones
/// too: of 2,000 seeds, the first test runs 500.
const FIXED_SEEDS: u64 = 128;

const FOLDER_ID: &str = "notes";

const DATA: &str = "/data";

/// The engine names it after the folder's id.
const TABLE: &str = "notes.sqlite";

struct Real;

struct Node {
    engine: Engine<MemDisk, SimClock>,
    ctx: CancellationToken,
    home: MachineId,
}

fn name(id: MachineId) -> String {
    format!("m{id}")
}

/// An entry that is there already is fine.
fn there(made: io::Result<()>) -> io::Result<()> {
    match made {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        made => made,
    }
}

impl System for Real {
    type Node = Node;
    type Frozen = Frozen;

    fn follows(frozen: &Frozen) -> BTreeMap<String, u64> {
        // The first thing in what goes to the next home.
        let bytes = frozen.to_bytes();
        let follows = postcard::take_from_bytes::<Vec<(String, u64)>>(&bytes);
        follows.expect("a chain").0.into_iter().collect()
    }

    async fn start(m: Machine) -> io::Result<Node> {
        there(m.disk.make_dir(Path::new(DATA)).await)?;
        there(m.disk.make_dir(Path::new(TRASH)).await)?;
        there(m.disk.make_dir(&m.folder.join(ENGINE_DIR)).await)?;
        let (cfg, folder) = config(&m);
        let marker = m.folder.join(&folder.marker);
        there(m.disk.create_new(&marker).await.map(drop))?;
        for dir in [Path::new("/"), &m.folder, &m.folder.join(ENGINE_DIR)] {
            m.disk.sync_dir(dir).await?;
        }
        let engine = Engine::open(&cfg, vec![folder], &m.disk, m.clock, &m.tracker, &m.ctx);
        Ok(Node {
            engine,
            ctx: m.ctx,
            home: m.home,
        })
    }

    fn serve(
        node: &Node,
        peer: MachineId,
        link: SimLink,
    ) -> impl Future<Output = ()> + Send + 'static {
        let (engine, ctx) = (node.engine.clone(), node.ctx.clone());
        async move {
            let ended = engine.serve(&name(peer), link, &ctx).await;
            // Both sides are this engine, so neither breaks the protocol.
            assert!(!matches!(ended, Ended::Invalid(_)), "{ended}");
        }
    }

    fn in_sync(node: &Node, peer: MachineId) -> bool {
        let status = node.engine.status(FOLDER_ID, &name(peer));
        status.is_some_and(|s| s.state == SyncState::InSync)
    }

    fn is_done(node: &Node) -> bool {
        Self::in_sync(node, node.home)
    }

    fn says(node: &Node) -> Option<(u64, String)> {
        let told = *node.engine.events().borrow();
        let about = |peer: MachineId| node.engine.status(FOLDER_ID, &name(peer));
        // Nobody has more than two outposts here.
        let all: Vec<_> = (0..=2).map(about).collect();
        Some((told, format!("{all:?}")))
    }

    const KEEPS_TIMES_AND_NAMES: bool = true;

    fn errors(node: &Node, peer: MachineId) -> Vec<String> {
        let status = node.engine.status(FOLDER_ID, &name(peer));
        let errors = status.map_or_else(Vec::new, |s| [s.errors, s.peer_errors].concat());
        let text = |p: Problem| match p.path {
            Some(path) => format!("{}: {}", path.as_str(), p.what),
            None => p.what,
        };
        errors.into_iter().map(text).collect()
    }

    fn audits(node: &Node) -> Vec<String> {
        let about = |peer: MachineId| node.engine.status(FOLDER_ID, &name(peer));
        let found = (0..=2).filter_map(about).flat_map(|s| s.audits);
        found.map(|a| format!("{:?}", a.what)).collect()
    }

    fn freeze(
        node: &Node,
        target: MachineId,
        ctx: CancellationToken,
    ) -> impl Future<Output = io::Result<Option<Frozen>>> + Send + 'static {
        let engine = node.engine.clone();
        async move {
            let frozen = engine.freeze(FOLDER_ID, &name(target), &ctx).await;
            match frozen.expect("the folder") {
                Ok(frozen) => Ok(Some(frozen)),
                // attn asks again when a person has done something about the trouble.
                Err(FreezeRefused::Trouble(_) | FreezeRefused::Cancelled) => Ok(None),
                Err(FreezeRefused::Unknown(why)) => Err(io::Error::other(why)),
            }
        }
    }

    async fn frozen(m: Machine) -> io::Result<Option<Frozen>> {
        at_rest(&m, async |folder| folder.frozen().await).await
    }

    async fn change_role(m: Machine, to: NewRole<Frozen>) -> io::Result<bool> {
        let step = async |folder: ClosedFolder<'_, MemDisk>| match to {
            NewRole::TakeOver(frozen) => {
                // As it comes from the other machine.
                let frozen = Frozen::from_bytes(&frozen.to_bytes()).expect("what was sent");
                folder.take_over(frozen).await
            }
            NewRole::ResumeHome => folder.resume_home().await,
            NewRole::GiveBack => folder.give_back().await,
        };
        let done = at_rest(&m, async |folder| match step(folder).await {
            Ok(()) => Ok(true),
            Err(MoveError::NotTheSame | MoveError::Refused(_)) => Ok(false),
            Err(e) => Err(e),
        });
        done.await
    }

    const DATA: Option<&'static str> = Some(DATA);

    async fn tables(disk: MemDisk) -> Tables {
        let stop = CancellationToken::new();
        let table = Path::new(DATA).join(TABLE);
        if disk.lstat(&table).await.is_err() {
            return Tables::default();
        }
        let store = Store::open(&table, disk.db_backend(), Role::Home, stop);
        let store = store.await.expect("the table opens");
        // Damage shows where it begins, and not when somebody reads that part.
        assert_eq!(store.damage().await.expect("a check"), None);
        let kind = |kind: EntryKind| match kind {
            EntryKind::File { hash, exec } => Kind::File {
                hash: Hash(hash.0),
                exec,
            },
            EntryKind::Folder => Kind::Folder,
            EntryKind::Symlink { target } => Kind::Symlink { target },
        };
        let meta = store.meta().await.expect("the table says where it is");
        let rows = store.list_paths(None).await.expect("rows");
        let original = |r: &PathRow| Some((r.path.to_string(), r.original.as_ref()?.to_string()));
        let agreed = store.list_agreed().await.expect("agreed rows");
        let offers = store.list_offers().await.expect("offers").len();
        let tables = Tables {
            is_home: meta.role == Role::Home,
            term: meta.term,
            counter: meta.counter,
            originals: rows.iter().filter_map(original).collect(),
            rows: (rows.into_iter().map(|r| (r.path.to_string(), kind(r.kind)))).collect(),
            agreed: (agreed
                .into_iter()
                .map(|r| (r.path.to_string(), kind(r.kind))))
            .collect(),
            agreed_at: (meta.agreed_term, meta.agreed_counter),
            offers,
        };
        store.close().await.expect("the table closes");
        tables
    }
}

fn config(m: &Machine) -> (EngineConfig, FolderSpec) {
    let role = if m.is_home() {
        RoleSpec::Home
    } else {
        RoleSpec::OutpostOf(name(m.home))
    };
    let cfg = EngineConfig {
        data_dir: DATA.into(),
        trash_dir: TRASH.into(),
        machine: MachineTag::parse(&name(m.id)).expect("a machine tag"),
        random: random(m),
    };
    let folder = FolderSpec {
        id: FOLDER_ID.into(),
        root: m.folder.clone(),
        marker: Path::new(ENGINE_DIR).join("marker"),
        ignores: (m.ignores.iter())
            .map(|name| IgnoreRule::new(name, false))
            .collect(),
        rescan_every: RESCAN_EVERY,
        role,
        go: None,
    };
    (cfg, folder)
}

/// A step on a machine whose engine does not run.
async fn at_rest<T>(
    m: &Machine,
    step: impl AsyncFnOnce(ClosedFolder<'_, MemDisk>) -> Result<T, MoveError>,
) -> io::Result<T> {
    let (cfg, spec) = config(m);
    let folder = ClosedFolder {
        cfg: &cfg,
        spec: &spec,
        disk: &m.disk,
        tracker: &m.tracker,
        ctx: &m.ctx,
    };
    step(folder).await.map_err(io::Error::other)
}

/// Differs between machines and between the lives of one, and repeats with the seed.
fn random(m: &Machine) -> Random {
    let start = attnsync_clock::Clock::now(&m.clock)
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970")
        .as_nanos();
    let (id, drawn) = (m.id, AtomicU64::new(0));
    Random::new(move || {
        let n = drawn.fetch_add(1, Ordering::Relaxed);
        let hash = blake3::hash(format!("{id}/{start}/{n}").as_bytes());
        u128::from_le_bytes(hash.as_bytes()[..16].try_into().expect("16 bytes"))
    })
}

fn plan() -> Plan {
    Plan {
        outposts: 2,
        names: ["a", "b.md", "d", "d/x", "d/é y.md", "d/e/z"]
            .map(String::from)
            .to_vec(),
        everyone: true,
        case_renames: true,
        crashes: true,
        varied: true,
        silence: Some(TIMING.deadline),
        sleeps: true,
        table_losses: true,
        converge_within: 2 * TIMING.deadline,
        max_skew_ms: 5_000,
        ..Plan::default()
    }
}

#[test]
fn machines_end_up_the_same_and_nothing_is_lost() {
    let some = seeds(FIXED_SEEDS).into_iter().step_by(4);
    let did = check_all::<Real>(CORPUS, &plan(), some);
    // One seed that somebody replays need not do everything.
    if did.writes < 1_000 {
        return;
    }
    // A passing run proves nothing if nobody worked or no two people collided.
    for (what, times) in [
        ("deletes", did.deletes),
        ("moves", did.moves),
        ("new spellings", did.case_renames),
        ("folders, links and executable bits", did.others),
        ("crashes", did.crashes),
        ("lost writes", did.losses),
        ("torn writes", did.torn),
        ("failed writes", did.failed_writes),
        ("lost tables", did.tables_lost),
        ("cuts", did.cuts),
        ("silences", did.silences),
        ("sleeps", did.sleeps),
        ("conflict copies", did.conflict_copies),
    ] {
        assert!(times > 0, "no {what} in {did:?}");
    }
    // The judges excuse what no engine can know. Receipt: 10 of 2,925 edits in the fixed
    // seeds (2026-12-23). Far more would mean that they excuse real losses.
    assert!(did.unnoted * 50 < did.writes, "{did:?}");
}

/// The home moves, and moves back, among all the rest.
fn plan_with_home_moves() -> Plan {
    Plan {
        home_moves: true,
        ..plan()
    }
}

#[test]
fn the_home_moves_and_nothing_is_lost() {
    let some = seeds(FIXED_SEEDS).into_iter().step_by(4);
    let did = check_all::<Real>(CORPUS_MOVES, &plan_with_home_moves(), some);
    if did.writes < 1_000 {
        return;
    }
    for (what, times) in [
        ("moves of the home", did.takeovers),
        ("refused ones", did.refused_takeovers),
        ("rollbacks", did.rollbacks),
        ("homes that resumed alone", did.alone),
        ("chains of moves", did.chains),
        ("rollbacks after an outpost met the target", did.met_target),
        ("homes from a backup", did.homes_restored),
    ] {
        assert!(times > 0, "no {what} in {did:?}");
    }
}

const MOVED: [Step; 3] = [
    Step::Move(Turn::Begin(1)),
    Step::Move(Turn::TakeOver),
    Step::Wait(3_000),
];

/// The home moves twice. Every list that was agreed on before still counts, also the one of
/// an outpost that was not there and is behind. So no file is sent again.
#[test]
fn a_move_sends_no_file_again() {
    let size = 300_000;
    let there = [
        write(HOME, "large", &"x".repeat(size)),
        Step::Wait(3_000),
        Step::Silence(2),
        // It has the old one still. Without its list, that would be a conflict.
        write(1, "a", "while outpost 2 is behind"),
        Step::Wait(3_000),
    ];
    let back = [Step::Silence(2), Step::Wait(5_000)];
    let moves = [
        &MOVED[..],
        &[
            Step::Move(Turn::Done),
            Step::Wait(3_000),
            Step::Move(Turn::Begin(2)),
            Step::Move(Turn::TakeOver),
            Step::Wait(3_000),
            Step::Move(Turn::Done),
        ],
    ]
    .concat();
    let sent = |script: &[Step], takeovers: u64| {
        let out = play::<Real>(1, &plan_with_home_moves(), script);
        assert!(!out.failed(), "{out}");
        assert_eq!(out.stats.takeovers, takeovers);
        assert_eq!(out.stats.conflict_copies, 0);
        out.stats.bytes_sent
    };
    let stays = sent(&[&there[..], &back].concat(), 0);
    let moves = sent(&[&there[..], &moves, &back].concat(), 2);
    println!("{stays} bytes without a move, {moves} with two");
    assert!(stays > 2 * size as u64);
    assert!(moves < stays + size as u64 / 2);
}

/// Outpost 2 agrees with the home on an edit, and then the home gets a backup from before it and
/// moves. The list of outpost 2 is from the home's last term, but past the end that the next home
/// knows. So it is not trusted, and the edit stays. Random runs get there once in some 800.
#[test]
fn a_list_past_the_end_of_a_term_is_not_trusted() {
    let edit = "agreed after the backup";
    let script = [
        Step::Table(HOME, Table::Saved),
        Step::Silence(1),
        write(2, "a", edit),
        Step::Wait(3_000),
        Step::Silence(2),
        Step::Table(HOME, Table::AllRestored),
        Step::Silence(1),
        Step::Wait(3_000),
    ];
    let back = [Step::Silence(2), Step::Wait(5_000)];
    let script = [&script[..], &MOVED, &back].concat();
    let out = play::<Real>(1, &plan_with_home_moves(), &script);
    assert!(!out.failed(), "{out}");
    assert_eq!(out.stats.past_the_end, 1);
    let is_edit =
        |item: &Item| matches!(item, Item::File { content, .. } if content == edit.as_bytes());
    assert!(out.home.values().any(is_edit), "{:?}", out.home);
}

/// A machine is the home again, and freezes again. What it had agreed on when it was an
/// outpost and has deleted since is not agreed any more: the same bytes are new when somebody
/// writes them again.
#[test]
fn a_freeze_forgets_what_was_agreed_before() {
    let to = |target| {
        [
            Step::Move(Turn::Begin(target)),
            Step::Move(Turn::TakeOver),
            Step::Wait(3_000),
        ]
    };
    let done = [Step::Move(Turn::Done), Step::Wait(3_000)];
    let script = [
        &to(1)[..],
        &done,
        &to(HOME),
        &done,
        &[delete(HOME, &[("a", false)]), Step::Wait(3_000)],
        &to(1),
        &[write(1, "a", "on every machine: a"), Step::Wait(3_000)],
        &done,
    ]
    .concat();
    let out = play::<Real>(1, &plan_with_home_moves(), &script);
    assert!(!out.failed(), "{out}");
    assert_eq!(out.stats.takeovers, 3);
    assert!(out.home.contains_key("a"));
}

/// People at the next home save a file again and again while the home gives up its role. The
/// next home has the last text, and it goes to the others from there.
#[test]
fn what_somebody_writes_at_the_next_home_during_a_move_stays() {
    let plan = |max_latency_us| {
        let disk = StorageConfig {
            max_latency_us,
            ..StorageConfig::default()
        };
        Plan {
            disks: vec![disk; 3],
            ..plan_with_home_moves()
        }
    };
    // On the slow disks there is always an offer without an answer.
    let cases = [2_000, 20_000]
        .into_iter()
        .flat_map(|us| (0..1_200).step_by(100).map(move |ms| (us, ms)));
    for (us, ms) in cases {
        let edits = |from: u64| {
            let edit = move |n| [write(1, "a", &format!("edit {n}")), Step::Wait(400)];
            (from..from + 3).flat_map(edit).collect::<Vec<_>>()
        };
        let script = [
            &[write(HOME, "a", "at the home"), Step::Wait(3_000)][..],
            &edits(0),
            &[Step::Wait(ms), Step::Move(Turn::Begin(1))],
            &edits(3),
            &[
                Step::Move(Turn::TakeOver),
                write(1, "b", "new at the new home"),
                Step::Wait(3_000),
                Step::Move(Turn::Done),
                Step::Wait(3_000),
            ],
        ]
        .concat();
        let out = play::<Real>(ms, &plan(us), &script);
        assert!(!out.failed(), "{us} us, {ms} ms: {out}");
        let stats = &out.stats;
        assert_eq!(
            (stats.takeovers, stats.conflict_copies),
            (1, 0),
            "{us} us, {ms} ms"
        );
        for (path, text) in [("a", "edit 5"), ("b", "new at the new home")] {
            let there = &out.home[path];
            let is_text = matches!(there, Item::File { content, .. } if content == text.as_bytes());
            assert!(is_text, "{us} us, {ms} ms: {path} is {there:?}");
        }
    }
}

/// The target goes back to a backup after the home froze. It lacks an edit then, so it must
/// not become the home. The old one goes on.
#[test]
fn a_target_that_lacks_something_does_not_take_over() {
    let edit = "after the target's backup";
    for what in [Table::AllRestored, Table::Restored, Table::Lost] {
        let script = [
            Step::Table(1, Table::Saved),
            write(2, "a", edit),
            Step::Wait(3_000),
            Step::Move(Turn::Begin(1)),
            Step::Wait(3_000),
            Step::Table(1, what),
            Step::Move(Turn::TakeOver),
            Step::Wait(3_000),
        ];
        let out = play::<Real>(1, &plan_with_home_moves(), &script);
        assert!(!out.failed(), "{what:?}: {out}");
        let stats = out.stats;
        assert_eq!(
            (stats.takeovers, stats.refused_takeovers),
            (0, 1),
            "{what:?}"
        );
        let holds = &out.home["a"];
        let is_edit = matches!(holds, Item::File { content, .. } if content == edit.as_bytes());
        assert!(is_edit, "{what:?}: {holds:?}");
    }
}

/// One machine leaves out a name that the others sync, or a Mac takes its list to mean more
/// names than Linux does. The two sides of a move still see that they have the same.
#[test]
fn a_name_that_one_machine_leaves_out_stops_no_move() {
    let linux = StorageConfig::default();
    for m in 0..=2 {
        for disks in [
            vec![linux.clone(); 3],
            vec![linux.clone(), a_mac(), linux.clone()],
            vec![a_mac(), linux.clone(), linux.clone()],
        ] {
            let plan = Plan {
                disks,
                ..plan_with_home_moves()
            };
            let left_out = [
                write(HOME, "d/draft", "left out by one"),
                write(HOME, "d/Draught", "left out by a Mac"),
                Step::Wait(3_000),
                Step::Ignore(m, "draft".into()),
                Step::Ignore(m, "draught".into()),
                Step::Wait(3_000),
            ];
            let out = play::<Real>(1, &plan, &[&left_out[..], &MOVED].concat());
            assert_eq!(out.stats.takeovers, 1, "{m}: {out}");
            assert!(!out.failed(), "{m}: {out}");
        }
    }
}

/// Outpost 2 loses the answer to an offer that the old home accepted, and asks the new home.
/// If that did not know, outpost 2 would take its own text for one that nobody has, and make
/// a conflict copy of it when somebody goes on from there.
#[test]
fn a_new_home_knows_what_the_old_one_accepted() {
    // The old one still knows it, too, if it goes on.
    let goes_on = [
        Step::Move(Turn::Begin(1)),
        Step::Move(Turn::TakeOver),
        Step::Move(Turn::RollBack),
    ];
    for (way, rollbacks) in [(&MOVED, 0), (&goes_on, 1)] {
        let mut accepted = 0;
        // The offer is on its way for about 150 ms, and its answer for as long after that.
        for ms in (0..300).step_by(20) {
            let script = [
                write(2, "a", "offered"),
                Step::Wait(ms),
                Step::Silence(2),
                Step::Wait(3_000),
            ];
            let after = [
                write(1, "a", "on top of it"),
                Step::Wait(3_000),
                Step::Silence(2),
                Step::Wait(3_000),
            ];
            let script = [&script[..], way, &after].concat();
            let out = play::<Real>(1, &plan_with_home_moves(), &script);
            assert!(!out.failed(), "silent after {ms} ms: {out}");
            assert_eq!(out.stats.rollbacks, rollbacks, "silent after {ms} ms");
            // If the old home had not got the offer yet, the two edits are a true conflict.
            accepted += u32::from(out.stats.conflict_copies == 0);
        }
        assert!(accepted > 0);
    }
}

/// Outpost 2 agrees with the home on an edit, and then the home gets a backup from before
/// it. The home moves. The new one must not take what outpost 2 says for something that it
/// knows: the edit would give way to the older version.
#[test]
fn a_new_home_does_not_trust_what_came_after_the_backup_of_the_old_one() {
    let edit = "agreed after the backup";
    let script = [
        Step::Table(HOME, Table::Saved),
        Step::Silence(1),
        write(2, "a", edit),
        Step::Wait(3_000),
        Step::Silence(2),
        Step::Table(HOME, Table::AllRestored),
        Step::Silence(1),
        Step::Wait(3_000),
    ];
    let back = [Step::Silence(2), Step::Wait(5_000)];
    let out = play::<Real>(
        1,
        &plan_with_home_moves(),
        &[&script[..], &MOVED, &back].concat(),
    );
    assert!(!out.failed(), "{out}");
    assert_eq!(out.stats.takeovers, 1);
    let holds =
        |item: &&Item| matches!(item, Item::File { content, .. } if content == edit.as_bytes());
    assert_eq!(out.home.values().filter(holds).count(), 1, "{:?}", out.home);
}

/// What outpost 2, which has synced with the target, gets when the move is taken back. The
/// old home does not know what the two had agreed on, so it all goes by content.
#[test]
fn a_rollback_goes_by_content_for_whoever_met_the_target() {
    let size = 300_000;
    let large = "x".repeat(size);
    let old = |path| write(HOME, path, &format!("the first {path}"));
    let before = [
        write(HOME, "large", &large),
        old("changed at the old home"),
        old("changed at the outpost"),
        old("deleted at the old home"),
        old("deleted at the outpost"),
        Step::Wait(3_000),
    ];
    let meanwhile = [
        Step::Silence(2),
        write(HOME, "changed at the old home", "new at the old home"),
        delete(HOME, &[("deleted at the old home", false)]),
        write(2, "changed at the outpost", "new at the outpost"),
        delete(2, &[("deleted at the outpost", false)]),
    ];
    let rolled_back = [Step::Move(Turn::RollBack), Step::Wait(5_000)];
    let run = |script: &[Step]| {
        let out = play::<Real>(1, &plan_with_home_moves(), script);
        assert!(!out.failed(), "{out}");
        out
    };
    let out = run(&[&before[..], &MOVED, &meanwhile, &rolled_back].concat());
    assert_eq!((out.stats.takeovers, out.stats.rollbacks), (1, 1));
    let of = |path: &str| {
        // A copy is named after its original.
        let all = (out.home.iter()).filter(|(p, _)| p.starts_with(path));
        let all = all.map(|(_, item)| match item {
            Item::File { content, .. } => String::from_utf8_lossy(content).into_owned(),
            other => panic!("{other:?}"),
        });
        all.collect::<Vec<_>>()
    };
    assert_eq!(of("large"), [large]);
    assert_eq!(
        of("changed at the old home"),
        ["new at the old home", "the first changed at the old home"]
    );
    assert_eq!(
        of("changed at the outpost"),
        ["the first changed at the outpost", "new at the outpost"]
    );
    assert_eq!(
        of("deleted at the old home"),
        ["the first deleted at the old home"]
    );
    assert_eq!(
        of("deleted at the outpost"),
        ["the first deleted at the outpost"]
    );
    assert_eq!(out.stats.conflict_copies, 2);

    let stays = run(&[&before[..], &MOVED].concat()).stats.bytes_sent;
    println!(
        "{stays} bytes before the rollback, {} after",
        out.stats.bytes_sent
    );
    assert!(out.stats.bytes_sent < stays + size as u64 / 2);
}

/// Either machine dies at any write of a step in which a role changes. attn asks again, and
/// the move or the rollback goes on.
#[test]
fn a_move_goes_on_after_a_crash_in_any_step() {
    let begun = [Step::Move(Turn::Begin(1)), Step::Wait(3_000)];
    let taken = [Step::Move(Turn::TakeOver), Step::Wait(3_000)];
    let moved = [&begun[..], &taken].concat();
    let given = [&moved[..], &[Step::Move(Turn::BeginRollBack)]].concat();
    let rolled_back = [Step::Move(Turn::RollBack), Step::Wait(3_000)];
    let steps = [
        ("freezes", HOME, vec![], &moved[..]),
        ("takes over", 1, begun.to_vec(), &taken),
        ("gives back", 1, moved.clone(), &rolled_back),
        ("resumes", HOME, given, &rolled_back),
    ];
    for (what, m, before, step) in steps {
        for after in (0..20).step_by(if is_thorough() { 1 } else { 4 }) {
            for lose_unsynced in [false, true] {
                let fault = Fault {
                    after,
                    kind: FaultKind::CrashAfter { lose_unsynced },
                    under: Some(DATA.into()),
                };
                let script = [&before[..], &[Step::Fault(m, fault)], step].concat();
                let out = play::<Real>(1, &plan_with_home_moves(), &script);
                let case = format!("{what}, machine {m} dies after {after} writes");
                assert!(!out.failed(), "{case}: {out}");
                assert_eq!(out.stats.takeovers, 1, "{case}");
                assert_eq!(out.stats.refused_takeovers, 0, "{case}");
                assert_eq!(out.stats.crashes, 1, "{case}");
            }
        }
    }
}

/// A Mac's disk takes names that differ by case or Unicode form for one.
fn a_mac() -> StorageConfig {
    StorageConfig {
        case_insensitive: true,
        normalization_insensitive: true,
        ..StorageConfig::default()
    }
}

#[test]
fn a_mac_among_other_machines_changes_nothing() {
    let linux = StorageConfig::default();
    for disks in [
        vec![linux.clone(), a_mac(), linux.clone()],
        vec![a_mac(), linux, a_mac()],
    ] {
        let plan = Plan { disks, ..plan() };
        check_all::<Real>(CORPUS, &plan, seeds(FIXED_SEEDS).into_iter().step_by(32));
    }
}

fn an_hour_later() -> Plan {
    Plan {
        hour: true,
        ..plan()
    }
}

/// Each engine looks at its whole disk once an hour. What it finds then is an error if
/// nobody told it, and must not be one if it only had no time yet.
#[test]
fn an_hourly_audit_among_edits_finds_nothing_wrong() {
    let some = seeds(FIXED_SEEDS).into_iter().step_by(4);
    check_all::<Real>(HOUR_CORPUS, &an_hour_later(), some);
}

#[test]
fn corpus_replays() {
    check_corpus::<Real>(CORPUS, &plan());
    check_corpus::<Real>(CORPUS_MOVES, &plan_with_home_moves());
    check_corpus::<Real>(HOUR_CORPUS, &an_hour_later());
}

fn write(m: MachineId, path: &str, content: &str) -> Step {
    Step::Person(
        m,
        Act::Write {
            path: path.into(),
            content: content.into(),
            by_rename: false,
        },
    )
}

fn make_dir(m: MachineId, path: &str) -> Step {
    Step::Person(m, Act::MakeDir { path: path.into() })
}

/// Two people make one folder at the same moment, both edit one file, and there is a
/// new file, a move, a delete, a link and an executable bit.
fn a_bit_of_everything() -> Vec<Step> {
    vec![
        make_dir(HOME, "n"),
        write(HOME, "n/home", "from the home"),
        make_dir(1, "n"),
        write(1, "n/away", "from the first outpost"),
        write(1, "d/x", "an edit away"),
        write(HOME, "d/x", "an edit at home"),
        write(2, "b.md", "from the second outpost"),
        Step::Wait(1_500),
        Step::Person(
            2,
            Act::Move {
                from: "b.md".into(),
                to: "n/b.md".into(),
            },
        ),
        Step::Person(
            1,
            Act::Delete {
                entries: vec![("a".into(), false)],
            },
        ),
        Step::Person(
            HOME,
            Act::MakeSymlink {
                path: "link".into(),
                target: "n/home".into(),
            },
        ),
        Step::Person(
            1,
            Act::SetExecutable {
                path: "n/away".into(),
                exec: true,
            },
        ),
        Step::Wait(1_500),
    ]
}

fn delete(m: MachineId, entries: &[(&str, bool)]) -> Step {
    let entries = entries.iter().map(|(p, is_dir)| ((*p).into(), *is_dir));
    Step::Person(
        m,
        Act::Delete {
            entries: entries.collect(),
        },
    )
}

/// What every machine holds at the start of a run.
const A: &str = "on every machine: a";
const D_X: &str = "on every machine: d/x";

/// Someone changes a file and changes it back, or deletes a folder and puts it back.
/// It is as if nothing had happened, whatever the engines had done by then.
#[test]
fn what_a_person_undoes_is_undone() {
    for m in 0..=2 {
        for ms in (0..1_000).step_by(20) {
            let script = [
                write(m, "a", "a mistake"),
                delete(m, &[("d/x", false), ("d", true)]),
                Step::Wait(ms),
                write(m, "a", A),
                write(m, "d/x", D_X),
                Step::Wait(1_000),
            ];
            let out = play::<Real>(ms, &plan(), &script);
            assert!(!out.failed(), "machine {m}, undone after {ms} ms: {out}");
            let holds: Vec<(&str, &Item)> = out.home.iter().map(|(p, i)| (&**p, i)).collect();
            let file = |text: &str| Item::File {
                content: text.into(),
                exec: false,
            };
            assert_eq!(
                holds,
                [("a", &file(A)), ("d", &Item::Dir), ("d/x", &file(D_X))],
                "machine {m}, undone after {ms} ms"
            );
        }
    }
}

/// An outpost dials again while the home still serves its old connection, and what was
/// on its way there arrives late. The home must not act on it: the file has changed
/// since. Only one person works, so nothing here is a conflict.
#[test]
fn an_old_connection_has_no_say() {
    for ms in (0..400).step_by(4) {
        let script = [
            write(1, "a", "the first edit"),
            write(1, "b.md", "a new file"),
            write(1, "new", "a new file that stays"),
            Step::Wait(ms),
            Step::Leave(1),
            write(1, "a", "the second edit"),
            delete(1, &[("b.md", false)]),
            Step::Wait(300),
            Step::Resume,
            write(1, "a", "the third edit"),
            Step::Wait(1_000),
        ];
        let out = play::<Real>(ms, &plan(), &script);
        assert!(!out.failed(), "left after {ms} ms: {out}");
        assert_eq!(out.taken[1], 0, "left after {ms} ms: taken from a person");
        assert_eq!(
            out.stats.conflict_copies, 0,
            "left after {ms} ms: {:?}",
            out.home
        );
    }
}

/// Someone tells one machine to leave out a name that all machines sync. The file stays
/// on every machine, and all the rest goes on. The other outpost and the home still
/// sync it, unless it is the home that leaves it out.
#[test]
fn a_name_that_one_machine_leaves_out_stays_everywhere() {
    for m in 0..=2 {
        for ms in [0, 50, 100, 150, 200, 300, 1_000] {
            let script = [
                write(2, "d/x", "an edit that may arrive"),
                Step::Wait(ms),
                Step::Ignore(m, "x".into()),
                Step::Wait(1_000),
                write(1, "d/x", "an edit of what is left out"),
                write(1, "d/y", "a new file beside it"),
                delete(2, &[("a", false)]),
                Step::Wait(1_000),
            ];
            let out = play::<Real>(ms, &plan(), &script);
            assert!(!out.failed(), "left out on {m} after {ms} ms: {out}");
            let there: Vec<&String> = out.home.keys().collect();
            assert_eq!(there, ["d", "d/y"], "left out on {m} after {ms} ms");
            for (id, ignored) in out.ignored.iter().enumerate() {
                let holds = &ignored["d/x"];
                let edited = "an edit of what is left out";
                let is_edit =
                    matches!(holds, Item::File { content, .. } if content == edited.as_bytes());
                assert_eq!(
                    is_edit,
                    id == 1 || (id, m) == (HOME, 2),
                    "left out on {m}: machine {id} holds {holds:?}"
                );
            }
        }
    }
}

/// A Mac's rule leaves out more names than the same rule on Linux. Both sides know whose
/// rule it is, so they agree on what counts, and an audit finds nothing.
#[test]
fn an_audit_counts_the_same_files_on_linux_and_on_a_mac() {
    let linux = StorageConfig::default();
    for disks in [
        vec![linux.clone(), a_mac(), linux.clone()],
        vec![a_mac(), linux, a_mac()],
    ] {
        let plan = Plan { disks, ..plan() };
        for m in 0..=2 {
            let script = [
                write(0, "Draft", "left out by a Mac only"),
                write(1, "d/draft", "left out by all"),
                Step::Wait(1_000),
                // It starts again, so the home asks it at once.
                Step::Ignore(m, "draft".into()),
                write(2, "b.md", "a note"),
                Step::Wait(5_000),
            ];
            let out = play::<Real>(1, &plan, &script);
            assert!(!out.failed(), "{m}: {out}");
            assert!(out.home.contains_key("b.md"), "{m}: {out}");
        }
    }
}

/// A name of 253 bytes has no room for what marks a conflict copy, so the copy's name is
/// cut. The two machines that know what it is a copy of remember it.
#[test]
fn a_conflict_copy_with_a_cut_name_knows_its_original() {
    let long = format!("{}.md", "n".repeat(250));
    let script = [
        write(HOME, &long, "from the home"),
        write(1, &long, "from an outpost"),
        Step::Wait(2_000),
    ];
    let out = play::<Real>(1, &plan(), &script);
    // The ledger knows a copy by its name, so it cannot judge this one.
    let kinds: Vec<_> = out.failures.iter().map(|f| f.kind).collect();
    assert!(
        !kinds.contains(&NotConverged) && !kinds.contains(&Diverged),
        "{out}"
    );
    let holds = |path: &str| match &out.home[path] {
        Item::File { content, .. } => String::from_utf8_lossy(content).into_owned(),
        other => panic!("{other:?}"),
    };
    let copy = out.home.keys().find(|p| p.contains(CONFLICT_MARKER));
    let copy = copy.expect("a conflict copy");
    assert_eq!(
        (&*holds(&long), &*holds(copy)),
        ("from the home", "from an outpost")
    );
    for m in [HOME, 1] {
        assert_eq!(
            out.tables[m].originals.get(copy),
            Some(&long),
            "machine {m}"
        );
    }
}

/// Someone deletes a folder, and on another machine a file is in it that does not sync.
/// The folder stays there, nobody says that all is in sync, and the reason is shown.
#[test]
fn a_folder_that_cannot_be_deleted_says_why() {
    for (m, deleter) in [(HOME, 1), (1, HOME), (HOME, HOME), (1, 1)] {
        let script = [
            Step::Ignore(m, "x".into()),
            Step::Wait(1_000),
            delete(deleter, &[("d/x", false), ("d", true)]),
            Step::Wait(1_000),
        ];
        let out = play::<Real>(1, &plan(), &script);
        let found: Vec<_> = out.failures.iter().map(|f| f.kind).collect();
        assert!(
            found.contains(&NotConverged) && !found.contains(&FalseInSync),
            "{out}"
        );
        let errors = &out.errors[0];
        assert!(
            errors
                .iter()
                .any(|e| e.starts_with("d: ") && e.contains("do not sync")),
            "the file is on {m}: {errors:?}"
        );
    }
}

/// Whatever one person does on one machine happens on all, and no other person has to
/// help.
#[test]
fn what_one_person_does_happens_everywhere() {
    let act = |act: Act, holds: &[&str]| {
        let holds: Vec<String> = holds.iter().map(|path| (*path).into()).collect();
        (act, holds)
    };
    let spelled = |from: &str, to: &str| Act::CaseRename {
        from: from.into(),
        to: to.into(),
    };
    let acts = [
        act(Act::MakeDir { path: "n".into() }, &["a", "d", "d/x", "n"]),
        act(
            Act::Delete {
                entries: vec![("d/x".into(), false), ("d".into(), true)],
            },
            &["a"],
        ),
        act(spelled("a", "A"), &["A", "d", "d/x"]),
        act(spelled("d", "D"), &["D", "D/x", "a"]),
        act(
            Act::Move {
                from: "d/x".into(),
                to: "x".into(),
            },
            &["a", "d", "x"],
        ),
    ];
    for m in 0..=2 {
        for disks in [vec![], vec![StorageConfig::default(), a_mac()]] {
            let plan = Plan { disks, ..plan() };
            for (act, holds) in &acts {
                let script = [Step::Person(m, act.clone()), Step::Wait(2_000)];
                let out = play::<Real>(1, &plan, &script);
                let there: Vec<&String> = out.home.keys().collect();
                assert!(
                    !out.failed() && there == holds.iter().collect::<Vec<_>>(),
                    "{act:?} on {m}: {there:?}, {out}"
                );
                assert_eq!(out.stats.spellings_settled, 0, "{act:?} on {m}");
            }
        }
    }
}

/// What an engine cannot see may differ. So nothing is in sync, and the home says why.
#[test]
fn what_an_engine_cannot_see_is_an_error() {
    let lock = Act::Lock { path: "d/x".into() };
    let acts = [(lock, "d/x: "), (Act::TakeWatches, "no watches left")];
    for m in 0..=1 {
        for (act, why) in &acts {
            let script = [Step::Person(m, act.clone()), Step::Wait(1_000)];
            let out = play::<Real>(1, &plan(), &script);
            assert!(out.has(NotConverged) && !out.has(FalseInSync), "{out}");
            let errors = &out.errors[0];
            assert!(
                errors.iter().any(|e| e.contains(why)),
                "{act:?} on {m}: {errors:?}"
            );
        }
    }
}

/// A change that the system did not report, while all say "in sync". The next hourly scan
/// finds it, and the machine that has it says so.
#[test]
fn a_change_that_nobody_reported_is_an_error() {
    let save = |path: &str| Act::Write {
        path: path.into(),
        content: b"nobody hears of it".to_vec(),
        by_rename: false,
    };
    let mode = Act::SetExecutable {
        path: "b.md".into(),
        exec: true,
    };
    let delete = Act::Delete {
        entries: vec![("b.md".into(), false)],
    };
    for m in 0..=2 {
        for (act, path) in [
            (save("b.md"), "b.md"),
            (save("new"), "new"),
            (mode.clone(), "b.md"),
            (delete.clone(), "b.md"),
        ] {
            let script = [
                write(0, "b.md", "first"),
                Step::Wait(5_000),
                Step::Unnoticed(m, act.clone()),
                Step::Wait(3_700_000),
            ];
            let out = play::<Real>(1, &plan(), &script);
            assert!(!out.failed(), "{act:?} on {m}: {out}");
            for (other, found) in out.audits.iter().enumerate() {
                let names_it = found.iter().any(|f| f.contains(&format!("{path:?}")));
                assert_eq!(names_it, other == m, "{act:?} on {m}: {:?}", out.audits);
            }
        }
    }
}

/// A file that the engine cannot read is an error already, and nothing is in sync. So it is
/// no audit error if an hourly scan is the first to see that it can be read again.
#[test]
fn a_file_that_can_be_read_again_is_no_audit_error() {
    let unlock = Act::SetExecutable {
        path: "b.md".into(),
        exec: false,
    };
    for m in 1..=2 {
        let script = [
            write(0, "b.md", "first"),
            Step::Wait(5_000),
            Step::Person(
                m,
                Act::Lock {
                    path: "b.md".into(),
                },
            ),
            write(m, "b.md", "nobody can read it"),
            Step::Wait(5_000),
            Step::Unnoticed(m, unlock.clone()),
            Step::Wait(3_700_000),
        ];
        let out = play::<Real>(1, &plan(), &script);
        assert!(!out.failed(), "on {m}: {out}");
        assert!(out.audits.iter().all(Vec::is_empty), "{:?}", out.audits);
        let read = "nobody can read it".as_bytes();
        let now = &out.home["b.md"];
        assert!(matches!(now, Item::File { content, .. } if content == read));
    }
}

/// Someone saves a large file again and again while it is on its way. Each transfer that
/// begins ends the one before it, and the connection stays.
#[test]
fn a_large_file_can_change_while_it_is_sent() {
    for m in 0..=1 {
        for ms in (100..400).step_by(20) {
            let mut script = Vec::new();
            for n in 0..6 {
                script.push(write(m, "large", &n.to_string().repeat(3 << 20)));
                script.push(Step::Wait(ms));
            }
            let out = play::<Real>(ms, &plan(), &script);
            assert!(!out.failed(), "machine {m}, every {ms} ms: {out}");
            assert_eq!(out.stats.connections, 2, "machine {m}, every {ms} ms");
        }
    }
}

/// The home moves a large file, so another machine makes the new file out of its own old
/// one. Meanwhile someone there edits the old one. The new file is what was moved, and the
/// edit stays.
#[test]
fn a_moved_file_can_change_while_it_is_copied() {
    let [moved, edit] = ["1", "2"].map(|c| c.repeat(3 << 20));
    for ms in (60..260).step_by(20) {
        let script = [
            write(HOME, "old", &moved),
            Step::Wait(5_000),
            Step::Person(
                HOME,
                Act::Move {
                    from: "old".into(),
                    to: "new".into(),
                },
            ),
            Step::Wait(ms),
            write(1, "old", &edit),
            Step::Wait(1_000),
        ];
        let out = play::<Real>(ms, &plan(), &script);
        assert!(!out.failed(), "edited after {ms} ms: {out}");
        let is = |path: &str, content: &str| matches!(out.home.get(path), Some(Item::File { content: c, .. }) if c == content.as_bytes());
        let names: Vec<_> = out.home.keys().collect();
        assert_eq!(
            names,
            ["a", "d", "d/x", "new", "old"],
            "edited after {ms} ms"
        );
        assert!(
            is("new", &moved) && is("old", &edit),
            "edited after {ms} ms"
        );
    }
}

/// An outpost asks for many files, and its link is stuck before the questions are out.
/// Meanwhile someone changes those files there, so it needs none of them any more. Once
/// the link carries again, it can still fetch.
#[test]
fn questions_that_were_never_sent_block_no_other() {
    let plan = Plan {
        link_buffer: 16,
        ..plan()
    };
    for ms in 240..280 {
        let on = |m, name, what| (0..12).map(move |n| write(m, &format!("{name} {n}"), what));
        let mut script: Vec<Step> = on(HOME, "file", "from the home").collect();
        script.extend(on(1, "other", "from the outpost"));
        script.extend([Step::Wait(ms), Step::Silence(1), Step::Wait(100)]);
        script.extend(on(1, "file", "an edit at the outpost"));
        script.extend([Step::Wait(500), Step::Silence(1), Step::Wait(1_000)]);
        let out = play::<Real>(ms, &plan, &script);
        assert!(!out.failed(), "stuck after {ms} ms: {out}");
        assert_eq!(out.stats.connections, 2, "stuck after {ms} ms");
    }
}

/// A folder becomes a conflict copy just after someone deleted a folder in it. The engine
/// waits before it believes that, so the home gets the inner folder and loses it again.
/// Someone there puts a file into it meanwhile. The file stays, on every machine.
#[test]
fn a_file_stays_in_a_folder_that_is_there_for_a_moment() {
    let inner = "d.sync-conflict-m1-d1443e11/e";
    let note = format!("{inner}/note.md");
    let mut was_there = false;
    // The home has the folder from about 260 to 370 ms on.
    for ms in (240..400).step_by(4) {
        let script = [
            Step::Silence(1),
            make_dir(1, "d/e"),
            delete(HOME, &[("d/x", false), ("d", true)]),
            write(HOME, "d", "a file now"),
            Step::Wait(1_000),
            delete(1, &[("d/e", true)]),
            Step::Silence(1),
            Step::Wait(ms),
            // Changes nothing, and counts only if the folder is there.
            Step::Person(
                HOME,
                Act::SetExecutable {
                    path: inner.into(),
                    exec: true,
                },
            ),
            write(HOME, &note, "a note"),
            Step::Wait(2_000),
        ];
        let out = play::<Real>(ms, &plan(), &script);
        assert!(!out.failed(), "after {ms} ms: {out}");
        let kept =
            matches!(out.home.get(&note), Some(Item::File { content, .. }) if content == b"a note");
        assert!(kept, "after {ms} ms");
        let folders_made = 1;
        was_there |= out.stats.others > folders_made;
    }
    assert!(was_there, "the folder was never there");
}

/// Someone deletes many files at once. The engine waits before it believes that, and
/// meanwhile one of the files changes elsewhere. The edit stays, and the rest goes.
#[test]
fn an_edit_survives_that_many_files_are_deleted_elsewhere() {
    let names: Vec<String> = (0..30).map(|i| format!("many/{i:02}")).collect();
    let made = names.iter().map(|n| write(HOME, n, &format!("in {n}")));
    let made: Vec<Step> = [make_dir(HOME, "many")].into_iter().chain(made).collect();
    let all: Vec<(&str, bool)> = names.iter().map(|n| (&**n, false)).collect();
    for (who, editor) in [(HOME, 1), (1, HOME), (1, 2)] {
        for ms in [0, 200, 1_000, 10_000, 19_000] {
            let mut script = made.clone();
            script.extend([
                Step::Wait(5_000),
                delete(who, &all),
                Step::Wait(ms),
                write(editor, "many/07", "an edit elsewhere"),
                Step::Wait(1_000),
            ]);
            let out = play::<Real>(ms, &plan(), &script);
            let when = format!("deleted on {who}, edited on {editor} after {ms} ms");
            assert!(!out.failed(), "{when}: {out}");
            let left: Vec<&String> = out.home.keys().filter(|p| p.contains("many/")).collect();
            assert_eq!(left, ["many/07"], "{when}");
        }
    }
}

/// A table is lost, or a backup takes its place, at any moment of the script. No bytes
/// are lost, and the machines end up the same.
#[test]
fn a_table_can_be_lost_or_restored() {
    let script = a_bit_of_everything();
    for (m, what) in [
        (HOME, Table::Lost),
        (1, Table::Lost),
        (2, Table::Lost),
        (HOME, Table::Restored),
        (1, Table::Restored),
        (2, Table::Restored),
    ] {
        for at in 0..=script.len() {
            let moments = [150, 0, 30, 400, 3_000];
            let some = if is_thorough() { moments.len() } else { 1 };
            for ms in moments.into_iter().take(some) {
                let mut steps = script.clone();
                steps.insert(at, Step::Table(m, what));
                steps.insert(at, Step::Wait(ms));
                steps.insert(0, Step::Table(m, Table::Saved));
                let out = play::<Real>(ms, &plan(), &steps);
                assert!(
                    !out.failed(),
                    "{what:?} on {m} at {at} after {ms} ms: {out}"
                );
                assert_eq!(out.stats.tables_lost, 1);
            }
        }
    }
}

/// The home goes back to a backup that has `c.md`, and a table that does not know it yet. So
/// what the engine finds as it opens brings the counter to where it was when all agreed on
/// `b.md`. That `b.md` is not here does not mean that somebody deleted it.
#[test]
fn a_home_from_a_backup_deletes_nothing_that_came_after_it() {
    let after = "after the backup";
    let script = [
        write(HOME, "c.md", "just before the backup"),
        Step::Table(HOME, Table::Saved),
        write(HOME, "b.md", after),
        Step::Wait(1_000),
        Step::Table(HOME, Table::AllRestored),
        Step::Wait(1_000),
    ];
    let out = play::<Real>(1, &plan(), &script);
    assert!(!out.failed(), "{out}");
    let b = out.home.get("b.md");
    let is_there = matches!(b, Some(Item::File { content, .. }) if content == after.as_bytes());
    assert!(is_there, "{:?}", out.home);
}

/// The home has lost its table, and an old backup of its files is there. What an outpost
/// has may be newer, so it stays beside the old file.
#[test]
fn a_home_without_its_table_does_not_replace_newer_files() {
    let script = [
        write(1, "a", "newer than the backup"),
        Step::Wait(1_000),
        Step::Table(HOME, Table::Lost),
        write(HOME, "a", A),
        Step::Wait(1_000),
    ];
    let out = play::<Real>(1, &plan(), &script);
    assert!(!out.failed(), "{out}");
    let has = |text: &str| {
        let is_it =
            |i: &Item| matches!(i, Item::File { content, .. } if content == text.as_bytes());
        out.home.values().any(is_it)
    };
    assert!(has(A) && has("newer than the backup"), "{:?}", out.home);
}

/// More only wait for each other, on locks that SQLite and the simulated file system
/// have for all of a process. Receipt: 3,864 runs take 44 s on 4 threads, 32 s on 8 and
/// 52 s on 22 (2026-12-23, ai-sandbox).
const THREADS: usize = 8;

/// Runs `run` with 0, 1, 2 and so on, on several threads, until it says that the fault
/// came too late to happen. The land gate tries one in 13. Returns how many did happen.
#[expect(
    clippy::disallowed_methods,
    reason = "each thread runs simulations of its own"
)]
fn sweep(run: impl Fn(u64) -> bool + Sync) -> u64 {
    let step = if is_thorough() { 1 } else { 13 };
    let (next, end) = (AtomicU64::new(0), AtomicU64::new(u64::MAX));
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|threads| {
        for _ in 0..cores.min(THREADS) {
            threads.spawn(|| {
                loop {
                    let n = next.fetch_add(step, Ordering::Relaxed);
                    if n >= end.load(Ordering::Relaxed) {
                        break;
                    }
                    if !run(n) {
                        end.fetch_min(n, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    end.into_inner()
}

/// The script with one step before it.
fn play_after(first: Step, script: &[Step]) -> Outcome {
    let mut steps = vec![first];
    steps.extend_from_slice(script);
    play::<Real>(1, &plan(), &steps)
}

#[test]
fn a_connection_can_break_after_any_byte() {
    let script = a_bit_of_everything();
    for (outpost, side) in [(1, 0), (1, 1), (2, 0), (2, 1)] {
        let bytes = sweep(|after| {
            let cut = Step::Cut {
                outpost,
                side,
                after,
            };
            let out = play_after(cut.clone(), &script);
            assert!(!out.failed(), "{cut:?}: {out}");
            out.stats.connections > 2
        });
        println!("outpost {outpost}, side {side}: {bytes} bytes");
    }
}

#[test]
fn a_machine_can_go_down_at_any_write() {
    let script = a_bit_of_everything();
    for m in 0..=2 {
        for kind in [
            FaultKind::CrashAfter {
                lose_unsynced: false,
            },
            FaultKind::CrashAfter {
                lose_unsynced: true,
            },
            FaultKind::Torn {
                lose_unsynced: true,
            },
            FaultKind::Fail,
        ] {
            let writes = sweep(|after| {
                let fault = Fault {
                    after,
                    kind,
                    under: None,
                };
                let out = play_after(Step::Fault(m, fault), &script);
                assert!(!out.failed(), "machine {m}, {kind:?} after {after}: {out}");
                out.stats.crashes + out.stats.failed_writes > 0
            });
            println!("machine {m}, {kind:?}: {writes} writes");
        }
    }
}
