//! The Go engine and this one, each between two machines on real disks. The same people do
//! the same things on both pairs, and both must end with the same files (F9).
//!
//! Where both machines changed a path, the two engines differ on purpose in which version
//! keeps the name: the newer one with Go, the home's here. So the test compares what is at
//! the name and in its conflict copies together, and checks for this engine alone what has
//! the name. The random operations leave out what the engines settle in different ways.
//! [`where_the_engines_differ`] has those cases, one by one.
#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the test is the people around real programs"
)]

#[allow(dead_code, reason = "shadow.rs uses the rest")]
mod pair;
#[allow(dead_code, reason = "shadow.rs uses the rest")]
mod people;

use std::time::{Duration, SystemTime};

use attnsync_sim::{corpus_seeds, seeds};
use pair::{Engine, HOME, OUTPOST, Pair, SIDES};
use people::{
    Act, Changes, GoLost, How, Node, Run, Seen, Tree, When, act_on_disk, act_on_tree, bytes,
    leaves, original, read_both, read_tree, what_differs,
};

/// Prints how to run the seed again, if the run panics.
struct Replay(u64);

impl Drop for Replay {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let seed = self.0;
            eprintln!(
                "the same operations again: ATTNSYNC_SIM_SEED={seed:#018x} cargo test -p \
                 attnsync-peer --test differential -- --ignored both_engines_end_with_the_same\n\
                 keep it: commit rust/corpus/sim/differential/{seed:016x}"
            );
        }
    }
}

const GROUPS: usize = 30;

/// The machines are apart in every other one.
const ROUNDS: usize = 5;

/// Returns whether Go lost a version. The seed ends there.
fn run(seed: u64) -> bool {
    let _replay = Replay(seed);
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let pairs = [(Engine::Go, "go"), (Engine::Attnsync, "attnsync")]
        .map(|(engine, name)| Pair::new(engine, dir.path().join(name)));
    let mut run = Run::new(seed, pairs.into(), Tree::new());
    let groups: Vec<String> = (0..GROUPS).map(|n| format!("g{n:02}")).collect();
    // Go knows an edit by size and time, so each round has times of its own.
    let start = SystemTime::now() - Duration::from_secs(100_000);
    let mut has_lost = false;
    for round in 0..ROUNDS {
        let time = start + Duration::from_secs(1_000 * round as u64);
        let when = if round % 2 == 1 {
            When::Apart
        } else {
            When::Connected
        };
        if let Err(GoLost(story)) = run.round(&groups, when, time) {
            println!("Go lost a version, see s-mf868n, {story}");
            has_lost = true;
            for mut go in (run.pairs).extract_if(.., |pair| pair.engine() == Engine::Go) {
                go.stop();
            }
            break;
        }
    }
    run.check_all();
    for pair in &mut run.pairs {
        pair.stop();
    }
    println!(
        "seed {seed:#018x}: {} acts, {} conflicts",
        run.acts, run.had_conflicts
    );
    has_lost
}

#[test]
#[ignore = "a seed takes half a minute, so CI runs it by name (scripts/rust-checks.sh)"]
fn both_engines_end_with_the_same() {
    /// Receipt (2026-12-28): 3 of the 69 seeds that CI had played since 2fd7d04bb. A job plays 7.
    const MOST_LOST: usize = 2;

    let is_replay = std::env::var("ATTNSYNC_SIM_SEED").is_ok();
    let kept = if is_replay {
        Vec::new()
    } else {
        corpus_seeds("differential")
    };
    let all = kept.into_iter().chain(seeds(1));
    let lost = all.filter(|seed| run(*seed)).count();
    assert!(lost <= MOST_LOST, "Go lost a version in {lost} seeds");
}

/// A case in which the two engines end with different files. `~` stands for the tag of a
/// conflict copy, `+x` for the executable bit, `/` for a folder.
struct Differ {
    name: &'static str,
    before: Vec<Act>,
    /// Two times to act. The engines look in between.
    home: [Vec<Act>; 2],
    outpost: [Vec<Act>; 2],
    /// Where the home's files are the newer ones, and where the outpost's are. None if the
    /// machines never come to rest.
    go: Option<[&'static str; 2]>,
    /// In both.
    ours: &'static str,
}

/// Each difference between the engines that the random operations leave out, with its reason.
/// Both sides did something while they were apart.
fn all_that_differ() -> Vec<Differ> {
    let write = |path: &str, what: &str| Act::Write {
        path: path.into(),
        what: what.into(),
        len: 20,
        how: How::RenameOver,
    };
    let edit = |what: &str| [vec![write("f", what)], vec![]];
    let there_and_back = || [vec![write("f", "mid")], vec![write("f", "base")]];
    let once = |act: Act| [vec![act], vec![]];
    let touch = || once(Act::Touch("f".into()));
    let delete = || once(Act::Delete("f".into()));
    let exec = || once(Act::SetExec("f".into(), true));
    let link = |to: &str| once(Act::Link("f".into(), to.into()));
    let edit_and_exec = |what: &str| {
        [
            vec![write("f", what), Act::SetExec("f".into(), true)],
            vec![],
        ]
    };
    let file = || vec![write("f", "base")];
    let linked = || vec![Act::Link("f".into(), "base".into())];
    let folder = || vec![write("d/a", "a"), write("d/b", "b")];
    let twice = || vec![write("f", "base"), write("g", "base")];
    let copy = || once(Act::Copy("f".into(), "g".into()));
    let folder_instead = || [vec![Act::Delete("f".into()), write("f/a", "O")], vec![]];
    let empty_folder = || vec![Act::MakeFolder("f".into())];
    let file_instead = |what: &str| [vec![Act::Delete("f".into()), write("f", what)], vec![]];
    let empty_folder_instead = || {
        [
            vec![Act::Delete("f".into()), Act::MakeFolder("f".into())],
            vec![],
        ]
    };
    let instead_of_folder = |what: &str| [vec![Act::Delete("d".into()), write("d", what)], vec![]];
    let case = |name, before, home, outpost, go, ours| Differ {
        name,
        before,
        home,
        outpost,
        go,
        ours,
    };
    vec![
        // This engine compares contents. A file with a new time, or with its old content again,
        // has not changed. For Go it has, and if it is the newer one it wins over an edit.
        case(
            "touch, edit",
            file(),
            touch(),
            edit("O"),
            Some(["f=base f~=O", "f=O"]),
            "f=O",
        ),
        case(
            "edit, touch",
            file(),
            edit("H"),
            touch(),
            Some(["f=H", "f=base f~=H"]),
            "f=H",
        ),
        case(
            "back, edit",
            file(),
            there_and_back(),
            edit("O"),
            Some(["f=base f~=O", "f=O"]),
            "f=O",
        ),
        case(
            "edit, back",
            file(),
            edit("H"),
            there_and_back(),
            Some(["f=H", "f=base f~=H"]),
            "f=H",
        ),
        case(
            "back, delete",
            file(),
            there_and_back(),
            delete(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        case(
            "touch, delete",
            file(),
            touch(),
            delete(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        case(
            "delete, touch",
            file(),
            delete(),
            touch(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        // The executable bit is a part of the file. Go drops a new bit without a copy.
        case(
            "bit, edit",
            file(),
            exec(),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f=base+x f~=O",
        ),
        case(
            "edit, bit",
            file(),
            edit("H"),
            exec(),
            Some(["f=H", "f=H"]),
            "f=H f~=base+x",
        ),
        case(
            "bit, delete",
            file(),
            exec(),
            delete(),
            Some(["f~=base+x", "f~=base+x"]),
            "f=base+x",
        ),
        case(
            "delete, bit",
            file(),
            delete(),
            exec(),
            Some(["f~=base+x", "f~=base+x"]),
            "f=base+x",
        ),
        // The same edit on both sides, and a new bit on one. With Go the newer file has it all.
        case(
            "same and bit, same",
            file(),
            edit_and_exec("S"),
            edit("S"),
            Some(["f=S+x", "f=S"]),
            "f=S+x",
        ),
        case(
            "same, same and bit",
            file(),
            edit("S"),
            edit_and_exec("S"),
            Some(["f=S", "f=S+x"]),
            "f=S+x",
        ),
        // For Go a new file with the bytes of one that is to go is that one, moved. The bytes are
        // still there, under the new name only.
        case(
            "edit, delete and the same elsewhere",
            file(),
            edit("S"),
            [vec![Act::Delete("f".into()), write("g", "S")], vec![]],
            Some(["g=S", "g=S"]),
            "f=S g=S",
        ),
        case(
            "moved over it, delete and moved elsewhere",
            vec![write("f", "base"), write("g", "S")],
            once(Act::Move("g".into(), "f".into())),
            [
                vec![Act::Delete("f".into()), Act::Move("g".into(), "h".into())],
                vec![],
            ],
            Some(["h=S", "h=S"]),
            "f=S h=S",
        ),
        // Go does not look for conflicts of links. One of the two is lost.
        case(
            "link, link",
            vec![],
            link("H"),
            link("O"),
            Some(["f->O", "f->O"]),
            "f->H f~->O",
        ),
        case(
            "link, file",
            vec![],
            link("H"),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f->H f~=O",
        ),
        case(
            "file, link",
            vec![],
            edit("H"),
            link("O"),
            Some(["f=H", "f=H"]),
            "f=H f~->O",
        ),
        case(
            "other link, other link",
            linked(),
            link("H"),
            link("O"),
            Some(["f->O", "f->O"]),
            "f->H f~->O",
        ),
        case(
            "delete, other link",
            linked(),
            delete(),
            link("O"),
            Some(["", ""]),
            "f->O",
        ),
        case(
            "other link, file",
            linked(),
            link("H"),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f->H f~=O",
        ),
        case(
            "file, other link",
            linked(),
            edit("H"),
            link("O"),
            Some(["f=H", "f=H"]),
            "f=H f~->O",
        ),
        case(
            "other link, delete",
            linked(),
            link("H"),
            delete(),
            Some(["", ""]),
            "f->H",
        ),
        // An edit beats a delete, also that of the folder around it.
        case(
            "folder deleted, edit in it",
            folder(),
            once(Act::Delete("d".into())),
            once(write("d/a", "O")),
            Some(["d/ d/a~=O", "d/ d/a~=O"]),
            "d/ d/a=O",
        ),
        case(
            "edit in it, folder deleted",
            folder(),
            once(write("d/a", "H")),
            once(Act::Delete("d".into())),
            Some(["d/ d/a~=H", "d/ d/a~=H"]),
            "d/ d/a=H",
        ),
        case(
            "folder deleted, new in it",
            folder(),
            once(Act::Delete("d".into())),
            [
                vec![write("d/f", "O"), Act::MakeFolder("d/sub".into())],
                vec![],
            ],
            Some(["d/ d/f=O d/sub/", "d/ d/f=O d/sub/"]),
            "d/ d/f=O d/sub/",
        ),
        case(
            "new in it, folder deleted",
            folder(),
            [
                vec![write("d/f", "H"), Act::MakeFolder("d/sub".into())],
                vec![],
            ],
            once(Act::Delete("d".into())),
            Some(["d/ d/f=H d/sub/", "d/ d/f=H d/sub/"]),
            "d/ d/f=H d/sub/",
        ),
        case(
            "bit, folder for file",
            file(),
            exec(),
            folder_instead(),
            Some(["f/ f/a=O f~=base+x", "f/ f/a=O f~=base+x"]),
            "f=base+x f~/ f~/a=O",
        ),
        case(
            "folder for file, bit",
            file(),
            folder_instead(),
            exec(),
            Some(["f/ f/a=O f~=base+x", "f/ f/a=O f~=base+x"]),
            "f/ f/a=O f~=base+x",
        ),
        // Two files with the same bytes, and only one of them changes.
        case(
            "copy, edit",
            file(),
            copy(),
            edit("O"),
            Some(["f=O g=base", "f=O g=base"]),
            "f=O g=base",
        ),
        case(
            "edit, copy",
            file(),
            edit("H"),
            copy(),
            Some(["f=H g=base", "f=H g=base"]),
            "f=H g=base",
        ),
        case(
            "copy, delete",
            file(),
            copy(),
            delete(),
            Some(["g=base", "g=base"]),
            "g=base",
        ),
        case(
            "delete, copy",
            file(),
            delete(),
            copy(),
            Some(["g=base", "g=base"]),
            "g=base",
        ),
        case(
            "edit, the same elsewhere moved",
            twice(),
            edit("H"),
            once(Act::Move("g".into(), "h".into())),
            Some(["f=H h=base", "f=H h=base"]),
            "f=H h=base",
        ),
        case(
            "the same elsewhere moved, delete",
            twice(),
            once(Act::Move("g".into(), "h".into())),
            delete(),
            Some(["h=base", "h=base"]),
            "h=base",
        ),
        // Go loses the file. It takes the delete of the folder for the newer one, and removes
        // what is there now without a look, a conflict copy or the trash.
        case(
            "folder deleted, file for it",
            folder(),
            once(Act::Delete("d".into())),
            instead_of_folder("O"),
            Some(["", ""]),
            "d=O",
        ),
        case(
            "file for folder, folder deleted",
            folder(),
            instead_of_folder("H"),
            once(Act::Delete("d".into())),
            Some(["", ""]),
            "d=H",
        ),
        case(
            "empty folder deleted, file for it",
            empty_folder(),
            delete(),
            file_instead("O"),
            Some(["", ""]),
            "f=O",
        ),
        case(
            "file for empty folder, folder deleted",
            empty_folder(),
            file_instead("H"),
            delete(),
            Some(["", ""]),
            "f=H",
        ),
        // The Go machines never come to rest if Go notices the delete in a later second than the
        // one in which somebody made the folder: "encountered directory when trying to remove
        // file/symlink". With a file in the folder they do.
        case(
            "delete, empty folder for file",
            file(),
            delete(),
            empty_folder_instead(),
            None,
            "f/",
        ),
        case(
            "empty folders for file, delete",
            file(),
            [
                vec![Act::Delete("f".into()), Act::MakeFolder("f/sub".into())],
                vec![],
            ],
            delete(),
            None,
            "f/ f/sub/",
        ),
        // Go stamps a delete with the present time.
        case(
            "delete, then empty folder for file",
            file(),
            delete(),
            [
                vec![],
                vec![Act::Delete("f".into()), Act::MakeFolder("f".into())],
            ],
            Some(["f/", "f/"]),
            "f/",
        ),
        // Nor here. They cannot remove the folder with the edit in it, and try again for ever.
        case(
            "file for folder, edit in it",
            folder(),
            instead_of_folder("H"),
            once(write("d/a", "O")),
            None,
            "d=H d~/ d~/a=O",
        ),
        case(
            "edit in it, file for folder",
            folder(),
            once(write("d/a", "H")),
            instead_of_folder("O"),
            None,
            "d/ d/a=H d~=O",
        ),
    ]
}

/// The files below `top`, as [`Differ`] writes them.
fn show(tree: &Tree, top: &str) -> String {
    let names = ["base", "mid", "a", "b", "H", "O", "S"];
    let hash = |what: &str| *blake3::hash(&bytes(&format!("{top} {what}"), 20)).as_bytes();
    let known = names.map(|what| (hash(what), what));
    let below = tree.iter().filter_map(|(path, node)| {
        let path = path.strip_prefix(top)?.strip_prefix('/')?;
        let parts = path.split('/').map(|part| match original(part) {
            Some(original) => format!("{original}~"),
            None => part.to_owned(),
        });
        let path = parts.collect::<Vec<_>>().join("/");
        Some(match node {
            Node::Folder => format!("{path}/"),
            Node::Link(target) => format!("{path}->{target}"),
            Node::File { hash, exec } => {
                let what = known.iter().find(|(known, _)| known == hash);
                let what = what.map_or("?", |(_, what)| what);
                format!("{path}={what}{}", if *exec { "+x" } else { "" })
            }
        })
    });
    let mut below: Vec<String> = below.collect();
    below.sort();
    below.join(" ")
}

fn inside(top: &str, act: &Act) -> Act {
    let inside = |path: &String| format!("{top}/{path}");
    match act.clone() {
        Act::Write {
            path,
            what,
            len,
            how,
        } => Act::Write {
            path: inside(&path),
            // With the same bytes elsewhere, Go can make a new file of one that was deleted.
            what: format!("{top} {what}"),
            len,
            how,
        },
        Act::Delete(path) => Act::Delete(inside(&path)),
        Act::Move(from, to) => Act::Move(inside(&from), inside(&to)),
        Act::Copy(from, to) => Act::Copy(inside(&from), inside(&to)),
        Act::MakeFolder(path) => Act::MakeFolder(inside(&path)),
        Act::SetExec(path, on) => Act::SetExec(inside(&path), on),
        Act::Link(path, target) => Act::Link(inside(&path), target),
        Act::Touch(path) => Act::Touch(inside(&path)),
    }
}

#[test]
#[ignore = "CI runs it by name (scripts/rust-checks.sh)"]
fn where_the_engines_differ() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let cases = all_that_differ();
    let mut wrong = Vec::new();
    for (engine, name) in [(Engine::Go, "go"), (Engine::Attnsync, "attnsync")] {
        let mut pair = Pair::new(engine, dir.path().join(name));
        let cases = cases
            .iter()
            .filter(|case| engine == Engine::Attnsync || case.go.is_some());
        // Each case twice: the home's files are newer, or the outpost's.
        let cases: Vec<(String, usize, &Differ)> = cases
            .enumerate()
            .flat_map(|(n, case)| {
                [HOME, OUTPOST].map(|newer| (format!("{n}-{newer}"), newer, case))
            })
            .collect();
        // In whole seconds, as Go stamps a delete. It keeps the rest of the second from the file.
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(now.as_secs() - 10_000);
        let mut before = Tree::new();
        for (top, _, case) in &cases {
            std::fs::create_dir(pair.root(HOME).join(top)).unwrap();
            for act in case.before.iter().map(|act| inside(top, act)) {
                act_on_disk(&pair.root(HOME), &act, start);
                act_on_tree(&mut before, &act);
            }
        }
        let mut seen = Seen::default();
        let nothing = Tree::new();
        let changes = Changes {
            before: &nothing,
            after: [&before, &nothing],
        };
        seen.add(&changes, HOME);
        pair.wait_seen(HOME, &seen.files);
        pair.wait_seen(OUTPOST, &seen.files);
        pair.rest(what_differs);
        pair.disconnect();

        let mut after = [before.clone(), before];
        for step in 0..2 {
            for side in [HOME, OUTPOST] {
                let was = after[side].clone();
                for (top, newer, case) in &cases {
                    let later = if side == *newer { 500 } else { 0 } + step as u64;
                    let time = start + Duration::from_secs(1_000 + later);
                    let steps = if side == HOME {
                        &case.home
                    } else {
                        &case.outpost
                    };
                    for act in steps[step].iter().map(|act| inside(top, act)) {
                        act_on_disk(&pair.root(side), &act, time);
                        act_on_tree(&mut after[side], &act);
                    }
                }
                let mut seen = Seen::default();
                let changes = Changes {
                    before: &was,
                    after: [&after[side], &after[side]],
                };
                seen.add(&changes, side);
                pair.wait_seen(side, &seen.files);
            }
        }
        pair.connect_all_seen();
        pair.rest(|_| Vec::new());
        let tree = read_both(&pair, "");
        for (top, newer, case) in &cases {
            let expected = match engine {
                Engine::Go => case.go.unwrap()[*newer],
                Engine::Attnsync => case.ours,
            };
            let got = show(&tree, top);
            if got != expected {
                let newer = SIDES[*newer];
                wrong.push(format!(
                    "{engine:?}, {}, newer at the {newer}: {got:?}, not {expected:?}",
                    case.name
                ));
            }
        }
        pair.stop();
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Go tries this for ever, see `Pair::empty_trash_of_go`.
#[test]
fn the_trash_takes_a_file_and_then_a_folder_of_its_name() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut pair = Pair::new(Engine::Attnsync, dir.path().join("attnsync"));
    let write = |path: &str, what: &str| Act::Write {
        path: path.into(),
        what: what.into(),
        len: 20,
        how: How::RenameOver,
    };
    let steps = [
        vec![write("a", "file")],
        vec![Act::Delete("a".into()), write("a/b", "in the folder")],
        vec![write("a/b", "new")],
    ];
    let mut now = Tree::new();
    for acts in steps {
        let before = now.clone();
        for act in &acts {
            act_on_disk(&pair.root(HOME), act, SystemTime::now());
            act_on_tree(&mut now, act);
        }
        let changes = Changes {
            before: &before,
            after: [&now, &before],
        };
        let mut seen = Seen::default();
        seen.add(&changes, HOME);
        pair.wait_seen(HOME, &seen.files);
        pair.wait_seen(OUTPOST, &seen.files);
        pair.rest(what_differs);
    }
    pair.stop();
    let trash: Vec<Node> = leaves(&read_tree(&pair.trash(OUTPOST)))
        .into_values()
        .collect();
    for what in ["file", "in the folder"] {
        let hash = *blake3::hash(&bytes(what, 20)).as_bytes();
        let node = Node::File { hash, exec: false };
        assert!(
            trash.contains(&node),
            "{what:?} is not in the trash: {trash:?}"
        );
    }
}
