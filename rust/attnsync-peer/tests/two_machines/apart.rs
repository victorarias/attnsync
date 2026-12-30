//! What both machines end with after people did something on each while they were apart.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, SystemTime};

use attnsync_kernel::{RelPath, conflict_original_path};

use super::{HOME, NOTES, OUTPOST, Pair, SIDES};

/// What a person does.
#[derive(Clone)]
enum Act {
    /// As most editors save: a new file that takes the name.
    Write {
        path: String,
        what: String,
    },
    Delete(String),
    Move(String, String),
    /// To a new name.
    Copy(String, String),
    MakeFolder(String),
    SetExec(String, bool),
    Link(String, String),
    /// Gives a file another time and nothing else.
    Touch(String),
}

/// What a file with `what` holds. No two cases have the same bytes.
fn text(root: &Path, what: &str) -> String {
    let case = root.file_name().unwrap().to_str().unwrap();
    format!("{what} of case {case}")
}

fn act_on(root: &Path, act: &Act, time: SystemTime) {
    let set_time = |path: &Path| {
        let file = std::fs::File::open(path).unwrap();
        file.set_modified(time).unwrap();
    };
    match act {
        Act::Write { path, what } => {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            // It does not sync.
            let new = path.with_file_name(".new.tmp.1");
            std::fs::write(&new, text(root, what)).unwrap();
            if let Ok(old) = std::fs::symlink_metadata(&path)
                && old.is_file()
            {
                std::fs::set_permissions(&new, old.permissions()).unwrap();
            }
            set_time(&new);
            std::fs::rename(new, path).unwrap();
        }
        Act::Delete(path) => {
            let path = root.join(path);
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                std::fs::remove_dir_all(path).unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }
        Act::Move(from, to) => std::fs::rename(root.join(from), root.join(to)).unwrap(),
        Act::Copy(from, to) => {
            let to = root.join(to);
            std::fs::copy(root.join(from), &to).unwrap();
            set_time(&to);
        }
        Act::MakeFolder(path) => std::fs::create_dir_all(root.join(path)).unwrap(),
        Act::SetExec(path, on) => {
            let mode = if *on { 0o755 } else { 0o644 };
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(root.join(path), mode).unwrap();
        }
        Act::Link(path, target) => {
            let path = root.join(path);
            if std::fs::symlink_metadata(&path).is_ok() {
                std::fs::remove_file(&path).unwrap();
            }
            std::os::unix::fs::symlink(target, path).unwrap();
        }
        Act::Touch(path) => set_time(&root.join(path)),
    }
}

/// `~` stands for the tag of a conflict copy, `+x` for the executable bit, `/` for a folder.
struct Case {
    name: &'static str,
    before: Vec<Act>,
    /// Two times to act. The engines look in between.
    home: [Vec<Act>; 2],
    outpost: [Vec<Act>; 2],
    /// On both machines.
    after: &'static str,
}

fn cases() -> Vec<Case> {
    let write = |path: &str, what: &str| Act::Write {
        path: path.into(),
        what: what.into(),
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
    let case = |name, before, home, outpost, after| Case {
        name,
        before,
        home,
        outpost,
        after,
    };
    vec![
        // The engine compares contents. A file with a new time, or with its old content again,
        // has not changed.
        case("touch, edit", file(), touch(), edit("O"), "f=O"),
        case("edit, touch", file(), edit("H"), touch(), "f=H"),
        case("back, edit", file(), there_and_back(), edit("O"), "f=O"),
        case("edit, back", file(), edit("H"), there_and_back(), "f=H"),
        case("back, delete", file(), there_and_back(), delete(), ""),
        case("touch, delete", file(), touch(), delete(), ""),
        case("delete, touch", file(), delete(), touch(), ""),
        // The executable bit is a part of the file.
        case("bit, edit", file(), exec(), edit("O"), "f=base+x f~=O"),
        case("edit, bit", file(), edit("H"), exec(), "f=H f~=base+x"),
        case("bit, delete", file(), exec(), delete(), "f=base+x"),
        case("delete, bit", file(), delete(), exec(), "f=base+x"),
        // The same edit on both sides, and a new bit on one.
        case(
            "same and bit, same",
            file(),
            edit_and_exec("S"),
            edit("S"),
            "f=S+x",
        ),
        case(
            "same, same and bit",
            file(),
            edit("S"),
            edit_and_exec("S"),
            "f=S+x",
        ),
        // A new file with the bytes of one that is to go does not stand for that one.
        case(
            "edit, delete and the same elsewhere",
            file(),
            edit("S"),
            [vec![Act::Delete("f".into()), write("g", "S")], vec![]],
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
            "f=S h=S",
        ),
        // Links have conflicts as files do.
        case("link, link", vec![], link("H"), link("O"), "f->H f~->O"),
        case("link, file", vec![], link("H"), edit("O"), "f->H f~=O"),
        case("file, link", vec![], edit("H"), link("O"), "f=H f~->O"),
        case(
            "other link, other link",
            linked(),
            link("H"),
            link("O"),
            "f->H f~->O",
        ),
        case("delete, other link", linked(), delete(), link("O"), "f->O"),
        case(
            "other link, file",
            linked(),
            link("H"),
            edit("O"),
            "f->H f~=O",
        ),
        case(
            "file, other link",
            linked(),
            edit("H"),
            link("O"),
            "f=H f~->O",
        ),
        case("other link, delete", linked(), link("H"), delete(), "f->H"),
        // An edit beats a delete, also that of the folder around it.
        case(
            "folder deleted, edit in it",
            folder(),
            once(Act::Delete("d".into())),
            once(write("d/a", "O")),
            "d/ d/a=O",
        ),
        case(
            "edit in it, folder deleted",
            folder(),
            once(write("d/a", "H")),
            once(Act::Delete("d".into())),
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
            "d/ d/f=H d/sub/",
        ),
        case(
            "bit, folder for file",
            file(),
            exec(),
            folder_instead(),
            "f=base+x f~/ f~/a=O",
        ),
        case(
            "folder for file, bit",
            file(),
            folder_instead(),
            exec(),
            "f/ f/a=O f~=base+x",
        ),
        // Two files with the same bytes, and only one of them changes.
        case("copy, edit", file(), copy(), edit("O"), "f=O g=base"),
        case("edit, copy", file(), edit("H"), copy(), "f=H g=base"),
        case("copy, delete", file(), copy(), delete(), "g=base"),
        case("delete, copy", file(), delete(), copy(), "g=base"),
        case(
            "edit, the same elsewhere moved",
            twice(),
            edit("H"),
            once(Act::Move("g".into(), "h".into())),
            "f=H h=base",
        ),
        case(
            "the same elsewhere moved, delete",
            twice(),
            once(Act::Move("g".into(), "h".into())),
            delete(),
            "h=base",
        ),
        // A file in the place of a deleted folder is no part of what was deleted.
        case(
            "folder deleted, file for it",
            folder(),
            once(Act::Delete("d".into())),
            instead_of_folder("O"),
            "d=O",
        ),
        case(
            "file for folder, folder deleted",
            folder(),
            instead_of_folder("H"),
            once(Act::Delete("d".into())),
            "d=H",
        ),
        case(
            "empty folder deleted, file for it",
            empty_folder(),
            delete(),
            file_instead("O"),
            "f=O",
        ),
        case(
            "file for empty folder, folder deleted",
            empty_folder(),
            file_instead("H"),
            delete(),
            "f=H",
        ),
        case(
            "delete, empty folder for file",
            file(),
            delete(),
            empty_folder_instead(),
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
            "f/ f/sub/",
        ),
        case(
            "delete, then empty folder for file",
            file(),
            delete(),
            [
                vec![],
                vec![Act::Delete("f".into()), Act::MakeFolder("f".into())],
            ],
            "f/",
        ),
        // A folder with an edit in it stays, beside the file that came for it.
        case(
            "file for folder, edit in it",
            folder(),
            instead_of_folder("H"),
            once(write("d/a", "O")),
            "d=H d~/ d~/a=O",
        ),
        case(
            "edit in it, file for folder",
            folder(),
            once(write("d/a", "H")),
            instead_of_folder("O"),
            "d/ d/a=H d~=O",
        ),
    ]
}

/// What is below `root`, as [`Case`] writes it.
fn show(root: &Path) -> String {
    let mut all = Vec::new();
    let of_this_case = text(root, "");
    let mut folders = vec![(root.to_owned(), String::new())];
    while let Some((folder, above)) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            let original = conflict_original_path(&RelPath::parse(&name).unwrap());
            let name = original.map_or(name, |original| format!("{}~", original.as_str()));
            let path = format!("{above}{name}");
            let meta = entry.path().symlink_metadata().unwrap();
            all.push(if meta.is_dir() {
                folders.push((entry.path(), format!("{path}/")));
                format!("{path}/")
            } else if meta.is_symlink() {
                let target = std::fs::read_link(entry.path()).unwrap();
                format!("{path}->{}", target.display())
            } else {
                let there = std::fs::read_to_string(entry.path()).unwrap();
                let what = there.strip_suffix(&of_this_case).unwrap_or(&there);
                let is_exec = meta.permissions().mode() & 0o100 != 0;
                format!("{path}={what}{}", if is_exec { "+x" } else { "" })
            });
        }
    }
    all.sort();
    all.join(" ")
}

/// Which side has the newer files makes no difference: the home's version keeps the name.
/// It takes 20 s, because so many files are gone at once, see `MASS_DELETE_DELAY`.
#[test]
fn what_people_did_apart_comes_together() {
    let cases = cases();
    let cases = cases.iter().enumerate();
    let cases: Vec<(String, usize, &Case)> = cases
        .flat_map(|(n, case)| [HOME, OUTPOST].map(|newer| (format!("{n}-{newer}"), newer, case)))
        .collect();
    let start = SystemTime::now() - Duration::from_secs(10_000);
    let (mut pair, wire) = Pair::in_sync(|folder| {
        for (top, _, case) in &cases {
            let top = folder(HOME, NOTES).join(top);
            std::fs::create_dir(&top).unwrap();
            for act in &case.before {
                act_on(&top, act, start);
            }
        }
    });
    wire.cut();
    for step in 0..2 {
        pair.stop();
        for (top, newer, case) in &cases {
            for (side, steps) in [(HOME, &case.home), (OUTPOST, &case.outpost)] {
                let later = if side == *newer { 500 } else { 0 } + step as u64;
                let time = start + Duration::from_secs(1_000 + later);
                for act in &steps[step] {
                    act_on(&pair.path(side, NOTES, top), act, time);
                }
            }
        }
        pair.start_again();
    }
    let _wire = pair.connect(u64::MAX);
    pair.wait_in_sync();
    let mut wrong = Vec::new();
    for (top, newer, case) in &cases {
        for side in [HOME, OUTPOST] {
            let there = show(&pair.path(side, NOTES, top));
            if there != case.after {
                wrong.push(format!(
                    "{}, newer at the {}: the {} has {there:?}, not {:?}",
                    case.name, SIDES[*newer], SIDES[side], case.after
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
