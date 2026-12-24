//! The outpost's program, and a test that speaks as its home.
#![expect(
    clippy::disallowed_methods,
    reason = "the test is the home, around a real program"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Command, Stdio};

use attnsync_kernel::Hash;
use attnsync_link::{Frame, Ignores, Msg, Status, TermId, Welcome};
use serde_json::{Value, json};

fn say(stream: &mut UnixStream, frame: &Frame) {
    let frame = postcard::to_stdvec(frame).unwrap();
    let len = u32::try_from(frame.len()).unwrap();
    stream.write_all(&len.to_le_bytes()).unwrap();
    stream.write_all(&frame).unwrap();
}

fn hear(stream: &mut UnixStream) -> Frame {
    loop {
        let mut len = [0; 4];
        stream.read_exact(&mut len).unwrap();
        let mut frame = vec![0; u32::from_le_bytes(len) as usize];
        stream.read_exact(&mut frame).unwrap();
        // One of no bytes is a ping.
        if !frame.is_empty() {
            return postcard::from_bytes(&frame).unwrap();
        }
    }
}

/// The home finds, two times, that this outpost does not have the same. The program tells
/// people once, and says it in each snapshot.
#[test]
fn a_failed_audit_is_told_once() {
    let dir = tempfile::tempdir().unwrap();
    let own = |path: &str| dir.path().join(path);
    for path in ["index", "trash", "notes/.attn"] {
        std::fs::create_dir_all(own(path)).unwrap();
    }
    std::fs::write(own("notes/.attn/notebook-sync"), "").unwrap();
    let config = json!({
        "index_dir": own("index"),
        "trash_dir": own("trash"),
        "device_id": "outpost",
        "peer_device_id": "home",
        "role": "outpost",
        "folder_id": "notes",
        "folder_path": own("notes"),
    });
    std::fs::write(own("config.json"), config.to_string()).unwrap();
    let listener = UnixListener::bind(own("wire")).unwrap();
    let mut program = Command::new(env!("CARGO_BIN_EXE_attnsync-peer"))
        .arg(own("config.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = program.stdin.take().unwrap();
    writeln!(
        stdin,
        "{}",
        json!({"id": 1, "cmd": "connect", "socket": own("wire")})
    )
    .unwrap();

    let mut home = listener.accept().unwrap().0;
    let mut preamble = [0; 10];
    home.read_exact(&mut preamble).unwrap();
    home.write_all(&preamble).unwrap();
    let port = loop {
        match hear(&mut home) {
            Frame::Hello(port, _) => break port.turned(),
            frame => assert!(!matches!(frame, Frame::Folder(..)), "{frame:?}"),
        }
    };
    let ignores = Ignores {
        patterns: Vec::new(),
        case_sensitive: true,
        normalization_sensitive: true,
    };
    let welcome = Welcome {
        term: TermId("term".into()),
        trusted: false,
        ignores,
    };
    say(&mut home, &Frame::Welcome(port, welcome));
    let accepted = Vec::new();
    say(&mut home, &Frame::Folder(port, Msg::At { counter: 1 }));
    say(
        &mut home,
        &Frame::Folder(
            port,
            Msg::RecentAnswer {
                counter: 1,
                accepted,
            },
        ),
    );
    while !matches!(
        hear(&mut home),
        Frame::Folder(_, Msg::Status(Status::Idle { .. }))
    ) {}
    let digest = Hash([7; 32]);
    for _ in 0..2 {
        say(
            &mut home,
            &Frame::Folder(port, Msg::Audit { counter: 1, digest }),
        );
        let same = loop {
            if let Frame::Folder(_, Msg::AuditResult { same, .. }) = hear(&mut home) {
                break same;
            }
        };
        assert_eq!(same, Some(false));
    }

    let lines = BufReader::new(program.stdout.take().unwrap()).lines();
    let mut lines = lines.map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap());
    let first = lines.find(|l| l["kind"] == "audit_failed");
    writeln!(stdin, "{}", json!({"id": 2, "cmd": "snapshot"})).unwrap();
    writeln!(stdin, "{}", json!({"id": 3, "cmd": "shutdown"})).unwrap();
    let lines: Vec<Value> = first.into_iter().chain(lines).collect();
    assert!(program.wait().unwrap().success());
    let told: Vec<_> = (lines.iter())
        .filter(|l| l["kind"] == "audit_failed")
        .collect();
    let once = json!({"kind": "audit_failed", "folder": "notes", "what": "differs"});
    assert_eq!(told, [&once]);
    let snapshot = lines.iter().find(|l| l["id"] == 2).unwrap();
    let snapshot = &snapshot["snapshot"];
    assert_eq!(snapshot["audits"], json!([{"what": "differs"}]));
    assert_ne!(snapshot["state"], "idle");
}
