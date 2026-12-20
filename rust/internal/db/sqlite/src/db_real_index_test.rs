// Not a conversion of a Go file. Opens a copy of an index directory written
// by the Go engine and prints a summary of it, to compare with the summary
// the Go database prints for another copy of the same directory. Runs only
// when ATTNSYNC_REAL_INDEX names such a copy; it writes to that copy (the
// open runs the schema scripts), so never point it at a live index.

use std::fmt::Write as _;

use db::Counts;
use protocol::{DeviceID, FileInfo, LOCAL_DEVICE_ID};

use crate::DB;

fn hex(bs: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(bs)
}

fn counts(c: &Counts) -> String {
    format!(
        "files={} dirs={} symlinks={} deleted={} bytes={}",
        c.files, c.directories, c.symlinks, c.deleted, c.bytes
    )
}

fn version(fi: &FileInfo) -> String {
    let cs: Vec<String> = fi
        .version
        .counters
        .iter()
        .map(|c| format!("{}:{}", c.id.0, c.value))
        .collect();
    cs.join(",")
}

fn file(out: &mut String, label: &str, fi: &FileInfo) {
    let _ = writeln!(
        out,
        "    {label} {:?}: type={} size={} deleted={} invalid={} seq={} flags={} perm={:o} mod={}.{:09} by={} version=[{}] blocksize={} blocks={} blockshash={}",
        fi.name,
        fi.r#type.0,
        fi.size,
        fi.deleted,
        fi.local_flags.is_invalid(),
        fi.sequence,
        fi.local_flags.0,
        fi.permissions,
        fi.modified_s,
        fi.modified_ns,
        fi.modified_by.0,
        version(fi),
        fi.raw_block_size,
        fi.blocks.len(),
        hex(&fi.blocks_hash)
    );
    for b in fi.blocks.iter().take(3) {
        let _ = writeln!(out, "      block {}+{} {}", b.offset, b.size, hex(&b.hash));
    }
}

fn summarize(sdb: &DB) -> String {
    let mut out = String::new();
    let folders = sdb.list_folders().unwrap();
    let _ = writeln!(out, "folders: {folders:?}");
    for folder in &folders {
        let _ = writeln!(out, "folder {folder:?}");
        let devs = sdb.list_devices_for_folder(folder).unwrap();
        let mut all: Vec<DeviceID> = vec![LOCAL_DEVICE_ID];
        all.extend(devs.iter().copied());
        let _ = writeln!(
            out,
            "  devices: {}",
            devs.iter()
                .map(|d| d.to_string())
                .collect::<Vec<_>>()
                .join(" ")
        );

        let mut rs: Vec<(String, i64)> = sdb
            .remote_sequences(folder)
            .unwrap()
            .into_iter()
            .map(|(d, s)| (d.to_string(), s))
            .collect();
        rs.sort();
        for (d, s) in rs {
            let _ = writeln!(out, "  remote sequence {d}: {s}");
        }

        for d in &all {
            let _ = writeln!(out, "  device {d}");
            let _ = writeln!(
                out,
                "    sequence: {}",
                sdb.get_device_sequence(folder, *d).unwrap()
            );
            let _ = writeln!(
                out,
                "    index id: {}",
                sdb.get_index_id(folder, *d).unwrap().0
            );
            let _ = writeln!(
                out,
                "    local: {}",
                counts(&sdb.count_local(folder, *d).unwrap())
            );
            let _ = writeln!(
                out,
                "    need: {}",
                counts(&sdb.count_need(folder, *d).unwrap())
            );

            // Walk every file of the device, decoding each row.
            let (it, err_fn) = sdb.all_local_files(folder, *d);
            let (mut n, mut size, mut seq, mut blocks) = (0i64, 0i64, 0i64, 0i64);
            it(&mut |fi| {
                n += 1;
                size += fi.size;
                seq += fi.sequence;
                blocks += fi.blocks.len() as i64;
                true
            });
            err_fn().unwrap();
            let _ = writeln!(
                out,
                "    walk: n={n} size={size} seqsum={seq} blocks={blocks}"
            );

            let (it, err_fn) =
                sdb.all_needed_global_files(folder, *d, config::PULL_ORDER_ALPHABETIC, 3, 0);
            let mut needed = Vec::new();
            it(&mut |fi| {
                needed.push(fi);
                true
            });
            err_fn().unwrap();
            for fi in &needed {
                file(&mut out, "needs", fi);
            }
        }

        let _ = writeln!(
            out,
            "  global: {}",
            counts(&sdb.count_global(folder).unwrap())
        );
        let _ = writeln!(
            out,
            "  receive only changed: {}",
            counts(&sdb.count_receive_only_changed(folder).unwrap())
        );

        let (it, err_fn) = sdb.all_global_files(folder);
        let mut names = Vec::new();
        it(&mut |m| {
            names.push(m.name);
            true
        });
        err_fn().unwrap();
        let _ = writeln!(out, "  global files: {}", names.len());
        let n = names.len();
        let mut picks: Vec<usize> = if n == 0 {
            Vec::new()
        } else {
            vec![0, n / 4, n / 2, 3 * n / 4, n - 1]
        };
        picks.dedup();
        for i in picks {
            let name = &names[i];
            let g = sdb.get_global_file(folder, name).unwrap().unwrap();
            file(&mut out, "global", &g);
            if let Some(l) = sdb.get_device_file(folder, LOCAL_DEVICE_ID, name).unwrap() {
                file(&mut out, "local", &l);
            }
            let avail = sdb.get_global_availability(folder, name).unwrap();
            let _ = writeln!(
                out,
                "      availability: {}",
                avail
                    .iter()
                    .map(|d| d.to_string())
                    .collect::<Vec<_>>()
                    .join(" ")
            );
        }
    }
    out
}

#[test]
fn test_real_index_summary() {
    let Ok(path) = std::env::var("ATTNSYNC_REAL_INDEX") else {
        eprintln!("ATTNSYNC_REAL_INDEX not set; skipping");
        return;
    };
    let sdb = crate::open(&path, &[]).unwrap();
    let summary = summarize(&sdb);
    sdb.close().unwrap();
    match std::env::var("ATTNSYNC_REAL_INDEX_OUT") {
        Ok(out) => std::fs::write(out, summary).unwrap(),
        Err(_) => print!("{summary}"),
    }
}
