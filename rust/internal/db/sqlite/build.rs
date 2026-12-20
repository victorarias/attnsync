// Go's `//go:embed sql/**`: every file under internal/db/sqlite/sql, read in
// place with include_str!, as a table sorted by path.

use std::path::{Path, PathBuf};

fn main() {
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let root = manifest.join("../../../../internal/db/sqlite");
    let sql = root.join("sql");
    println!("cargo::rerun-if-changed={}", sql.display());

    let mut files = Vec::new();
    walk(&sql, &mut files);
    let mut entries: Vec<(String, PathBuf)> = files
        .into_iter()
        .map(|p| {
            let rel = p.strip_prefix(&root).unwrap().to_str().unwrap().to_string();
            (rel, p.canonicalize().unwrap())
        })
        .collect();
    entries.sort();

    let mut out = String::from("pub(crate) static EMBEDDED: &[(&str, &str)] = &[\n");
    for (rel, abs) in entries {
        out += &format!(
            "    ({rel:?}, include_str!({:?})),\n",
            abs.to_str().unwrap()
        );
    }
    out += "];\n";
    let dest = PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("embedded.rs");
    std::fs::write(dest, out).unwrap();
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}
