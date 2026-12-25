use rusqlite::{Connection, TransactionBehavior};

use crate::types::{Role, StoreError};

/// Current SQLite schema version (`PRAGMA user_version`).
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

const SCHEMA_V1_DDL: &str = r#"
CREATE TABLE paths (
    path        TEXT PRIMARY KEY NOT NULL,
    kind        INTEGER NOT NULL CHECK (kind IN (0, 1, 2)),
    hash        BLOB,
    target      TEXT,
    exec        INTEGER NOT NULL DEFAULT 0 CHECK (exec IN (0, 1)),
    size        INTEGER NOT NULL DEFAULT 0 CHECK (size >= 0),
    mtime_sec   INTEGER NOT NULL DEFAULT 0,
    mtime_nsec  INTEGER NOT NULL DEFAULT 0 CHECK (mtime_nsec >= 0 AND mtime_nsec < 1000000000),
    ctime_sec   INTEGER NOT NULL DEFAULT 0,
    ctime_nsec  INTEGER NOT NULL DEFAULT 0 CHECK (ctime_nsec >= 0 AND ctime_nsec < 1000000000),
    racy        INTEGER NOT NULL DEFAULT 0 CHECK (racy IN (0, 1)),
    inode       INTEGER NOT NULL DEFAULT 0,
    device      INTEGER NOT NULL DEFAULT 0,
    is_conflict INTEGER NOT NULL DEFAULT 0 CHECK (is_conflict IN (0, 1)),
    original    TEXT
) STRICT;

CREATE INDEX idx_paths_conflicts ON paths(path, original) WHERE is_conflict = 1;

CREATE TABLE agreed (
    path   TEXT PRIMARY KEY NOT NULL,
    kind   INTEGER NOT NULL CHECK (kind IN (0, 1, 2)),
    hash   BLOB,
    target TEXT,
    exec   INTEGER NOT NULL DEFAULT 0 CHECK (exec IN (0, 1))
) STRICT;

CREATE TABLE meta (
    id             INTEGER PRIMARY KEY CHECK (id = 1),
    role           TEXT NOT NULL CHECK (role IN ('home', 'outpost', 'frozen')),
    term           TEXT NOT NULL DEFAULT '',
    counter        INTEGER NOT NULL DEFAULT 0 CHECK (counter >= 0),
    agreed_term    TEXT NOT NULL DEFAULT '',
    agreed_counter INTEGER NOT NULL DEFAULT 0 CHECK (agreed_counter >= 0),
    folder_id      TEXT NOT NULL DEFAULT '',
    frozen_proof   BLOB NOT NULL DEFAULT x''
) STRICT;

CREATE TABLE follows (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    term        TEXT NOT NULL,
    end_counter INTEGER NOT NULL CHECK (end_counter >= 0)
) STRICT;

CREATE TABLE intents (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    op               TEXT NOT NULL
                     CHECK (op IN ('replace', 'create', 'delete', 'rename', 'conflict_copy')),
    path             TEXT NOT NULL,
    to_path          TEXT,
    stage_path       TEXT NOT NULL,
    stage_inode      INTEGER NOT NULL DEFAULT 0,
    parent_was_ro    INTEGER NOT NULL DEFAULT 0 CHECK (parent_was_ro IN (0, 1)),
    target_was_ro    INTEGER NOT NULL DEFAULT 0 CHECK (target_was_ro IN (0, 1)),
    expected_kind    INTEGER CHECK (expected_kind IS NULL OR expected_kind IN (0, 1, 2)),
    expected_hash    BLOB,
    expected_target  TEXT,
    expected_exec    INTEGER CHECK (expected_exec IS NULL OR expected_exec IN (0, 1)),
    new_kind         INTEGER CHECK (new_kind IS NULL OR new_kind IN (0, 1, 2)),
    new_hash         BLOB,
    new_target       TEXT,
    new_exec         INTEGER CHECK (new_exec IS NULL OR new_exec IN (0, 1)),
    new_size         INTEGER CHECK (new_size IS NULL OR new_size >= 0),
    new_mtime_sec    INTEGER,
    new_mtime_nsec   INTEGER,
    original         TEXT,
    agreed_from      TEXT,
    agreed_term      TEXT,
    agreed_counter   INTEGER CHECK (agreed_counter IS NULL OR agreed_counter >= 0),
    accepted_outpost TEXT,
    accepted_op_id   INTEGER CHECK (accepted_op_id IS NULL OR accepted_op_id >= 0),
    bump_counter     INTEGER NOT NULL DEFAULT 0 CHECK (bump_counter IN (0, 1)),
    CHECK ((op IN ('rename', 'conflict_copy')) = (to_path IS NOT NULL)),
    CHECK (to_path IS NULL OR stage_path = ''),
    CHECK (op != 'conflict_copy' OR original IS NOT NULL),
    CHECK ((new_size IS NULL) = (new_mtime_sec IS NULL)),
    CHECK ((new_size IS NULL) = (new_mtime_nsec IS NULL)),
    CHECK (agreed_from IS NULL OR (op = 'rename' AND agreed_term IS NOT NULL)),
    CHECK ((agreed_term IS NULL AND agreed_counter IS NULL) OR (agreed_term != '' AND agreed_counter IS NOT NULL)),
    CHECK ((accepted_outpost IS NULL) = (accepted_op_id IS NULL))
) STRICT;

CREATE TABLE accepted (
    outpost TEXT NOT NULL,
    op_id   INTEGER NOT NULL CHECK (op_id >= 0),
    seq     INTEGER NOT NULL CHECK (seq >= 0),
    path    TEXT NOT NULL,
    kind    INTEGER CHECK (kind IS NULL OR kind IN (0, 1, 2)),
    hash    BLOB,
    target  TEXT,
    exec    INTEGER NOT NULL DEFAULT 0 CHECK (exec IN (0, 1)),
    PRIMARY KEY (outpost, op_id)
) STRICT;

CREATE INDEX idx_accepted_outpost_seq ON accepted(outpost, seq);

CREATE TABLE offers (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id   INTEGER NOT NULL UNIQUE CHECK (op_id >= 0),
    path    TEXT NOT NULL,
    to_path TEXT,
    kind    INTEGER CHECK (kind IS NULL OR kind IN (0, 1, 2)),
    hash    BLOB,
    target  TEXT,
    exec    INTEGER CHECK (exec IS NULL OR exec IN (0, 1)),
    CHECK (to_path IS NULL OR kind IS NULL)
) STRICT;
"#;

pub(crate) fn init_schema_v1(
    conn: &mut Connection,
    initial_role: Role,
) -> Result<(), rusqlite::Error> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA_V1_DDL)?;
    tx.execute(
        "INSERT INTO meta (id, role, term, counter, agreed_term, agreed_counter)
         VALUES (1, ?1, '', 0, '', 0)",
        [initial_role.as_str()],
    )?;
    tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)?;
    tx.commit()
}

pub(crate) fn verify_existing_schema(
    conn: &Connection,
    map_err: impl FnOnce(rusqlite::Error) -> StoreError,
) -> Result<(), StoreError> {
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM meta WHERE id = 1", [], |r| r.get(0))
        .map_err(map_err)?;
    if count != 1 {
        return Err(StoreError::Sqlite(
            "existing database missing meta row (id = 1)".into(),
        ));
    }
    Ok(())
}
