// Conversion of internal/db/sqlite/basedb.go.

use std::collections::HashMap;
use std::sync::Arc;

use go::errors::Error;
use go::slog::{Attr, Logger};
use go::time::Time;
use parking_lot::{Mutex, RwLock};
use protocol::{
    FLAG_LOCAL_GLOBAL, FLAG_LOCAL_IGNORED, FLAG_LOCAL_MUST_RESCAN, FLAG_LOCAL_NEEDED,
    FLAG_LOCAL_RECEIVE_ONLY, FLAG_LOCAL_REMOTE_INVALID, FLAG_LOCAL_UNSUPPORTED,
    LOCAL_INVALID_FLAGS,
};
use rusqlite::{Connection, Row, params};

use crate::db_update::wrap;
use crate::sqldb::{FromRow, SqlDB, Stmt, Tx};

pub(crate) const CURRENT_SCHEMA_VERSION: i64 = 6;
pub(crate) const APPLICATION_ID_MAIN: i64 = 0x53546d6e; // "STmn", Syncthing main database
pub(crate) const APPLICATION_ID_FOLDER: i64 = 0x53546664; // "STfd", Syncthing folder database

/// Go's `//go:embed sql/**`: (path, contents) of every file, sorted by path.
mod embedded {
    include!(concat!(env!("OUT_DIR"), "/embedded.rs"));
}

pub struct BaseDB {
    pub(crate) sl: Logger,
    pub(crate) path: String,
    pub(crate) base_name: String,
    pub(crate) sql: SqlDB,

    /// Go's `updateLock` and the fields it guards.
    pub(crate) update_lock: Mutex<UpdateState>,

    /// Go's `statementsMut` and `statements`: the expanded text of each
    /// statement template. The prepared statements live in each
    /// connection's cache.
    statements: RwLock<HashMap<String, Arc<str>>>,
    pub(crate) tpl_input: HashMap<&'static str, String>,
}

#[derive(Default)]
pub(crate) struct UpdateState {
    pub(crate) update_points: i64,
    pub(crate) checkpoints_count: i64,
}

pub(crate) fn open_base(
    path: &str,
    max_open_conns: usize,
    max_idle_conns: usize,
    pragmas: &[String],
    schema_scripts: &[&str],
    migration_scripts: &[&str],
    logger: Option<&Logger>,
) -> Result<BaseDB, Error> {
    // Open the database with options to enable foreign keys and recursive
    // triggers (needed for the delete+insert triggers on row replace).
    let sql_db = SqlDB::open(path, max_open_conns, max_idle_conns);

    for pragma in pragmas {
        let q = format!("PRAGMA {pragma}");
        sql_db.exec(&q, []).map_err(|err| wrap!(err, q))?;
    }

    let db = BaseDB {
        sl: slogutil::logger(logger),
        path: path.to_string(),
        base_name: go::filepath::base(path).to_string(),
        sql: sql_db,
        update_lock: Mutex::new(UpdateState::default()),
        statements: RwLock::new(HashMap::new()),
        tpl_input: HashMap::from([
            ("FlagLocalUnsupported", FLAG_LOCAL_UNSUPPORTED.0.to_string()),
            ("FlagLocalIgnored", FLAG_LOCAL_IGNORED.0.to_string()),
            ("FlagLocalMustRescan", FLAG_LOCAL_MUST_RESCAN.0.to_string()),
            (
                "FlagLocalReceiveOnly",
                FLAG_LOCAL_RECEIVE_ONLY.0.to_string(),
            ),
            ("FlagLocalGlobal", FLAG_LOCAL_GLOBAL.0.to_string()),
            ("FlagLocalNeeded", FLAG_LOCAL_NEEDED.0.to_string()),
            (
                "FlagLocalRemoteInvalid",
                FLAG_LOCAL_REMOTE_INVALID.0.to_string(),
            ),
            ("LocalInvalidFlags", LOCAL_INVALID_FLAGS.0.to_string()),
            ("SyncthingVersion", build::long_version()),
        ]),
    };

    // Create a specific connection for the schema setup and migration to
    // run in. We do this because we need to disable foreign keys for the
    // duration, which is a thing that needs to happen outside of a
    // transaction and affects the connection it's run on. So we need to a)
    // make sure all our commands run on this specific connection (which the
    // transaction accomplishes naturally) and b) make sure these pragmas
    // don't leak to anyone else afterwards.
    let conn = db.sql.conn().map_err(|err| wrap!(err))?;
    let conn: &Connection = &conn;
    go::defer!({
        let _ = conn.execute_batch("PRAGMA foreign_keys = ON");
        let _ = conn.execute_batch("PRAGMA legacy_alter_table = OFF");
    });
    conn.execute_batch("PRAGMA foreign_keys = OFF")
        .map_err(|err| wrap!(err))?;
    conn.execute_batch("PRAGMA legacy_alter_table = ON")
        .map_err(|err| wrap!(err))?;

    let tx = Tx::begin(conn).map_err(|err| wrap!(err))?;

    for script in schema_scripts {
        db.run_scripts(&tx, script, None)
            .map_err(|err| wrap!(err))?;
    }

    let ver = db.get_applied_schema_version(&tx).unwrap_or_default();
    let mut applied_migrations = false;
    if ver.schema_version > 0 {
        let mut filter = |scr: &str| -> bool {
            let scr = go::filepath::base(scr);
            let Some((nstr, _)) = scr.split_once('-') else {
                return false;
            };
            let Ok(n) = nstr.parse::<i32>() else {
                return false;
            };
            if n as i64 > ver.schema_version {
                slogutil::logger(logger).info(
                    "Applying database migration",
                    &[slogutil::file_path(&db.base_name), Attr::new("script", scr)],
                );
                applied_migrations = true;
                return true;
            }
            false
        };
        for script in migration_scripts {
            db.run_scripts(&tx, script, Some(&mut filter))
                .map_err(|err| wrap!(err))?;
        }

        // Run the initial schema scripts once more. This is generally a
        // no-op. However, dropping a table removes associated triggers etc,
        // and that's a thing we sometimes do in migrations. To avoid having
        // to repeat the setup of associated triggers and indexes in the
        // migration, we re-run the initial schema scripts.
        for script in schema_scripts {
            db.run_scripts(&tx, script, None)
                .map_err(|err| wrap!(err))?;
        }

        // Finally, ensure nothing we've done along the way has violated key integrity.
        if applied_migrations {
            tx.exec("PRAGMA foreign_key_check", [])
                .map_err(|err| wrap!(err))?;
        }
    }

    // Set the current schema version, if not already set
    db.set_applied_schema_version(&tx, CURRENT_SCHEMA_VERSION)
        .map_err(|err| wrap!(err))?;

    tx.commit().map_err(|err| wrap!(err))?;

    if applied_migrations {
        // We applied migrations and should take the opportunity to vaccuum
        // the database.
        db.vacuum_and_optimize().map_err(|err| wrap!(err))?;
    }

    Ok(db)
}

impl BaseDB {
    pub(crate) fn close(&self) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        let mut statements = self.statements.write();
        statements.clear();
        self.sql.close().map_err(|err| wrap!(err))
    }

    /// stmt returns a prepared statement for the given SQL string, after
    /// applying local template expansions. The statement is cached.
    pub(crate) fn stmt(&self, tpl: &str) -> Stmt {
        let tpl = tpl.trim();

        // Fast concurrent lookup of cached statement
        if let Some(q) = self.statements.read().get(tpl) {
            return self.sql.stmt(q.clone());
        }

        // On miss, take the full lock, check again
        let mut statements = self.statements.write();
        if let Some(q) = statements.get(tpl) {
            return self.sql.stmt(q.clone());
        }

        // Prepare and cache
        let q: Arc<str> = Arc::from(self.expand_template_vars(tpl));
        statements.insert(tpl.to_string(), q.clone());
        self.sql.stmt(q)
    }

    /// expandTemplateVars just applies template expansions to the template
    /// string, or dies trying. The templates use only `{{.Name}}` actions.
    pub(crate) fn expand_template_vars(&self, tpl: &str) -> String {
        let mut sb = String::with_capacity(tpl.len());
        let mut rest = tpl;
        while let Some(start) = rest.find("{{") {
            sb.push_str(&rest[..start]);
            let Some(end) = rest[start..].find("}}") else {
                panic!("bug: bad template: unclosed action");
            };
            let action = rest[start + 2..start + end].trim();
            let Some(name) = action.strip_prefix('.') else {
                panic!("bug: bad template: unsupported action {action:?}");
            };
            match self.tpl_input.get(name) {
                Some(v) => sb.push_str(v),
                None => sb.push_str("<no value>"),
            }
            rest = &rest[start + end + 2..];
        }
        sb.push_str(rest);
        sb
    }

    pub(crate) fn vacuum_and_optimize(&self) -> Result<(), Error> {
        let stmts = [
            "VACUUM;",
            "PRAGMA optimize;",
            "PRAGMA wal_checkpoint(truncate);",
        ];
        for stmt in stmts {
            self.sql.exec(stmt, []).map_err(|err| wrap!(err, stmt))?;
        }
        Ok(())
    }

    pub(crate) fn run_scripts(
        &self,
        tx: &Tx<&Connection>,
        glob: &str,
        mut filter: Option<&mut dyn FnMut(&str) -> bool>,
    ) -> Result<(), Error> {
        let mut scripts = Vec::new();
        for (name, contents) in embedded::EMBEDDED {
            if go::path::is_match(glob, name).map_err(|err| wrap!(err))? {
                scripts.push((*name, *contents));
            }
        }

        for (scr, bs) in scripts {
            if let Some(f) = filter.as_mut()
                && !f(scr)
            {
                continue;
            }
            // SQLite requires one statement per exec, so we split the init
            // files on lines containing only a semicolon and execute them
            // separately. We require it on a separate line because there are
            // also statement-internal semicolons in the triggers.
            for stmt in bs.split("\n;") {
                if let Err(err) = tx.execute_batch(&self.expand_template_vars(stmt)) {
                    if stmt.contains("syncthing:ignore-failure") {
                        // We're ok with this failing. Just note it.
                        slogutil::logger(Some(&self.sl)).debug(
                            "Script failed, but with ignore-failure annotation",
                            &[Attr::new("script", scr), slogutil::error(wrap!(err, stmt))],
                        );
                    } else {
                        return Err(wrap!(err, stmt));
                    }
                }
            }
        }

        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SchemaVersion {
    pub(crate) schema_version: i64,
    pub(crate) applied_at: i64,
    pub(crate) syncthing_version: String,
}

impl FromRow for SchemaVersion {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(SchemaVersion {
            schema_version: row.get("schemaversion")?,
            applied_at: row.get("appliedat")?,
            syncthing_version: row.get("syncthingversion")?,
        })
    }
}

impl SchemaVersion {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn applied_time(&self) -> Time {
        go::time::unix(0, self.applied_at)
    }
}

impl BaseDB {
    pub(crate) fn set_applied_schema_version(
        &self,
        tx: &Tx<impl std::ops::Deref<Target = Connection>>,
        ver: i64,
    ) -> Result<(), Error> {
        tx.exec(
            "
		INSERT OR IGNORE INTO schemamigrations (schema_version, applied_at, syncthing_version)
		VALUES (?, ?, ?)
	",
            params![ver, go::time::now().unix_nano(), build::long_version()],
        )
        .map(|_| ())
        .map_err(|err| wrap!(err))
    }

    pub(crate) fn get_applied_schema_version(
        &self,
        tx: &Tx<impl std::ops::Deref<Target = Connection>>,
    ) -> Result<SchemaVersion, Error> {
        tx.get(
            "
		SELECT schema_version as schemaversion, applied_at as appliedat, syncthing_version as syncthingversion FROM schemamigrations
		ORDER BY schema_version DESC
		LIMIT 1
	",
            [],
        )
        .map_err(|err| wrap!(err))
    }
}
