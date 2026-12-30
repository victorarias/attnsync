-- The tables of the Go engine that the changeover reads, from internal/db/sqlite/sql/schema/
-- at the tag v0.1.14.
CREATE TABLE IF NOT EXISTS folders (
    idx INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
    folder_id TEXT NOT NULL UNIQUE COLLATE BINARY,
    database_name TEXT COLLATE BINARY -- initially null
) STRICT
;
