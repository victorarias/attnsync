// Conversion of internal/db/sqlite/db_stats.go.

use go::errors::Error;
use rusqlite::Row;
use serde::Serialize;

use crate::basedb::BaseDB;
use crate::db_open::DB;
use crate::db_update::wrap;
use crate::sqldb::FromRow;

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct DatabaseStatistics {
    pub name: String,
    #[serde(rename = "folderID", skip_serializing_if = "String::is_empty")]
    pub folder_id: String,
    pub tables: Vec<TableStatistics>,
    pub total: TableStatistics,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<DatabaseStatistics>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct TableStatistics {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
    pub size: i64,
    pub unused: i64,
}

impl FromRow for TableStatistics {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(TableStatistics {
            name: row.get("name")?,
            size: row.get("size")?,
            unused: row.get("unused")?,
        })
    }
}

impl DB {
    pub fn statistics(&self) -> Result<DatabaseStatistics, Error> {
        let (ts, total) = self.table_stats().map_err(|err| wrap!(err))?;
        let mut ds = DatabaseStatistics {
            name: self.base_name.clone(),
            tables: ts,
            total,
            ..Default::default()
        };

        self.for_each_folder(&mut |fdb| {
            let (tables, total) = fdb.table_stats().map_err(|err| wrap!(err))?;
            ds.children.push(DatabaseStatistics {
                name: fdb.base_name.clone(),
                folder_id: fdb.folder_id.clone(),
                tables,
                total,
                children: Vec::new(),
            });
            Ok(())
        })
        .map_err(|err| wrap!(err))?;

        Ok(ds)
    }
}

impl BaseDB {
    fn table_stats(&self) -> Result<(Vec<TableStatistics>, TableStatistics), Error> {
        let stats: Vec<TableStatistics> = self
            .stmt(
                "
		SELECT name, pgsize AS size, unused FROM dbstat
		WHERE aggregate=true
		ORDER BY name
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;
        let mut total = TableStatistics::default();
        for s in &stats {
            total.size += s.size;
            total.unused += s.unused;
        }
        Ok((stats, total))
    }
}
