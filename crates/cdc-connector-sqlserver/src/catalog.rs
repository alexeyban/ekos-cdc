//! Tables, columns and capture instances of one database, read from its catalog views.

use crate::conn::{self, Conn};
use crate::lsn::Lsn;
use crate::types::{SqlColumn, quote};
use anyhow::Result;
use cdc_core::envelope::TableId;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SqlTable {
    pub id: TableId,
    pub columns: Vec<SqlColumn>,
    pub primary_key: Vec<String>,
}

impl SqlTable {
    /// The table as a capture instance sees it: only its captured columns, in table order (Debezium
    /// overwrites the table with the capture instance's columns, primary key included).
    pub fn restricted_to(&self, captured: &[String]) -> SqlTable {
        let has = |n: &String| captured.iter().any(|c| c == n);
        SqlTable {
            id: self.id.clone(),
            // Positions are renumbered 1..n, as Debezium's `overwriteTable` does.
            columns: self
                .columns
                .iter()
                .filter(|c| has(&c.name))
                .enumerate()
                .map(|(i, c)| crate::types::SqlColumn {
                    position: i as i32 + 1,
                    ..c.clone()
                })
                .collect(),
            primary_key: self
                .primary_key
                .iter()
                .filter(|k| has(k))
                .cloned()
                .collect(),
        }
    }
}

/// A capture instance and its change table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeTable {
    pub capture_instance: String,
    /// The change table's name (`<instance>_CT`).
    pub change_table: String,
    pub change_table_object_id: i32,
    pub source_object_id: i32,
    pub source: TableId,
    pub start_lsn: Lsn,
    /// Captured columns in `column_id` order of the change table.
    pub captured: Vec<String>,
    /// Set for the older of two instances of one table: the newer one's start LSN.
    pub stop_lsn: Option<Lsn>,
}

pub fn db(name: &str) -> String {
    quote(name)
}

/// System schemas and tables Debezium never describes.
pub fn is_system(schema: &str, table: &str) -> bool {
    let s = schema.to_lowercase();
    s == "cdc" || s == "sys" || table.eq_ignore_ascii_case("systranschemas")
}

/// Every user table of the database with its columns and primary key.
pub async fn read_tables(c: &mut Conn, database: &str) -> Result<Vec<SqlTable>> {
    read(c, database, None).await
}

/// One table, without reading the whole catalog.
pub async fn read_table(c: &mut Conn, id: &TableId) -> Result<Option<SqlTable>> {
    let found = read(c, &id.db, Some(id)).await?;
    Ok(found.into_iter().find(|t| t.id == *id))
}

async fn read(c: &mut Conn, database: &str, only: Option<&TableId>) -> Result<Vec<SqlTable>> {
    let lit = |s: &str| format!("N'{}'", s.replace('\'', "''"));
    let only = only.map_or(String::new(), |t| {
        format!(
            " AND s.name = {} AND t.name = {}",
            lit(&t.schema),
            lit(&t.table)
        )
    });
    let d = db(database);
    let cols = conn::rows(
        c,
        &format!(
            "SELECT s.name, t.name, col.name, COALESCE(ty.name, ut.name), CAST(col.max_length AS int), col.precision, col.scale, \
                    col.is_nullable, CAST(ROW_NUMBER() OVER (PARTITION BY t.object_id ORDER BY col.column_id) AS int), dc.definition, \
                    col.is_identity, col.is_computed, ut.name \
             FROM {d}.sys.tables t \
             JOIN {d}.sys.schemas s ON s.schema_id = t.schema_id \
             JOIN {d}.sys.columns col ON col.object_id = t.object_id \
             LEFT JOIN {d}.sys.types ty ON ty.user_type_id = col.system_type_id AND col.system_type_id <> 240 \
             LEFT JOIN {d}.sys.types ut ON ut.user_type_id = col.user_type_id \
             LEFT JOIN {d}.sys.default_constraints dc ON dc.parent_object_id = col.object_id AND dc.parent_column_id = col.column_id \
             WHERE t.is_ms_shipped = 0{only} \
             ORDER BY s.name, t.name, col.column_id"
        ),
        &[],
    )
    .await?;
    let mut tables: BTreeMap<(String, String), SqlTable> = BTreeMap::new();
    for r in cols {
        let schema: &str = r.get(0).unwrap_or_default();
        let table: &str = r.get(1).unwrap_or_default();
        if is_system(schema, table) {
            continue;
        }
        let entry = tables
            .entry((schema.to_string(), table.to_string()))
            .or_insert_with(|| SqlTable {
                id: TableId::new(database, schema, table),
                columns: vec![],
                primary_key: vec![],
            });
        entry.columns.push(SqlColumn {
            name: r.get::<&str, _>(2).unwrap_or_default().to_string(),
            type_name: r.get::<&str, _>(3).unwrap_or_default().to_string(),
            max_length: r.get::<i32, _>(4).unwrap_or_default(),
            precision: r.get::<u8, _>(5).unwrap_or_default(),
            scale: r.get::<u8, _>(6).unwrap_or_default(),
            nullable: r.get::<bool, _>(7).unwrap_or(true),
            position: r.get::<i32, _>(8).unwrap_or_default(),
            default: r.get::<&str, _>(9).map(String::from),
            default_parsed: None,
            identity: r.get::<bool, _>(10).unwrap_or(false),
            computed: r.get::<bool, _>(11).unwrap_or(false),
            // CLR types (hierarchyid, geography, geometry) share system type 240, which no `sys.types`
            // row names: their own name is the type, and they are not an alias of anything. Every join
            // on `sys.types` is a LEFT JOIN: SQL Server hides a user-defined alias type (`dbo.Name`) from
            // a login without VIEW DEFINITION, and an inner join silently dropped such columns. An
            // invisible alias is described by its base type (preflight says which grant names it).
            alias: r
                .get::<&str, _>(12)
                .filter(|u| Some(*u) != r.get::<&str, _>(3))
                .map(String::from),
        });
    }
    let pks = conn::rows(
        c,
        &format!(
            "SELECT s.name, t.name, col.name \
             FROM {d}.sys.indexes i \
             JOIN {d}.sys.tables t ON t.object_id = i.object_id \
             JOIN {d}.sys.schemas s ON s.schema_id = t.schema_id \
             JOIN {d}.sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
             JOIN {d}.sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id \
             WHERE i.is_primary_key = 1{only} \
             ORDER BY s.name, t.name, ic.key_ordinal"
        ),
        &[],
    )
    .await?;
    for r in pks {
        let key = (
            r.get::<&str, _>(0).unwrap_or_default().to_string(),
            r.get::<&str, _>(1).unwrap_or_default().to_string(),
        );
        if let Some(t) = tables.get_mut(&key) {
            t.primary_key
                .push(r.get::<&str, _>(2).unwrap_or_default().to_string());
        }
    }
    let mut out: Vec<SqlTable> = tables.into_values().collect();
    resolve_temporal_defaults(c, &mut out).await?;
    Ok(out)
}

/// Debezium resolves a date/time default by asking the server to `PARSE` its literal; so does this.
async fn resolve_temporal_defaults(c: &mut Conn, tables: &mut [SqlTable]) -> Result<()> {
    const TEMPORAL: [&str; 6] = [
        "date",
        "time",
        "datetime",
        "datetime2",
        "smalldatetime",
        "datetimeoffset",
    ];
    for t in tables.iter_mut() {
        for col in t.columns.iter_mut() {
            let Some(def) = col.default.as_deref() else {
                continue;
            };
            if !TEMPORAL.contains(&col.type_name.as_str()) || def.len() < 4 {
                continue;
            }
            let literal = def[2..def.len() - 2].to_string();
            let sql = format!(
                "SELECT CONVERT(nvarchar(50), TRY_PARSE(@P1 AS {}), 121)",
                col.type_name
            );
            if let Ok(r) = conn::rows(c, &sql, &[&literal]).await {
                col.default_parsed = r
                    .first()
                    .and_then(|r| r.get::<&str, _>(0))
                    .map(String::from);
            }
        }
    }
    Ok(())
}

/// The capture instances of the database (Debezium's `GET_CHANGE_TABLES` with captured columns).
pub async fn change_tables(c: &mut Conn, database: &str) -> Result<Vec<ChangeTable>> {
    let d = db(database);
    let mut captured: BTreeMap<i32, Vec<String>> = BTreeMap::new();
    for r in conn::rows(
        c,
        &format!("SELECT object_id, column_name FROM {d}.cdc.captured_columns ORDER BY object_id, column_id"),
        &[],
    )
    .await?
    {
        captured
            .entry(r.get::<i32, _>(0).unwrap_or_default())
            .or_default()
            .push(r.get::<&str, _>(1).unwrap_or_default().to_string());
    }
    let rows = conn::rows(
        c,
        &format!(
            "SELECT OBJECT_SCHEMA_NAME(ct.source_object_id, DB_ID(@P1)), OBJECT_NAME(ct.source_object_id, DB_ID(@P1)), \
                    ct.capture_instance, ct.object_id, ct.start_lsn, ct.source_object_id, OBJECT_NAME(ct.object_id, DB_ID(@P1)) \
             FROM {d}.cdc.change_tables AS ct \
             ORDER BY ct.source_object_id, ct.start_lsn, ct.create_date DESC"
        ),
        &[&database],
    )
    .await?;
    let mut out = Vec::new();
    for r in rows {
        let (Some(schema), Some(table)) = (r.get::<&str, _>(0), r.get::<&str, _>(1)) else {
            continue;
        };
        let object_id: i32 = r.get(3).unwrap_or_default();
        let start = match r.get::<&[u8], _>(4) {
            Some(b) => Lsn::from_bytes(b)?,
            None => Lsn::ZERO,
        };
        out.push(ChangeTable {
            capture_instance: r.get::<&str, _>(2).unwrap_or_default().to_string(),
            change_table: r.get::<&str, _>(6).unwrap_or_default().to_string(),
            change_table_object_id: object_id,
            source_object_id: r.get(5).unwrap_or_default(),
            source: TableId::new(database, schema, table),
            start_lsn: start,
            captured: captured.remove(&object_id).unwrap_or_default(),
            stop_lsn: None,
        });
    }
    Ok(out)
}

/// Groups instances by table: one current instance per table, and the newer one when two exist
/// (the older gets the newer one's start LSN as its stop LSN).
pub fn current_and_future(all: &[ChangeTable]) -> Vec<(ChangeTable, Option<ChangeTable>)> {
    let mut by: BTreeMap<&TableId, Vec<&ChangeTable>> = BTreeMap::new();
    for ct in all {
        by.entry(&ct.source).or_default().push(ct);
    }
    by.into_values()
        .map(|mut v| {
            v.sort_by_key(|c| c.start_lsn);
            let mut cur = v[0].clone();
            let fut = v.get(1).map(|f| (*f).clone());
            if let Some(f) = &fut {
                cur.stop_lsn = Some(f.start_lsn);
            }
            (cur, fut)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ct(name: &str, table: &str, start: u8) -> ChangeTable {
        let mut l = [0u8; 10];
        l[9] = start;
        ChangeTable {
            capture_instance: name.into(),
            change_table: format!("{name}_CT"),
            change_table_object_id: start as i32,
            source_object_id: 1,
            source: TableId::new("d", "app", table),
            start_lsn: Lsn(l),
            captured: vec![],
            stop_lsn: None,
        }
    }

    #[test]
    fn the_older_instance_stops_where_the_newer_starts() {
        let v = current_and_future(&[
            ct("app_t_v2", "t", 9),
            ct("app_t", "t", 3),
            ct("app_u", "u", 1),
        ]);
        assert_eq!(v.len(), 2);
        let (cur, fut) = &v[0];
        assert_eq!(cur.capture_instance, "app_t");
        assert_eq!(cur.stop_lsn.unwrap().0[9], 9);
        assert_eq!(fut.as_ref().unwrap().capture_instance, "app_t_v2");
        assert!(v[1].1.is_none());
    }
}
