//! Table structure from the data dictionary (`ALL_TAB_COLUMNS`, `ALL_CONSTRAINTS`).

use anyhow::{Context, Result};
use cdc_core::envelope::TableId;
use oracle::Connection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OraColumn {
    pub name: String,
    /// `DATA_TYPE` as the dictionary states it: `NUMBER`, `VARCHAR2`, `TIMESTAMP(6)`,
    /// `TIMESTAMP(6) WITH TIME ZONE`, `INTERVAL DAY(3) TO SECOND(6)`, …
    pub data_type: String,
    pub length: u32,
    pub precision: Option<u32>,
    pub scale: Option<i32>,
    pub char_length: u32,
    pub nullable: bool,
    /// 1-based `COLUMN_ID`.
    pub position: u32,
    pub default: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OraTable {
    pub id: TableId,
    pub columns: Vec<OraColumn>,
    pub primary_key: Vec<String>,
}

impl OraColumn {
    /// The type without size: `TIMESTAMP(6) WITH TIME ZONE` → `TIMESTAMP WITH TIME ZONE`.
    pub fn base_type(&self) -> String {
        let mut out = String::new();
        let mut depth = 0;
        for c in self.data_type.chars() {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ if depth == 0 => out.push(c),
                _ => {}
            }
        }
        out.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    /// Fractional-second digits of a TIMESTAMP / INTERVAL DAY TO SECOND (the dictionary's scale).
    pub fn fraction_digits(&self) -> u32 {
        self.scale.unwrap_or(6).max(0) as u32
    }
}

/// Switches a root connection into the PDB, when there is one.
pub fn enter_pdb(conn: &Connection, pdb: Option<&str>) -> Result<()> {
    if let Some(p) = pdb {
        conn.execute(
            &format!("ALTER SESSION SET CONTAINER = \"{}\"", p.replace('"', "")),
            &[],
        )
        .with_context(|| format!("ALTER SESSION SET CONTAINER = {p}"))?;
    }
    Ok(())
}

/// Every table of the given owners (the caller filters by include lists).
pub fn read_tables(conn: &Connection, db: &str, owners: &[String]) -> Result<Vec<OraTable>> {
    read(conn, db, owners, None)
}

fn read(
    conn: &Connection,
    db: &str,
    owners: &[String],
    only: Option<&str>,
) -> Result<Vec<OraTable>> {
    let list = owners
        .iter()
        .map(|o| format!("'{}'", o.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    if list.is_empty() {
        return Ok(vec![]);
    }
    // One table by bind variables: a literal in these joins over the dictionary is planned afresh each
    // time, which took 0.8 s a table, and 0.04 s with binds.
    let (of, binds): (String, Vec<&dyn oracle::sql_type::ToSql>) = match &only {
        Some(t) => (
            "c.owner = :1 AND c.table_name = :2".into(),
            vec![&owners[0], t],
        ),
        None => (format!("c.owner IN ({list})"), vec![]),
    };
    let mut tables: BTreeMap<(String, String), OraTable> = BTreeMap::new();
    let sql = format!(
        "SELECT c.owner, c.table_name, c.column_name, c.data_type, c.data_length, c.data_precision, c.data_scale, \
                c.char_length, c.nullable, c.column_id, c.data_default \
         FROM all_tab_columns c JOIN all_tables t ON t.owner = c.owner AND t.table_name = c.table_name \
         WHERE {of} AND t.nested = 'NO' AND t.temporary = 'N' AND t.iot_type IS NULL \
           AND t.table_name NOT LIKE 'BIN$%' AND t.table_name NOT LIKE 'MLOG$%' \
         ORDER BY c.owner, c.table_name, c.column_id"
    );
    for row in conn.query(&sql, &binds)? {
        let r = row?;
        let owner: String = r.get(0)?;
        let table: String = r.get(1)?;
        let default: Option<String> = r.get(10)?;
        let col = OraColumn {
            name: r.get(2)?,
            data_type: r.get(3)?,
            length: r.get::<_, Option<u32>>(4)?.unwrap_or(0),
            precision: r.get(5)?,
            scale: r.get(6)?,
            char_length: r.get::<_, Option<u32>>(7)?.unwrap_or(0),
            nullable: r.get::<_, String>(8)? == "Y",
            position: r.get(9)?,
            default: default
                .map(|d| d.trim().to_string())
                .filter(|d| !d.is_empty() && !d.eq_ignore_ascii_case("NULL")),
        };
        tables
            .entry((owner.clone(), table.clone()))
            .or_insert_with(|| OraTable {
                id: TableId::new(db, &owner, &table),
                columns: vec![],
                primary_key: vec![],
            })
            .columns
            .push(col);
    }
    let pk_sql = format!(
        "SELECT c.owner, c.table_name, cc.column_name FROM all_constraints c \
         JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name AND cc.table_name = c.table_name \
         WHERE c.constraint_type = 'P' AND {of} ORDER BY c.owner, c.table_name, cc.position"
    );
    for row in conn.query(&pk_sql, &binds)? {
        let r = row?;
        let k = (r.get::<_, String>(0)?, r.get::<_, String>(1)?);
        if let Some(t) = tables.get_mut(&k) {
            t.primary_key.push(r.get(2)?);
        }
    }
    Ok(tables.into_values().collect())
}

/// One table, as it is now, without reading the owner's whole catalog.
pub fn read_table(conn: &Connection, id: &TableId) -> Result<Option<OraTable>> {
    let owner = std::slice::from_ref(&id.schema);
    Ok(read(conn, &id.db, owner, Some(&id.table))?
        .into_iter()
        .find(|t| t.id.table == id.table))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_type_drops_sizes() {
        let c = |t: &str| OraColumn {
            name: "X".into(),
            data_type: t.into(),
            length: 0,
            precision: None,
            scale: None,
            char_length: 0,
            nullable: true,
            position: 1,
            default: None,
        };
        assert_eq!(
            c("TIMESTAMP(6) WITH TIME ZONE").base_type(),
            "TIMESTAMP WITH TIME ZONE"
        );
        assert_eq!(
            c("INTERVAL DAY(3) TO SECOND(6)").base_type(),
            "INTERVAL DAY TO SECOND"
        );
        assert_eq!(c("NUMBER").base_type(), "NUMBER");
    }
}
