//! A captured table compiled for the envelope: emitted columns, kinds, key, rendered schemas; and the
//! schema history that says which shape a table had at an LSN.

use crate::catalog::SqlTable;
use crate::lsn::Lsn;
use crate::types::{self, Kind, Modes};
use anyhow::{Context, Result};
use cdc_core::envelope::{Column, EnvelopeBuilder, Prepared, TableDef, TableId};
use cdc_core::filters::Filters;
use cdc_state::SchemaHistoryStore;
use regex::Regex;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

/// `message.key.columns`: `<table regex>:<col>[,<col>…]` entries separated by `;`, the table as
/// `SCHEMA.TABLE` or `DB.SCHEMA.TABLE`. Column names keep their case.
#[derive(Debug, Clone, Default)]
pub struct KeyColumns(Vec<(Regex, Vec<String>)>);

impl KeyColumns {
    pub fn parse(v: &str) -> Result<Self> {
        let mut out = vec![];
        for entry in v.split(';').map(str::trim).filter(|e| !e.is_empty()) {
            let (t, cols) = entry.rsplit_once(':').with_context(|| {
                format!("message.key.columns entry `{entry}` needs `table:columns`")
            })?;
            let re = Regex::new(&format!("(?i)^(?:{t})$"))
                .with_context(|| format!("bad table pattern `{t}`"))?;
            out.push((
                re,
                cols.split(',')
                    .map(|c| c.trim().to_string())
                    .filter(|c| !c.is_empty())
                    .collect(),
            ));
        }
        Ok(KeyColumns(out))
    }

    pub fn for_table(&self, id: &TableId) -> Option<&[String]> {
        let two = format!("{}.{}", id.schema, id.table);
        let three = format!("{}.{}.{}", id.db, id.schema, id.table);
        self.0
            .iter()
            .find(|(r, _)| r.is_match(&two) || r.is_match(&three))
            .map(|(_, c)| c.as_slice())
    }
}

pub struct Compiled {
    pub def: TableDef,
    pub prepared: Prepared,
    pub sql: SqlTable,
    /// Per emitted column: its kind and whether it is a LOB column.
    pub cols: Vec<(Kind, bool)>,
}

impl Compiled {
    /// `sql` is the table restricted to its capture instance's columns.
    pub fn build(
        sql: &SqlTable,
        filters: &Filters,
        keys: &KeyColumns,
        modes: &Modes,
        builder: &EnvelopeBuilder,
    ) -> Result<Compiled> {
        let mut kept = sql.clone();
        kept.columns
            .retain(|c| filters.column(&sql.id.schema, &sql.id.table, &c.name));
        let mut columns = vec![];
        let mut cols = vec![];
        for c in &kept.columns {
            let k = c.kind()?;
            let mut s = types::schema(k, c.nullable, modes);
            if let Some(d) = types::default_value(c, k, modes) {
                s = s.default_value(d);
            }
            columns.push(Column {
                name: c.name.clone(),
                schema: s,
            });
            cols.push((k, c.is_lob()));
        }
        let key: Vec<String> = match keys.for_table(&sql.id) {
            Some(k) => k
                .iter()
                .filter_map(|n| {
                    kept.columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(n))
                        .map(|c| c.name.clone())
                })
                .collect(),
            // A key column the column lists leave out leaves the key too.
            None => sql
                .primary_key
                .iter()
                .filter(|k| kept.columns.iter().any(|c| &c.name == *k))
                .cloned()
                .collect(),
        };
        let def = TableDef {
            id: sql.id.clone(),
            columns,
            key,
        };
        let prepared = builder.prepare(&def);
        Ok(Compiled {
            def,
            prepared,
            sql: kept,
            cols,
        })
    }

    /// Column names as selected, in emitted order.
    pub fn select_list(&self, alias: &str) -> String {
        self.sql
            .columns
            .iter()
            .map(|c| c.select_expr(alias))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Each table's shapes by LSN, persisted as JSON lines `{db, lsn, id, table}` (`table` null: gone).
pub struct History {
    store: Box<dyn SchemaHistoryStore>,
    versions: BTreeMap<TableId, Vec<(Lsn, Option<SqlTable>)>>,
    compiled: BTreeMap<(TableId, Lsn), Arc<Compiled>>,
}

impl History {
    pub fn load(store: Box<dyn SchemaHistoryStore>) -> Result<History> {
        let mut versions: BTreeMap<TableId, Vec<(Lsn, Option<SqlTable>)>> = BTreeMap::new();
        for r in store.load()? {
            let lsn = Lsn::parse(r["lsn"].as_str().unwrap_or_default())?;
            let id: TableId = serde_json::from_value(r["id"].clone())?;
            let table: Option<SqlTable> = serde_json::from_value(r["table"].clone())?;
            versions.entry(id).or_default().push((lsn, table));
        }
        for v in versions.values_mut() {
            v.sort_by_key(|x| x.0);
        }
        Ok(History {
            store,
            versions,
            compiled: BTreeMap::new(),
        })
    }

    pub fn record(&mut self, lsn: Lsn, t: &SqlTable, why: &str) -> Result<()> {
        let id = t.id.clone();
        self.store.append(&json!({
            "db": id.db, "lsn": lsn.to_string(), "id": id, "table": t, "why": why
        }))?;
        let v = self.versions.entry(id).or_default();
        v.retain(|(l, _)| *l != lsn);
        v.push((lsn, Some(t.clone())));
        v.sort_by_key(|x| x.0);
        Ok(())
    }

    /// The table's shape at `lsn`: the newest version recorded at or before it.
    pub fn at(&self, id: &TableId, lsn: Lsn) -> Option<(&SqlTable, Lsn)> {
        let v = self.versions.get(id)?;
        let (l, t) = v.iter().rev().find(|(l, _)| *l <= lsn)?;
        t.as_ref().map(|t| (t, *l))
    }

    pub fn latest(&self, id: &TableId) -> Option<&SqlTable> {
        self.versions.get(id)?.last()?.1.as_ref()
    }

    pub fn knows(&self, id: &TableId) -> bool {
        self.versions.contains_key(id)
    }

    pub fn compiled(
        &mut self,
        id: &TableId,
        lsn: Lsn,
        filters: &Filters,
        keys: &KeyColumns,
        modes: &Modes,
        builder: &EnvelopeBuilder,
    ) -> Result<Option<Arc<Compiled>>> {
        let Some((t, at)) = self.at(id, lsn) else {
            return Ok(None);
        };
        let k = (id.clone(), at);
        if let Some(c) = self.compiled.get(&k) {
            return Ok(Some(c.clone()));
        }
        let c = Arc::new(Compiled::build(t, filters, keys, modes, builder)?);
        self.compiled.insert(k, c.clone());
        Ok(Some(c))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_columns_keep_case_and_match_two_or_three_parts() {
        let k = KeyColumns::parse("app.keyed:Code; conf.app.t2:a, b").unwrap();
        let id = |t: &str| TableId::new("conf", "app", t);
        assert_eq!(k.for_table(&id("keyed")), Some(&["Code".to_string()][..]));
        assert_eq!(k.for_table(&id("t2")).unwrap().len(), 2);
        assert!(k.for_table(&id("x")).is_none());
    }
}
