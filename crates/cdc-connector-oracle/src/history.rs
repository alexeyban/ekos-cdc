//! Schema history (RFC 0302 §5): each table's structure versioned by SCN, persisted as JSON lines.
//! A row is decoded with the version valid at its SCN, so a replay after a restart, or a lagging
//! reader, decodes old rows with the old structure.

use crate::catalog::OraTable;
use crate::keys::KeyColumns;
use crate::types::{self, Kind, Modes};
use anyhow::Result;
use cdc_core::envelope::{Column, TableDef, TableId};
use cdc_core::filters::Filters;
use cdc_state::SchemaHistoryStore;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct Version {
    pub scn: u64,
    /// `None`: the table was dropped at this SCN.
    pub table: Option<OraTable>,
}

/// A table version prepared for conversion.
#[derive(Debug, Clone)]
pub struct Compiled {
    pub def: TableDef,
    /// The envelope and key schemas, rendered at the first event (`EnvelopeBuilder::prepare`).
    pub prepared: std::sync::OnceLock<cdc_core::envelope::Prepared>,
    pub ora: OraTable,
    /// Per emitted column: its kind and its index in `ora.columns`.
    pub cols: Vec<(Kind, usize)>,
}

impl Compiled {
    pub fn build(ora: &OraTable, filters: &Filters, keys: &KeyColumns, modes: &Modes) -> Compiled {
        let mut columns = vec![];
        let mut cols = vec![];
        let key_override = keys.for_table(&ora.id.db, &ora.id.schema, &ora.id.table);
        let key: Vec<String> = match key_override {
            Some(k) => k.to_vec(),
            None => ora.primary_key.clone(),
        };
        for (i, c) in ora.columns.iter().enumerate() {
            if !filters.column(&ora.id.schema, &ora.id.table, &c.name) {
                continue;
            }
            let Some(k) = types::kind(c) else {
                tracing::warn!(table = %ora.id, column = %c.name, data_type = %c.data_type, "column type not supported; column skipped");
                continue;
            };
            let mut c2 = c.clone();
            // Key columns from message.key.columns are emitted as required in the key only; the value
            // keeps the column's own nullability.
            if key.contains(&c.name) && key_override.is_none() {
                c2.nullable = false;
            }
            columns.push(Column {
                name: c.name.clone(),
                schema: types::schema(&c2, k, modes),
            });
            cols.push((k, i));
        }
        let key = key
            .into_iter()
            .filter(|k| columns.iter().any(|c| &c.name == k))
            .collect();
        Compiled {
            prepared: std::sync::OnceLock::new(),
            def: TableDef {
                id: ora.id.clone(),
                columns,
                key,
            },
            ora: ora.clone(),
            cols,
        }
    }
}

pub struct History {
    versions: HashMap<TableId, Vec<Version>>,
    store: Box<dyn SchemaHistoryStore>,
    compiled: HashMap<(TableId, u64), Arc<Compiled>>,
}

impl History {
    pub fn load(store: Box<dyn SchemaHistoryStore>) -> Result<Self> {
        let mut versions: HashMap<TableId, Vec<Version>> = HashMap::new();
        for rec in store.load()? {
            let scn: u64 = rec["scn"].as_str().unwrap_or("0").parse().unwrap_or(0);
            let id: TableId = serde_json::from_value(rec["id"].clone())?;
            let table: Option<OraTable> = if rec["table"].is_null() {
                None
            } else {
                Some(serde_json::from_value(rec["table"].clone())?)
            };
            versions.entry(id).or_default().push(Version { scn, table });
        }
        for v in versions.values_mut() {
            v.sort_by_key(|x| x.scn);
        }
        Ok(History {
            versions,
            store,
            compiled: HashMap::new(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.versions.is_empty()
    }

    /// Appends a version. `ddl` is kept for people reading the file.
    pub fn record(
        &mut self,
        scn: u64,
        id: &TableId,
        table: Option<&OraTable>,
        ddl: &str,
    ) -> Result<()> {
        self.store
            .append(&json!({"scn": scn.to_string(), "id": id, "table": table, "ddl": ddl}))?;
        let v = self.versions.entry(id.clone()).or_default();
        v.push(Version {
            scn,
            table: table.cloned(),
        });
        v.sort_by_key(|x| x.scn);
        Ok(())
    }

    /// The version valid for a row at `scn`: the latest recorded strictly before it.
    pub fn at(&self, id: &TableId, scn: u64) -> Option<(&OraTable, u64)> {
        let v = self.versions.get(id)?;
        let found = v.iter().rev().find(|x| x.scn < scn).or_else(|| v.first())?;
        found.table.as_ref().map(|t| (t, found.scn))
    }

    pub fn latest(&self, id: &TableId) -> Option<&OraTable> {
        self.versions.get(id)?.last()?.table.as_ref()
    }

    pub fn compiled(
        &mut self,
        id: &TableId,
        scn: u64,
        filters: &Filters,
        keys: &KeyColumns,
        modes: &Modes,
    ) -> Option<Arc<Compiled>> {
        let (t, vscn) = self.at(id, scn)?;
        let key = (id.clone(), vscn);
        if let Some(c) = self.compiled.get(&key) {
            return Some(c.clone());
        }
        let c = Arc::new(Compiled::build(t, filters, keys, modes));
        self.compiled.insert(key, c.clone());
        Some(c)
    }

    pub fn known_tables(&self) -> Vec<TableId> {
        let mut v: Vec<TableId> = self
            .versions
            .iter()
            .filter(|(_, v)| v.last().is_some_and(|x| x.table.is_some()))
            .map(|(k, _)| k.clone())
            .collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::OraColumn;

    struct Mem(Vec<serde_json::Value>);
    impl SchemaHistoryStore for Mem {
        fn load(&self) -> Result<Vec<serde_json::Value>> {
            Ok(self.0.clone())
        }
        fn append(&mut self, r: &serde_json::Value) -> Result<()> {
            self.0.push(r.clone());
            Ok(())
        }
    }

    fn table(cols: &[&str]) -> OraTable {
        OraTable {
            id: TableId::new("P", "APP", "T"),
            columns: cols
                .iter()
                .enumerate()
                .map(|(i, n)| OraColumn {
                    name: n.to_string(),
                    data_type: "VARCHAR2".into(),
                    length: 10,
                    precision: None,
                    scale: None,
                    char_length: 10,
                    nullable: true,
                    position: i as u32 + 1,
                    default: None,
                })
                .collect(),
            primary_key: vec!["A".into()],
        }
    }

    #[test]
    fn rows_use_the_version_valid_at_their_scn() {
        let mut h = History::load(Box::new(Mem(vec![]))).unwrap();
        let id = TableId::new("P", "APP", "T");
        h.record(100, &id, Some(&table(&["A", "B"])), "snapshot")
            .unwrap();
        h.record(
            200,
            &id,
            Some(&table(&["A", "B", "C"])),
            "ALTER TABLE t ADD (c …)",
        )
        .unwrap();
        assert_eq!(h.at(&id, 150).unwrap().0.columns.len(), 2);
        assert_eq!(h.at(&id, 200).unwrap().0.columns.len(), 2);
        assert_eq!(h.at(&id, 201).unwrap().0.columns.len(), 3);
        // Persisted and reloaded.
        let saved = std::mem::replace(&mut h.store, Box::new(Mem(vec![])));
        let h2 = History::load(saved).unwrap();
        assert_eq!(h2.at(&id, 201).unwrap().0.columns.len(), 3);
        let f = Filters::default();
        let mut h2 = h2;
        let c = h2
            .compiled(&id, 300, &f, &KeyColumns::default(), &Modes::default())
            .unwrap();
        assert_eq!(c.def.key, vec!["A"]);
        assert!(!c.def.columns[0].schema.optional);
    }
}
