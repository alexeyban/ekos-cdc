//! The schema history (EKOS RFC 0306 §4): every DDL statement the connector applied to its table model,
//! with its binlog position, as JSON lines. A restart rebuilds the model by replaying the statements up to
//! the stored offset, so rows written before a later DDL are decoded with the structure they were
//! written with. A snapshot starts the history afresh (a `reset` record).

use crate::offset::at_or_before;
use anyhow::Result;
use cdc_state::SchemaHistoryStore;
use ekos_ddl_replay::{ReplayError, ServerDefaults, SessionContext, TableChange, TableModel};
use serde_json::{Value as Json, json};

pub struct History {
    store: Box<dyn SchemaHistoryStore>,
    defaults: ServerDefaults,
    pub model: TableModel,
}

impl History {
    pub fn new(store: Box<dyn SchemaHistoryStore>, defaults: ServerDefaults) -> Self {
        History {
            store,
            model: TableModel::new(defaults.clone()),
            defaults,
        }
    }

    /// Starts a new history at a snapshot position, with the server's defaults as read then.
    pub fn reset(&mut self, file: &str, pos: u64, defaults: ServerDefaults) -> Result<()> {
        self.defaults = defaults;
        self.model = TableModel::new(self.defaults.clone());
        self.store.append(&json!({
            "reset": true, "file": file, "pos": pos,
            "defaults": serde_json::to_value(&self.defaults)?,
        }))
    }

    /// Records one statement, then applies it. The record comes first, so a replay meets the same
    /// statement and reaches the same result, error included.
    pub fn apply(
        &mut self,
        file: &str,
        pos: u64,
        database: Option<&str>,
        ddl: &str,
    ) -> Result<std::result::Result<Vec<TableChange>, ReplayError>> {
        self.store.append(&json!({
            "file": file, "pos": pos, "database": database, "ddl": ddl,
        }))?;
        let ctx = SessionContext {
            database: database.map(str::to_string),
        };
        Ok(self.model.apply(ddl, &ctx))
    }

    /// Rebuilds the model from the records at or before `(file, pos)`, from the last reset there.
    /// `false`: there is no history (an offset imported from Debezium, or a lost file).
    pub fn restore(&mut self, file: &str, pos: u64) -> Result<bool> {
        let records = self.store.load()?;
        let upto = |r: &Json| {
            let f = r["file"].as_str().unwrap_or("");
            let p = r["pos"].as_u64().unwrap_or(0);
            at_or_before((f, p), (file, pos))
        };
        let Some(start) = records
            .iter()
            .rposition(|r| r["reset"] == json!(true) && upto(r))
        else {
            return Ok(false);
        };
        if let Ok(d) = serde_json::from_value(records[start]["defaults"].clone()) {
            self.defaults = d;
        }
        self.model = TableModel::new(self.defaults.clone());
        let mut n = 0;
        for r in &records[start + 1..] {
            if r["reset"] == json!(true) || !upto(r) {
                break;
            }
            let ctx = SessionContext {
                database: r["database"].as_str().map(str::to_string),
            };
            let _ = self
                .model
                .apply(r["ddl"].as_str().unwrap_or_default(), &ctx);
            n += 1;
        }
        tracing::info!(
            statements = n,
            file,
            pos,
            "table model restored from the schema history"
        );
        Ok(true)
    }
}
