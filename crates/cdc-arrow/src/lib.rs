//! Source rows as Arrow batches in an Iceberg table's types (RFC 0303 §3). The Iceberg sink writes change
//! events with it and the lakehouse's native engine scheduled loads (EKOS RFC 0308 §6), so a table holds
//! the same values whichever way its rows came.

pub mod arrow;
pub mod convert;
pub mod event;

use crate::event::Fields;
use std::sync::Arc;

/// The four columns the lakehouse adds to every bronze table (RFC 0192).
pub const EKOS_COLUMNS: [&str; 4] = [
    "_ekos_loaded_at",
    "_ekos_run_id",
    "_ekos_source_lsn",
    "_ekos_op",
];

/// One row waiting to be written.
#[derive(Debug, Clone)]
pub struct Row {
    pub fields: Arc<Fields>,
    pub values: Vec<serde_json::Value>,
    pub op: &'static str,
    pub lsn: String,
    pub loaded_at: i64,
    pub run_id: String,
}
