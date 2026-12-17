//! Logical decoding messages (`pg_logical_emit_message`) as Debezium's message events (RFC 0307 §3):
//! topic `<prefix>.message`, key `{prefix}`, value `{op: "m", ts_ms, source, transaction, message:
//! {prefix, content}}`, no context headers (recorded, `messages`).

use crate::PostgresConfig;
use anyhow::{Context, Result};
use cdc_core::envelope::OutRecord;
use cdc_core::schema::{Schema, Type, with_schema};
use regex::Regex;
use serde_json::{Value as Json, json};

/// `message.prefix.include.list` / `message.prefix.exclude.list`.
#[derive(Debug, Clone, Default)]
pub struct PrefixFilter {
    include: Vec<Regex>,
    exclude: Vec<Regex>,
}

impl PrefixFilter {
    pub fn new(include: &[String], exclude: &[String]) -> Result<Self> {
        let compile = |v: &[String]| -> Result<Vec<Regex>> {
            v.iter()
                .map(|p| {
                    Regex::new(&format!("^(?:{p})$"))
                        .with_context(|| format!("bad prefix pattern `{p}`"))
                })
                .collect()
        };
        Ok(PrefixFilter {
            include: compile(include)?,
            exclude: compile(exclude)?,
        })
    }

    pub fn admits(&self, prefix: &str) -> bool {
        if !self.include.is_empty() {
            return self.include.iter().any(|r| r.is_match(prefix));
        }
        !self.exclude.iter().any(|r| r.is_match(prefix))
    }
}

fn key_schema() -> Schema {
    Schema::strct()
        .field("prefix", Schema::new(Type::String).optional(true))
        .named("io.debezium.connector.postgresql.MessageKey")
        .version(1)
}

fn value_schema() -> Schema {
    Schema::strct()
        .field("op", Schema::new(Type::String))
        .field("ts_ms", Schema::new(Type::Int64).optional(true))
        .field("source", crate::source_schema())
        .field("transaction", cdc_core::envelope::transaction_schema())
        .field(
            "message",
            Schema::strct()
                .field("prefix", Schema::new(Type::String).optional(true))
                .field("content", Schema::new(Type::Bytes).optional(true))
                .named("io.debezium.connector.postgresql.Message")
                .version(1),
        )
        .named("io.debezium.connector.postgresql.MessageValue")
        .version(1)
}

/// One message event.
pub fn record(
    cfg: &PostgresConfig,
    prefix: &str,
    content: &[u8],
    source: Json,
    now_ms: i64,
) -> OutRecord {
    let payload = json!({
        "op": "m",
        "ts_ms": now_ms,
        "source": source,
        "transaction": null,
        "message": {"prefix": prefix, "content": cdc_core::logical::b64(content)},
    });
    OutRecord {
        topic: format!("{}.message", cfg.prefix),
        key: Some(with_schema(
            &key_schema(),
            json!({"prefix": prefix}),
            cfg.schemas_enable,
        )),
        value: Some(with_schema(&value_schema(), payload, cfg.schemas_enable)),
        headers: vec![],
    }
}
