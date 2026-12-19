//! ekos-cdc's MySQL and MariaDB connector on the binlog (EKOS RFC 0306).
//!
//! The connector registers as a replica and reads the row-based binlog over the replication protocol
//! (`mysql` 28 / `mysql_common`, RFC 0306 §2). Binlog rows carry columns by position only, so the table
//! structure at every position is kept by replaying DDL through EKOS's `ekos-ddl-replay` (RFC 0323),
//! persisted in the schema history. Output is what Debezium's MySQL connector emits.

pub mod connector;
pub mod history;
pub mod json;
pub mod offset;
pub mod preflight;
pub mod read;
pub mod schema_change;
pub mod types;

use anyhow::{Result, bail};
use cdc_core::config::{Config, KeyClass};
use cdc_core::envelope::EnvelopeBuilder;
use cdc_core::filters::Filters;
use cdc_core::schema::{Schema, Type};
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use serde_json::Value as Json;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::sync::mpsc::Sender;

pub const CONNECTOR_CLASS: &str = "io.debezium.connector.mysql.MySqlConnector";
pub const MARIADB_CONNECTOR_CLASS: &str = "io.debezium.connector.mariadb.MariaDbConnector";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    MySql,
    MariaDb,
}

impl Flavor {
    /// The `connector` field and Connect schema names (`mysql`, `mariadb`).
    pub fn name(self) -> &'static str {
        match self {
            Flavor::MySql => "mysql",
            Flavor::MariaDb => "mariadb",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    Initial,
    InitialOnly,
    /// `no_data` (also `schema_only`): the structure, then streaming.
    NoData,
    WhenNeeded,
    Never,
    Always,
}

/// How the connector reaches the server.
#[derive(Debug, Clone)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub connect_timeout_ms: u64,
}

impl Endpoint {
    pub fn opts(&self) -> mysql::Opts {
        mysql::OptsBuilder::new()
            .ip_or_hostname(Some(self.host.clone()))
            .tcp_port(self.port)
            .user(Some(self.user.clone()))
            .pass(Some(self.password.clone()))
            .tcp_connect_timeout(Some(std::time::Duration::from_millis(
                self.connect_timeout_ms,
            )))
            .prefer_socket(false)
            .into()
    }

    /// A session in UTC with `utf8mb4` text: `TIMESTAMP` values read as UTC, text as UTF-8.
    pub fn connect(&self) -> Result<mysql::Conn> {
        use mysql::prelude::Queryable;
        let mut c = mysql::Conn::new(self.opts())?;
        c.query_drop("SET time_zone = '+00:00', NAMES utf8mb4")?;
        Ok(c)
    }
}

/// Everything the connector reads from the configuration.
#[derive(Debug, Clone)]
pub struct MySqlConfig {
    pub flavor: Flavor,
    pub endpoint: Endpoint,
    pub server_id: u32,
    pub prefix: String,
    pub snapshot_mode: SnapshotMode,
    pub modes: types::Modes,
    pub tombstones_on_delete: bool,
    pub schemas_enable: bool,
    pub key_columns: types::KeyColumns,
    pub include_schema_changes: bool,
    pub table_include_list: Vec<String>,
    pub offset_mid_transaction: bool,
}

impl MySqlConfig {
    pub fn from_config(c: &Config) -> Result<Self> {
        let class = c.str_or("connector.class", CONNECTOR_CLASS)?;
        let flavor = if class.ends_with("MariaDbConnector") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        let ssl = c.str_or("database.ssl.mode", "preferred")?;
        if !matches!(
            ssl.as_str(),
            "disabled" | "preferred" | "disable" | "prefer"
        ) {
            bail!("database.ssl.mode `{ssl}` is not supported yet (disabled, preferred)");
        }
        let endpoint = Endpoint {
            host: c.require("database.hostname")?,
            port: c.str_or("database.port", "3306")?.parse()?,
            user: c.require("database.user")?,
            password: c.require("database.password")?,
            connect_timeout_ms: c.u64_or("connect.timeout.ms", 30_000)?,
        };
        let snapshot_mode = match c.str_or("snapshot.mode", "initial")?.as_str() {
            "initial" => SnapshotMode::Initial,
            "initial_only" => SnapshotMode::InitialOnly,
            "no_data" | "schema_only" => SnapshotMode::NoData,
            "when_needed" => SnapshotMode::WhenNeeded,
            "never" => SnapshotMode::Never,
            "always" => SnapshotMode::Always,
            o => bail!(
                "snapshot.mode `{o}` is not supported (initial, initial_only, no_data, when_needed, never, always)"
            ),
        };
        let server_id: u32 = c.require("database.server.id")?.parse()?;
        Ok(MySqlConfig {
            flavor,
            endpoint,
            server_id,
            prefix: c.require("topic.prefix")?,
            snapshot_mode,
            modes: types::Modes::from_config(c)?,
            tombstones_on_delete: c.bool_or("tombstones.on.delete", true)?,
            schemas_enable: c.bool_or(
                "value.converter.schemas.enable",
                c.bool_or("key.converter.schemas.enable", true)?,
            )?,
            key_columns: types::KeyColumns::parse(&c.str_or("message.key.columns", "")?)?,
            include_schema_changes: c.bool_or("include.schema.changes", true)?,
            table_include_list: c.list("table.include.list")?,
            offset_mid_transaction: c.bool_or(
                "ekos.offset.mid.transaction",
                c.str_or("ekos.sink.type", "stdout")? != "iceberg",
            )?,
        })
    }
}

/// The filters, with MySQL's database lists read as the schema lists (a MySQL table's "schema" is its
/// database).
pub fn filters(c: &Config) -> Result<Filters> {
    let mut c = c.clone();
    for (from, to) in [
        ("database.include.list", "schema.include.list"),
        ("database.exclude.list", "schema.exclude.list"),
    ] {
        if let Some(v) = c.get(from)? {
            c.set(to, &v);
        }
    }
    Filters::from_config(&c)
}

/// The `source` block schema (Debezium 3.7.1, `io.debezium.connector.mysql.Source`).
pub fn source_schema(flavor: Flavor) -> Schema {
    let s = |o: bool| Schema::new(Type::String).optional(o);
    let i64o = || Schema::new(Type::Int64).optional(true);
    Schema::strct()
        .field("version", s(false))
        .field("connector", s(false))
        .field("name", s(false))
        .field("ts_ms", Schema::new(Type::Int64))
        .field(
            "snapshot",
            Schema::new(Type::String)
                .optional(true)
                .named(cdc_core::logical::ENUM)
                .version(1)
                .param(
                    "allowed",
                    "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental",
                )
                .default_value(Json::String("false".into())),
        )
        .field("db", s(false))
        .field("sequence", s(true))
        .field("ts_us", i64o())
        .field("ts_ns", i64o())
        .field("table", s(true))
        .field("server_id", Schema::new(Type::Int64))
        .field("gtid", s(true))
        .field("file", s(false))
        .field("pos", Schema::new(Type::Int64))
        .field("row", Schema::new(Type::Int32))
        .field("thread", i64o())
        .field("query", s(true))
        .named(format!("io.debezium.connector.{}.Source", flavor.name()))
        .version(1)
}

pub fn envelope_builder(cfg: &MySqlConfig) -> EnvelopeBuilder {
    let run_id = format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    EnvelopeBuilder {
        prefix: cfg.prefix.clone(),
        schemas_enable: cfg.schemas_enable,
        tombstones_on_delete: cfg.tombstones_on_delete,
        source_schema: source_schema(cfg.flavor),
        connector_name: cfg.flavor.name().into(),
        run_id,
        own_version: cdc_core::VERSION.into(),
        // `TableId { db, schema: db, table }`: topics are `<prefix>.<db>.<table>`.
        topic_includes_database: false,
    }
}

/// Runs the connector until `stop` is set or a fatal error. Synchronous: the binlog client blocks, so
/// the caller runs this on a blocking thread.
pub fn run(
    c: &Config,
    offset: Option<Json>,
    history: Box<dyn cdc_state::SchemaHistoryStore>,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let cfg = MySqlConfig::from_config(c)?;
    let filters = filters(c)?;
    let mut con = connector::Connector::new(cfg, filters, history, tx, metrics, stop)?;
    con.run(offset)
}

/// Debezium MySQL / MariaDB keys and how ekos-cdc treats them (RFC 0306). `None`: unknown.
pub fn classify(key: &str) -> Option<KeyClass> {
    use KeyClass::*;
    const SUPPORTED: &[&str] = &[
        "name",
        "topic.prefix",
        "database.hostname",
        "database.port",
        "database.user",
        "database.password",
        "database.server.id",
        "database.ssl.mode",
        "database.include.list",
        "database.exclude.list",
        "table.include.list",
        "table.exclude.list",
        "column.include.list",
        "column.exclude.list",
        "snapshot.mode",
        "message.key.columns",
        "decimal.handling.mode",
        "time.precision.mode",
        "bigint.unsigned.handling.mode",
        "binary.handling.mode",
        "tombstones.on.delete",
        "include.schema.changes",
        "max.batch.size",
        "max.queue.size",
        "poll.interval.ms",
        "skipped.operations",
        "connect.timeout.ms",
        "offset.flush.interval.ms",
        "key.converter.schemas.enable",
        "value.converter.schemas.enable",
        "schema.history.internal.file.filename",
    ];
    const MAPPED: &[&str] = &[
        "connector.class",
        "offset.storage.file.filename",
        "offset.storage",
        "schema.history.internal",
    ];
    const NOT_APPLICABLE: &[&str] = &[
        "tasks.max",
        "key.converter",
        "value.converter",
        "errors.tolerance",
        "errors.log.enable",
        "snapshot.fetch.size",
        "snapshot.max.threads",
        "snapshot.locking.mode",
        "provide.transaction.metadata",
        "notification.enabled.channels",
        "retriable.restart.connector.wait.ms",
        "event.processing.failure.handling.mode",
        "include.unknown.datatypes",
        "database.server.id.offset",
        "connect.keep.alive",
        "connect.keep.alive.interval.ms",
    ];
    if key.starts_with("ekos.") || SUPPORTED.contains(&key) {
        return Some(Supported);
    }
    if MAPPED.contains(&key) || key.starts_with("offset.storage.") {
        return Some(Mapped);
    }
    // ekos-cdc keeps the schema history in its own file; Kafka-stored history settings do not apply.
    if NOT_APPLICABLE.contains(&key)
        || key.starts_with("topic.creation.")
        || key.starts_with("schema.history.internal.")
    {
        return Some(NotApplicable);
    }
    if key.starts_with("transforms")
        || key.starts_with("predicates")
        || key.starts_with("converters")
        || key.starts_with("post.processors")
        || key.starts_with("signal.")
        || key.starts_with("incremental.snapshot.")
        || key.starts_with("heartbeat.")
        || key.starts_with("gtid.source.")
        || key == "database.initial.statements"
    {
        return Some(Unsupported);
    }
    None
}
