//! ekos-cdc's SQL Server connector on SQL Server's change data capture (EKOS RFC 0305).
//!
//! SQL Server's capture job reads the transaction log and writes every committed change into a change
//! table per capture instance; this connector polls those tables by LSN, as Debezium's SQL Server
//! connector does, and emits what that connector emits. `tiberius` is async, so the connector runs as a
//! task on the pipeline's runtime (RFC 0305 §11, finding 2).

pub mod catalog;
pub mod conn;
pub mod connector;
pub mod lsn;
pub mod offset;
pub mod preflight;
pub mod read;
pub mod schema_change;
pub mod table;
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

pub const CONNECTOR_CLASS: &str = "io.debezium.connector.sqlserver.SqlServerConnector";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    Initial,
    InitialOnly,
    NoData,
    WhenNeeded,
    Never,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Snapshot,
    Exclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryMode {
    Direct,
    Function,
}

/// Everything the connector reads from the configuration.
#[derive(Debug, Clone)]
pub struct SqlServerConfig {
    pub endpoint: conn::Endpoint,
    pub databases: Vec<String>,
    pub prefix: String,
    pub snapshot_mode: SnapshotMode,
    pub isolation: Isolation,
    pub lock_timeout_ms: u64,
    pub modes: types::Modes,
    pub include_schema_changes: bool,
    pub tombstones_on_delete: bool,
    pub schemas_enable: bool,
    pub key_columns: table::KeyColumns,
    pub query_mode: QueryMode,
    pub max_iteration_transactions: u64,
    pub poll_interval_ms: u64,
    pub store_only_captured: bool,
    pub include_list: Vec<String>,
    /// See the Oracle connector: off for the Iceberg sink (RFC 0303 §5).
    pub offset_mid_transaction: bool,
}

impl SqlServerConfig {
    pub fn from_config(c: &Config) -> Result<Self> {
        let instance = c.get("database.instance")?.filter(|s| !s.is_empty());
        let port = match c.get("database.port")? {
            Some(p) => Some(p.parse()?),
            None if instance.is_some() => None,
            None => Some(1433),
        };
        let mut databases = c.list("database.names")?;
        if databases.is_empty()
            && let Some(d) = c.get("database.dbname")?
        {
            databases.push(d);
        }
        if databases.is_empty() {
            bail!("database.names is required: the databases to capture");
        }
        let flag = |k: &str, d: bool| -> Result<bool> {
            Ok(match c.get(k)? {
                Some(v) => v.eq_ignore_ascii_case("true"),
                None => d,
            })
        };
        let endpoint = conn::Endpoint {
            host: c.require("database.hostname")?,
            port,
            instance,
            user: c.require("database.user")?,
            password: c.require("database.password")?,
            encrypt: flag("database.encrypt", flag("driver.encrypt", true)?)?,
            trust_server_certificate: flag(
                "database.trustServerCertificate",
                flag("driver.trustServerCertificate", false)?,
            )?,
            read_only_intent: c
                .str_or("database.applicationIntent", "ReadWrite")?
                .eq_ignore_ascii_case("ReadOnly"),
        };
        let snapshot_mode = match c.str_or("snapshot.mode", "initial")?.as_str() {
            "initial" => SnapshotMode::Initial,
            "initial_only" => SnapshotMode::InitialOnly,
            "no_data" | "schema_only" => SnapshotMode::NoData,
            "when_needed" => SnapshotMode::WhenNeeded,
            "never" => SnapshotMode::Never,
            other => bail!(
                "snapshot.mode `{other}` is not supported (initial, initial_only, no_data, schema_only, when_needed, never)"
            ),
        };
        let isolation = match c
            .str_or("snapshot.isolation.mode", "repeatable_read")?
            .as_str()
        {
            "read_uncommitted" => Isolation::ReadUncommitted,
            "read_committed" => Isolation::ReadCommitted,
            "repeatable_read" => Isolation::RepeatableRead,
            "snapshot" => Isolation::Snapshot,
            "exclusive" => Isolation::Exclusive,
            o => bail!("snapshot.isolation.mode `{o}`"),
        };
        let modes = types::Modes {
            decimal: match c.str_or("decimal.handling.mode", "precise")?.as_str() {
                "precise" => types::DecimalMode::Precise,
                "double" => types::DecimalMode::Double,
                "string" => types::DecimalMode::String,
                o => bail!("decimal.handling.mode `{o}`"),
            },
            time: match c.str_or("time.precision.mode", "adaptive")?.as_str() {
                "adaptive" => types::TimeMode::Adaptive,
                "adaptive_time_microseconds" => types::TimeMode::AdaptiveTimeMicroseconds,
                "connect" => types::TimeMode::Connect,
                o => bail!("time.precision.mode `{o}`"),
            },
            binary: match c.str_or("binary.handling.mode", "bytes")?.as_str() {
                "bytes" => types::BinaryMode::Bytes,
                "base64" => types::BinaryMode::Base64,
                "base64-url-safe" => types::BinaryMode::Base64UrlSafe,
                "hex" => types::BinaryMode::Hex,
                o => bail!("binary.handling.mode `{o}`"),
            },
            placeholder: c.str_or(
                "unavailable.value.placeholder",
                "__debezium_unavailable_value",
            )?,
        };
        let query_mode = match c.str_or("data.query.mode", "direct")?.as_str() {
            "direct" => QueryMode::Direct,
            "function" => QueryMode::Function,
            o => bail!("data.query.mode `{o}` (direct, function)"),
        };
        Ok(SqlServerConfig {
            endpoint,
            databases,
            prefix: c.require("topic.prefix")?,
            snapshot_mode,
            isolation,
            lock_timeout_ms: c.u64_or("snapshot.lock.timeout.ms", 10_000)?,
            modes,
            include_schema_changes: c.bool_or("include.schema.changes", true)?,
            tombstones_on_delete: c.bool_or("tombstones.on.delete", true)?,
            schemas_enable: c.bool_or(
                "value.converter.schemas.enable",
                c.bool_or("key.converter.schemas.enable", true)?,
            )?,
            key_columns: table::KeyColumns::parse(&c.str_or("message.key.columns", "")?)?,
            query_mode,
            max_iteration_transactions: c.u64_or("max.iteration.transactions", 500)?,
            poll_interval_ms: c.u64_or("poll.interval.ms", 500)?,
            store_only_captured: c.bool_or(
                "schema.history.internal.store.only.captured.tables.ddl",
                false,
            )?,
            include_list: c.list("table.include.list")?,
            offset_mid_transaction: c.bool_or(
                "ekos.offset.mid.transaction",
                c.str_or("ekos.sink.type", "stdout")? != "iceberg",
            )?,
        })
    }
}

/// SQL Server's `source` block schema (Debezium 3.7.1, `io.debezium.connector.sqlserver.Source`).
pub fn source_schema() -> Schema {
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
        .field("schema", s(false))
        .field("table", s(false))
        .field("change_lsn", s(true))
        .field("commit_lsn", s(true))
        .field("event_serial_no", i64o())
        .named("io.debezium.connector.sqlserver.Source")
        .version(1)
}

pub fn envelope_builder(cfg: &SqlServerConfig) -> EnvelopeBuilder {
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
        source_schema: source_schema(),
        connector_name: "sqlserver".into(),
        run_id,
        own_version: cdc_core::VERSION.into(),
        topic_includes_database: true,
    }
}

/// Runs the connector until `stop` is set or a fatal error.
pub async fn run(
    c: &Config,
    offset: Option<Json>,
    history: Box<dyn cdc_state::SchemaHistoryStore>,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let cfg = SqlServerConfig::from_config(c)?;
    let filters = Filters::from_config(c)?;
    let mut con = connector::Connector::new(cfg, filters, history, tx, metrics, stop).await?;
    con.run(offset).await
}

/// Debezium SQL Server keys and how ekos-cdc treats them (RFC 0305 §10). `None`: unknown.
pub fn classify(key: &str) -> Option<KeyClass> {
    use KeyClass::*;
    const SUPPORTED: &[&str] = &[
        "name",
        "topic.prefix",
        "database.hostname",
        "database.port",
        "database.instance",
        "database.user",
        "database.password",
        "database.names",
        "database.dbname",
        "database.encrypt",
        "database.trustServerCertificate",
        "database.applicationIntent",
        "driver.encrypt",
        "driver.trustServerCertificate",
        "table.include.list",
        "table.exclude.list",
        "schema.include.list",
        "schema.exclude.list",
        "column.include.list",
        "column.exclude.list",
        "snapshot.mode",
        "snapshot.isolation.mode",
        "snapshot.lock.timeout.ms",
        "message.key.columns",
        "decimal.handling.mode",
        "time.precision.mode",
        "binary.handling.mode",
        "tombstones.on.delete",
        "max.batch.size",
        "max.queue.size",
        "poll.interval.ms",
        "skipped.operations",
        "include.schema.changes",
        "unavailable.value.placeholder",
        "data.query.mode",
        "max.iteration.transactions",
        "offset.flush.interval.ms",
        "key.converter.schemas.enable",
        "value.converter.schemas.enable",
        "schema.history.internal.store.only.captured.tables.ddl",
    ];
    const MAPPED: &[&str] = &[
        "connector.class",
        "offset.storage.file.filename",
        "schema.history.internal.file.filename",
        "offset.storage",
        "schema.history.internal",
    ];
    const NOT_APPLICABLE: &[&str] = &[
        "tasks.max",
        "key.converter",
        "value.converter",
        "schema.history.internal.kafka.bootstrap.servers",
        "schema.history.internal.kafka.topic",
        "schema.history.internal.kafka.recovery.poll.interval.ms",
        "schema.history.internal.kafka.recovery.attempts",
        "errors.tolerance",
        "errors.log.enable",
        "snapshot.fetch.size",
        "snapshot.max.threads",
        "streaming.fetch.size",
        "query.fetch.size",
        "provide.transaction.metadata",
        "incremental.snapshot.option.recompile",
        "database.query.timeout.ms",
        "notification.enabled.channels",
        "retriable.restart.connector.wait.ms",
        "event.processing.failure.handling.mode",
    ];
    if key.starts_with("ekos.") {
        return Some(Supported);
    }
    if SUPPORTED.contains(&key) {
        return Some(Supported);
    }
    if MAPPED.contains(&key) || key.starts_with("offset.storage.") {
        return Some(Mapped);
    }
    if NOT_APPLICABLE.contains(&key)
        || key.starts_with("topic.creation.")
        || key.starts_with("database.history.")
    {
        return Some(NotApplicable);
    }
    if key.starts_with("transforms")
        || key.starts_with("predicates")
        || key.starts_with("converters")
        || key.starts_with("post.processors")
        || key.starts_with("driver.")
        || key.starts_with("signal.")
        || key.starts_with("incremental.snapshot.")
        || key == "heartbeat.interval.ms"
    {
        return Some(Unsupported);
    }
    None
}

/// `ekos-cdc import --from-debezium`: Debezium keeps its schema history in a Kafka topic of its own
/// format, so the history is seeded from the catalog as it is now (each table as its newest capture
/// instance sees it), valid from each database's imported commit LSN. Correct when no capture instance
/// was added since Debezium stopped (docs/migrating-from-debezium.md). Returns the tables recorded.
pub async fn seed_history(
    cfg: &SqlServerConfig,
    stored_offset: &Json,
    store: Box<dyn cdc_state::SchemaHistoryStore>,
) -> Result<usize> {
    let positions = offset::decode(Some(stored_offset))?;
    let mut history = table::History::load(store)?;
    let mut n = 0;
    for (db, p) in &positions {
        let mut c = cfg.endpoint.connect(Some(db)).await?;
        let tables = catalog::read_tables(&mut c, db).await?;
        let instances = catalog::change_tables(&mut c, db).await?;
        let at = p.commit.unwrap_or(lsn::Lsn::ZERO);
        for t in tables {
            let newest = instances
                .iter()
                .filter(|ct| ct.source == t.id)
                .max_by_key(|ct| ct.start_lsn);
            let shape = match newest {
                Some(ct) => t.restricted_to(&ct.captured),
                None => t,
            };
            history.record(at, &shape, "imported from the catalog")?;
            n += 1;
        }
    }
    Ok(n)
}
