//! ekos-cdc's Oracle connector on LogMiner (RFC 0302).
//!
//! The `oracle` crate is synchronous: the connector runs on one blocking thread and hands records to
//! the async pipeline over a bounded channel (`blocking_send`), so a slow sink slows mining.

pub mod catalog;
pub mod ddl;
pub mod history;
pub mod incremental;
pub mod keys;
pub mod miner;
pub mod rawval;
pub mod read;
pub mod redo;
pub mod schema_change;
pub mod snapshot;
pub mod stream;
pub mod types;

use anyhow::{Context, Result, bail};
use cdc_core::config::{Config, KeyClass};
use cdc_core::envelope::EnvelopeBuilder;
use cdc_core::filters::Filters;
use cdc_core::schema::{Schema, Type};
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use oracle::Connection;
use serde_json::Value as Json;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::mpsc::Sender;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    Initial,
    InitialOnly,
    NoData,
    WhenNeeded,
    Never,
}

/// Everything the connector reads from the configuration.
#[derive(Debug, Clone)]
pub struct OracleConfig {
    pub connect: String,
    pub user: String,
    pub password: String,
    pub pdb: Option<String>,
    /// `source.db`: the PDB name, or the database name of a non-CDB.
    pub db: String,
    pub prefix: String,
    pub snapshot_mode: SnapshotMode,
    pub modes: types::Modes,
    pub include_schema_changes: bool,
    pub tombstones_on_delete: bool,
    pub schemas_enable: bool,
    pub key_columns: keys::KeyColumns,
    pub batch_default: u64,
    pub batch_min: u64,
    pub batch_max: u64,
    pub sleep_default_ms: u64,
    pub sleep_max_ms: u64,
    pub fetch_array: u32,
    pub flush_table: String,
    pub archive_dest: Option<String>,
    pub buffer_memory: usize,
    pub spill_dir: PathBuf,
    pub spill_limit: u64,
    pub heartbeat_ms: u64,
    pub include_redo_sql: bool,
    pub failure_mode: FailureMode,
    pub max_queue: usize,
    pub store_only_captured: bool,
    /// `table.include.list` entries, in order (the snapshot's table order).
    pub include_list: Vec<String>,
    /// `ekos.offset.mid.transaction`: store an offset inside a large transaction (between chunks of
    /// 1,024 events). Off for the Iceberg sink, whose replay check counts a transaction's events
    /// from its first (RFC 0303 §5).
    pub offset_mid_transaction: bool,
    /// `signal.data.collection` (RFC 0304): the signal table, `DB.SCHEMA.TABLE`.
    pub signal_collection: Option<String>,
    /// `incremental.snapshot.chunk.size`: rows per incremental snapshot chunk (Debezium: 1024).
    pub incremental_chunk: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureMode {
    Fail,
    Warn,
    Skip,
}

impl OracleConfig {
    pub fn from_config(c: &Config) -> Result<Self> {
        let pdb = c
            .get("database.pdb.name")?
            .filter(|s| !s.is_empty())
            .map(|s| s.to_uppercase());
        let connect = match c.get("database.url")? {
            Some(u) => u.trim_start_matches("jdbc:oracle:thin:@").to_string(),
            None => format!(
                "//{}:{}/{}",
                c.require("database.hostname")?,
                c.str_or("database.port", "1521")?,
                c.require("database.dbname")?
            ),
        };
        let dbname = c.get("database.dbname")?.unwrap_or_default().to_uppercase();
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
        let modes = types::Modes {
            decimal: match c.str_or("decimal.handling.mode", "precise")?.as_str() {
                "precise" => types::DecimalMode::Precise,
                "double" => types::DecimalMode::Double,
                "string" => types::DecimalMode::String,
                o => bail!("decimal.handling.mode `{o}`"),
            },
            time: match c.str_or("time.precision.mode", "adaptive")?.as_str() {
                "adaptive" | "adaptive_time_microseconds" => types::TimeMode::Adaptive,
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
            interval: match c.str_or("interval.handling.mode", "numeric")?.as_str() {
                "numeric" => types::IntervalMode::Numeric,
                "string" => types::IntervalMode::String,
                o => bail!("interval.handling.mode `{o}`"),
            },
            placeholder: c.str_or(
                "unavailable.value.placeholder",
                "__debezium_unavailable_value",
            )?,
        };
        if c.bool_or("lob.enabled", false)? {
            bail!(
                "lob.enabled=true is not supported in v1 (RFC 0302 §2): LOB columns carry the unavailable placeholder"
            );
        }
        let strategy = c.str_or("log.mining.strategy", "online_catalog")?;
        if !matches!(strategy.as_str(), "online_catalog" | "hybrid") {
            bail!(
                "log.mining.strategy `{strategy}` is not supported (online_catalog, hybrid — they behave the same here: the hybrid fallback is always on)"
            );
        }
        let adapter = c.str_or("database.connection.adapter", "logminer")?;
        if adapter != "logminer" {
            bail!("database.connection.adapter `{adapter}` is not supported (logminer)");
        }
        Ok(OracleConfig {
            connect,
            user: c.require("database.user")?,
            password: c.require("database.password")?,
            db: pdb.clone().unwrap_or(dbname),
            pdb,
            prefix: c.require("topic.prefix")?,
            snapshot_mode,
            modes,
            include_schema_changes: c.bool_or("include.schema.changes", true)?,
            tombstones_on_delete: c.bool_or("tombstones.on.delete", true)?,
            schemas_enable: c.bool_or(
                "value.converter.schemas.enable",
                c.bool_or("key.converter.schemas.enable", true)?,
            )?,
            key_columns: keys::KeyColumns::parse(&c.str_or("message.key.columns", "")?)?,
            batch_default: c.u64_or("log.mining.batch.size.default", 20_000)?,
            batch_min: c.u64_or("log.mining.batch.size.min", 1_000)?,
            batch_max: c.u64_or("log.mining.batch.size.max", 100_000)?,
            sleep_default_ms: c.u64_or("log.mining.sleep.time.default.ms", 1_000)?,
            sleep_max_ms: c.u64_or("log.mining.sleep.time.max.ms", 3_000)?,
            fetch_array: c.u64_or("query.fetch.size", 10_000)?.clamp(100, 100_000) as u32,
            flush_table: c.str_or("log.mining.flush.table.name", "LOG_MINING_FLUSH")?,
            archive_dest: c
                .get("log.mining.archive.destination.name")?
                .or(c.get("archive.destination.name")?),
            buffer_memory: c.u64_or("ekos.buffer.memory.limit", 256 << 20)? as usize,
            spill_dir: PathBuf::from(
                c.str_or(
                    "ekos.buffer.spill.dir",
                    &std::env::temp_dir()
                        .join("ekos-cdc-spill")
                        .display()
                        .to_string(),
                )?,
            ),
            spill_limit: c.u64_or("ekos.buffer.spill.limit", 64 << 30)?,
            heartbeat_ms: c.u64_or("heartbeat.interval.ms", 0)?,
            include_redo_sql: c.bool_or("log.mining.include.redo.sql", false)?,
            failure_mode: match c
                .str_or("event.processing.failure.handling.mode", "fail")?
                .as_str()
            {
                "fail" => FailureMode::Fail,
                "warn" => FailureMode::Warn,
                "skip" | "ignore" => FailureMode::Skip,
                o => bail!("event.processing.failure.handling.mode `{o}`"),
            },
            max_queue: c.u64_or("max.queue.size", 8192)? as usize,
            store_only_captured: c.bool_or(
                "schema.history.internal.store.only.captured.tables.ddl",
                false,
            )?,
            include_list: c.list("table.include.list")?,
            offset_mid_transaction: c.bool_or(
                "ekos.offset.mid.transaction",
                c.str_or("ekos.sink.type", "stdout")? != "iceberg",
            )?,
            signal_collection: c.get("signal.data.collection")?.filter(|s| !s.is_empty()),
            incremental_chunk: c.u64_or("incremental.snapshot.chunk.size", 1024)?.max(1),
        })
    }

    pub fn connect(&self) -> Result<Connection> {
        let c = {
            let _alone = CONNECTING.lock().unwrap_or_else(PoisonError::into_inner);
            Connection::connect(&self.user, &self.password, &self.connect)
        }
        .with_context(|| format!("connect {}@{}", self.user, self.connect))?;
        c.execute(types::NLS, &[])?;
        Ok(c)
    }

    /// A connection switched into the PDB (catalog reads, snapshot).
    pub fn connect_pdb(&self) -> Result<Connection> {
        let c = self.connect()?;
        catalog::enter_pdb(&c, self.pdb.as_deref())?;
        c.execute(types::NLS, &[])?;
        Ok(c)
    }
}

/// One connection is made at a time. Oracle's client (Instant Client 23.26) corrupts the heap when threads
/// connect together: on glibc 2.41 every run of four readers ended in an abort inside `OCIServerAttach`.
static CONNECTING: Mutex<()> = Mutex::new(());

/// Oracle's `source` block schema (Debezium 3.7.1, `io.debezium.connector.oracle.Source`).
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
                .param("allowed", "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental")
                .default_value(Json::String("false".into())),
        )
        .field("db", s(false))
        .field("sequence", s(true))
        .field("ts_us", i64o())
        .field("ts_ns", i64o())
        .field("schema", s(false))
        .field("table", s(false))
        .field("txId", s(true))
        .field("scn", s(true))
        .field("commit_scn", s(true))
        .field("lcr_position", s(true))
        .field("rs_id", s(true))
        .field("ssn", i64o())
        .field("redo_thread", Schema::new(Type::Int32).optional(true))
        .field("user_name", s(true))
        .field("redo_sql", s(true))
        .field("row_id", s(true))
        .field("commit_ts_ms", i64o())
        .field("start_scn", s(true))
        .field("start_ts_ms", i64o())
        .field("txSeq", i64o())
        .named("io.debezium.connector.oracle.Source")
        .version(1)
}

pub fn envelope_builder(cfg: &OracleConfig) -> EnvelopeBuilder {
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
        connector_name: "oracle".into(),
        run_id,
        own_version: cdc_core::VERSION.into(),
        topic_includes_database: false,
    }
}

/// Runs the connector until `stop` is set or a fatal error. Blocking.
pub fn run(
    c: &Config,
    offset: Option<Json>,
    history: Box<dyn cdc_state::SchemaHistoryStore>,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let cfg = OracleConfig::from_config(c)?;
    let filters = Filters::from_config(c)?;
    let mut st = stream::State::new(cfg, filters, history, tx, metrics, stop)?;
    st.run(offset)
}

/// Debezium Oracle keys and how ekos-cdc treats them (RFC 0300 §Key handling). `None`: unknown.
pub fn classify(key: &str) -> Option<KeyClass> {
    use KeyClass::*;
    const SUPPORTED: &[&str] = &[
        "name",
        "topic.prefix",
        "database.hostname",
        "database.port",
        "database.user",
        "database.password",
        "database.dbname",
        "database.pdb.name",
        "database.url",
        "database.connection.adapter",
        "table.include.list",
        "table.exclude.list",
        "schema.include.list",
        "schema.exclude.list",
        "column.include.list",
        "column.exclude.list",
        "snapshot.mode",
        "message.key.columns",
        "decimal.handling.mode",
        "time.precision.mode",
        "binary.handling.mode",
        "interval.handling.mode",
        "tombstones.on.delete",
        "heartbeat.interval.ms",
        "max.batch.size",
        "max.queue.size",
        "poll.interval.ms",
        "skipped.operations",
        "include.schema.changes",
        "unavailable.value.placeholder",
        "lob.enabled",
        "log.mining.strategy",
        "log.mining.batch.size.default",
        "log.mining.batch.size.min",
        "log.mining.batch.size.max",
        "log.mining.sleep.time.default.ms",
        "log.mining.sleep.time.max.ms",
        "log.mining.flush.table.name",
        "log.mining.archive.destination.name",
        "archive.destination.name",
        "log.mining.include.redo.sql",
        "event.processing.failure.handling.mode",
        "query.fetch.size",
        "offset.flush.interval.ms",
        "key.converter.schemas.enable",
        "value.converter.schemas.enable",
        "schema.history.internal.store.only.captured.tables.ddl",
        "signal.data.collection",
        "incremental.snapshot.chunk.size",
        "signal.enabled.channels",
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
        "topic.creation.default.replication.factor",
        "topic.creation.default.partitions",
        "topic.creation.enable",
        "errors.tolerance",
        "errors.log.enable",
        "log.mining.buffer.type",
        "log.mining.query.filter.mode",
        "log.mining.scn.gap.detection.gap.size.min",
        "log.mining.scn.gap.detection.time.interval.max.ms",
        "log.mining.transaction.retention.ms",
        "log.mining.session.max.ms",
        "log.mining.archive.log.only.mode",
        "snapshot.fetch.size",
        "snapshot.max.threads",
        "snapshot.lock.timeout.ms",
        "snapshot.locking.mode",
        "provide.transaction.metadata",
        "database.query.timeout.ms",
        "notification.enabled.channels",
        "retriable.restart.connector.wait.ms",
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
    {
        return Some(Unsupported);
    }
    None
}
