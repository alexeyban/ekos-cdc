//! ekos-cdc's PostgreSQL connector on logical replication (EKOS RFC 0307).
//!
//! A logical replication slot with the built-in `pgoutput` plugin streams the committed row changes of
//! the tables in a publication. This connector reads that stream through the replication protocol
//! (`postgres-replication`, RFC 0307 §2) and emits what Debezium's PostgreSQL connector emits.

pub mod catalog;
pub mod connector;
pub mod lsn;
pub mod message;
pub mod offset;
pub mod preflight;
pub mod read;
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

pub const CONNECTOR_CLASS: &str = "io.debezium.connector.postgresql.PostgresConnector";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    Initial,
    InitialOnly,
    NoData,
    WhenNeeded,
    Never,
    Always,
}

/// `publication.autocreate.mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationMode {
    AllTables,
    Filtered,
    NoTables,
    Disabled,
}

/// How the connector reaches the database.
#[derive(Debug, Clone)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub dbname: String,
    pub sslmode: String,
}

impl Endpoint {
    /// A `tokio-postgres` configuration; `replication` opens a logical replication connection.
    pub fn pg_config(&self, replication: bool) -> tokio_postgres::Config {
        let mut c = tokio_postgres::Config::new();
        c.host(&self.host)
            .port(self.port)
            .user(&self.user)
            .password(&self.password)
            .dbname(&self.dbname)
            .application_name("ekos-cdc");
        if replication {
            c.replication_mode(tokio_postgres::config::ReplicationMode::Logical);
        }
        c
    }

    /// Connects (plain TCP; `database.sslmode` other than `disable` / `prefer` is refused at config).
    pub async fn connect(&self, replication: bool) -> Result<tokio_postgres::Client> {
        let (client, conn) = self
            .pg_config(replication)
            .connect(tokio_postgres::NoTls)
            .await?;
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::debug!("postgres connection closed: {e}");
            }
        });
        Ok(client)
    }
}

/// Everything the connector reads from the configuration.
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    pub endpoint: Endpoint,
    pub prefix: String,
    pub slot: String,
    pub publication: String,
    pub publication_mode: PublicationMode,
    pub drop_slot_on_stop: bool,
    pub snapshot_mode: SnapshotMode,
    pub modes: types::Modes,
    pub tombstones_on_delete: bool,
    pub schemas_enable: bool,
    pub key_columns: types::KeyColumns,
    pub include_list: Vec<String>,
    pub status_update_interval_ms: u64,
    pub offset_mid_transaction: bool,
    pub message_prefixes: message::PrefixFilter,
}

impl PostgresConfig {
    pub fn from_config(c: &Config) -> Result<Self> {
        let plugin = c.str_or("plugin.name", "decoderbufs")?;
        if plugin != "pgoutput" {
            bail!(
                "plugin.name `{plugin}` is not supported: ekos-cdc reads only `pgoutput`, PostgreSQL's built-in \
                 logical decoding plugin (set plugin.name=pgoutput; RFC 0307)"
            );
        }
        let sslmode = c.str_or("database.sslmode", "prefer")?;
        if !matches!(sslmode.as_str(), "disable" | "prefer") {
            bail!("database.sslmode `{sslmode}` is not supported yet (disable, prefer)");
        }
        let endpoint = Endpoint {
            host: c.require("database.hostname")?,
            port: c.str_or("database.port", "5432")?.parse()?,
            user: c.require("database.user")?,
            password: c.require("database.password")?,
            dbname: c.require("database.dbname")?,
            sslmode,
        };
        let snapshot_mode = match c.str_or("snapshot.mode", "initial")?.as_str() {
            "initial" => SnapshotMode::Initial,
            "initial_only" => SnapshotMode::InitialOnly,
            "no_data" => SnapshotMode::NoData,
            "never" => SnapshotMode::Never,
            "when_needed" => SnapshotMode::WhenNeeded,
            "always" => SnapshotMode::Always,
            other => bail!(
                "snapshot.mode `{other}` is not supported (initial, initial_only, no_data, when_needed, never, always)"
            ),
        };
        let publication_mode = match c
            .str_or("publication.autocreate.mode", "all_tables")?
            .as_str()
        {
            "all_tables" => PublicationMode::AllTables,
            "filtered" => PublicationMode::Filtered,
            "no_tables" => PublicationMode::NoTables,
            "disabled" => PublicationMode::Disabled,
            o => bail!(
                "publication.autocreate.mode `{o}` (all_tables, filtered, no_tables, disabled)"
            ),
        };
        Ok(PostgresConfig {
            endpoint,
            prefix: c.require("topic.prefix")?,
            slot: c.str_or("slot.name", "debezium")?,
            publication: c.str_or("publication.name", "dbz_publication")?,
            publication_mode,
            drop_slot_on_stop: c.bool_or("slot.drop.on.stop", false)?,
            snapshot_mode,
            modes: types::Modes::from_config(c)?,
            tombstones_on_delete: c.bool_or("tombstones.on.delete", true)?,
            schemas_enable: c.bool_or(
                "value.converter.schemas.enable",
                c.bool_or("key.converter.schemas.enable", true)?,
            )?,
            key_columns: types::KeyColumns::parse(&c.str_or("message.key.columns", "")?)?,
            include_list: c.list("table.include.list")?,
            status_update_interval_ms: c.u64_or("status.update.interval.ms", 10_000)?,
            message_prefixes: message::PrefixFilter::new(
                &c.list("message.prefix.include.list")?,
                &c.list("message.prefix.exclude.list")?,
            )?,
            offset_mid_transaction: c.bool_or(
                "ekos.offset.mid.transaction",
                c.str_or("ekos.sink.type", "stdout")? != "iceberg",
            )?,
        })
    }
}

/// PostgreSQL's `source` block schema (Debezium 3.7.1, `io.debezium.connector.postgresql.Source`).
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
        .field("txId", i64o())
        .field("lsn", i64o())
        .field("xmin", i64o())
        .field("origin", s(true))
        .field("origin_lsn", i64o())
        .named("io.debezium.connector.postgresql.Source")
        .version(1)
}

pub fn envelope_builder(cfg: &PostgresConfig) -> EnvelopeBuilder {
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
        connector_name: "postgresql".into(),
        run_id,
        own_version: cdc_core::VERSION.into(),
        topic_includes_database: false,
    }
}

/// Runs the connector until `stop` is set or a fatal error.
pub async fn run(
    c: &Config,
    offset: Option<Json>,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let cfg = PostgresConfig::from_config(c)?;
    let filters = Filters::from_config(c)?;
    let mut con = connector::Connector::new(cfg, filters, tx, metrics, stop).await?;
    con.run(offset).await
}

/// Debezium PostgreSQL keys and how ekos-cdc treats them (RFC 0307 §10). `None`: unknown.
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
        "database.sslmode",
        "plugin.name",
        "slot.name",
        "slot.drop.on.stop",
        "publication.name",
        "publication.autocreate.mode",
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
        "hstore.handling.mode",
        "tombstones.on.delete",
        "max.batch.size",
        "max.queue.size",
        "poll.interval.ms",
        "skipped.operations",
        "unavailable.value.placeholder",
        "status.update.interval.ms",
        "message.prefix.include.list",
        "message.prefix.exclude.list",
        "offset.flush.interval.ms",
        "key.converter.schemas.enable",
        "value.converter.schemas.enable",
    ];
    const MAPPED: &[&str] = &[
        "connector.class",
        "offset.storage.file.filename",
        "offset.storage",
    ];
    const NOT_APPLICABLE: &[&str] = &[
        "tasks.max",
        "key.converter",
        "value.converter",
        "errors.tolerance",
        "errors.log.enable",
        "snapshot.fetch.size",
        "snapshot.max.threads",
        "provide.transaction.metadata",
        "database.tcpKeepAlive",
        "notification.enabled.channels",
        "retriable.restart.connector.wait.ms",
        "event.processing.failure.handling.mode",
        "include.unknown.datatypes",
    ];
    if key.starts_with("ekos.") || SUPPORTED.contains(&key) {
        return Some(Supported);
    }
    if MAPPED.contains(&key) || key.starts_with("offset.storage.") {
        return Some(Mapped);
    }
    // pgoutput sends each relation's columns: there is no schema history to store.
    if NOT_APPLICABLE.contains(&key)
        || key.starts_with("topic.creation.")
        || key.starts_with("schema.history.internal")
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
        || key.starts_with("slot.stream.params")
        || key == "database.initial.statements"
    {
        return Some(Unsupported);
    }
    None
}
