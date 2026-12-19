//! `ekos-cdc`: change data capture with Debezium-compatible output (RFC 0300, RFC 0302).

mod preflight;

use anyhow::{Context, Result, bail};
use cdc_core::config::{Config, KeyClass};
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::{self, PipelineConfig};
use cdc_state::{FileOffsetStore, FileSchemaHistory, OffsetStore};
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "ekos-cdc",
    version,
    about = "Change data capture with Debezium-compatible events, in one Rust binary"
)]
struct Cli {
    /// Log format: text or json.
    #[arg(
        long,
        global = true,
        default_value = "text",
        env = "EKOS_CDC_LOG_FORMAT"
    )]
    log_format: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Snapshot if needed, then stream until stopped (Ctrl-C / SIGTERM).
    Run {
        #[arg(long)]
        config: PathBuf,
        /// Downgrade unsupported and unknown keys from errors to warnings.
        #[arg(long)]
        allow_unsupported: bool,
    },
    /// Classify every key, connect, and list the captured tables.
    Validate {
        #[arg(long)]
        config: PathBuf,
    },
    /// Check database settings and grants; print the DBA script. Changes nothing.
    Preflight {
        #[arg(long)]
        config: PathBuf,
        /// Print one JSON document (checks, `ok`, the DBA script) instead of the table.
        #[arg(long)]
        json: bool,
    },
    /// Inspect or move the stored position.
    Offsets {
        #[arg(long)]
        config: PathBuf,
        #[command(subcommand)]
        action: OffsetAction,
    },
    /// Take over from Debezium: read its offset (a Kafka Connect offsets file or the JSON the Connect
    /// REST API returns for `GET /connectors/<name>/offsets`) into ekos-cdc's offset store.
    Import {
        #[arg(long)]
        config: PathBuf,
        #[arg(long = "from-debezium")]
        from: PathBuf,
    },
    /// Print how every known Debezium key is treated (the configuration reference).
    Keys,
    /// Request an incremental snapshot of tables (EKOS RFC 0304): inserts an `execute-snapshot`
    /// row into `signal.data.collection` as the capture user. The running connector acts on it.
    Signal {
        #[arg(long)]
        config: PathBuf,
        /// `SCHEMA.TABLE` (or `DB.SCHEMA.TABLE`); repeat it.
        #[arg(long = "table", required = true)]
        tables: Vec<String>,
    },
}

#[derive(Subcommand)]
enum OffsetAction {
    Show,
    /// Remove the offset: the next run starts over (snapshot per `snapshot.mode`).
    Reset,
    /// Set the resume SCN (streaming restarts after it; emitted-commit tracking is cleared).
    Set {
        #[arg(long)]
        scn: u64,
    },
}

fn offset_path(c: &Config) -> Result<PathBuf> {
    Ok(PathBuf::from(c.str_or(
        "offset.storage.file.filename",
        "ekos-cdc.offsets.json",
    )?))
}

fn history_path(c: &Config) -> Result<PathBuf> {
    Ok(PathBuf::from(c.str_or(
        "schema.history.internal.file.filename",
        "ekos-cdc.schema-history.jsonl",
    )?))
}

fn load(path: &Path) -> Result<Config> {
    Config::load(path)
}

/// Which connector a configuration asks for (`connector.class`, Debezium's names).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Oracle,
    SqlServer,
    Postgres,
    MySql,
}

fn source_of(c: &Config) -> Result<Source> {
    let class = c.str_or(
        "connector.class",
        "io.debezium.connector.oracle.OracleConnector",
    )?;
    if class.ends_with("OracleConnector") {
        Ok(Source::Oracle)
    } else if class.ends_with("SqlServerConnector") {
        Ok(Source::SqlServer)
    } else if class.ends_with("PostgresConnector") {
        Ok(Source::Postgres)
    } else if class.ends_with("MySqlConnector") || class.ends_with("MariaDbConnector") {
        Ok(Source::MySql)
    } else {
        bail!(
            "connector.class `{class}`: this build has the Oracle, SQL Server, PostgreSQL, MySQL and MariaDB connectors"
        )
    }
}

fn classify_for(s: Source) -> fn(&str) -> Option<KeyClass> {
    match s {
        Source::Oracle => cdc_connector_oracle::classify,
        Source::SqlServer => cdc_connector_sqlserver::classify,
        Source::Postgres => cdc_connector_postgres::classify,
        Source::MySql => cdc_connector_mysql::classify,
    }
}

fn block_on<T>(f: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(f)
}

fn check_keys(c: &Config, allow: bool) -> Result<()> {
    let r = c.check(classify_for(source_of(c)?));
    for k in &r.not_applicable {
        tracing::warn!(key = %k, "accepted, has no effect in ekos-cdc");
    }
    let bad: Vec<&String> = r.unsupported.iter().chain(&r.unknown).collect();
    if !bad.is_empty() {
        let msg = format!(
            "unsupported keys: {}; unknown keys: {}",
            if r.unsupported.is_empty() {
                "none".into()
            } else {
                r.unsupported.join(", ")
            },
            if r.unknown.is_empty() {
                "none".into()
            } else {
                r.unknown.join(", ")
            }
        );
        if allow {
            tracing::warn!("{msg} (ignored: --allow-unsupported)");
        } else {
            bail!("{msg}. Fix the configuration or pass --allow-unsupported");
        }
    }
    Ok(())
}

fn init_logging(format: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_env("EKOS_CDC_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let b = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if format == "json" {
        b.json().init();
    } else {
        b.init();
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    init_logging(&cli.log_format);
    match cli.cmd {
        Cmd::Run {
            config,
            allow_unsupported,
        } => run(&config, allow_unsupported),
        Cmd::Validate { config } => validate(&config),
        Cmd::Preflight { config, json } => {
            let c = load(&config)?;
            let filters = cdc_core::filters::Filters::from_config(&c)?;
            let checks = match source_of(&c)? {
                Source::Oracle => {
                    let cfg = cdc_connector_oracle::OracleConfig::from_config(&c)?;
                    preflight::run(&cfg, &filters)?
                }
                Source::SqlServer => {
                    let cfg = cdc_connector_sqlserver::SqlServerConfig::from_config(&c)?;
                    preflight::from_sqlserver(block_on(cdc_connector_sqlserver::preflight::run(
                        &cfg, &filters,
                    ))?)
                }
                Source::Postgres => {
                    let cfg = cdc_connector_postgres::PostgresConfig::from_config(&c)?;
                    preflight::from_postgres(block_on(cdc_connector_postgres::preflight::run(
                        &cfg, &filters,
                    ))?)
                }
                Source::MySql => {
                    let cfg = cdc_connector_mysql::MySqlConfig::from_config(&c)?;
                    let filters = cdc_connector_mysql::filters(&c)?;
                    preflight::from_mysql(cdc_connector_mysql::preflight::run(&cfg, &filters)?)
                }
            };
            if json {
                println!("{}", preflight::to_json(&checks));
                if !preflight::passed(&checks) {
                    std::process::exit(2);
                }
            } else if !preflight::print(&checks) {
                std::process::exit(2);
            }
            Ok(())
        }
        Cmd::Offsets { config, action } => {
            let c = load(&config)?;
            let prefix = c.require("topic.prefix")?;
            let path = offset_path(&c)?;
            let mut store = FileOffsetStore::new(&path, &prefix);
            match action {
                OffsetAction::Show => match store.load()? {
                    Some(o) => println!("{}", serde_json::to_string_pretty(&o)?),
                    None => println!("no offset in {}", path.display()),
                },
                OffsetAction::Reset => {
                    if path.exists() {
                        std::fs::remove_file(&path)?;
                    }
                    println!("offset removed: {}", path.display());
                }
                OffsetAction::Set { scn } => {
                    if source_of(&c)? != Source::Oracle {
                        bail!(
                            "offsets set --scn is for Oracle; for SQL Server use `offsets reset` or `import`"
                        );
                    }
                    let mut o = store.load()?.unwrap_or_else(
                        || serde_json::json!({"snapshot_completed": true, "snapshot_scn": "0"}),
                    );
                    o["scn"] = serde_json::json!(scn.to_string());
                    o["commit_scn"] = serde_json::Value::Null;
                    o["txId"] = serde_json::Value::Null;
                    o["txSeq"] = serde_json::Value::Null;
                    store.store(&o)?;
                    println!("{}", serde_json::to_string_pretty(&o)?);
                }
            }
            Ok(())
        }
        Cmd::Import { config, from } => {
            let c = load(&config)?;
            let prefix = c.require("topic.prefix")?;
            let text = std::fs::read_to_string(&from)?;
            let v: serde_json::Value =
                serde_json::from_str(&text).context("the Debezium offset must be JSON")?;
            // Connect REST: {"offsets":[{"partition":{"server":…},"offset":{…}}]}; Connect file layout:
            // [{"partition":…,"offset":…}]; or the bare offset object.
            let entries = v.get("offsets").cloned().unwrap_or(v.clone());
            let offset = match entries.as_array() {
                Some(a) => a
                    .iter()
                    .find(|e| e["partition"]["server"] == serde_json::json!(prefix))
                    .or(a.first())
                    .map(|e| e["offset"].clone())
                    .context("no offset entry in the file")?,
                None => entries.clone(),
            };
            if source_of(&c)? == Source::SqlServer {
                let list = entries.as_array().cloned().context(
                    "a SQL Server import needs Connect's offset entries (partition + offset)",
                )?;
                let stored = cdc_connector_sqlserver::offset::from_debezium(&list, &prefix)?;
                let hpath = history_path(&c)?;
                if hpath.exists() {
                    bail!("{} exists; move it away first", hpath.display());
                }
                let cfg = cdc_connector_sqlserver::SqlServerConfig::from_config(&c)?;
                let n = block_on(cdc_connector_sqlserver::seed_history(
                    &cfg,
                    &stored,
                    Box::new(FileSchemaHistory::new(&hpath)),
                ))?;
                FileOffsetStore::new(offset_path(&c)?, &prefix).store(&stored)?;
                println!("imported offset: {}", serde_json::to_string(&stored)?);
                println!(
                    "schema history: {n} tables from the current catalog, valid from each database's commit LSN"
                );
                return Ok(());
            }
            if source_of(&c)? == Source::Postgres {
                // pgoutput sends each relation's columns: there is no schema history to seed. The
                // offset's fields are Debezium's own (RFC 0307 §5); keep Debezium's slot.name so the
                // slot it confirmed is the one ekos-cdc resumes.
                if offset.get("lsn").is_none() {
                    bail!("not a Debezium PostgreSQL offset (no `lsn`)");
                }
                let p = cdc_connector_postgres::offset::Position::from_json(&offset)?;
                let stored = p.to_json();
                FileOffsetStore::new(offset_path(&c)?, &prefix).store(&stored)?;
                println!("imported offset: {}", serde_json::to_string(&stored)?);
                println!(
                    "resumes after commit LSN {} on slot {}",
                    cdc_connector_postgres::lsn::Lsn(p.confirmed.0),
                    c.str_or("slot.name", "debezium")?
                );
                return Ok(());
            }
            if source_of(&c)? == Source::MySql {
                // The offset's fields are Debezium's own (RFC 0306 §5). Debezium's schema history lives in
                // Kafka: ekos-cdc reads the current structure at the first start instead — correct when no
                // DDL ran on captured tables since Debezium stopped (docs/migrating-from-debezium.md).
                let p = cdc_connector_mysql::offset::Position::from_json(&offset)
                    .context("not a Debezium MySQL offset")?;
                if p.snapshot_running {
                    bail!(
                        "Debezium's offset is from inside its snapshot: let the snapshot finish first"
                    );
                }
                let hpath = history_path(&c)?;
                if hpath.exists() {
                    bail!("{} exists; move it away first", hpath.display());
                }
                let stored = p.to_json();
                FileOffsetStore::new(offset_path(&c)?, &prefix).store(&stored)?;
                println!("imported offset: {}", serde_json::to_string(&stored)?);
                println!(
                    "resumes at {}:{} (skipping {} event(s), {} row(s) of that transaction); the table structure \
                     is read from the server at the first start",
                    p.file, p.pos, p.event, p.row
                );
                return Ok(());
            }
            if offset.get("scn").is_none() {
                bail!("not a Debezium Oracle offset (no `scn`)");
            }
            // Schema history: Debezium's lives in a Kafka topic in its own format. ekos-cdc seeds its
            // history from the catalog as it is now, valid from the offset's SCN — correct when no DDL
            // ran on captured tables since Debezium stopped (docs/migrating-from-debezium.md).
            let scn: u64 = offset["scn"]
                .as_str()
                .map(|s| s.parse())
                .transpose()?
                .or(offset["scn"].as_u64())
                .context("offset scn")?;
            let hpath = history_path(&c)?;
            if hpath.exists() {
                bail!("{} exists; move it away first", hpath.display());
            }
            let cfg = cdc_connector_oracle::OracleConfig::from_config(&c)?;
            let filters = cdc_core::filters::Filters::from_config(&c)?;
            let pdb = cfg.connect_pdb()?;
            let owners = filters.literal_schemas().context(
                "import needs literal schema names in table.include.list or schema.include.list",
            )?;
            let mut history = FileSchemaHistory::new(&hpath);
            let mut n = 0;
            for t in cdc_connector_oracle::catalog::read_tables(&pdb, &cfg.db, &owners)? {
                cdc_state::SchemaHistoryStore::append(
                    &mut history,
                    &serde_json::json!({"scn": scn.saturating_sub(1).to_string(), "id": t.id, "table": t, "ddl": "imported from the catalog"}),
                )?;
                n += 1;
            }
            FileOffsetStore::new(offset_path(&c)?, &prefix).store(&offset)?;
            println!("imported offset: {}", serde_json::to_string(&offset)?);
            println!("schema history: {n} tables from the current catalog, valid from SCN {scn}");
            Ok(())
        }
        Cmd::Signal { config, tables } => {
            let c = load(&config)?;
            if source_of(&c)? != Source::Oracle {
                bail!(
                    "incremental snapshots are not in the SQL Server connector yet (RFC 0305 §2)"
                );
            }
            let cfg = cdc_connector_oracle::OracleConfig::from_config(&c)?;
            let Some(sig) = cfg.signal_collection.clone() else {
                bail!("signal.data.collection is not set in {}", config.display());
            };
            let parts: Vec<&str> = sig.split('.').collect();
            let [.., schema, table] = parts.as_slice() else {
                bail!("signal.data.collection `{sig}` is not DB.SCHEMA.TABLE");
            };
            // Debezium names data collections DB.SCHEMA.TABLE, DB being the PDB in a CDB.
            let db = cfg.pdb.clone().unwrap_or_else(|| cfg.db.clone());
            let collections: Vec<String> = tables
                .iter()
                .map(|t| {
                    if t.matches('.').count() >= 2 {
                        t.clone()
                    } else {
                        format!("{db}.{t}")
                    }
                })
                .collect();
            let id = format!("ekos-cdc-{}", std::process::id())
                + &format!("-{}", cdc_core::envelope::now().0);
            let data = serde_json::json!({"data-collections": collections, "type": "incremental"})
                .to_string();
            let pdb = cfg.connect_pdb()?;
            pdb.execute(
                &format!(
                    "INSERT INTO \"{}\".\"{}\" (ID, TYPE, DATA) VALUES (:1, 'execute-snapshot', :2)",
                    schema.to_uppercase(),
                    table.to_uppercase()
                ),
                &[&id, &data],
            )?;
            pdb.commit()?;
            println!("{id}: execute-snapshot {data}");
            Ok(())
        }
        Cmd::Keys => {
            println!("# Oracle (io.debezium.connector.oracle.OracleConnector)");
            for (k, class) in known_keys() {
                println!("{k:60} {class:?}");
            }
            println!("\n# SQL Server (io.debezium.connector.sqlserver.SqlServerConnector)");
            for k in SQLSERVER_KEYS {
                let class = cdc_connector_sqlserver::classify(k).unwrap_or(KeyClass::Unsupported);
                println!("{k:60} {class:?}");
            }
            Ok(())
        }
    }
}

const SQLSERVER_KEYS: &[&str] = &[
    "connector.class",
    "name",
    "topic.prefix",
    "database.hostname",
    "database.port",
    "database.instance",
    "database.user",
    "database.password",
    "database.names",
    "database.encrypt",
    "database.trustServerCertificate",
    "database.applicationIntent",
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
    "skipped.operations",
    "include.schema.changes",
    "unavailable.value.placeholder",
    "data.query.mode",
    "max.iteration.transactions",
    "streaming.fetch.size",
    "poll.interval.ms",
    "offset.flush.interval.ms",
    "offset.storage.file.filename",
    "schema.history.internal.file.filename",
    "schema.history.internal.kafka.bootstrap.servers",
    "schema.history.internal.kafka.topic",
    "heartbeat.interval.ms",
    "signal.data.collection",
    "incremental.snapshot.chunk.size",
    "transforms",
];

fn known_keys() -> Vec<(&'static str, KeyClass)> {
    const KEYS: &[&str] = &[
        "connector.class",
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
        "log.mining.include.redo.sql",
        "event.processing.failure.handling.mode",
        "query.fetch.size",
        "offset.flush.interval.ms",
        "offset.storage.file.filename",
        "schema.history.internal.file.filename",
        "schema.history.internal.store.only.captured.tables.ddl",
        "tasks.max",
        "schema.history.internal.kafka.bootstrap.servers",
        "schema.history.internal.kafka.topic",
        "snapshot.max.threads",
        "snapshot.fetch.size",
        "snapshot.locking.mode",
        "provide.transaction.metadata",
        "signal.data.collection",
        "log.mining.buffer.type",
        "transforms",
    ];
    KEYS.iter()
        .map(|k| {
            (
                *k,
                cdc_connector_oracle::classify(k).unwrap_or(KeyClass::Unsupported),
            )
        })
        .collect()
}

fn validate(config: &Path) -> Result<()> {
    let c = load(config)?;
    let source = source_of(&c)?;
    let classify = classify_for(source);
    let r = c.check(classify);
    for k in c.raw().keys() {
        let class = classify(k);
        println!(
            "{:12} {k}",
            class.map(|x| format!("{x:?}")).unwrap_or("Unknown".into())
        );
    }
    let filters = cdc_core::filters::Filters::from_config(&c)?;
    if source == Source::SqlServer {
        let cfg = cdc_connector_sqlserver::SqlServerConfig::from_config(&c)?;
        block_on(async {
            println!("\ncaptured tables:");
            for db in &cfg.databases {
                let mut conn = cfg.endpoint.connect(Some(db)).await?;
                for t in cdc_connector_sqlserver::catalog::read_tables(&mut conn, db).await? {
                    if filters.table(&t.id.schema, &t.id.table) {
                        println!(
                            "  {}.{} ({} columns, key {:?})",
                            db,
                            t.id.schema_table(),
                            t.columns.len(),
                            t.primary_key
                        );
                    }
                }
            }
            Ok(())
        })?;
        if !r.unsupported.is_empty() || !r.unknown.is_empty() {
            bail!("unsupported: {:?}, unknown: {:?}", r.unsupported, r.unknown);
        }
        return Ok(());
    }
    let cfg = cdc_connector_oracle::OracleConfig::from_config(&c)?;
    let pdb = cfg.connect_pdb()?;
    let owners = filters.literal_schemas().unwrap_or_default();
    let tables = cdc_connector_oracle::catalog::read_tables(&pdb, &cfg.db, &owners)?;
    println!("\ncaptured tables:");
    for t in tables
        .iter()
        .filter(|t| filters.table(&t.id.schema, &t.id.table))
    {
        println!(
            "  {} ({} columns, key {:?})",
            t.id.schema_table(),
            t.columns.len(),
            t.primary_key
        );
    }
    if !r.unsupported.is_empty() || !r.unknown.is_empty() {
        bail!("unsupported: {:?}, unknown: {:?}", r.unsupported, r.unknown);
    }
    Ok(())
}

fn run(config: &Path, allow_unsupported: bool) -> Result<()> {
    let c = load(config)?;
    check_keys(&c, allow_unsupported)?;
    let prefix = c.require("topic.prefix")?;
    let mut offsets = FileOffsetStore::new(offset_path(&c)?, &prefix);
    let history = Box::new(FileSchemaHistory::new(history_path(&c)?));
    let offset = offsets.load()?;
    let metrics = Arc::new(Metrics::default());
    let stop = Arc::new(AtomicBool::new(false));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let sink_type = c.str_or("ekos.sink.type", "stdout")?;
    // Every offset store commits the Iceberg sink's buffered rows (RFC 0303 §5): ten seconds keeps
    // commits few and bronze fresh.
    let flush_default = if sink_type == "iceberg" { 10_000 } else { 1000 };
    let pcfg = PipelineConfig {
        max_batch_size: c.u64_or("max.batch.size", 2048)? as usize,
        poll_interval: Duration::from_millis(c.u64_or("poll.interval.ms", 500)?),
        offset_flush_interval: Duration::from_millis(
            c.u64_or("offset.flush.interval.ms", flush_default)?,
        ),
        progress_file: c.get("ekos.progress.file")?.map(std::path::PathBuf::from),
    };
    let queue = c.u64_or("max.queue.size", 8192)? as usize;
    rt.block_on(async {
        let mut sink: Box<dyn cdc_sinks::Sink> = if sink_type == "iceberg" {
            Box::new(cdc_sink_iceberg::IcebergSink::connect(&c).await?)
        } else {
            cdc_sinks::from_config(&c)?
        };
        tracing::info!(sink = sink.name(), prefix = %prefix, offset = offset.is_some(), "starting");
        if let Some(addr) = c.get("ekos.metrics.listen")? {
            let m = metrics.clone();
            let lag = c.u64_or("ekos.ready.max.lag.ms", 60_000)?;
            tokio::spawn(async move {
                if let Err(e) = cdc_runtime::metrics::serve(addr, m, lag).await {
                    tracing::error!(error = %e, "metrics endpoint");
                }
            });
        }
        // `max.queue.size` counts records, like Debezium's; a message carries one transaction, or
        // `MESSAGE_RECORDS` records of a large one or of a snapshot.
        let (tx, rx) =
            tokio::sync::mpsc::channel((queue / cdc_runtime::pipeline::MESSAGE_RECORDS).max(8));
        let (cc, m2, s2) = (c.clone(), metrics.clone(), stop.clone());
        // Oracle's driver is synchronous (a blocking thread); tiberius is async (a task).
        let connector = match source_of(&c)? {
            Source::Oracle => tokio::task::spawn_blocking(move || {
                cdc_connector_oracle::run(&cc, offset, history, tx, m2, s2)
            }),
            Source::SqlServer => tokio::spawn(async move {
                cdc_connector_sqlserver::run(&cc, offset, history, tx, m2, s2).await
            }),
            // pgoutput sends decoded rows with their relation's columns: no schema history to keep.
            Source::Postgres => tokio::spawn(async move {
                drop(history);
                cdc_connector_postgres::run(&cc, offset, tx, m2, s2).await
            }),
            // The binlog client is synchronous: a blocking thread, like Oracle's.
            Source::MySql => tokio::task::spawn_blocking(move || {
                cdc_connector_mysql::run(&cc, offset, history, tx, m2, s2)
            }),
        };
        let s3 = stop.clone();
        tokio::spawn(async move {
            let term = async {
                #[cfg(unix)]
                {
                    let mut s =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                            .expect("signal handler");
                    s.recv().await;
                }
                #[cfg(not(unix))]
                std::future::pending::<()>().await;
            };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = term => {},
            }
            tracing::info!("stopping");
            s3.store(true, Ordering::Relaxed);
        });
        let piped = pipeline::run(rx, sink.as_mut(), &mut offsets, pcfg, metrics.clone()).await;
        let conn = connector.await.context("connector thread")?;
        piped?;
        conn
    })
}
