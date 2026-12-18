//! The Iceberg sink (RFC 0303): Debezium change events appended to bronze tables in the lakehouse's
//! existing shape — source columns plus `_ekos_loaded_at`, `_ekos_run_id`, `_ekos_source_lsn` and
//! `_ekos_op` — through an Iceberg REST catalog.
//!
//! - Each table's commit sets the table property `ekos-cdc.progress` in the same transaction as
//!   its data, and a replayed event the table already holds is dropped ([`progress`]).
//! - A table's snapshot rows are committed once, at its last row.
//! - Streaming rows are buffered per table and committed on [`Sink::flush`], which the pipeline
//!   calls before it stores an offset.
//! - A write error is not retried by the pipeline ([`Sink::retry_safe`]): the process stops and
//!   a restart replays from the stored offset, which is idempotent.

pub mod arrow;
pub mod convert;
pub mod event;
pub mod progress;

use crate::event::{Event, Fields};
use crate::progress::{PROPERTY, Progress, Replay};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use cdc_core::config::Config;
use cdc_core::envelope::OutRecord;
use cdc_sinks::Sink;
use iceberg::spec::{DataFile, DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

/// The four columns the lakehouse adds to every bronze table (RFC 0192).
pub const EKOS_COLUMNS: [&str; 4] = [
    "_ekos_loaded_at",
    "_ekos_run_id",
    "_ekos_source_lsn",
    "_ekos_op",
];

/// What the sink does with a source column the bronze table lacks (RFC 0303 §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evolve {
    /// Add it as a nullable column (standalone use).
    Add,
    /// Leave it out: the table's owner decides its columns (the lakehouse, whose `sync` adds
    /// approved ones). The table's schema is read again at most once a minute to see them.
    Ignore,
    /// Stop the table.
    Stop,
}

#[derive(Debug, Clone)]
pub struct Settings {
    /// `bronze_{schema}`: `{schema}` and `{table}` are replaced, the result is lower case.
    pub namespace: String,
    pub table: String,
    pub create_tables: bool,
    pub evolve: Evolve,
    pub max_buffered: usize,
    pub snapshot_chunk: usize,
    pub run_id: Option<String>,
    pub placeholder: String,
    /// `SCHEMA.TABLE`s whose events the sink skips (the signal table, RFC 0304), upper case.
    pub exclude: Vec<String>,
}

impl Settings {
    pub fn from_config(c: &Config) -> Result<Settings> {
        Ok(Settings {
            namespace: c.str_or("ekos.sink.iceberg.namespace", "bronze_{schema}")?,
            table: c.str_or("ekos.sink.iceberg.table", "{table}")?,
            create_tables: c.bool_or("ekos.sink.iceberg.create.tables", false)?,
            evolve: match c.str_or("ekos.sink.iceberg.evolve", "add")?.as_str() {
                "add" | "true" => Evolve::Add,
                "ignore" => Evolve::Ignore,
                "stop" | "false" => Evolve::Stop,
                other => bail!("ekos.sink.iceberg.evolve is add, ignore or stop, not `{other}`"),
            },
            max_buffered: c.u64_or("ekos.sink.iceberg.max.buffered.records", 100_000)? as usize,
            snapshot_chunk: c.u64_or("ekos.sink.iceberg.snapshot.chunk.rows", 50_000)? as usize,
            run_id: c.get("ekos.sink.iceberg.run.id")?,
            placeholder: c.str_or(
                "unavailable.value.placeholder",
                "__debezium_unavailable_value",
            )?,
            exclude: c
                .list("ekos.sink.iceberg.exclude")?
                .into_iter()
                .map(|t| t.to_uppercase())
                .collect(),
        })
    }

    pub fn ident(&self, schema: &str, table: &str) -> Result<TableIdent> {
        let fill = |t: &str| {
            t.replace("{schema}", schema)
                .replace("{table}", table)
                .to_lowercase()
        };
        Ok(TableIdent::new(
            NamespaceIdent::from_strs(fill(&self.namespace).split('.'))?,
            fill(&self.table),
        ))
    }
}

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

struct Snap {
    scn: String,
    rows: Vec<Row>,
    writer: Option<Box<dyn IcebergWriter>>,
    files: Vec<DataFile>,
}

struct TableState {
    ident: TableIdent,
    table: Table,
    committed: Progress,
    pending_progress: Progress,
    replay: Replay,
    rows: Vec<Row>,
    snap: Option<Snap>,
    fields: Option<(String, Arc<Fields>)>,
    /// When the table's schema was last read again for columns the events carry and it lacks.
    reread: Option<std::time::Instant>,
}

/// The catalog and settings: shared by reference across awaits, so it holds no writer.
struct Ctx {
    /// Replaced when the catalog refuses the client's token (an OAuth2 token expires: Polaris's
    /// after an hour, which stopped a long-running connector, EKOS RFC 0325).
    catalog: std::sync::RwLock<Arc<dyn Catalog>>,
    /// How to build the catalog again: its name and properties. `None` for one given whole.
    rebuild: Option<(String, HashMap<String, String>)>,
    cfg: Settings,
}

/// Whether a catalog error is a refused credential (HTTP 401 / 403 from the REST catalog).
fn is_auth_error(e: &dyn std::fmt::Display) -> bool {
    let t = e.to_string();
    t.contains("401 Unauthorized")
        || t.contains("403 Forbidden")
        || t.contains("NotAuthorizedException")
        || t.contains("Failed to verify the token")
}

async fn build_catalog(name: &str, props: HashMap<String, String>) -> Result<Arc<dyn Catalog>> {
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load(name, props)
        .await
        .context("connect to the Iceberg REST catalog")?;
    Ok(Arc::new(catalog))
}

pub struct IcebergSink {
    ctx: Ctx,
    tables: HashMap<(String, String), TableState>,
    clock: i64,
    buffered: usize,
}

/// Catalog properties: every `ekos.sink.iceberg.catalog.<key>` as `<key>`.
pub fn catalog_props(c: &Config) -> Result<HashMap<String, String>> {
    let mut props = HashMap::new();
    for k in c.raw().keys() {
        if let Some(rest) = k.strip_prefix("ekos.sink.iceberg.catalog.")
            && rest != "name"
        {
            props.insert(rest.to_string(), c.require(k)?);
        }
    }
    if !props.contains_key("uri") {
        bail!("the iceberg sink needs ekos.sink.iceberg.catalog.uri (an Iceberg REST catalog)");
    }
    Ok(props)
}

impl IcebergSink {
    pub async fn connect(c: &Config) -> Result<IcebergSink> {
        if !c.bool_or("value.converter.schemas.enable", true)? {
            bail!(
                "the iceberg sink reads each event's schema: value.converter.schemas.enable must be true"
            );
        }
        let props = catalog_props(c)?;
        let name = c.str_or("ekos.sink.iceberg.catalog.name", "lakehouse")?;
        let catalog = build_catalog(&name, props.clone()).await?;
        let mut sink = IcebergSink::with_catalog(catalog, Settings::from_config(c)?);
        sink.ctx.rebuild = Some((name, props));
        Ok(sink)
    }

    pub fn with_catalog(catalog: Arc<dyn Catalog>, cfg: Settings) -> IcebergSink {
        IcebergSink {
            ctx: Ctx {
                catalog: std::sync::RwLock::new(catalog),
                rebuild: None,
                cfg,
            },
            tables: HashMap::new(),
            clock: 0,
            buffered: 0,
        }
    }

    /// `_ekos_loaded_at`: now, strictly increasing per sink (RFC 0303 §3).
    fn tick(&mut self) -> i64 {
        let now_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        self.clock = now_us.max(self.clock + 1);
        self.clock
    }

    async fn state(&mut self, schema: &str, table: &str, fields: &Fields) -> Result<()> {
        let key = (schema.to_string(), table.to_string());
        if self.tables.contains_key(&key) {
            return Ok(());
        }
        let ident = self.ctx.cfg.ident(schema, table)?;
        let t = match self.ctx.cat().load_table(&ident).await {
            Ok(t) => t,
            Err(e) if e.kind() == ErrorKind::TableNotFound || not_found(&e) => {
                if !self.ctx.cfg.create_tables {
                    bail!(
                        "bronze table {ident} does not exist; create it (lakehouse generate) or set \
                         ekos.sink.iceberg.create.tables=true"
                    );
                }
                self.ctx.create(&ident, fields).await?
            }
            Err(e) => return Err(e).with_context(|| format!("load {ident}")),
        };
        let committed = Progress::parse(t.metadata().properties().get(PROPERTY))?;
        tracing::info!(table = %ident, progress = %committed.to_text(), "bronze table");
        self.tables.insert(
            key,
            TableState {
                ident,
                table: t,
                pending_progress: committed.clone(),
                committed,
                replay: Replay::default(),
                rows: vec![],
                snap: None,
                fields: None,
                reread: None,
            },
        );
        Ok(())
    }
}

impl Ctx {
    fn cat(&self) -> Arc<dyn Catalog> {
        self.catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// A new catalog client, so a new token. Fails when the catalog was given whole.
    async fn renew(&self) -> Result<()> {
        let Some((name, props)) = &self.rebuild else {
            bail!("the catalog refused the credential, and this sink cannot sign in again");
        };
        let fresh = build_catalog(name, props.clone()).await?;
        *self
            .catalog
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = fresh;
        tracing::info!("signed in to the Iceberg REST catalog again");
        Ok(())
    }

    /// `load_table`, signing in again once if the catalog refuses the token.
    async fn load(&self, ident: &iceberg::TableIdent) -> Result<Table> {
        match self.cat().load_table(ident).await {
            Err(e) if is_auth_error(&e) => {
                self.renew().await?;
                Ok(self.cat().load_table(ident).await?)
            }
            r => Ok(r?),
        }
    }

    async fn create(&self, ident: &TableIdent, fields: &Fields) -> Result<Table> {
        let ns = ident.namespace();
        if !self.cat().namespace_exists(ns).await? {
            match self.cat().create_namespace(ns, HashMap::new()).await {
                Ok(_) => {}
                Err(e) if self.cat().namespace_exists(ns).await.unwrap_or(false) => {
                    tracing::debug!(error = %e, "namespace created concurrently")
                }
                Err(e) => return Err(e.into()),
            }
        }
        let mut cols: Vec<Arc<NestedField>> = vec![];
        let mut id = 1;
        for f in &fields.list {
            cols.push(Arc::new(NestedField::optional(
                id,
                f.lower.clone(),
                Type::Primitive(f.ty.iceberg_type(&f.schema)),
            )));
            id += 1;
        }
        for (name, ty) in [
            ("_ekos_loaded_at", PrimitiveType::Timestamptz),
            ("_ekos_run_id", PrimitiveType::String),
            ("_ekos_source_lsn", PrimitiveType::String),
            ("_ekos_op", PrimitiveType::String),
        ] {
            cols.push(Arc::new(NestedField::optional(
                id,
                name,
                Type::Primitive(ty),
            )));
            id += 1;
        }
        let schema = Schema::builder().with_fields(cols).build()?;
        let creation = TableCreation::builder()
            .name(ident.name().to_string())
            .schema(schema)
            .properties([("write.format.default".to_string(), "parquet".to_string())])
            .build();
        tracing::info!(table = %ident, "creating bronze table from the event schema");
        Ok(self.cat().create_table(ns, creation).await?)
    }

    /// Add every field the table lacks as a nullable column (RFC 0303 §4).
    async fn evolve(&self, st: &mut TableState, fields: &Fields) -> Result<()> {
        let have: BTreeSet<String> = st
            .table
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.to_lowercase())
            .collect();
        let missing: Vec<&event::Field> = fields
            .list
            .iter()
            .filter(|f| !have.contains(&f.lower))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = missing.iter().map(|f| f.lower.as_str()).collect();
        match self.cfg.evolve {
            Evolve::Add => {}
            Evolve::Stop => bail!(
                "{}: the source has columns bronze lacks {names:?}; ekos.sink.iceberg.evolve=stop \
                 stops here (run lakehouse sync)",
                st.ident
            ),
            Evolve::Ignore => {
                let due = st
                    .reread
                    .is_none_or(|t| t.elapsed() >= Duration::from_secs(60));
                if due {
                    if st.reread.is_some() {
                        st.table = self.load(&st.ident).await?;
                    } else {
                        tracing::info!(table = %st.ident, columns = ?names, "source columns bronze does not hold are left out");
                    }
                    st.reread = Some(std::time::Instant::now());
                }
                return Ok(());
            }
        }
        tracing::info!(table = %st.ident, columns = ?names, "adding columns to bronze");
        let tx = Transaction::new(&st.table);
        let mut action = tx.update_schema();
        for f in &missing {
            action = action.add_column(iceberg::transaction::AddColumn::optional(
                f.lower.clone(),
                Type::Primitive(f.ty.iceberg_type(&f.schema)),
            ));
        }
        let tx = action.apply(tx)?;
        st.table = tx.commit(self.cat().as_ref()).await?;
        Ok(())
    }

    async fn new_writer(&self, table: &Table) -> Result<Box<dyn IcebergWriter>> {
        let loc = DefaultLocationGenerator::new(table.metadata())?;
        let names = DefaultFileNameGenerator::new(
            "ekos-cdc".into(),
            Some(uuid::Uuid::new_v4().to_string()),
            DataFileFormat::Parquet,
        );
        let pq = ParquetWriterBuilder::new(
            WriterProperties::builder()
                .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
                .build(),
            table.metadata().current_schema().clone(),
        );
        let roll = RollingFileWriterBuilder::new_with_default_file_size(
            pq,
            table.file_io().clone(),
            loc,
            names,
        );
        Ok(Box::new(
            DataFileWriterBuilder::new(roll).build(None).await?,
        ))
    }

    async fn write_rows(
        &self,
        table: &Table,
        writer: &mut Box<dyn IcebergWriter>,
        rows: &[Row],
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let batch = arrow::batch(
            table.metadata().current_schema(),
            rows,
            &self.cfg.placeholder,
        )
        .with_context(|| format!("{}", table.identifier()))?;
        writer.write(batch).await?;
        Ok(())
    }

    async fn commit(
        &self,
        st: &mut TableState,
        files: Vec<DataFile>,
        progress: &Progress,
    ) -> Result<()> {
        let mut attempt = 0;
        loop {
            let tx = Transaction::new(&st.table);
            let tx = tx
                .fast_append()
                .add_data_files(files.clone())
                .set_snapshot_properties(HashMap::from([(
                    "ekos-cdc.version".to_string(),
                    cdc_core::VERSION.to_string(),
                )]))
                .apply(tx)?;
            let tx = tx
                .update_table_properties()
                .set(PROPERTY.to_string(), progress.to_text())
                .apply(tx)?;
            match tx.commit(self.cat().as_ref()).await {
                Ok(t) => {
                    st.table = t;
                    st.committed = progress.clone();
                    return Ok(());
                }
                Err(e) if attempt < 5 => {
                    attempt += 1;
                    tracing::warn!(table = %st.ident, error = %e, attempt, "commit failed, reloading the table");
                    if is_auth_error(&e) {
                        self.renew().await?;
                    } else {
                        tokio::time::sleep(Duration::from_millis(200 * attempt)).await;
                    }
                    st.table = self.load(&st.ident).await?;
                    let now = Progress::parse(st.table.metadata().properties().get(PROPERTY))?;
                    if now == *progress {
                        // The commit landed; its response was lost.
                        st.committed = now;
                        return Ok(());
                    }
                }
                Err(e) => return Err(e).with_context(|| format!("commit to {}", st.ident)),
            }
        }
    }
}

impl IcebergSink {
    async fn accept(&mut self, r: &OutRecord) -> Result<()> {
        let Some(ev) = Event::parse(r)? else {
            return Ok(());
        };
        if self
            .ctx
            .cfg
            .exclude
            .contains(&format!("{}.{}", ev.schema, ev.table).to_uppercase())
        {
            return Ok(());
        }
        let key = (ev.schema.clone(), ev.table.clone());
        // The snapshot reads one table after another, and Debezium marks the snapshot's first row
        // `first` even when it is also its table's last: a table's snapshot is complete when a row
        // of another table, or a streamed change, arrives (found by reconciliation: a one-row
        // table read first was never committed).
        let finished: Vec<(String, String)> = self
            .tables
            .iter()
            .filter(|(k, st)| {
                st.snap.is_some() && (ev.op != "load" || ev.incremental || **k != key)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for k in finished {
            let mut st = self.tables.remove(&k).expect("state");
            let out = self.ctx.finish_snapshot(&mut st).await;
            self.tables.insert(k, st);
            out?;
        }
        let fields = {
            self.state(&ev.schema, &ev.table, &ev.fields).await?;
            let st = self.tables.get_mut(&key).expect("state just loaded");
            match &st.fields {
                Some((fp, f)) if *fp == ev.fields.fingerprint => f.clone(),
                _ => {
                    let f = Arc::new(ev.fields.clone());
                    st.fields = Some((f.fingerprint.clone(), f.clone()));
                    f
                }
            }
        };
        let loaded_at = self.tick();
        let run_id = self.ctx.cfg.run_id.clone().unwrap_or(ev.run_id.clone());
        let row = Row {
            fields: fields.clone(),
            values: ev.values,
            op: ev.op,
            lsn: ev.lsn.clone(),
            loaded_at,
            run_id,
        };
        if ev.op == "load" && !ev.incremental {
            self.accept_snapshot(&key, row, &ev.lsn, ev.table_end).await
        } else {
            let st = self.tables.get_mut(&key).expect("state");
            let commit = ev.commit;
            if st.replay.held(&st.committed, commit, &ev.tx) {
                return Ok(());
            }
            st.pending_progress.advance(commit, &ev.tx);
            st.rows.push(row);
            self.buffered += 1;
            Ok(())
        }
    }

    async fn accept_snapshot(
        &mut self,
        key: &(String, String),
        row: Row,
        scn: &str,
        table_end: bool,
    ) -> Result<()> {
        let mut st = self.tables.remove(key).expect("state");
        let out = self.ctx.snapshot_row(&mut st, row, scn, table_end).await;
        self.tables.insert(key.clone(), st);
        out
    }
}

impl Ctx {
    async fn snapshot_row(
        &self,
        st: &mut TableState,
        row: Row,
        scn: &str,
        table_end: bool,
    ) -> Result<()> {
        if st.committed.snapshot_done && st.committed.snapshot_scn == scn {
            return Ok(());
        }
        if st.snap.as_ref().map(|s| s.scn != scn).unwrap_or(true) {
            self.evolve(st, &row.fields).await?;
            if st.committed.snapshot_scn != scn && !st.committed.snapshot_scn.is_empty() {
                tracing::warn!(
                    table = %st.ident,
                    held = %st.committed.snapshot_scn,
                    new = scn,
                    "a snapshot at a new SCN: its rows are loaded again"
                );
            }
            st.snap = Some(Snap {
                scn: scn.to_string(),
                rows: vec![],
                writer: None,
                files: vec![],
            });
        }
        let chunk = self.cfg.snapshot_chunk.max(1);
        let snap = st.snap.as_mut().expect("snapshot");
        snap.rows.push(row);
        if snap.rows.len() >= chunk || table_end {
            if snap.writer.is_none() {
                snap.writer = Some(self.new_writer(&st.table).await?);
            }
            let rows = std::mem::take(&mut snap.rows);
            let w = snap.writer.as_mut().expect("writer");
            self.write_rows(&st.table, w, &rows).await?;
        }
        if table_end {
            self.finish_snapshot(st).await?;
        }
        Ok(())
    }

    /// Commit a table's snapshot rows in one Iceberg commit, marked done at its SCN.
    async fn finish_snapshot(&self, st: &mut TableState) -> Result<()> {
        let Some(mut snap) = st.snap.take() else {
            return Ok(());
        };
        if !snap.rows.is_empty() {
            if snap.writer.is_none() {
                snap.writer = Some(self.new_writer(&st.table).await?);
            }
            let rows = std::mem::take(&mut snap.rows);
            let w = snap.writer.as_mut().expect("writer");
            self.write_rows(&st.table, w, &rows).await?;
        }
        let mut files = std::mem::take(&mut snap.files);
        if let Some(mut w) = snap.writer.take() {
            files.extend(w.close().await?);
        }
        let mut progress = st.committed.clone();
        progress.snapshot_scn = snap.scn.clone();
        progress.snapshot_done = true;
        self.commit(st, files, &progress).await?;
        st.pending_progress = st.committed.clone();
        tracing::info!(table = %st.ident, scn = %snap.scn, "snapshot committed to bronze");
        Ok(())
    }
}

impl IcebergSink {
    async fn flush_all(&mut self) -> Result<()> {
        let keys: Vec<(String, String)> = self
            .tables
            .iter()
            .filter(|(_, s)| !s.rows.is_empty())
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            let mut st = self.tables.remove(&k).expect("state");
            let out = self.ctx.flush_table(&mut st).await;
            self.tables.insert(k, st);
            out?;
        }
        self.buffered = 0;
        Ok(())
    }
}

impl Ctx {
    async fn flush_table(&self, st: &mut TableState) -> Result<()> {
        let rows = std::mem::take(&mut st.rows);
        let mut seen = BTreeSet::new();
        for r in &rows {
            if seen.insert(r.fields.fingerprint.clone()) {
                self.evolve(st, &r.fields).await?;
            }
        }
        let mut w = self.new_writer(&st.table).await?;
        self.write_rows(&st.table, &mut w, &rows).await?;
        let files = w.close().await?;
        let progress = st.pending_progress.clone();
        self.commit(st, files, &progress).await?;
        tracing::debug!(table = %st.ident, rows = rows.len(), "committed to bronze");
        Ok(())
    }
}

fn not_found(e: &iceberg::Error) -> bool {
    let t = e.to_string();
    t.contains("NoSuchTable") || t.contains("does not exist") || t.contains("404")
}

#[async_trait]
impl Sink for IcebergSink {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()> {
        for r in batch {
            self.accept(r)
                .await
                .with_context(|| format!("iceberg sink, topic {}", r.topic))?;
        }
        if self.buffered >= self.ctx.cfg.max_buffered {
            self.flush_all().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.flush_all().await
    }

    fn retry_safe(&self) -> bool {
        false
    }

    fn name(&self) -> &'static str {
        "iceberg"
    }
}

#[cfg(test)]
mod auth_tests {
    use super::is_auth_error;

    /// EKOS RFC 0325: Polaris's answer to an expired token is recognised; other failures are not.
    #[test]
    fn a_refused_token_is_recognised() {
        assert!(is_auth_error(
            &"Unexpected, context: { status: 401 Unauthorized, json: {\"error\":{\"message\":\"Failed to verify the token\"}} }"
        ));
        assert!(!is_auth_error(&"CommitFailedException: requirement failed"));
    }
}
