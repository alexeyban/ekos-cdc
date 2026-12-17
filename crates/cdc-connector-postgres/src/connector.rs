//! The snapshot and the streaming loop (RFC 0307 §4–§6).
//!
//! Snapshot: the slot is created with an exported snapshot; the tables are read inside it, on another
//! connection, and streaming starts at the slot's consistent point — so no change is read twice or lost.
//! Streaming: `pgoutput` messages through `START_REPLICATION`; a change's `lsn` is its message's
//! `wal_start`, the transaction's `sequence` head the `BEGIN` message's (RFC 0307 §3).

use crate::catalog::{self, PgTable, ReplicaIdentity};
use crate::lsn::Lsn;
use crate::offset::Position;
use crate::types::{Kind, PgColumn};
use crate::{PostgresConfig, PublicationMode, SnapshotMode};
use anyhow::{Context, Result, anyhow, bail};
use cdc_core::envelope::{
    Change, Column, EnvelopeBuilder, Op, OutRecord, Prepared, TableDef, TableId,
};
use cdc_core::filters::Filters;
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use futures_util::StreamExt;
use postgres_replication::LogicalReplicationStream;
use postgres_replication::protocol::{
    LogicalReplicationMessage as M, ReplicationMessage, Tuple, TupleData,
};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;
use tokio_postgres::SimpleQueryMessage;
use tokio_postgres::types::PgLsn;

/// Records per message inside one large transaction.
const CHUNK: usize = 1024;
/// Microseconds from 1970-01-01 to PostgreSQL's epoch, 2000-01-01.
const PG_EPOCH_US: i64 = 946_684_800_000_000;

/// A captured table, ready to emit.
struct Compiled {
    prepared: Prepared,
    /// The catalog columns, in `def.columns` order.
    cols: Vec<PgColumn>,
    /// For each relation column (in `pgoutput` order), its index in `cols`, or `None` when excluded.
    slots: Vec<Option<usize>>,
}

/// The transaction being read.
#[derive(Debug, Clone, Copy)]
struct Tx {
    /// The commit record's LSN (`BEGIN`'s `final_lsn`): orders transactions for resuming.
    commit: Lsn,
    xid: i64,
    ts_us: i64,
}

pub struct Connector {
    cfg: PostgresConfig,
    filters: Filters,
    builder: EnvelopeBuilder,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
    client: tokio_postgres::Client,
    tables: BTreeMap<TableId, PgTable>,
    compiled: HashMap<TableId, Compiled>,
    /// `pgoutput` relation id → table, with the relation's column names in its order.
    relations: HashMap<u32, (TableId, Vec<String>)>,
    /// Type OID → (name, array element name, enum labels), read on demand.
    type_names: HashMap<u32, (String, Option<String>, Vec<String>)>,
    /// The end of the last transaction that emitted an event: the head of Debezium's `sequence` (its
    /// "last commit LSN"); `None` before the first one this run.
    last_end: Option<Lsn>,
    /// The end of the last transaction read whole: where the slot may be confirmed.
    confirm_end: Lsn,
    /// Whether the current transaction emitted an event.
    emitted: bool,
    /// The last transaction's commit time (µs): a message outside a transaction carries it.
    last_ts_us: i64,
}

impl Connector {
    pub async fn new(
        cfg: PostgresConfig,
        filters: Filters,
        tx: Sender<SourceMsg>,
        metrics: Arc<Metrics>,
        stop: Arc<AtomicBool>,
    ) -> Result<Self> {
        let client =
            cfg.endpoint.connect(false).await.with_context(|| {
                format!("connect to {}:{}", cfg.endpoint.host, cfg.endpoint.port)
            })?;
        let tables = catalog::read_tables(&client, &cfg.endpoint.dbname).await?;
        let builder = crate::envelope_builder(&cfg);
        Ok(Connector {
            cfg,
            filters,
            builder,
            tx,
            metrics,
            stop,
            client,
            tables,
            compiled: HashMap::new(),
            relations: HashMap::new(),
            type_names: HashMap::new(),
            last_end: None,
            confirm_end: Lsn::ZERO,
            emitted: false,
            last_ts_us: 0,
        })
    }

    /// The captured tables, in `table.include.list` order then by name (Debezium's snapshot order).
    fn captured(&self) -> Vec<TableId> {
        let mut ids: Vec<TableId> = self
            .tables
            .keys()
            .filter(|t| self.filters.table(&t.schema, &t.table))
            .cloned()
            .collect();
        let rank = |t: &TableId| {
            let name = format!("{}.{}", t.schema, t.table);
            self.cfg
                .include_list
                .iter()
                .position(|p| {
                    regex::Regex::new(&format!("(?i)^(?:{p})$")).is_ok_and(|r| r.is_match(&name))
                })
                .unwrap_or(usize::MAX)
        };
        ids.sort_by_key(|t| (rank(t), t.clone()));
        ids
    }

    fn compile(&mut self, id: &TableId) -> Result<()> {
        let t = self
            .tables
            .get(id)
            .ok_or_else(|| anyhow!("table {}.{} is not in the catalog", id.schema, id.table))?;
        let (cols, key) = (t.columns.clone(), t.key.clone());
        self.compile_columns(id, cols, key);
        Ok(())
    }

    /// `all` in the order tuples carry them; the emitted columns are those the filters keep.
    fn compile_columns(&mut self, id: &TableId, all: Vec<PgColumn>, catalog_key: Vec<String>) {
        let cols: Vec<PgColumn> = all
            .iter()
            .filter(|c| self.filters.column(&id.schema, &id.table, &c.name))
            .cloned()
            .collect();
        // `message.key.columns` names columns as written in the configuration; PostgreSQL's are the
        // catalog's (lower case unless quoted), matched without regard to case as Debezium does.
        let key = match self.cfg.key_columns.for_table(id) {
            Some(k) => k
                .iter()
                .map(|n| {
                    cols.iter()
                        .find(|c| c.name.eq_ignore_ascii_case(n))
                        .map_or_else(|| n.clone(), |c| c.name.clone())
                })
                .collect(),
            None => catalog_key
                .into_iter()
                .filter(|k| cols.iter().any(|c| &c.name == k))
                .collect(),
        };
        let def = TableDef {
            id: id.clone(),
            columns: cols
                .iter()
                .map(|c| Column {
                    name: c.name.clone(),
                    schema: c.schema(&self.cfg.modes),
                })
                .collect(),
            key,
        };
        let prepared = self.builder.prepare(&def);
        let slots = all
            .iter()
            .map(|c| cols.iter().position(|x| x.name == c.name))
            .collect();
        self.compiled.insert(
            id.clone(),
            Compiled {
                prepared,
                cols,
                slots,
            },
        );
    }

    /// A table as a `RELATION` message describes it: the message's columns, types and modifiers in its
    /// order (the tuples that follow are in that order, whatever DDL ran since); the catalog adds only
    /// what the message lacks — nullability, defaults, enum labels — matched by name.
    async fn compile_relation(
        &mut self,
        id: &TableId,
        rel_cols: &[(String, u32, i32)],
    ) -> Result<()> {
        let mut cols = Vec::with_capacity(rel_cols.len());
        for (name, oid, typmod) in rel_cols {
            let known = self
                .tables
                .get(id)
                .and_then(|t| t.columns.iter().find(|c| &c.name == name))
                .filter(|c| c.type_oid == *oid)
                .cloned();
            let col = match known {
                Some(mut c) => {
                    c.typmod = *typmod;
                    c
                }
                None => {
                    let (type_name, element, enum_labels) = self.type_name(*oid).await?;
                    PgColumn {
                        name: name.clone(),
                        type_name,
                        type_oid: *oid,
                        typmod: *typmod,
                        element,
                        enum_labels,
                        ..Default::default()
                    }
                }
            };
            cols.push(col);
        }
        let catalog_key = self
            .tables
            .get(id)
            .map(|t| t.key.clone())
            .unwrap_or_default();
        self.compile_columns(id, cols, catalog_key);
        Ok(())
    }

    async fn type_name(&mut self, oid: u32) -> Result<(String, Option<String>, Vec<String>)> {
        if let Some(t) = self.type_names.get(&oid) {
            return Ok(t.clone());
        }
        let r = self
            .client
            .query_one(
                "SELECT t.typname::text, CASE WHEN t.typcategory = 'A' THEN et.typname::text END, \
                        (SELECT array_agg(e.enumlabel::text ORDER BY e.enumsortorder) FROM pg_enum e \
                          WHERE e.enumtypid = t.oid) \
                 FROM pg_type t LEFT JOIN pg_type et ON et.oid = t.typelem WHERE t.oid = $1::int8::oid",
                &[&i64::from(oid)],
            )
            .await?;
        let t = (
            r.get::<_, String>(0),
            r.get::<_, Option<String>>(1),
            r.get::<_, Option<Vec<String>>>(2).unwrap_or_default(),
        );
        self.type_names.insert(oid, t.clone());
        Ok(t)
    }

    pub async fn run(&mut self, offset: Option<Json>) -> Result<()> {
        let stored = offset.as_ref().map(Position::from_json).transpose()?;
        let captured = self.captured();
        for id in &captured {
            self.compile(id)?;
        }
        self.ensure_publication(&captured).await?;
        let repl = self
            .cfg
            .endpoint
            .connect(true)
            .await
            .context("replication connection")?;
        let slot_exists = self.slot_exists().await?;
        let snapshot = match self.cfg.snapshot_mode {
            SnapshotMode::Initial | SnapshotMode::InitialOnly => {
                stored.is_none_or(|p| !p.snapshot_completed)
            }
            SnapshotMode::WhenNeeded => stored.is_none() || !slot_exists,
            SnapshotMode::Always => true,
            SnapshotMode::NoData | SnapshotMode::Never => false,
        };
        let mut start = stored.map(|p| p.confirmed).unwrap_or(Lsn::ZERO);
        let mut resume = stored;
        if slot_exists {
            if snapshot {
                let at = self.slot_confirmed().await?.unwrap_or(Lsn::ZERO);
                self.snapshot(&captured, None, at).await?;
                start = at;
                resume = None;
            }
        } else {
            let (consistent, snapshot_name) = self.create_slot(&repl, snapshot).await?;
            if snapshot {
                self.snapshot(&captured, snapshot_name.as_deref(), consistent)
                    .await?;
            } else {
                let p = Position {
                    lsn_proc: consistent,
                    lsn_commit: consistent,
                    tx_final: consistent,
                    confirmed: consistent,
                    snapshot_completed: true,
                    ..Default::default()
                };
                self.send(SourceMsg::Offset(p.to_json())).await?;
            }
            start = consistent;
            resume = None;
        }
        if self.cfg.snapshot_mode == SnapshotMode::InitialOnly {
            self.send(SourceMsg::Done).await?;
            return Ok(());
        }
        self.stream(&repl, start, resume).await
    }

    async fn send(&self, m: SourceMsg) -> Result<()> {
        self.tx
            .send(m)
            .await
            .map_err(|_| anyhow!("the pipeline stopped"))
    }

    // ------------------------------------------------------------------------- publication and slot

    async fn ensure_publication(&self, captured: &[TableId]) -> Result<()> {
        let name = &self.cfg.publication;
        let exists = !self
            .client
            .query("SELECT 1 FROM pg_publication WHERE pubname = $1", &[name])
            .await?
            .is_empty();
        let list = captured
            .iter()
            .map(|t| format!("{}.{}", quote(&t.schema), quote(&t.table)))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = match (self.cfg.publication_mode, exists) {
            (PublicationMode::Disabled, false) => bail!(
                "publication `{name}` does not exist and publication.autocreate.mode is disabled"
            ),
            (
                PublicationMode::Disabled | PublicationMode::AllTables | PublicationMode::NoTables,
                true,
            ) => {
                return Ok(());
            }
            (PublicationMode::AllTables, false) => {
                format!("CREATE PUBLICATION {} FOR ALL TABLES", quote(name))
            }
            (PublicationMode::NoTables, false) => format!("CREATE PUBLICATION {}", quote(name)),
            (PublicationMode::Filtered, false) if captured.is_empty() => {
                format!("CREATE PUBLICATION {}", quote(name))
            }
            (PublicationMode::Filtered, false) => {
                format!("CREATE PUBLICATION {} FOR TABLE {list}", quote(name))
            }
            (PublicationMode::Filtered, true) if captured.is_empty() => return Ok(()),
            (PublicationMode::Filtered, true) => {
                // As Debezium: an existing publication that already lists exactly these tables is
                // left alone (it may belong to another user, as Debezium's does after a take-over).
                let rows = self
                    .client
                    .query(
                        "SELECT schemaname::text, tablename::text FROM pg_publication_tables WHERE pubname = $1",
                        &[name],
                    )
                    .await?;
                let mut have: Vec<(String, String)> =
                    rows.iter().map(|r| (r.get(0), r.get(1))).collect();
                let mut want: Vec<(String, String)> = captured
                    .iter()
                    .map(|t| (t.schema.clone(), t.table.clone()))
                    .collect();
                have.sort();
                want.sort();
                if have == want {
                    tracing::info!("publication {name} already lists the captured tables");
                    return Ok(());
                }
                format!("ALTER PUBLICATION {} SET TABLE {list}", quote(name))
            }
        };
        self.client.batch_execute(&sql).await.with_context(|| {
            format!("{sql} (the user needs CREATE on the database and ownership of the tables)")
        })?;
        tracing::info!("publication: {sql}");
        Ok(())
    }

    async fn slot_exists(&self) -> Result<bool> {
        Ok(!self
            .client
            .query(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.cfg.slot],
            )
            .await?
            .is_empty())
    }

    async fn slot_confirmed(&self) -> Result<Option<Lsn>> {
        let rows = self
            .client
            .query(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.cfg.slot],
            )
            .await?;
        rows.first()
            .and_then(|r| r.get::<_, Option<String>>(0))
            .map(|s| Lsn::parse(&s))
            .transpose()
    }

    /// Creates the slot; with `export`, also the snapshot the table reads use.
    async fn create_slot(
        &self,
        repl: &tokio_postgres::Client,
        export: bool,
    ) -> Result<(Lsn, Option<String>)> {
        let sql = format!(
            "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput {}",
            quote(&self.cfg.slot),
            if export {
                "EXPORT_SNAPSHOT"
            } else {
                "NOEXPORT_SNAPSHOT"
            }
        );
        let msgs = repl.simple_query(&sql).await.with_context(|| sql.clone())?;
        for m in msgs {
            if let SimpleQueryMessage::Row(r) = m {
                let consistent = Lsn::parse(r.get("consistent_point").unwrap_or("0/0"))?;
                let name = r.get("snapshot_name").map(str::to_string);
                tracing::info!("created slot {} at {consistent}", self.cfg.slot);
                return Ok((consistent, name));
            }
        }
        bail!("{sql} returned no row")
    }

    // ------------------------------------------------------------------------------------- snapshot

    async fn snapshot(
        &mut self,
        captured: &[TableId],
        exported: Option<&str>,
        consistent: Lsn,
    ) -> Result<()> {
        self.metrics.snapshot_running.store(true, Ordering::Relaxed);
        self.client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        if let Some(name) = exported {
            self.client
                .batch_execute(&format!("SET TRANSACTION SNAPSHOT '{name}'"))
                .await
                .context("SET TRANSACTION SNAPSHOT")?;
        }
        let xid: i64 = self
            .client
            .query_one("SELECT txid_current()", &[])
            .await?
            .get(0);
        let now = cdc_core::envelope::now();
        let ts_us = now.1;
        let mut pending: Option<(TableId, Vec<Json>, bool)> = None;
        let mut batch = Vec::new();
        let mut first_overall = true;
        for id in captured {
            let select = {
                let c = &self.compiled[id];
                let cols = c
                    .cols
                    .iter()
                    .map(|c| quote(&c.name))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "SELECT {cols} FROM {}.{}",
                    quote(&id.schema),
                    quote(&id.table)
                )
            };
            let msgs = self
                .client
                .simple_query(&select)
                .await
                .with_context(|| select.clone())?;
            let mut first_in_table = true;
            for m in msgs {
                let SimpleQueryMessage::Row(r) = m else {
                    continue;
                };
                let c = &self.compiled[id];
                let mut values = Vec::with_capacity(c.cols.len());
                for (i, col) in c.cols.iter().enumerate() {
                    values.push(col.value(r.get(i), &self.cfg.modes)?);
                }
                // Each row is emitted once the next is known, so the last row of a table and of the
                // snapshot get their markers.
                if let Some((pid, pvals, pfirst)) = pending.take() {
                    let m = marker(first_overall && pfirst, false, pfirst, pid != *id);
                    first_overall = false;
                    self.snapshot_record(&mut batch, &pid, pvals, m, consistent, xid, now)?;
                }
                pending = Some((id.clone(), values, first_in_table));
                first_in_table = false;
                self.metrics.rows_scanned.fetch_add(1, Ordering::Relaxed);
            }
            if batch.len() >= CHUNK {
                self.send(SourceMsg::Records {
                    records: std::mem::take(&mut batch),
                    offset: None,
                })
                .await?;
            }
        }
        if let Some((pid, pvals, pfirst)) = pending.take() {
            let m = marker(first_overall && pfirst, true, pfirst, true);
            self.snapshot_record(&mut batch, &pid, pvals, m, consistent, xid, now)?;
        }
        self.client.batch_execute("COMMIT").await?;
        let p = Position {
            lsn_proc: consistent,
            lsn_commit: consistent,
            tx_final: consistent,
            confirmed: consistent,
            tx_id: Some(xid),
            ts_usec: ts_us,
            snapshot_completed: true,
        };
        self.send(SourceMsg::Records {
            records: batch,
            offset: Some(p.to_json()),
        })
        .await?;
        self.metrics
            .snapshot_running
            .store(false, Ordering::Relaxed);
        self.metrics
            .snapshot_completed
            .store(true, Ordering::Relaxed);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn snapshot_record(
        &self,
        batch: &mut Vec<OutRecord>,
        id: &TableId,
        values: Vec<Json>,
        marker: &str,
        consistent: Lsn,
        xid: i64,
        now: (i64, i64, i64),
    ) -> Result<()> {
        let c = &self.compiled[id];
        let source = self.source(id, now, marker, None, consistent, xid);
        let ch = Change {
            table: id.clone(),
            op: Op::Read,
            before: None,
            after: Some(values),
            source,
        };
        batch.extend(
            self.builder
                .build_prepared(&c.prepared, &ch, cdc_core::envelope::now()),
        );
        self.metrics
            .total_number_of_events_seen
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The `source` block.
    fn source(
        &self,
        id: &TableId,
        (ts_ms, ts_us, ts_ns): (i64, i64, i64),
        snapshot: &str,
        begin: Option<Lsn>,
        lsn: Lsn,
        xid: i64,
    ) -> Json {
        let sequence = json!([begin.map(|b| b.0.to_string()), lsn.0.to_string()]).to_string();
        json!({
            "version": cdc_core::DEBEZIUM_VERSION,
            "connector": "postgresql",
            "name": self.cfg.prefix,
            "ts_ms": ts_ms,
            "snapshot": snapshot,
            "db": id.db,
            "sequence": sequence,
            "ts_us": ts_us,
            "ts_ns": ts_ns,
            "schema": id.schema,
            "table": id.table,
            "txId": xid,
            "lsn": lsn.0,
            "xmin": null,
            "origin": null,
            "origin_lsn": null,
        })
    }

    // ------------------------------------------------------------------------------------ streaming

    async fn stream(
        &mut self,
        repl: &tokio_postgres::Client,
        start: Lsn,
        resume: Option<Position>,
    ) -> Result<()> {
        let sql = format!(
            "START_REPLICATION SLOT {} LOGICAL {start} (\"proto_version\" '1', \"publication_names\" '{}', \"messages\" 'true')",
            quote(&self.cfg.slot),
            self.cfg.publication.replace('\'', "''")
        );
        let duplex = repl
            .copy_both_simple::<bytes::Bytes>(&sql)
            .await
            .with_context(|| sql.clone())?;
        let stream = LogicalReplicationStream::new(duplex);
        tokio::pin!(stream);
        self.metrics.streaming.store(true, Ordering::Relaxed);
        tracing::info!("streaming from {start}");
        self.last_end = resume.map(|p| p.lsn_commit).filter(|l| *l != Lsn::ZERO);
        self.confirm_end = resume.map(|p| p.confirmed).unwrap_or(start);
        let mut cur: Option<Tx> = None;
        let mut batch: Vec<OutRecord> = Vec::new();
        let mut last_lsn = start;
        let mut confirmed = start;
        let mut last_status = Instant::now();
        let mut last_idle = Instant::now();
        let status_every = Duration::from_millis(self.cfg.status_update_interval_ms.max(100));
        loop {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            if let Some(o) = self.metrics.last_stored_offset()
                && let Ok(p) = Position::from_json(&o)
                && p.confirmed > confirmed
            {
                confirmed = p.confirmed;
                Self::status(stream.as_mut(), last_lsn, confirmed).await?;
                last_status = Instant::now();
            }
            if last_status.elapsed() >= status_every {
                // Outside a transaction, ask the server to answer with a keepalive: its `wal_end`
                // lets the position move on a quiet slot (a walsender sends keepalives on its own
                // only when its receiver has been silent for half of `wal_sender_timeout`).
                let reply = u8::from(cur.is_none());
                Self::status_reply(stream.as_mut(), last_lsn, confirmed, reply).await?;
                last_status = Instant::now();
            }
            let msg = match tokio::time::timeout(Duration::from_millis(500), stream.next()).await {
                Err(_) => continue,
                Ok(None) => bail!("the replication stream ended"),
                Ok(Some(m)) => m.context("replication stream")?,
            };
            match msg {
                ReplicationMessage::XLogData(body) => {
                    let at = Lsn(body.wal_start());
                    last_lsn = last_lsn.max(at);
                    self.message(body.data(), at, &mut cur, &mut batch, resume)
                        .await?;
                }
                ReplicationMessage::PrimaryKeepAlive(k) => {
                    let end = Lsn(k.wal_end());
                    last_lsn = last_lsn.max(end);
                    // Outside a transaction, the server has sent everything before `wal_end`: the
                    // position may move there even when nothing captured changed (a quiet source, or
                    // only other databases writing), so the slot's WAL is released and a reconcile
                    // waiting for the current WAL position sees it reached.
                    if cur.is_none()
                        && batch.is_empty()
                        && end > self.confirm_end
                        && last_idle.elapsed() >= status_every
                    {
                        self.confirm_end = end;
                        last_idle = Instant::now();
                        let p = Position {
                            lsn_proc: end,
                            lsn_commit: self.last_end.unwrap_or(Lsn::ZERO),
                            tx_final: end,
                            confirmed: end,
                            tx_id: None,
                            ts_usec: self.last_ts_us,
                            snapshot_completed: true,
                        };
                        self.send(SourceMsg::Offset(p.to_json())).await?;
                    }
                    if k.reply() == 1 {
                        Self::status(stream.as_mut(), last_lsn, confirmed).await?;
                        last_status = Instant::now();
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn status(
        stream: Pin<&mut LogicalReplicationStream>,
        written: Lsn,
        flushed: Lsn,
    ) -> Result<()> {
        Self::status_reply(stream, written, flushed, 0).await
    }

    async fn status_reply(
        stream: Pin<&mut LogicalReplicationStream>,
        written: Lsn,
        flushed: Lsn,
        reply: u8,
    ) -> Result<()> {
        let now_pg = cdc_core::envelope::now().1 - PG_EPOCH_US;
        stream
            .standby_status_update(
                PgLsn::from(written.0),
                PgLsn::from(flushed.0),
                PgLsn::from(flushed.0),
                now_pg,
                reply,
            )
            .await
            .context("standby status update")
    }

    async fn message(
        &mut self,
        m: &M,
        at: Lsn,
        cur: &mut Option<Tx>,
        batch: &mut Vec<OutRecord>,
        resume: Option<Position>,
    ) -> Result<()> {
        match m {
            M::Begin(b) => {
                self.emitted = false;
                self.last_ts_us = b.timestamp() + PG_EPOCH_US;
                *cur = Some(Tx {
                    commit: Lsn(b.final_lsn()),
                    xid: i64::from(b.xid()),
                    ts_us: self.last_ts_us,
                });
            }
            M::Commit(c) => {
                let tx = cur.take().context("COMMIT without BEGIN")?;
                self.metrics
                    .number_of_committed_transactions
                    .fetch_add(1, Ordering::Relaxed);
                let end = Lsn(c.end_lsn());
                if self.emitted {
                    self.last_end = Some(end);
                }
                self.confirm_end = end;
                let p = Position {
                    lsn_proc: Lsn(c.commit_lsn()),
                    lsn_commit: self.last_end.unwrap_or(Lsn::ZERO),
                    tx_final: tx.commit,
                    confirmed: end,
                    tx_id: Some(tx.xid),
                    ts_usec: tx.ts_us,
                    snapshot_completed: true,
                };
                self.send(SourceMsg::Records {
                    records: std::mem::take(batch),
                    offset: Some(p.to_json()),
                })
                .await?;
            }
            M::Relation(r) => {
                let id = TableId::new(
                    &self.cfg.endpoint.dbname,
                    r.namespace().context("relation namespace")?,
                    r.name().context("relation name")?,
                );
                let mut rel_cols = Vec::new();
                for c in r.columns() {
                    rel_cols.push((
                        c.name().context("relation column")?.to_string(),
                        u32::try_from(c.type_id()).unwrap_or(0),
                        c.type_modifier(),
                    ));
                }
                // A table created, or a column added or retyped, since the catalog was read: read it
                // again for what the message lacks (a column's default, nullability). The message's
                // own columns stay the authority for decoding.
                let current = self.tables.get(&id).is_some_and(|t| {
                    rel_cols.iter().all(|(n, oid, _)| {
                        t.columns.iter().any(|c| &c.name == n && c.type_oid == *oid)
                    })
                });
                if !current {
                    self.tables =
                        catalog::read_tables(&self.client, &self.cfg.endpoint.dbname).await?;
                }
                if self.filters.table(&id.schema, &id.table) && self.tables.contains_key(&id) {
                    self.compile_relation(&id, &rel_cols).await?;
                }
                let names = rel_cols.into_iter().map(|(n, _, _)| n).collect();
                self.relations.insert(r.rel_id(), (id, names));
            }
            M::Insert(i) => {
                self.change(
                    i.rel_id(),
                    Op::Create,
                    None,
                    Some(i.tuple()),
                    at,
                    cur,
                    batch,
                    resume,
                )
                .await?;
            }
            M::Update(u) => {
                let before = u.old_tuple().or(u.key_tuple());
                self.change(
                    u.rel_id(),
                    Op::Update,
                    before,
                    Some(u.new_tuple()),
                    at,
                    cur,
                    batch,
                    resume,
                )
                .await?;
            }
            M::Delete(d) => {
                let before = d.old_tuple().or(d.key_tuple());
                self.change(d.rel_id(), Op::Delete, before, None, at, cur, batch, resume)
                    .await?;
            }
            M::Truncate(t) => {
                for rel in t.rel_ids() {
                    self.change(*rel, Op::Truncate, None, None, at, cur, batch, resume)
                        .await?;
                }
            }
            M::Message(m) => {
                self.logical_message(m, at, cur, batch, resume).await?;
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn change(
        &mut self,
        rel: u32,
        op: Op,
        before: Option<&Tuple>,
        after: Option<&Tuple>,
        at: Lsn,
        cur: &Option<Tx>,
        batch: &mut Vec<OutRecord>,
        resume: Option<Position>,
    ) -> Result<()> {
        let tx = cur.context("a change outside a transaction")?;
        if resume.is_some_and(|p| p.delivered(tx.commit, at)) {
            return Ok(());
        }
        let Some((id, _)) = self.relations.get(&rel).cloned() else {
            bail!("change for relation {rel} before its RELATION message");
        };
        if !self.filters.table(&id.schema, &id.table) {
            return Ok(());
        }
        if self.filters.skips(op.code()) {
            return Ok(());
        }
        let c = &self.compiled[&id];
        // An old tuple of `REPLICA IDENTITY USING INDEX` / `DEFAULT` carries only the identity's
        // columns: a NOT NULL column it leaves out is the type's zero, as Debezium writes it (recorded,
        // `replica-identity`: the primary key missing from a unique-index identity is `0`).
        let decode = |t: &Tuple, old: bool, from: Option<&Vec<Json>>| -> Result<Vec<Json>> {
            let mut out = vec![Json::Null; c.cols.len()];
            for (pos, d) in t.tuple_data().iter().enumerate() {
                let Some(Some(i)) = c.slots.get(pos) else {
                    continue;
                };
                let col = &c.cols[*i];
                out[*i] = match d {
                    TupleData::Null if old && col.not_null => zero(col),
                    TupleData::Null => Json::Null,
                    // Unchanged TOAST: the old row's value when the identity is FULL, else the
                    // placeholder (recorded, `toast`).
                    TupleData::UnchangedToast => match from.and_then(|b| b.get(*i)) {
                        Some(v) if !v.is_null() => v.clone(),
                        _ => self.placeholder(col),
                    },
                    TupleData::Text(b) => {
                        col.value(Some(std::str::from_utf8(b)?), &self.cfg.modes)?
                    }
                    TupleData::Binary(_) => bail!("binary tuple data is not requested"),
                };
            }
            Ok(out)
        };
        let before = match before {
            Some(t) => Some(decode(t, true, None)?),
            None => None,
        };
        let after = match after {
            Some(t) => Some(decode(t, false, before.as_ref())?),
            None => None,
        };
        let (ms, us, ns) = (tx.ts_us / 1000, tx.ts_us, tx.ts_us * 1000);
        let source = self.source(&id, (ms, us, ns), "false", self.last_end, at, tx.xid);
        let ch = Change {
            table: id.clone(),
            op,
            before,
            after,
            source,
        };
        batch.extend(
            self.builder
                .build_prepared(&c.prepared, &ch, cdc_core::envelope::now()),
        );
        self.emitted = true;
        self.metrics
            .total_number_of_events_seen
            .fetch_add(1, Ordering::Relaxed);
        let lag = (cdc_core::envelope::now().0 - ms).max(0) as u64;
        self.metrics
            .milliseconds_behind_source
            .store(lag, Ordering::Relaxed);
        if batch.len() >= CHUNK {
            let offset = self.cfg.offset_mid_transaction.then(|| {
                Position {
                    lsn_proc: at,
                    lsn_commit: self.last_end.unwrap_or(Lsn::ZERO),
                    tx_final: tx.commit,
                    confirmed: self.confirm_end,
                    tx_id: Some(tx.xid),
                    ts_usec: tx.ts_us,
                    snapshot_completed: true,
                }
                .to_json()
            });
            self.send(SourceMsg::Records {
                records: std::mem::take(batch),
                offset,
            })
            .await?;
        }
        Ok(())
    }

    /// A logical decoding message (`pg_logical_emit_message`): Debezium's message event on
    /// `<prefix>.message`. Outside a transaction it is a unit of its own: it moves the last-commit LSN
    /// to its position and carries the last transaction's commit time and no `txId` (recorded,
    /// `messages`).
    async fn logical_message(
        &mut self,
        m: &postgres_replication::protocol::MessageBody,
        at: Lsn,
        cur: &Option<Tx>,
        batch: &mut Vec<OutRecord>,
        resume: Option<Position>,
    ) -> Result<()> {
        let transactional = m.flags() & 1 == 1;
        let prefix = m.prefix().context("message prefix")?.to_string();
        if !self.cfg.message_prefixes.admits(&prefix) {
            return Ok(());
        }
        let (xid, ts_us) = match (transactional, cur) {
            (true, Some(tx)) => {
                if resume.is_some_and(|p| p.delivered(tx.commit, at)) {
                    return Ok(());
                }
                (Some(tx.xid), tx.ts_us)
            }
            _ => {
                if resume.is_some_and(|p| at <= p.lsn_proc) {
                    return Ok(());
                }
                self.last_end = Some(at);
                (None, self.last_ts_us)
            }
        };
        let id = TableId::new(&self.cfg.endpoint.dbname, "", "");
        let mut source = self.source(
            &id,
            (ts_us / 1000, ts_us, ts_us * 1000),
            "false",
            self.last_end,
            at,
            0,
        );
        source["txId"] = json!(xid);
        batch.push(crate::message::record(
            &self.cfg,
            &prefix,
            m.content(),
            source,
            cdc_core::envelope::now().0,
        ));
        if transactional {
            self.emitted = true;
        } else {
            let p = Position {
                lsn_proc: at,
                lsn_commit: at,
                tx_final: at,
                confirmed: self.confirm_end,
                tx_id: None,
                ts_usec: ts_us,
                snapshot_completed: true,
            };
            self.send(SourceMsg::Records {
                records: std::mem::take(batch),
                offset: Some(p.to_json()),
            })
            .await?;
        }
        Ok(())
    }

    /// An unchanged TOAST value: `unavailable.value.placeholder`, in the column's type.
    fn placeholder(&self, col: &PgColumn) -> Json {
        let p = &self.cfg.modes.placeholder;
        match col.kind() {
            Kind::Bytes => cdc_core::logical::b64(p.as_bytes()),
            _ => json!(p),
        }
    }
}

/// A snapshot row's `source.snapshot`, in Debezium's precedence: the snapshot's last row, its first,
/// a table's last, a table's first, any other (recorded: a one-row snapshot is `last`, a one-row
/// table between others `last_in_data_collection`).
pub fn marker(first: bool, last: bool, first_in_table: bool, last_in_table: bool) -> &'static str {
    if last {
        "last"
    } else if first {
        "first"
    } else if last_in_table {
        "last_in_data_collection"
    } else if first_in_table {
        "first_in_data_collection"
    } else {
        "true"
    }
}

/// The value Debezium writes for a NOT NULL column an old tuple left out.
fn zero(col: &PgColumn) -> Json {
    match col.kind() {
        Kind::Int16 | Kind::Int32 | Kind::Int64 => json!(0),
        Kind::Float32 | Kind::Float64 => json!(0.0),
        Kind::Bool | Kind::Bit => json!(false),
        Kind::Text | Kind::Uuid | Kind::Json | Kind::Xml | Kind::Enum | Kind::Other => json!(""),
        _ => Json::Null,
    }
}

/// A quoted identifier.
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether the replica identity gives a delete's or an update's old values beyond the key.
pub fn full_before(r: ReplicaIdentity) -> bool {
    r == ReplicaIdentity::Full
}

#[cfg(test)]
mod tests {
    use super::marker;

    #[test]
    fn snapshot_markers_in_debezium_precedence() {
        assert_eq!(marker(true, true, true, true), "last");
        assert_eq!(marker(true, false, true, false), "first");
        assert_eq!(marker(false, false, true, true), "last_in_data_collection");
        assert_eq!(
            marker(false, false, true, false),
            "first_in_data_collection"
        );
        assert_eq!(marker(false, false, false, false), "true");
    }
}
