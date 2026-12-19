//! The snapshot (RFC 0305 §6) and the streaming loop over change tables (§4, §8, §9).

use crate::catalog::{self, ChangeTable, SqlTable};
use crate::conn::{self, Conn};
use crate::lsn::Lsn;
use crate::offset::{self, Position};
use crate::schema_change;
use crate::table::{Compiled, History};
use crate::types::{self, quote};
use crate::{Isolation, QueryMode, SnapshotMode, SqlServerConfig};
use anyhow::{Context, Result, anyhow, bail};
use cdc_core::envelope::{Change, EnvelopeBuilder, Op, OutRecord, TableId};
use cdc_core::filters::Filters;
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use futures_util::StreamExt;
use serde_json::{Map, Value as Json, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tiberius::ColumnData;
use tokio::sync::mpsc::Sender;

/// Records per message of a snapshot or a large transaction.
const CHUNK: usize = cdc_runtime::pipeline::MESSAGE_RECORDS;

struct DbState {
    name: String,
    /// False on the first pass after a restart: the stored commit LSN is read again, since its
    /// transaction may have been delivered only in part (Debezium's `shouldIncreaseFromLsn`).
    increase_from: bool,
    /// The position at start, for skipping what was already delivered.
    resume: Position,
    resume_counter: i64,
    /// The end of the last pass (`lastProcessedPosition`).
    last_to: Option<Lsn>,
    /// Newer capture instances whose start LSN the stream has not reached yet.
    checkpoints: VecDeque<ChangeTable>,
    queued: BTreeSet<String>,
    /// The source time of the last event.
    source_ms: i64,
    /// Whether "no maximum LSN" was logged since the last change was seen.
    warned_no_lsn: bool,
}

/// One change-table row.
struct Row {
    table: usize,
    commit: Lsn,
    seqval: Lsn,
    op: i32,
    mask: Vec<u8>,
    command_id: Option<i32>,
    ts_ms: i64,
    cells: Vec<ColumnData<'static>>,
}

/// One capture instance queried in a pass.
struct Queried {
    ct: ChangeTable,
}

pub struct Connector {
    cfg: SqlServerConfig,
    filters: Filters,
    history: History,
    builder: EnvelopeBuilder,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
    conn: Conn,
    positions: BTreeMap<String, Position>,
    dbs: Vec<DbState>,
    /// The current catalog's tables, by id (refreshed when a capture instance is new).
    tables: BTreeMap<TableId, SqlTable>,
}

impl Connector {
    pub async fn new(
        cfg: SqlServerConfig,
        filters: Filters,
        history: Box<dyn cdc_state::SchemaHistoryStore>,
        tx: Sender<SourceMsg>,
        metrics: Arc<Metrics>,
        stop: Arc<AtomicBool>,
    ) -> Result<Connector> {
        let conn = cfg.endpoint.connect(None).await?;
        let builder = crate::envelope_builder(&cfg);
        Ok(Connector {
            history: History::load(history)?,
            builder,
            cfg,
            filters,
            tx,
            metrics,
            stop,
            conn,
            positions: BTreeMap::new(),
            dbs: vec![],
            tables: BTreeMap::new(),
        })
    }

    fn offset_json(&self) -> Json {
        offset::encode(&self.positions)
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    pub async fn run(&mut self, stored: Option<Json>) -> Result<()> {
        self.positions = offset::decode(stored.as_ref())?;
        let databases = self.cfg.databases.clone();
        for db in &databases {
            self.check_cdc_enabled(db).await?;
            let snapshot = match self.positions.get(db) {
                None => match self.cfg.snapshot_mode {
                    SnapshotMode::Never => None,
                    SnapshotMode::NoData => Some(false),
                    _ => Some(true),
                },
                Some(p) if p.snapshot_completed == Some(false) => {
                    tracing::info!(database = %db, "the previous snapshot did not finish; snapshotting again");
                    Some(self.cfg.snapshot_mode != SnapshotMode::NoData)
                }
                Some(_) => None,
            };
            if let Some(with_data) = snapshot {
                self.snapshot(db, with_data).await?;
            }
            let p = self.positions.entry(db.clone()).or_default().clone();
            let after_snapshot = p.snapshot_completed == Some(true);
            self.dbs.push(DbState {
                name: db.clone(),
                increase_from: after_snapshot,
                resume: p.clone(),
                resume_counter: 1,
                last_to: p.commit,
                checkpoints: VecDeque::new(),
                queued: BTreeSet::new(),
                source_ms: 0,
                warned_no_lsn: false,
            });
        }
        if self.cfg.snapshot_mode == SnapshotMode::InitialOnly {
            tracing::info!("snapshot.mode=initial_only: snapshot done, not streaming");
            return Ok(());
        }
        self.metrics.streaming.store(true, Ordering::Relaxed);
        tracing::info!(databases = ?self.cfg.databases, "streaming");
        let poll = std::time::Duration::from_millis(self.cfg.poll_interval_ms.max(10));
        while !self.stopping() {
            let mut progressed = false;
            for i in 0..self.dbs.len() {
                if self.stopping() {
                    break;
                }
                progressed |= self.pass(i).await?;
            }
            if !progressed {
                tokio::time::sleep(poll).await;
            }
        }
        Ok(())
    }

    async fn check_cdc_enabled(&mut self, db: &str) -> Result<()> {
        let r = conn::rows(
            &mut self.conn,
            "SELECT is_cdc_enabled FROM sys.databases WHERE name = @P1",
            &[&db],
        )
        .await?;
        match r.first().and_then(|r| r.get::<bool, _>(0)) {
            Some(true) => Ok(()),
            Some(false) => bail!(
                "CDC is not enabled on database `{db}`: run `EXEC sys.sp_cdc_enable_db` in it (ekos-cdc preflight prints the script)"
            ),
            None => bail!("database `{db}` does not exist or the capture user cannot see it"),
        }
    }

    // ---------------------------------------------------------------- source blocks

    #[allow(clippy::too_many_arguments)]
    fn source(
        &self,
        id: &TableId,
        ts: (i64, i64, i64),
        snapshot: &str,
        change: Option<Lsn>,
        commit: Option<Lsn>,
        serial: Option<i64>,
    ) -> Json {
        let mut m = Map::new();
        m.insert("version".into(), json!(cdc_core::DEBEZIUM_VERSION));
        m.insert("connector".into(), json!("sqlserver"));
        m.insert("name".into(), json!(self.cfg.prefix));
        m.insert("ts_ms".into(), json!(ts.0));
        m.insert("snapshot".into(), json!(snapshot));
        m.insert("db".into(), json!(id.db));
        m.insert("sequence".into(), Json::Null);
        m.insert("ts_us".into(), json!(ts.1));
        m.insert("ts_ns".into(), json!(ts.2));
        m.insert("schema".into(), json!(id.schema));
        m.insert("table".into(), json!(id.table));
        m.insert("change_lsn".into(), json!(change.map(|l| l.to_string())));
        m.insert("commit_lsn".into(), json!(commit.map(|l| l.to_string())));
        m.insert("event_serial_no".into(), json!(serial));
        Json::Object(m)
    }

    fn ms(ts_ms: i64) -> (i64, i64, i64) {
        (ts_ms, ts_ms * 1000, ts_ms * 1_000_000)
    }

    // ---------------------------------------------------------------- snapshot

    /// Tables whose schema is described: every user table (or only captured ones), within the schema
    /// filters, as Debezium's `capturedSchemaTables`.
    fn described(&self, t: &SqlTable) -> bool {
        if self.cfg.store_only_captured {
            return self.filters.table(&t.id.schema, &t.id.table);
        }
        // Schema-level lists only: a table outside `table.include.list` is still described.
        self.filters.schema(&t.id.schema)
    }

    async fn snapshot(&mut self, db: &str, with_data: bool) -> Result<()> {
        self.metrics.snapshot_running.store(true, Ordering::Relaxed);
        let mut sc = self.cfg.endpoint.connect(Some(db)).await?;
        let d = catalog::db(db);
        let all_tables = catalog::read_tables(&mut sc, db).await?;
        let instances = catalog::change_tables(&mut sc, db).await?;
        // The newest instance of each table decides its columns (Debezium's `readTableStructure`).
        let mut newest: BTreeMap<TableId, ChangeTable> = BTreeMap::new();
        for ct in instances {
            match newest.get(&ct.source) {
                Some(x) if x.start_lsn >= ct.start_lsn => {}
                _ => {
                    newest.insert(ct.source.clone(), ct);
                }
            }
        }
        let captured_ids: Vec<TableId> = all_tables
            .iter()
            .filter(|t| self.filters.table(&t.id.schema, &t.id.table))
            .map(|t| t.id.clone())
            .collect();
        let order = ordered(&captured_ids, &self.cfg.include_list);
        let iso = self.cfg.isolation;
        let begin = match iso {
            Isolation::ReadUncommitted => {
                "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED; BEGIN TRANSACTION".to_string()
            }
            Isolation::ReadCommitted => {
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION".to_string()
            }
            Isolation::Snapshot => {
                "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION".to_string()
            }
            Isolation::RepeatableRead | Isolation::Exclusive => format!(
                "SET LOCK_TIMEOUT {}; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; BEGIN TRANSACTION; SAVE TRANSACTION dbz_schema_snapshot",
                self.cfg.lock_timeout_ms
            ),
        };
        // A database whose capture job has not run yet has no maximum LSN: wait for it before the
        // snapshot transaction opens (inside it, the wait deadlocks with the capture job itself).
        // Debezium would snapshot at no position and stream every change table from its start.
        let mut waited = 0u32;
        while max_lsn(&mut sc, db).await?.is_none() {
            if self.stopping() {
                bail!("stopped while waiting for the capture job's first LSN");
            }
            if waited.is_multiple_of(15) {
                tracing::warn!(
                    database = db,
                    "no maximum LSN yet: waiting for the capture job (is SQL Server Agent running?)"
                );
            }
            waited += 1;
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        let locks: Vec<String> = match iso {
            Isolation::RepeatableRead | Isolation::Exclusive => order
                .iter()
                .map(|id| {
                    format!(
                        "SELECT TOP(0) * FROM {d}.{}.{} WITH (TABLOCKX)",
                        quote(&id.schema),
                        quote(&id.table)
                    )
                })
                .collect(),
            _ => vec![],
        };
        let mut attempt = 1;
        let max = loop {
            match open_snapshot(&mut sc, db, &begin, &locks).await {
                Ok(max) => break max,
                // The capture job wants the same locks in the other order. The server has rolled this
                // transaction back and nothing was read or sent yet, so it starts again.
                Err(e) if conn::is_deadlock(&e) && attempt < 10 => {
                    tracing::warn!(
                        attempt,
                        "the snapshot's locks deadlocked; taking them again"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(200 * attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        };
        if iso == Isolation::RepeatableRead {
            conn::exec(&mut sc, "ROLLBACK TRANSACTION dbz_schema_snapshot").await?;
        }
        tracing::info!(database = db, lsn = %max, with_data, "snapshot");
        let direct = self.cfg.query_mode == QueryMode::Direct;
        self.positions.insert(
            db.to_string(),
            Position {
                commit: Some(max),
                change: None,
                command_id: direct.then_some(-1),
                event_serial_no: 1,
                snapshot_completed: Some(false),
            },
        );
        send(&self.tx, SourceMsg::Offset(self.offset_json())).await?;
        // Schema: every described table, as its capture instance sees it.
        let now = cdc_core::envelope::now().0;
        let mut schema_records = vec![];
        let mut shapes: BTreeMap<TableId, SqlTable> = BTreeMap::new();
        for t in &all_tables {
            if !self.described(t) {
                continue;
            }
            let shape = match newest.get(&t.id) {
                Some(ct) => t.restricted_to(&ct.captured),
                None => t.clone(),
            };
            self.history.record(max, &shape, "snapshot")?;
            if self.cfg.include_schema_changes {
                let src = self.source(&t.id, Self::ms(now), "true", None, Some(max), None);
                schema_records.push(schema_change::record(
                    &self.cfg.prefix,
                    &shape,
                    "CREATE",
                    None,
                    src,
                    now,
                    self.builder.headers(),
                    self.cfg.schemas_enable,
                ));
            }
            shapes.insert(t.id.clone(), shape);
        }
        let held = schema_records.pop();
        if !schema_records.is_empty() {
            send(
                &self.tx,
                SourceMsg::Records {
                    records: schema_records,
                    offset: None,
                },
            )
            .await?;
        }
        let mut data_rows = 0u64;
        if with_data {
            let mut em = Emitter {
                pending: None,
                out: vec![],
            };
            let mut first_overall = true;
            for id in &order {
                let Some(shape) = shapes.get(id).cloned().or_else(|| {
                    all_tables
                        .iter()
                        .find(|t| &t.id == id)
                        .map(|t| match newest.get(id) {
                            Some(ct) => t.restricted_to(&ct.captured),
                            None => t.clone(),
                        })
                }) else {
                    continue;
                };
                let compiled = Arc::new(Compiled::build(
                    &shape,
                    &self.filters,
                    &self.cfg.key_columns,
                    &self.cfg.modes,
                    &self.builder,
                )?);
                let list = if compiled.sql.columns.is_empty() {
                    "1".to_string()
                } else {
                    compiled.select_list("")
                };
                let sql = format!(
                    "SELECT {list} FROM {d}.{}.{}",
                    quote(&id.schema),
                    quote(&id.table)
                );
                let ts = cdc_core::envelope::now();
                let ts = (ts.0, ts.1, ts.1 * 1000);
                let mut rows = crate::read::stream(&mut sc, &sql)
                    .await
                    .with_context(|| format!("snapshot of {id}"))?;
                let mut first_in_table = true;
                while let Some(row) = rows.next().await {
                    let row = row.with_context(|| format!("snapshot of {id}"))?;
                    let after = crate::read::decode(
                        row,
                        compiled.cols.iter().map(|c| c.0),
                        &self.cfg.modes,
                    )
                    .with_context(|| format!("snapshot of {id}"))?;
                    let change = Change {
                        table: id.clone(),
                        op: Op::Read,
                        before: None,
                        after: Some(after),
                        source: self.source(id, ts, "true", None, Some(max), None),
                    };
                    if let Some(out) = em.push(
                        &self.builder,
                        Pending {
                            compiled: compiled.clone(),
                            change,
                            first_overall,
                            first_in_table,
                            table_end: false,
                        },
                    ) {
                        send(
                            &self.tx,
                            SourceMsg::Records {
                                records: out,
                                offset: None,
                            },
                        )
                        .await?;
                    }
                    data_rows += 1;
                    self.metrics.rows_scanned.fetch_add(1, Ordering::Relaxed);
                    first_overall = false;
                    first_in_table = false;
                }
                em.end_table();
            }
            em.flush(&self.builder, true);
            let records = std::mem::take(&mut em.out);
            if !records.is_empty() {
                send(
                    &self.tx,
                    SourceMsg::Records {
                        records,
                        offset: None,
                    },
                )
                .await?;
            }
        }
        conn::exec(&mut sc, "IF @@TRANCOUNT > 0 COMMIT").await?;
        if let Some(mut rec) = held {
            if data_rows == 0
                && let Some(v) = rec.value.as_mut()
            {
                let src = if self.cfg.schemas_enable {
                    &mut v["payload"]["source"]
                } else {
                    &mut v["source"]
                };
                src["snapshot"] = json!("last");
            }
            send(
                &self.tx,
                SourceMsg::Records {
                    records: vec![rec],
                    offset: None,
                },
            )
            .await?;
        }
        if let Some(p) = self.positions.get_mut(db) {
            p.snapshot_completed = Some(true);
        }
        self.metrics
            .snapshot_running
            .store(false, Ordering::Relaxed);
        self.metrics
            .snapshot_completed
            .store(true, Ordering::Relaxed);
        send(&self.tx, SourceMsg::Offset(self.offset_json())).await?;
        Ok(())
    }

    // ---------------------------------------------------------------- streaming

    async fn window_end(&mut self, db: &str, last: Option<Lsn>) -> Result<Option<Lsn>> {
        let d = catalog::db(db);
        let n = self.cfg.max_iteration_transactions;
        if n == 0 {
            return max_lsn(&mut self.conn, db).await;
        }
        let rows = match last {
            None => {
                conn::rows(
                    &mut self.conn,
                    &format!("SELECT MAX(start_lsn) FROM (SELECT TOP (@P1) start_lsn FROM {d}.cdc.lsn_time_mapping WHERE tran_id <> 0x00 ORDER BY start_lsn) AS next_lsns"),
                    &[&(n as i64)],
                )
                .await?
            }
            Some(l) => {
                conn::rows(
                    &mut self.conn,
                    &format!("SELECT MAX(start_lsn) FROM (SELECT TOP (@P1 + 1) start_lsn FROM {d}.cdc.lsn_time_mapping WHERE start_lsn >= @P2 AND tran_id <> 0x00 ORDER BY start_lsn) AS next_lsns"),
                    &[&(n as i64), &&l.0[..]],
                )
                .await?
            }
        };
        rows.first()
            .and_then(|r| r.get::<&[u8], _>(0))
            .map(Lsn::from_bytes)
            .transpose()
    }

    async fn increment(&mut self, db: &str, l: Lsn) -> Result<Lsn> {
        let d = catalog::db(db);
        let r = conn::rows(
            &mut self.conn,
            &format!("SELECT {d}.sys.fn_cdc_increment_lsn(@P1)"),
            &[&&l.0[..]],
        )
        .await?;
        Lsn::from_bytes(
            r.first()
                .and_then(|r| r.get::<&[u8], _>(0))
                .context("fn_cdc_increment_lsn returned nothing")?,
        )
    }

    /// One pass over one database. Returns whether it read past its previous end.
    async fn pass(&mut self, i: usize) -> Result<bool> {
        let db = self.dbs[i].name.clone();
        let last_to = self.dbs[i].last_to;
        let Some(to) = self.window_end(&db, last_to).await? else {
            if !self.dbs[i].warned_no_lsn {
                tracing::warn!(database = %db, "no maximum LSN recorded: no change captured yet, or SQL Server Agent (the capture job) is not running; waiting");
                self.dbs[i].warned_no_lsn = true;
            }
            return Ok(false);
        };
        self.dbs[i].warned_no_lsn = false;
        if self.dbs[i].increase_from && last_to.is_some_and(|l| to <= l) {
            return Ok(false);
        }
        let from = match last_to {
            Some(l) if self.dbs[i].increase_from => Some(self.increment(&db, l).await?),
            other => other,
        };
        self.dbs[i].increase_from = true;
        while let Some(ct) = self.dbs[i].checkpoints.pop_front() {
            self.migrate(i, &ct).await?;
        }
        // The capture instances to read.
        let all = catalog::change_tables(&mut self.conn, &db).await?;
        let mut queried: Vec<Queried> = vec![];
        let mut refreshed = false;
        for (cur, fut) in catalog::current_and_future(&all) {
            if !self.filters.table(&cur.source.schema, &cur.source.table) {
                continue;
            }
            if !self.history.knows(&cur.source) {
                if !refreshed {
                    self.refresh_tables(&db).await?;
                    refreshed = true;
                }
                self.new_table(i, &cur).await?;
            }
            if let Some(f) = &fut {
                let at = self.history.at(&f.source, f.start_lsn).map(|x| x.1);
                let recorded = at == Some(f.start_lsn);
                if !recorded && !self.dbs[i].queued.contains(&f.capture_instance) {
                    if from.is_some_and(|fr| f.start_lsn < fr) {
                        // Reached before this run (a restart between the two instances): the shape is
                        // recorded silently, as Debezium's `getChangeTablesToQuery` does.
                        if !refreshed {
                            self.refresh_tables(&db).await?;
                            refreshed = true;
                        }
                        if let Some(t) = self.tables.get(&f.source) {
                            let shape = t.restricted_to(&f.captured);
                            self.history
                                .record(f.start_lsn, &shape, "capture instance")?;
                        }
                    } else {
                        self.dbs[i].queued.insert(f.capture_instance.clone());
                        self.dbs[i].checkpoints.push_back(f.clone());
                    }
                }
            }
            queried.push(Queried { ct: cur });
            if let Some(f) = fut {
                queried.push(Queried { ct: f });
            }
        }
        // Read every instance's rows in the window.
        let mut rows: Vec<Row> = vec![];
        for (ti, q) in queried.iter().enumerate() {
            if q.ct.start_lsn > to {
                continue;
            }
            let lo = match from {
                Some(f) if f > q.ct.start_lsn => f,
                _ => q.ct.start_lsn,
            };
            let mut got = self.read_changes(&db, &q.ct, lo, to, ti).await?;
            if let Some(stop) = q.ct.stop_lsn {
                got.retain(|r| r.commit < stop);
            }
            rows.append(&mut got);
        }
        let direct = self.cfg.query_mode == QueryMode::Direct;
        merge(&mut rows, direct);
        let any = self.emit(i, &queried, rows).await?;
        self.dbs[i].last_to = Some(to);
        if !any {
            let p = self.positions.entry(db.clone()).or_default();
            p.commit = Some(to);
            p.change = None;
            p.command_id = direct.then_some(-1);
            p.event_serial_no = 0;
            p.snapshot_completed = None;
            send(&self.tx, SourceMsg::Offset(self.offset_json())).await?;
        }
        Ok(true)
    }

    async fn refresh_tables(&mut self, db: &str) -> Result<()> {
        for t in catalog::read_tables(&mut self.conn, db).await? {
            self.tables.insert(t.id.clone(), t);
        }
        Ok(())
    }

    /// A table whose first capture instance appeared while streaming: `CREATE` (Debezium: "new to be
    /// monitored").
    async fn new_table(&mut self, i: usize, ct: &ChangeTable) -> Result<()> {
        let Some(t) = self.tables.get(&ct.source).cloned() else {
            return Ok(());
        };
        let shape = t.restricted_to(&ct.captured);
        self.history
            .record(ct.start_lsn, &shape, "new capture instance")?;
        tracing::info!(table = %ct.source, instance = %ct.capture_instance, "table is new to be monitored");
        if self.cfg.include_schema_changes {
            let now = cdc_core::envelope::now().0;
            self.dbs[i].source_ms = now;
            let p = self
                .positions
                .get(&self.dbs[i].name)
                .cloned()
                .unwrap_or_default();
            let src = self.source(
                &ct.source,
                Self::ms(now),
                "false",
                p.change,
                p.commit,
                Some(p.event_serial_no),
            );
            let rec = schema_change::record(
                &self.cfg.prefix,
                &shape,
                "CREATE",
                Some("N/A"),
                src,
                now,
                self.builder.headers(),
                self.cfg.schemas_enable,
            );
            send(
                &self.tx,
                SourceMsg::Records {
                    records: vec![rec],
                    offset: None,
                },
            )
            .await?;
        }
        Ok(())
    }

    /// The stream reached a newer capture instance's start LSN: its shape takes over (`ALTER`).
    async fn migrate(&mut self, i: usize, ct: &ChangeTable) -> Result<()> {
        let db = self.dbs[i].name.clone();
        self.refresh_tables(&db).await?;
        let Some(t) = self.tables.get(&ct.source).cloned() else {
            return Ok(());
        };
        let shape = t.restricted_to(&ct.captured);
        let old = self.history.latest(&ct.source).cloned();
        if old.as_ref() == Some(&shape) {
            tracing::info!(table = %ct.source, "capture instance switched; no schema change");
            self.history
                .record(ct.start_lsn, &shape, "capture instance")?;
            return Ok(());
        }
        tracing::info!(table = %ct.source, instance = %ct.capture_instance, "schema changed");
        self.history
            .record(ct.start_lsn, &shape, "capture instance")?;
        if self.cfg.include_schema_changes {
            let ms = self.dbs[i].source_ms;
            let src = self.source(
                &ct.source,
                Self::ms(ms),
                "false",
                Some(ct.start_lsn),
                Some(ct.start_lsn),
                Some(0),
            );
            let rec = schema_change::record(
                &self.cfg.prefix,
                &shape,
                "ALTER",
                Some("N/A"),
                src,
                cdc_core::envelope::now().0,
                self.builder.headers(),
                self.cfg.schemas_enable,
            );
            send(
                &self.tx,
                SourceMsg::Records {
                    records: vec![rec],
                    offset: None,
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn read_changes(
        &mut self,
        db: &str,
        ct: &ChangeTable,
        from: Lsn,
        to: Lsn,
        table: usize,
    ) -> Result<Vec<Row>> {
        let d = catalog::db(db);
        // Column types for the casts: the current table, else as captured.
        let current = self
            .tables
            .get(&ct.source)
            .cloned()
            .or_else(|| self.history.latest(&ct.source).cloned());
        // An excluded column is never read (`NULL AS [c]`): it cannot leave the process, and a type
        // the driver cannot decode (hierarchyid, geography) can still be left out by the DBA's choice.
        let filters = &self.filters;
        let expr = |name: &str, alias: &str| -> String {
            if !filters.column(&ct.source.schema, &ct.source.table, name) {
                return format!("NULL AS {}", quote(name));
            }
            match current
                .as_ref()
                .and_then(|t| t.columns.iter().find(|c| c.name == name))
            {
                Some(c) => c.select_expr(alias),
                None => format!("{alias}{}", quote(name)),
            }
        };
        let direct = self.cfg.query_mode == QueryMode::Direct;
        let skipped: Vec<&str> = [("c", "2"), ("u", "3"), ("u", "4"), ("d", "1")]
            .iter()
            .filter(|(code, _)| self.filters.skips(code))
            .map(|(_, op)| *op)
            .collect();
        let sql = if direct {
            let cols: Vec<String> = ct.captured.iter().map(|c| expr(c, "cdc_data.")).collect();
            let mut s = format!(
                "SELECT cdc_data.[__$start_lsn], cdc_data.[__$seqval], cdc_data.[__$operation], cdc_data.[__$update_mask], cdc_data.[__$command_id]{}{}, \
                 DATEDIFF_BIG(millisecond, '1970-01-01T00:00:00+00:00', TODATETIMEOFFSET(ltm.tran_end_time, DATEPART(TZOFFSET, SYSDATETIMEOFFSET()))) \
                 FROM {d}.cdc.{} AS cdc_data WITH (NOLOCK) LEFT JOIN {d}.cdc.lsn_time_mapping ltm ON ltm.start_lsn = cdc_data.[__$start_lsn] \
                 WHERE cdc_data.[__$start_lsn] >= @P1 AND cdc_data.[__$start_lsn] <= @P2",
                if cols.is_empty() { "" } else { ", " },
                cols.join(", "),
                quote(&ct.change_table),
            );
            if !skipped.is_empty() {
                s.push_str(&format!(
                    " AND cdc_data.[__$operation] NOT IN ({})",
                    skipped.join(",")
                ));
            }
            s.push_str(" ORDER BY cdc_data.[__$start_lsn], cdc_data.[__$command_id], cdc_data.[__$seqval], cdc_data.[__$operation]");
            s
        } else {
            let cols: Vec<String> = ct.captured.iter().map(|c| expr(c, "")).collect();
            let mut s = format!(
                "SELECT [__$start_lsn], [__$seqval], [__$operation], [__$update_mask]{}{}, \
                 DATEDIFF_BIG(millisecond, '1970-01-01T00:00:00+00:00', TODATETIMEOFFSET({d}.sys.fn_cdc_map_lsn_to_time([__$start_lsn]), DATEPART(TZOFFSET, SYSDATETIMEOFFSET()))) \
                 FROM {d}.cdc.{}(@P1, @P2, N'all update old')",
                if cols.is_empty() { "" } else { ", " },
                cols.join(", "),
                quote(&format!("fn_cdc_get_all_changes_{}", ct.capture_instance)),
            );
            if !skipped.is_empty() {
                s.push_str(&format!(
                    " WHERE [__$operation] NOT IN ({})",
                    skipped.join(",")
                ));
            }
            s.push_str(" ORDER BY [__$start_lsn], [__$seqval], [__$operation]");
            s
        };
        let raw = conn::rows(&mut self.conn, &sql, &[&&from.0[..], &&to.0[..]])
            .await
            .with_context(|| format!("read changes of {}", ct.capture_instance))?;
        let head = if direct { 5 } else { 4 };
        let mut out = Vec::with_capacity(raw.len());
        for r in raw {
            let mut cells = conn::cells(r);
            let ts_cell = cells.pop();
            let ts_ms = match ts_cell {
                Some(ColumnData::I64(Some(x))) => x,
                _ => 0,
            };
            let rest = cells.split_off(head);
            let bin = |c: &ColumnData<'_>| -> Option<Vec<u8>> {
                match c {
                    ColumnData::Binary(Some(b)) => Some(b.to_vec()),
                    _ => None,
                }
            };
            let commit = Lsn::from_bytes(&bin(&cells[0]).context("__$start_lsn")?)?;
            let seqval = Lsn::from_bytes(&bin(&cells[1]).context("__$seqval")?)?;
            let op = match cells[2] {
                ColumnData::I32(Some(x)) => x,
                _ => bail!("__$operation"),
            };
            let mask = bin(&cells[3]).unwrap_or_default();
            let command_id = if direct {
                match cells[4] {
                    ColumnData::I32(Some(x)) => Some(x),
                    _ => Some(0),
                }
            } else {
                None
            };
            out.push(Row {
                table,
                commit,
                seqval,
                op,
                mask,
                command_id,
                ts_ms,
                cells: rest,
            });
        }
        Ok(out)
    }

    /// Values of a row in the compiled table's column order; `placeholders` applies Debezium's LOB rule
    /// to an update's before image.
    fn values(
        &self,
        c: &Compiled,
        ct: &ChangeTable,
        row: &Row,
        placeholders: bool,
    ) -> Result<Vec<Json>> {
        let mut out = Vec::with_capacity(c.cols.len());
        for (col, (k, lob)) in c.sql.columns.iter().zip(&c.cols) {
            let Some(idx) = ct.captured.iter().position(|n| n == &col.name) else {
                out.push(Json::Null);
                continue;
            };
            let v = types::value(*k, &row.cells[idx], &self.cfg.modes)?;
            if placeholders && *lob && v.is_null() && !mask_bit(&row.mask, idx) {
                out.push(types::unavailable(*k, &self.cfg.modes));
            } else {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// Emits a pass's rows in order, one message per commit LSN. Returns whether any event was emitted.
    async fn emit(&mut self, i: usize, queried: &[Queried], rows: Vec<Row>) -> Result<bool> {
        let db = self.dbs[i].name.clone();
        let mut any = false;
        let mut batch: Vec<OutRecord> = vec![];
        let mut batch_commit: Option<Lsn> = None;
        let mut it = rows.into_iter().peekable();
        while let Some(row) = it.next() {
            // A newer instance's shape takes over at its start LSN.
            while self.dbs[i]
                .checkpoints
                .front()
                .is_some_and(|c| row.commit >= c.start_lsn)
            {
                if !batch.is_empty() {
                    self.flush_batch(&mut batch, false).await?;
                }
                let ct = self.dbs[i].checkpoints.pop_front().expect("peeked");
                self.migrate(i, &ct).await?;
            }
            // After a restart: skip what the stored position already covers.
            let start = &self.dbs[i].resume;
            let ord = start.cmp_change(row.commit, row.command_id, row.seqval);
            if start.commit.is_some() && start.snapshot_completed.is_none() {
                if ord == std::cmp::Ordering::Greater {
                    continue;
                }
                if ord == std::cmp::Ordering::Equal
                    && self.dbs[i].resume_counter <= start.event_serial_no
                {
                    self.dbs[i].resume_counter += 1;
                    continue;
                }
            }
            let ct = &queried[row.table].ct;
            let (op, before_row, after_row, count) = match row.op {
                1 => (Op::Delete, Some(&row), None, 1),
                2 => (Op::Create, None, Some(&row), 1),
                3 => {
                    let next = it.next().filter(|n| n.op == 4 && n.table == row.table);
                    let Some(next) = next else {
                        bail!(
                            "the update-before row at {} of {} is not followed by its after row; stopping at the stored position",
                            row.seqval,
                            ct.source
                        );
                    };
                    // Keep `next` alive for the borrow below.
                    let (b, a) = (row, next);
                    any |= self
                        .emit_one(
                            i,
                            ct,
                            Op::Update,
                            Some(&b),
                            Some(&a),
                            2,
                            &mut batch,
                            &mut batch_commit,
                        )
                        .await?;
                    continue;
                }
                4 => bail!(
                    "an update-after row at {} without its before row",
                    row.seqval
                ),
                other => bail!("unknown __$operation {other}"),
            };
            any |= self
                .emit_one(
                    i,
                    ct,
                    op,
                    before_row,
                    after_row,
                    count,
                    &mut batch,
                    &mut batch_commit,
                )
                .await?;
        }
        if !batch.is_empty() {
            self.flush_batch(&mut batch, true).await?;
        }
        let _ = db;
        Ok(any)
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_one(
        &mut self,
        i: usize,
        ct: &ChangeTable,
        op: Op,
        before: Option<&Row>,
        after: Option<&Row>,
        count: i64,
        batch: &mut Vec<OutRecord>,
        batch_commit: &mut Option<Lsn>,
    ) -> Result<bool> {
        let row = after.or(before).expect("one row");
        let db = self.dbs[i].name.clone();
        if batch_commit.is_some_and(|c| c != row.commit) && !batch.is_empty() {
            self.flush_batch(batch, true).await?;
        }
        *batch_commit = Some(row.commit);
        // Position and serial number (Debezium's `setChangePosition`).
        let direct = self.cfg.query_mode == QueryMode::Direct;
        let p = self.positions.entry(db.clone()).or_default();
        p.event_serial_no = next_serial(p, row.commit, row.seqval, count);
        p.commit = Some(row.commit);
        p.change = Some(row.seqval);
        p.command_id = if direct { row.command_id } else { None };
        p.snapshot_completed = None;
        let serial = p.event_serial_no;
        self.dbs[i].source_ms = row.ts_ms;
        let Some(compiled) = self.history.compiled(
            &ct.source,
            row.commit,
            &self.filters,
            &self.cfg.key_columns,
            &self.cfg.modes,
            &self.builder,
        )?
        else {
            bail!("no schema known for {} at {}", ct.source, row.commit);
        };
        let b = before
            .map(|r| self.values(&compiled, ct, r, op == Op::Update))
            .transpose()?;
        let a = after
            .map(|r| self.values(&compiled, ct, r, false))
            .transpose()?;
        let source = self.source(
            &ct.source,
            Self::ms(row.ts_ms),
            "false",
            Some(row.seqval),
            Some(row.commit),
            Some(serial),
        );
        let change = Change {
            table: ct.source.clone(),
            op,
            before: b,
            after: a,
            source,
        };
        batch.extend(self.builder.build_prepared(
            &compiled.prepared,
            &change,
            cdc_core::envelope::now(),
        ));
        self.metrics
            .total_number_of_events_seen
            .fetch_add(1, Ordering::Relaxed);
        let lag = (cdc_core::envelope::now().0 - row.ts_ms).max(0) as u64;
        self.metrics
            .milliseconds_behind_source
            .store(lag, Ordering::Relaxed);
        if batch.len() >= CHUNK {
            let with_offset = self.cfg.offset_mid_transaction;
            self.flush_batch(batch, with_offset).await?;
        }
        Ok(true)
    }

    async fn flush_batch(&mut self, batch: &mut Vec<OutRecord>, with_offset: bool) -> Result<()> {
        let records = std::mem::take(batch);
        if with_offset {
            self.metrics
                .number_of_committed_transactions
                .fetch_add(1, Ordering::Relaxed);
        }
        send(
            &self.tx,
            SourceMsg::Records {
                records,
                offset: with_offset.then(|| self.offset_json()),
            },
        )
        .await
    }
}

/// The order Debezium emits a pass's rows in, across change tables: commit LSN, then (direct mode)
/// command id, then `__$seqval`, then operation, so an update's row 3 comes right before its row 4.
fn merge(rows: &mut [Row], direct: bool) {
    rows.sort_by(|a, b| {
        a.commit
            .cmp(&b.commit)
            .then_with(|| {
                if direct {
                    a.command_id.cmp(&b.command_id)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| a.seqval.cmp(&b.seqval))
            .then_with(|| a.op.cmp(&b.op))
            .then_with(|| a.table.cmp(&b.table))
    });
}

/// `event_serial_no` (Debezium's `SqlServerOffsetContext.setChangePosition`): an event counts 1, an
/// update (rows 3 + 4) 2; consecutive events at the same commit and change LSN add up.
fn next_serial(prev: &Position, commit: Lsn, change: Lsn, count: i64) -> i64 {
    if prev.commit == Some(commit) && prev.change == Some(change) {
        prev.event_serial_no + count
    } else {
        count
    }
}

/// Hands a message to the pipeline. A free function: the connector's future then borrows only the
/// channel across the await, so it stays `Send` (its schema-history store need not be `Sync`).
async fn send(tx: &Sender<SourceMsg>, m: SourceMsg) -> Result<()> {
    tx.send(m)
        .await
        .map_err(|_| anyhow!("the pipeline stopped"))
}

/// Whether the column at captured index `idx` changed (`sys.fn_cdc_is_bit_set`'s layout: ordinal 1 is
/// the lowest bit of the last byte). A missing mask counts as changed.
pub fn mask_bit(mask: &[u8], idx: usize) -> bool {
    if mask.is_empty() {
        return true;
    }
    let Some(byte) = mask.len().checked_sub(1 + idx / 8) else {
        return true;
    };
    mask[byte] & (1 << (idx % 8)) != 0
}

/// Opens the snapshot transaction, locks its tables and reads the position it stands for.
async fn open_snapshot(c: &mut Conn, db: &str, begin: &str, locks: &[String]) -> Result<Lsn> {
    conn::exec(c, begin).await?;
    for l in locks {
        conn::exec(c, l)
            .await
            .with_context(|| format!("lock for the snapshot: {l}"))?;
    }
    max_lsn(c, db)
        .await?
        .context("no maximum LSN inside the snapshot transaction")
}

async fn max_lsn(c: &mut Conn, db: &str) -> Result<Option<Lsn>> {
    let d = catalog::db(db);
    let r = conn::rows(c, &format!("SELECT {d}.sys.fn_cdc_get_max_lsn()"), &[]).await?;
    r.first()
        .and_then(|r| r.get::<&[u8], _>(0))
        .map(Lsn::from_bytes)
        .transpose()
}

/// Include-list order: each pattern's matches by name, then tables no pattern names, by name.
pub fn ordered(tables: &[TableId], include: &[String]) -> Vec<TableId> {
    let mut out: Vec<TableId> = vec![];
    for p in include {
        let Ok(re) = regex::Regex::new(&format!("(?i)^(?:{p})$")) else {
            continue;
        };
        let mut m: Vec<&TableId> = tables
            .iter()
            .filter(|t| re.is_match(&t.schema_table()) && !out.contains(t))
            .collect();
        m.sort();
        out.extend(m.into_iter().cloned());
    }
    let mut rest: Vec<TableId> = tables
        .iter()
        .filter(|t| !out.contains(t))
        .cloned()
        .collect();
    rest.sort();
    out.extend(rest);
    out
}

struct Pending {
    compiled: Arc<Compiled>,
    change: Change,
    first_overall: bool,
    first_in_table: bool,
    table_end: bool,
}

/// Holds one snapshot row back so its marker can depend on what follows (Debezium's markers:
/// `last` > `first` > `last_in_data_collection` > `first_in_data_collection` > `true`).
struct Emitter {
    pending: Option<Pending>,
    out: Vec<OutRecord>,
}

impl Emitter {
    fn flush(&mut self, b: &EnvelopeBuilder, last: bool) {
        if let Some(mut p) = self.pending.take() {
            let m = if last {
                "last"
            } else if p.first_overall {
                "first"
            } else if p.table_end {
                "last_in_data_collection"
            } else if p.first_in_table {
                "first_in_data_collection"
            } else {
                "true"
            };
            p.change.source["snapshot"] = json!(m);
            self.out.extend(b.build_prepared(
                &p.compiled.prepared,
                &p.change,
                cdc_core::envelope::now(),
            ));
        }
    }

    /// Returns a full chunk to send.
    fn push(&mut self, b: &EnvelopeBuilder, next: Pending) -> Option<Vec<OutRecord>> {
        self.flush(b, false);
        self.pending = Some(next);
        (self.out.len() >= CHUNK).then(|| std::mem::take(&mut self.out))
    }

    fn end_table(&mut self) {
        if let Some(p) = &mut self.pending {
            p.table_end = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lsn(n: u8) -> Lsn {
        let mut b = [0u8; 10];
        b[9] = n;
        Lsn(b)
    }

    fn row(table: usize, commit: u8, seq: u8, op: i32, cmd: Option<i32>) -> Row {
        Row {
            table,
            commit: lsn(commit),
            seqval: lsn(seq),
            op,
            mask: vec![],
            command_id: cmd,
            ts_ms: 0,
            cells: vec![],
        }
    }

    #[test]
    fn rows_of_several_tables_merge_in_commit_then_change_order() {
        // Planted interleaving: two tables, two commits, rows handed over per table.
        let mut rows = vec![
            row(0, 2, 7, 2, None),
            row(0, 1, 3, 4, None),
            row(0, 1, 3, 3, None),
            row(1, 1, 2, 2, None),
            row(1, 2, 5, 1, None),
            row(1, 1, 4, 1, None),
        ];
        merge(&mut rows, false);
        let got: Vec<(usize, u8, u8, i32)> = rows
            .iter()
            .map(|r| (r.table, r.commit.0[9], r.seqval.0[9], r.op))
            .collect();
        assert_eq!(
            got,
            vec![
                (1, 1, 2, 2),
                (0, 1, 3, 3),
                (0, 1, 3, 4),
                (1, 1, 4, 1),
                (1, 2, 5, 1),
                (0, 2, 7, 2)
            ]
        );
        // Direct mode: the command id orders before the seqval inside a commit.
        let mut d = vec![row(0, 1, 2, 2, Some(2)), row(1, 1, 9, 2, Some(1))];
        merge(&mut d, true);
        assert_eq!(d[0].table, 1);
    }

    #[test]
    fn serial_numbers_follow_debezium() {
        let mut p = Position::default();
        // An insert, then a primary-key update arriving as delete + insert under one seqval.
        for (commit, change, count, want) in [
            (1, 1, 1, 1),
            (1, 2, 1, 1),
            (1, 2, 1, 2),
            (1, 3, 2, 2),
            (2, 3, 1, 1),
        ] {
            let s = next_serial(&p, lsn(commit), lsn(change), count);
            assert_eq!(s, want, "commit {commit} change {change}");
            p.commit = Some(lsn(commit));
            p.change = Some(lsn(change));
            p.event_serial_no = s;
        }
    }

    #[test]
    fn update_mask_bits_follow_fn_cdc_is_bit_set() {
        // Recorded: 0x0401000000 = column 25 (`vmax`) and column 35 (`rv`) changed.
        let m = [0x04, 0x01, 0x00, 0x00, 0x00];
        assert!(mask_bit(&m, 24));
        assert!(mask_bit(&m, 34));
        assert!(!mask_bit(&m, 25));
        assert!(!mask_bit(&m, 0));
        assert!(mask_bit(&[], 3));
    }
}
