//! Streaming (RFC 0302 §3–§5, §8): windows of LogMiner rows → transactions → Debezium records.

use crate::OracleConfig;
use crate::catalog::{self, OraTable};
use crate::ddl::{self, Ddl};
use crate::history::{Compiled, History};
use crate::miner::{self, Row};
use crate::redo::{self, Lit};
use crate::schema_change;
use crate::types::{self, Kind};
use anyhow::{Context, Result, bail};
use cdc_core::envelope::{Change, EnvelopeBuilder, Op, OutRecord, TableId};
use cdc_core::filters::Filters;
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use cdc_runtime::txbuffer::{Buffered, TxBuffer};
use oracle::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

/// A buffered DML row, continuation rows already joined.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BufEvent {
    pub scn: u64,
    pub ts_ms: i64,
    pub owner: String,
    pub table: String,
    pub row_id: Option<String>,
    pub rs_id: Option<String>,
    pub ssn: Option<i64>,
    pub thread: i32,
    pub redo: String,
    pub unsupported: bool,
}

impl Buffered for BufEvent {
    fn size(&self) -> usize {
        self.redo.len() + 160
    }
    fn undo_key(&self) -> Option<&str> {
        self.row_id.as_deref()
    }
}

#[derive(Debug, Default, Clone)]
pub struct TxMeta {
    pub user: Option<String>,
    pub start_ts_ms: i64,
}

/// The restart position (Debezium's Oracle offset keys, RFC 0302 §8).
#[derive(Debug, Clone, Default)]
pub struct Position {
    pub resume_scn: u64,
    /// Per redo thread: the last emitted commit (SCN, XID).
    pub commits: BTreeMap<i32, (u64, String)>,
    /// The transaction last emitted from, and how many of its events were emitted.
    pub tx: Option<(String, u64)>,
    pub snapshot_scn: u64,
    pub snapshot_completed: bool,
    /// A running incremental snapshot (RFC 0304), stored as `ekos_incremental`.
    pub incremental: Option<crate::incremental::Incremental>,
}

impl Position {
    pub fn to_json(&self) -> Json {
        let commit: Vec<String> = self
            .commits
            .iter()
            .map(|(t, (s, x))| format!("{s}:{t}:{x}"))
            .collect();
        let mut j = json!({
            "scn": self.resume_scn.to_string(),
            "commit_scn": if commit.is_empty() { Json::Null } else { json!(commit.join(",")) },
            "txId": self.tx.as_ref().map(|t| t.0.to_lowercase()),
            "txSeq": self.tx.as_ref().map(|t| t.1),
            "snapshot_scn": self.snapshot_scn.to_string(),
            "snapshot_completed": self.snapshot_completed,
        });
        if let Some(i) = &self.incremental {
            j["ekos_incremental"] = serde_json::to_value(i).unwrap_or(Json::Null);
        }
        j
    }

    pub fn from_json(o: &Json) -> Result<Position> {
        let num = |k: &str| -> Result<u64> {
            Ok(o[k]
                .as_str()
                .map(|s| s.parse())
                .transpose()?
                .or(o[k].as_u64())
                .unwrap_or(0))
        };
        let mut p = Position {
            resume_scn: num("scn")?,
            snapshot_scn: num("snapshot_scn")?,
            snapshot_completed: o["snapshot_completed"]
                .as_bool()
                .unwrap_or(o.get("snapshot").is_none()),
            ..Default::default()
        };
        if let Some(c) = o["commit_scn"].as_str() {
            for part in c.split(',').filter(|x| !x.is_empty()) {
                let mut it = part.split(':');
                let scn: u64 = it.next().unwrap_or("0").parse()?;
                let thread: i32 = it.next().unwrap_or("1").parse()?;
                let xid = it.next().unwrap_or("").to_uppercase();
                p.commits.insert(thread, (scn, xid));
            }
        }
        if let (Some(x), Some(n)) = (o["txId"].as_str(), o["txSeq"].as_u64()) {
            p.tx = Some((x.to_uppercase(), n));
        }
        if let Some(i) = o.get("ekos_incremental").filter(|v| !v.is_null()) {
            p.incremental = Some(serde_json::from_value(i.clone())?);
        }
        Ok(p)
    }

    /// Whether a commit was already emitted in full.
    pub fn emitted(&self, thread: i32, scn: u64, xid: &str) -> bool {
        if scn <= self.snapshot_scn {
            return true;
        }
        match self.commits.get(&thread) {
            Some((s, x)) => scn < *s || (scn == *s && x == xid),
            None => false,
        }
    }
}

pub struct State {
    pub cfg: OracleConfig,
    pub filters: Filters,
    pub history: History,
    pub tx: Sender<SourceMsg>,
    pub metrics: Arc<Metrics>,
    pub stop: Arc<AtomicBool>,
    pub builder: EnvelopeBuilder,
    /// The mining session. An `Option` so a window can take it while rows flow into `on_row`
    /// (which needs `&mut self`): rows are processed as they are fetched, never collected.
    pub mine: Option<Connection>,
    pub pdb: Connection,
    pub buffer: TxBuffer<BufEvent, TxMeta>,
    pub pos: Position,
    /// Owners whose tables are tracked in schema history (upper case).
    pub owners: Vec<String>,
    csf: HashMap<String, (String, Row)>,
    /// The last transaction that emitted events: (commit SCN, XID). A DDL event's `source.commit_scn`
    /// and `source.txId` are these, as Debezium 3.7.1 writes them (recording `ddl-add-column`).
    last_commit_any: Option<(u64, String)>,
    ddl_metadata_ok: bool,
    warned_unsupported: bool,
    /// The incremental snapshot's chunk between its watermarks (RFC 0304).
    pub(crate) window: Option<crate::incremental::Window>,
    /// Signal-table rows of the transaction being emitted: (id, type, data, source block).
    pub(crate) signals: Vec<(String, String, String, Json)>,
    /// `signal.data.collection` as (schema, table), upper case.
    pub(crate) signal_table: Option<(String, String)>,
}

pub(crate) const CHUNK: usize = cdc_runtime::pipeline::MESSAGE_RECORDS;

/// `signal.data.collection` (`DB.SCHEMA.TABLE`, as Debezium names it) → (schema, table).
fn signal_table_of(name: &Option<String>) -> Option<(String, String)> {
    let parts: Vec<&str> = name.as_deref()?.split('.').collect();
    match parts.as_slice() {
        [.., schema, table] => Some((schema.to_uppercase(), table.to_uppercase())),
        _ => None,
    }
}

impl State {
    pub fn new(
        cfg: OracleConfig,
        filters: Filters,
        store: Box<dyn cdc_state::SchemaHistoryStore>,
        tx: Sender<SourceMsg>,
        metrics: Arc<Metrics>,
        stop: Arc<AtomicBool>,
    ) -> Result<Self> {
        let mine = cfg.connect()?;
        let pdb = cfg.connect_pdb()?;
        let owners = match filters.literal_schemas() {
            Some(o) => o,
            None => {
                let mut v = vec![];
                for r in pdb.query("SELECT username FROM all_users WHERE oracle_maintained = 'N' ORDER BY username", &[])? {
                    v.push(r?.get::<_, String>(0)?);
                }
                v
            }
        };
        let builder = crate::envelope_builder(&cfg);
        let buffer = TxBuffer::new(cfg.buffer_memory, cfg.spill_dir.clone(), cfg.spill_limit);
        let cfg_signal = cfg.signal_collection.clone();
        Ok(State {
            history: History::load(store)?,
            cfg,
            filters,
            tx,
            metrics,
            stop,
            builder,
            mine: Some(mine),
            pdb,
            buffer,
            pos: Position::default(),
            owners,
            csf: HashMap::new(),
            last_commit_any: None,
            ddl_metadata_ok: true,
            warned_unsupported: false,
            window: None,
            signals: vec![],
            signal_table: signal_table_of(&cfg_signal),
        })
    }

    pub fn mine(&self) -> &Connection {
        self.mine.as_ref().expect("mining connection present")
    }

    pub fn send(&self, m: SourceMsg) -> Result<()> {
        self.tx
            .blocking_send(m)
            .map_err(|_| anyhow::anyhow!("pipeline stopped"))
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    pub fn source_base(
        &self,
        schema: &str,
        table: &str,
        ts_ms: i64,
        snapshot: &str,
    ) -> serde_json::Map<String, Json> {
        let mut m = serde_json::Map::new();
        m.insert("version".into(), json!(cdc_core::DEBEZIUM_VERSION));
        m.insert("connector".into(), json!("oracle"));
        m.insert("name".into(), json!(self.cfg.prefix));
        m.insert("ts_ms".into(), json!(ts_ms));
        m.insert("snapshot".into(), json!(snapshot));
        m.insert("db".into(), json!(self.cfg.db));
        m.insert("sequence".into(), Json::Null);
        m.insert("ts_us".into(), json!(ts_ms * 1000));
        m.insert("ts_ns".into(), json!(ts_ms as i128 * 1_000_000));
        m.insert("schema".into(), json!(schema));
        m.insert("table".into(), json!(table));
        for k in ["txId", "scn", "commit_scn", "lcr_position", "rs_id"] {
            m.insert(k.into(), Json::Null);
        }
        // Debezium 3.7.1 writes 0 for every event (1,839 of 1,839 in the recordings), whatever
        // V$LOGMNR_CONTENTS.SSN says.
        m.insert("ssn".into(), json!(0));
        for k in [
            "redo_thread",
            "user_name",
            "redo_sql",
            "row_id",
            "commit_ts_ms",
            "start_scn",
            "start_ts_ms",
            "txSeq",
        ] {
            m.insert(k.into(), Json::Null);
        }
        m
    }

    /// Reads the catalog of the tracked owners into schema history at `scn` and emits the snapshot's
    /// schema-change events (every table of the captured schemas, as Debezium does by default).
    /// Returns the tracked tables and the snapshot's last schema-change record, held back: Debezium marks
    /// it `last` when the snapshot emits no data rows (recordings `pk-update`, `transactions`).
    pub fn capture_schema(&mut self, scn: u64) -> Result<(Vec<OraTable>, Option<OutRecord>)> {
        let tables = catalog::read_tables(&self.pdb, &self.cfg.db, &self.owners)?;
        let tracked: Vec<OraTable> = tables
            .into_iter()
            .filter(|t| {
                !self.cfg.store_only_captured || self.filters.table(&t.id.schema, &t.id.table)
            })
            .filter(|t| t.id.table != self.cfg.flush_table.to_uppercase())
            .collect();
        let now = cdc_core::envelope::now().0;
        let mut records = vec![];
        for t in &tracked {
            self.history.record(scn, &t.id, Some(t), "snapshot")?;
            if self.cfg.include_schema_changes {
                let ddl = self
                    .metadata_ddl(&t.id)
                    .unwrap_or_else(|| synthesized_ddl(t));
                let mut src = self.source_base(&t.id.schema, &t.id.table, now, "true");
                src.insert("scn".into(), json!(scn.to_string()));
                records.push(schema_change::record(
                    schema_change::Event {
                        prefix: &self.cfg.prefix,
                        db: &self.cfg.db,
                        schema_name: &t.id.schema,
                        id_text: &quoted_id(&t.id),
                        change: "CREATE",
                        table: Some(t),
                        ddl: &ddl,
                        source: Json::Object(src),
                        ts_ms: now,
                    },
                    self.builder.headers(),
                    self.cfg.schemas_enable,
                ));
            }
        }
        let held = records.pop();
        if !records.is_empty() {
            self.send(SourceMsg::Records {
                records,
                offset: None,
            })?;
        }
        Ok((tracked, held))
    }

    /// `DBMS_METADATA.GET_DDL` with Debezium's transform settings; `None` without the privilege.
    fn metadata_ddl(&mut self, id: &TableId) -> Option<String> {
        if !self.ddl_metadata_ok {
            return None;
        }
        let r = (|| -> Result<String> {
            self.pdb.execute(
                "BEGIN DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'STORAGE', false); \
                 DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SEGMENT_ATTRIBUTES', false); \
                 DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SQLTERMINATOR', true); END;",
                &[],
            )?;
            let s: String = self.pdb.query_row_as(
                "SELECT DBMS_METADATA.GET_DDL('TABLE', :1, :2) FROM dual",
                &[&id.table, &id.schema],
            )?;
            Ok(s)
        })();
        match r {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!(error = %e, "DBMS_METADATA.GET_DDL is not available (grant SELECT_CATALOG_ROLE for Debezium's DDL text); schema-change events carry a generated CREATE TABLE");
                self.ddl_metadata_ok = false;
                None
            }
        }
    }

    pub fn offset_msg(&self) -> SourceMsg {
        SourceMsg::Offset(self.pos.to_json())
    }

    /// Entry point: snapshot as the mode and the offset require, then stream until stopped.
    pub fn run(&mut self, offset: Option<Json>) -> Result<()> {
        miner::ensure_flush_table(self.mine(), &self.cfg.flush_table)?;
        let mode = self.cfg.snapshot_mode;
        let restored = match &offset {
            Some(o) => Some(Position::from_json(o)?),
            None => None,
        };
        match restored {
            Some(p) if p.snapshot_completed => {
                if self.history.is_empty() {
                    bail!(
                        "an offset exists but the schema history is empty; restore the history file or remove the offset to snapshot again"
                    );
                }
                if mode == crate::SnapshotMode::WhenNeeded
                    && let Some(oldest) = miner::oldest_available_scn(self.mine())?
                    && oldest > p.resume_scn + 1
                {
                    tracing::warn!(
                        resume = p.resume_scn,
                        oldest,
                        "position no longer available; snapshot.mode=when_needed takes a new snapshot"
                    );
                    crate::snapshot::run(self, true)?;
                    return self.stream();
                }
                self.pos = p;
                tracing::info!(scn = self.pos.resume_scn, "resuming");
                self.adopt_new_tables()?;
            }
            other => {
                // An interrupted snapshot left its SCN: snapshot again at it (RFC 0303 §5).
                let reuse = other
                    .filter(|p| p.snapshot_scn > 0)
                    .map(|p| (p.snapshot_scn, p.resume_scn));
                match mode {
                    crate::SnapshotMode::Initial
                    | crate::SnapshotMode::InitialOnly
                    | crate::SnapshotMode::WhenNeeded => {
                        crate::snapshot::run_at(self, true, reuse)?
                    }
                    crate::SnapshotMode::NoData => crate::snapshot::run_at(self, false, reuse)?,
                    crate::SnapshotMode::Never => {
                        let scn = miner::current_scn(self.mine())?;
                        if self.history.is_empty() {
                            for t in catalog::read_tables(&self.pdb, &self.cfg.db, &self.owners)? {
                                self.history.record(scn, &t.id, Some(&t), "start")?;
                            }
                        }
                        self.pos = Position {
                            resume_scn: scn,
                            snapshot_scn: 0,
                            snapshot_completed: true,
                            ..Default::default()
                        };
                        self.send(self.offset_msg())?;
                    }
                }
                if mode == crate::SnapshotMode::InitialOnly {
                    self.send(SourceMsg::Done)?;
                    return Ok(());
                }
            }
        }
        self.stream()
    }

    fn stream(&mut self) -> Result<()> {
        self.metrics.streaming.store(true, Ordering::Relaxed);
        tracing::info!(scn = self.pos.resume_scn, "streaming");
        let q = miner::Query {
            pdb: self.cfg.pdb.clone(),
            owners: Some(self.owners.clone()).filter(|o| !o.is_empty()),
            fetch_array: self.cfg.fetch_array,
        };
        let mut window = self.cfg.batch_default;
        let mut sleep_ms = self.cfg.sleep_default_ms;
        let mut lo = self.pos.resume_scn;
        let mut first = true;
        let mut failures = 0u32;
        let mut last_heartbeat = Instant::now();
        while !self.stopped() {
            let cur = miner::current_scn(self.mine())?;
            miner::flush(self.mine(), &self.cfg.flush_table)?;
            self.metrics.current_scn.store(cur, Ordering::Relaxed);
            let hi = (cur.saturating_sub(1)).min(lo + window);
            if hi <= lo {
                std::thread::sleep(Duration::from_millis(sleep_ms));
                continue;
            }
            if first {
                if let Some(oldest) = miner::oldest_available_scn(self.mine())?
                    && oldest > lo + 1
                {
                    bail!(
                        "position no longer available: SCN {lo} is older than the oldest log ({oldest}); use snapshot.mode=when_needed or take a new snapshot"
                    );
                }
                first = false;
            }
            let t0 = Instant::now();
            let mut timings = miner::Timings::default();
            let dest = self.cfg.archive_dest.clone();
            let conn = self.mine.take().expect("mining connection present");
            let result =
                miner::mine_window(&conn, &q, lo, hi, dest.as_deref(), &mut timings, |r| {
                    self.on_row(r)
                });
            self.mine = Some(conn);
            if let Err(e) = result {
                // A log can be archived and its online file reused between choosing it and reading it
                // (ORA-01368, ORA-00310, ORA-01291 under fast log switches). Recover in process the way a
                // restart would: drop the in-memory state and re-mine from the last resume position.
                // Commits already sent are skipped by the position; open transactions are rebuilt.
                failures += 1;
                if failures > 5 {
                    return Err(e.context(format!("mining {lo}..{hi} failed {failures} times")));
                }
                tracing::warn!(error = %e, lo, hi, attempt = failures, "mining window failed; re-mining from the resume position");
                self.reset_in_memory();
                lo = self.pos.resume_scn;
                std::thread::sleep(Duration::from_millis(200 * failures as u64));
                continue;
            }
            failures = 0;
            self.on_window_end(hi)?;
            self.incremental_tick()?;
            self.metrics
                .mining_window_ms
                .store(t0.elapsed().as_millis() as u64, Ordering::Relaxed);
            tracing::debug!(
                lo,
                hi,
                rows = timings.rows,
                logs = timings.logs,
                ms = t0.elapsed().as_millis() as u64,
                "window"
            );
            let caught_up = hi >= cur.saturating_sub(1);
            if hi == lo + window && !caught_up {
                window = (window * 2).min(self.cfg.batch_max);
                sleep_ms = 0;
            } else if caught_up {
                window = (window / 2).max(self.cfg.batch_min);
                sleep_ms = (sleep_ms + 200)
                    .min(self.cfg.sleep_default_ms)
                    .max(self.cfg.sleep_default_ms.min(200));
            }
            lo = hi;
            if self.cfg.heartbeat_ms > 0
                && last_heartbeat.elapsed() >= Duration::from_millis(self.cfg.heartbeat_ms)
            {
                self.heartbeat()?;
                last_heartbeat = Instant::now();
            }
            if caught_up {
                std::thread::sleep(Duration::from_millis(sleep_ms));
            }
        }
        Ok(())
    }

    /// Tables added to the include lists since the snapshot have no schema history: record their
    /// current definition at the resume position, so their changes stream from now on. Their
    /// existing rows need an incremental snapshot (RFC 0304), which the log says.
    fn adopt_new_tables(&mut self) -> Result<()> {
        let known = self.history.known_tables();
        for t in catalog::read_tables(&self.pdb, &self.cfg.db, &self.owners)? {
            if self.filters.table(&t.id.schema, &t.id.table) && !known.contains(&t.id) {
                tracing::warn!(
                    table = %t.id,
                    "captured since the snapshot: streamed from here on; its existing rows need an incremental snapshot"
                );
                self.history.record(
                    self.pos.resume_scn,
                    &t.id,
                    Some(&t),
                    "captured after the snapshot",
                )?;
            }
        }
        Ok(())
    }

    /// Forgets open transactions and continuation rows (they are rebuilt by re-mining from
    /// `pos.resume_scn`, which is at or below every open transaction's start).
    fn reset_in_memory(&mut self) {
        self.buffer.clear();
        self.csf.clear();
    }

    fn heartbeat(&self) -> Result<()> {
        let topic = format!("__debezium-heartbeat.{}", self.cfg.prefix);
        let now = cdc_core::envelope::now().0;
        let key = json!({"schema": {"type": "struct", "fields": [{"type": "string", "optional": false, "field": "serverName"}], "optional": false, "name": "io.debezium.connector.common.ServerNameKey"}, "payload": {"serverName": self.cfg.prefix}});
        let value = json!({"schema": {"type": "struct", "fields": [{"type": "int64", "optional": false, "field": "ts_ms"}], "optional": false, "name": "io.debezium.connector.common.Heartbeat"}, "payload": {"ts_ms": now}});
        let rec = OutRecord {
            topic,
            key: Some(key),
            value: Some(value),
            headers: self.builder.headers(),
        };
        self.send(SourceMsg::Records {
            records: vec![rec],
            offset: Some(self.pos.to_json()),
        })
    }

    fn on_window_end(&mut self, hi: u64) -> Result<()> {
        self.pos.resume_scn = match self.buffer.oldest_start() {
            Some(s) => s.saturating_sub(1).min(hi),
            None => hi,
        };
        self.metrics
            .number_of_active_transactions
            .store(self.buffer.len() as u64, Ordering::Relaxed);
        self.metrics
            .buffer_memory_bytes
            .store(self.buffer.memory() as u64, Ordering::Relaxed);
        self.send(self.offset_msg())
    }

    fn captured(&self, owner: &str, table: &str) -> bool {
        self.filters.table(owner, table) && table != self.cfg.flush_table.to_uppercase()
    }

    pub fn on_row(&mut self, r: Row) -> Result<()> {
        self.metrics
            .total_number_of_events_seen
            .fetch_add(1, Ordering::Relaxed);
        match r.op_code {
            miner::OP_START => {
                let t = self.buffer.begin(&r.xid, r.scn);
                t.meta.start_ts_ms = r.ts_ms;
                if r.username.as_deref().is_some_and(|u| u != "UNKNOWN") {
                    t.meta.user = r.username.clone();
                }
            }
            miner::OP_COMMIT => self.commit(&r)?,
            miner::OP_ROLLBACK => {
                self.csf.remove(&r.xid);
                if self.buffer.rollback(&r.xid) {
                    self.metrics
                        .number_of_rolled_back_transactions
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            miner::OP_DDL => {
                if let Some(text) = self.join_csf(&r) {
                    self.on_ddl(&r, &text)?;
                }
            }
            miner::OP_INSERT | miner::OP_UPDATE | miner::OP_DELETE | miner::OP_UNSUPPORTED => {
                let (Some(owner), Some(table)) = (r.owner.clone(), r.table.clone()) else {
                    return Ok(());
                };
                if !self.captured(&owner, &table) {
                    return Ok(());
                }
                if r.username.as_deref().is_some_and(|u| u != "UNKNOWN") {
                    let t = self.buffer.get(&r.xid, r.scn);
                    if t.meta.user.is_none() {
                        t.meta.user = r.username.clone();
                    }
                }
                if r.rollback == 1 {
                    if let Some(k) = &r.row_id {
                        self.buffer.undo(&r.xid, r.scn, k)?;
                    }
                    return Ok(());
                }
                let Some(text) = self.join_csf(&r) else {
                    return Ok(());
                };
                let ev = BufEvent {
                    scn: r.scn,
                    ts_ms: r.ts_ms,
                    owner,
                    table,
                    row_id: r.row_id.clone(),
                    rs_id: r.rs_id.clone(),
                    ssn: r.ssn,
                    thread: r.thread,
                    redo: text,
                    unsupported: r.op_code == miner::OP_UNSUPPORTED,
                };
                self.buffer.push(&r.xid, r.scn, ev)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Joins `CSF = 1` continuation rows; returns the full text at the last row.
    fn join_csf(&mut self, r: &Row) -> Option<String> {
        let text = r.sql_redo.clone().unwrap_or_default();
        if r.csf == 1 {
            self.csf
                .entry(r.xid.clone())
                .and_modify(|(s, _)| s.push_str(&text))
                .or_insert_with(|| (text, r.clone()));
            return None;
        }
        match self.csf.remove(&r.xid) {
            Some((mut s, _)) => {
                s.push_str(&text);
                Some(s)
            }
            None => Some(text),
        }
    }

    fn on_ddl(&mut self, r: &Row, text: &str) -> Result<()> {
        let (Some(owner), Some(table)) = (r.owner.clone(), r.table.clone()) else {
            return Ok(());
        };
        if !self.owners.contains(&owner) || table == self.cfg.flush_table.to_uppercase() {
            return Ok(());
        }
        let ddl_text = text.trim().trim_end_matches(';').trim_end().to_string();
        let id = TableId::new(&self.cfg.db, &owner, &table);
        let current = self.history.latest(&id).cloned();
        let tracked = !self.cfg.store_only_captured || self.captured(&owner, &table);
        let (change, version): (&str, Option<OraTable>) = match ddl::apply(
            &ddl_text,
            &id,
            current.as_ref(),
        ) {
            Ddl::Altered(t) => ("ALTER", Some(t)),
            Ddl::Created(t) => ("CREATE", Some(t)),
            Ddl::Dropped => ("DROP", None),
            Ddl::Truncated | Ddl::NoChange => return Ok(()),
            Ddl::Unknown => {
                // Not understood: the catalog is right when the reader is not lagging.
                let now = catalog::read_table(&self.pdb, &id)?;
                if now == current {
                    return Ok(());
                }
                tracing::warn!(table = %id, ddl = %ddl_text, "DDL not understood; schema history takes the table from the current catalog");
                (if current.is_some() { "ALTER" } else { "CREATE" }, now)
            }
        };
        if !tracked {
            return Ok(());
        }
        self.history
            .record(r.scn, &id, version.as_ref(), &ddl_text)?;
        if self.cfg.include_schema_changes {
            let mut src = self.source_base(&owner, &table, r.ts_ms, "false");
            let (last_scn, last_xid) = match &self.last_commit_any {
                Some((s, x)) => (json!(s.to_string()), json!(x.to_lowercase())),
                None => (Json::Null, Json::Null),
            };
            src.insert("txId".into(), last_xid);
            src.insert("scn".into(), json!(r.scn.to_string()));
            src.insert("commit_scn".into(), last_scn);
            src.insert("rs_id".into(), json!(r.rs_id));
            src.insert("redo_thread".into(), json!(r.thread));
            // LogMiner sometimes leaves a window's rows without the user (UNKNOWN): the DDL's own
            // transaction start row may carry it (seen 1 run in 4 on ddl-add-column).
            let user = r
                .username
                .clone()
                .filter(|u| u != "UNKNOWN")
                .or_else(|| self.buffer.meta_mut(&r.xid).and_then(|m| m.user.clone()));
            src.insert("user_name".into(), json!(user));
            src.insert("txSeq".into(), json!(1));
            let rec = schema_change::record(
                schema_change::Event {
                    prefix: &self.cfg.prefix,
                    db: &self.cfg.db,
                    schema_name: &owner,
                    id_text: &quoted_id(&id),
                    change,
                    table: version.as_ref().or(current.as_ref()),
                    ddl: &ddl_text,
                    source: Json::Object(src),
                    ts_ms: cdc_core::envelope::now().0,
                },
                self.builder.headers(),
                self.cfg.schemas_enable,
            );
            self.send(SourceMsg::Records {
                records: vec![rec],
                offset: None,
            })?;
        }
        Ok(())
    }

    fn commit(&mut self, r: &Row) -> Result<()> {
        // Only transactions with captured changes count: a DDL's own dictionary commits do not
        // (the DDL event's `source.commit_scn` is the last such commit, as Debezium reports it).
        if !self.buffer.contains(&r.xid) {
            return Ok(());
        }
        if self.pos.emitted(r.thread, r.scn, &r.xid) {
            self.buffer.rollback(&r.xid);
            return Ok(());
        }
        // Resume inside a transaction: skip the events already delivered.
        let skip = match &self.pos.tx {
            Some((x, n)) if *x == r.xid => *n,
            _ => 0,
        };
        let meta = self
            .buffer
            .meta_mut(&r.xid)
            .map(|m| m.clone())
            .unwrap_or_default();
        let mut seq = 0u64;
        let mut chunk: Vec<OutRecord> = vec![];
        let mut pending_err: Option<anyhow::Error> = None;
        // The buffer streams the transaction (spilled parts from disk); conversion needs `self`, so the
        // buffer is moved out for the duration of the commit.
        let placeholder = TxBuffer::new(
            self.cfg.buffer_memory,
            self.cfg.spill_dir.clone(),
            self.cfg.spill_limit,
        );
        let mut buffer = std::mem::replace(&mut self.buffer, placeholder);
        let start_scn = buffer.oldest_start_of(&r.xid).unwrap_or(r.scn);
        let result = buffer.commit(&r.xid, |e| {
            seq += 1;
            if seq <= skip || pending_err.is_some() {
                return Ok(());
            }
            match self.convert(&e, r, &meta, start_scn, seq) {
                Ok(recs) => chunk.extend(recs),
                Err(err) => match self.cfg.failure_mode {
                    crate::FailureMode::Fail => {
                        pending_err = Some(err.context(format!(
                            "event at SCN {} in {}.{} (transaction {})",
                            e.scn, e.owner, e.table, r.xid
                        )));
                    }
                    crate::FailureMode::Warn => {
                        tracing::warn!(error = %err, scn = e.scn, "event skipped")
                    }
                    crate::FailureMode::Skip => {}
                },
            }
            if chunk.len() >= CHUNK {
                self.pos.tx = Some((r.xid.clone(), seq));
                let records = std::mem::take(&mut chunk);
                let offset = self.cfg.offset_mid_transaction.then(|| self.pos.to_json());
                self.send(SourceMsg::Records { records, offset })?;
            }
            Ok(())
        });
        self.buffer = buffer;
        result?;
        if let Some(e) = pending_err {
            return Err(e);
        }
        if seq > 0 {
            self.last_commit_any = Some((r.scn, r.xid.clone()));
        }
        self.pos.commits.insert(r.thread, (r.scn, r.xid.clone()));
        self.pos.tx = Some((r.xid.clone(), seq));
        self.metrics
            .number_of_committed_transactions
            .fetch_add(1, Ordering::Relaxed);
        let lag = (cdc_core::envelope::now().0 - r.ts_ms).max(0) as u64;
        self.metrics
            .milliseconds_behind_source
            .store(lag, Ordering::Relaxed);
        self.send(SourceMsg::Records {
            records: chunk,
            offset: Some(self.pos.to_json()),
        })?;
        self.process_signals()
    }

    fn convert(
        &mut self,
        e: &BufEvent,
        commit: &Row,
        meta: &TxMeta,
        start_scn: u64,
        seq: u64,
    ) -> Result<Vec<OutRecord>> {
        if e.unsupported {
            if !self.warned_unsupported {
                tracing::warn!(table = %format!("{}.{}", e.owner, e.table), "LogMiner marked a change UNSUPPORTED (a type it cannot mine)");
                self.warned_unsupported = true;
            }
            bail!("LogMiner could not mine this change (UNSUPPORTED)");
        }
        let id = TableId::new(&self.cfg.db, &e.owner, &e.table);
        let compiled = self
            .history
            .compiled(
                &id,
                e.scn,
                &self.filters,
                &self.cfg.key_columns,
                &self.cfg.modes,
            )
            .with_context(|| {
                format!(
                    "no schema for {id} at SCN {}; never guessing a structure",
                    e.scn
                )
            })?;
        let dml = redo::parse(&e.redo).map_err(|x| {
            anyhow::anyhow!(
                "cannot parse SQL_REDO ({x}): {}",
                e.redo.chars().take(300).collect::<String>()
            )
        })?;
        let op = match dml.op {
            redo::Op::Insert => Op::Create,
            redo::Op::Update => Op::Update,
            redo::Op::Delete => Op::Delete,
        };
        if self.filters.skips(op.code()) {
            return Ok(vec![]);
        }
        let before = if dml.op == redo::Op::Insert {
            None
        } else {
            Some(values(&compiled, &dml.before, true, &self.cfg.modes)?)
        };
        let after = if dml.op == redo::Op::Delete {
            None
        } else {
            let mut a = values(
                &compiled,
                &dml.after,
                dml.op == redo::Op::Update,
                &self.cfg.modes,
            )?;
            // A column absent from an insert is NULL.
            if dml.op == redo::Op::Insert {
                for v in a.iter_mut() {
                    if *v == json!("\u{0}absent") {
                        *v = Json::Null;
                    }
                }
            }
            Some(a)
        };
        let mut src = self.source_base(&e.owner, &e.table, e.ts_ms, "false");
        src.insert("txId".into(), json!(commit.xid.to_lowercase()));
        src.insert("scn".into(), json!(e.scn.to_string()));
        src.insert("commit_scn".into(), json!(commit.scn.to_string()));
        src.insert("rs_id".into(), json!(e.rs_id));
        src.insert("redo_thread".into(), json!(e.thread));
        src.insert("user_name".into(), json!(meta.user));
        if self.cfg.include_redo_sql {
            src.insert("redo_sql".into(), json!(e.redo));
        }
        src.insert("row_id".into(), json!(e.row_id));
        src.insert("commit_ts_ms".into(), json!(commit.ts_ms));
        src.insert("start_scn".into(), json!(start_scn.to_string()));
        src.insert(
            "start_ts_ms".into(),
            json!(if meta.start_ts_ms != 0 {
                meta.start_ts_ms
            } else {
                e.ts_ms
            }),
        );
        src.insert("txSeq".into(), json!(seq));
        let ch = Change {
            table: id,
            op,
            before,
            after,
            source: Json::Object(src),
        };
        self.observe_for_incremental(&compiled, &ch);
        let prepared = compiled
            .prepared
            .get_or_init(|| self.builder.prepare(&compiled.def));
        Ok(self
            .builder
            .build_prepared(prepared, &ch, cdc_core::envelope::now()))
    }
}

fn quoted_id(id: &TableId) -> String {
    format!("\"{}\".\"{}\".\"{}\"", id.db, id.schema, id.table)
}

/// A plain `CREATE TABLE` when `DBMS_METADATA` is not available.
fn synthesized_ddl(t: &OraTable) -> String {
    let cols: Vec<String> = t
        .columns
        .iter()
        .map(|c| format!("\"{}\" {}", c.name, c.data_type))
        .collect();
    format!(
        "CREATE TABLE \"{}\".\"{}\" ({})",
        t.id.schema,
        t.id.table,
        cols.join(", ")
    )
}

/// Values for the emitted columns, from the redo's name/value pairs. `missing_is_unavailable`: a
/// column the redo does not carry (LOB columns in updates and deletes) gets the placeholder.
fn values(
    c: &Compiled,
    pairs: &[(String, Lit)],
    missing_is_unavailable: bool,
    modes: &types::Modes,
) -> Result<Vec<Json>> {
    let mut out = Vec::with_capacity(c.cols.len());
    for (kind, idx) in &c.cols {
        let col = &c.ora.columns[*idx];
        let by_name = pairs.iter().find(|(n, _)| *n == col.name);
        let by_pos = || {
            let want = format!("COL {}", idx + 1);
            pairs.iter().find(|(n, _)| *n == want)
        };
        let v = match by_name.or_else(by_pos) {
            Some((name, lit)) if name.starts_with("COL ") => match lit {
                Lit::Func { name: f, args } if f == "HEXTORAW" => match args.first() {
                    Some(Lit::Str(h)) => types::from_raw(*kind, h, modes)?,
                    _ => Json::Null,
                },
                other => types::from_redo(*kind, other, modes)?,
            },
            Some((_, lit)) => types::from_redo(*kind, lit, modes)?,
            None if missing_is_unavailable || matches!(kind, Kind::Clob | Kind::Blob) => {
                types::unavailable(*kind, modes)
            }
            None => json!("\u{0}absent"),
        };
        out.push(v);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_round_trip_and_skip_rules() {
        let mut p = Position {
            resume_scn: 99,
            snapshot_scn: 50,
            snapshot_completed: true,
            ..Default::default()
        };
        p.commits.insert(1, (120, "0400070053020000".into()));
        p.tx = Some(("0400070053020000".into(), 3));
        let j = p.to_json();
        assert_eq!(j["commit_scn"], json!("120:1:0400070053020000"));
        assert_eq!(j["txId"], json!("0400070053020000"));
        let q = Position::from_json(&j).unwrap();
        assert_eq!(q.resume_scn, 99);
        assert!(q.emitted(1, 120, "0400070053020000"));
        assert!(q.emitted(1, 119, "X"));
        assert!(q.emitted(1, 40, "X")); // in the snapshot
        // RFC 0304: a running incremental snapshot survives a restart.
        let mut r = q.clone();
        r.incremental = Some(crate::incremental::Incremental {
            correlation: "sig-1".into(),
            tables: vec!["FREEPDB1.APP.T".into()],
            last_key: Some(vec!["200".into()]),
            max_key: Some(vec!["350".into()]),
        });
        let j2 = r.to_json();
        assert_eq!(j2["ekos_incremental"]["last_key"], json!(["200"]));
        assert_eq!(Position::from_json(&j2).unwrap().incremental, r.incremental);
        assert!(q.to_json().get("ekos_incremental").is_none());
        assert!(!q.emitted(1, 120, "OTHER"));
        assert!(!q.emitted(1, 121, "X"));
        assert!(!q.emitted(2, 100, "X"));
        // Debezium's own offset reads too.
        let d = Position::from_json(&json!({"commit_scn":"2294989:1:0400070053020000","txSeq":1,"txId":"090007009a020000","snapshot_scn":"2294843","scn":"2294959"})).unwrap();
        assert_eq!((d.resume_scn, d.snapshot_scn), (2294959, 2294843));
        assert!(d.snapshot_completed);
    }
}
