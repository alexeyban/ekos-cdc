//! The snapshot and the binlog stream (EKOS RFC 0306 §5).

use crate::history::History;
use crate::offset::Position;
use crate::types::{self, Kind};
use crate::{Flavor, MySqlConfig, SnapshotMode, schema_change};
use anyhow::{Context, Result, anyhow, bail};
use cdc_core::envelope::{
    Change, Column, EnvelopeBuilder, Op, OutRecord, Prepared, TableDef as CdcTable, TableId, now,
};
use cdc_core::filters::Filters;
use cdc_runtime::metrics::Metrics;
use cdc_runtime::pipeline::SourceMsg;
use ekos_ddl_replay::{ChangeKind, ServerDefaults, TableDef, TableId as ModelId};
use mysql::binlog::events::{EventData, RowsEventData, TableMapEvent};
use mysql::prelude::Queryable;
use mysql::{BinlogRequest, Value as MyValue};
use regex::Regex;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc::Sender;

/// Records per message inside a large transaction (the pipeline's unit of flow control).
const CHUNK: usize = 1024;

/// One statement of the snapshot's structure: its text, database, table and `tableChanges` entries.
type Statement = (String, Option<String>, Option<String>, Vec<Json>);

/// A table prepared for conversion.
struct Compiled {
    prepared: Prepared,
    /// Per emitted column: its kind and its index in the model's columns.
    cols: Vec<(Kind, usize)>,
    table: TableDef,
}

/// The transaction being read.
struct Tx {
    gtid: Option<String>,
    /// Inside `BEGIN` … `COMMIT` (MariaDB: a GTID event that does not stand alone).
    in_tx: bool,
    start_pos: u64,
    commit_us: i64,
    thread: Option<u32>,
    /// Binlog events read since its GTID event (`BEGIN` and table maps count).
    events: u64,
    records: Vec<OutRecord>,
}

pub struct Connector {
    cfg: MySqlConfig,
    filters: Filters,
    hist: History,
    tx: Sender<SourceMsg>,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
    env: EnvelopeBuilder,
    compiled: HashMap<ModelId, Arc<Compiled>>,
    include: Vec<Regex>,
}

/// A GTID set, `uuid:1-5:7,uuid2:1-3`, kept as intervals per source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GtidSet(BTreeMap<String, Vec<(u64, u64)>>);

impl GtidSet {
    pub fn parse(s: &str) -> GtidSet {
        let mut out = GtidSet::default();
        for part in s.split(',').map(|p| p.trim()).filter(|p| !p.is_empty()) {
            let mut it = part.split(':');
            let Some(uuid) = it.next() else { continue };
            if !part.contains(':') {
                // MariaDB: `domain-server-seq`.
                out.0.insert(part.to_string(), vec![]);
                continue;
            }
            let v = out.0.entry(uuid.trim().to_ascii_lowercase()).or_default();
            for iv in it {
                let (a, b) = iv.split_once('-').unwrap_or((iv, iv));
                if let (Ok(a), Ok(b)) = (a.trim().parse(), b.trim().parse()) {
                    v.push((a, b));
                }
            }
        }
        out
    }

    pub fn add(&mut self, gtid: &str) {
        let Some((uuid, gno)) = gtid.rsplit_once(':') else {
            return;
        };
        let Ok(g) = gno.parse::<u64>() else { return };
        let v = self.0.entry(uuid.to_ascii_lowercase()).or_default();
        v.push((g, g));
        v.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(v.len());
        for &(a, b) in v.iter() {
            match merged.last_mut() {
                Some(l) if a <= l.1 + 1 => l.1 = l.1.max(b),
                _ => merged.push((a, b)),
            }
        }
        *v = merged;
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// MariaDB's position: per replication domain, the last GTID (`domain-server-seq`). Kept in the
    /// same map, keyed by domain, the whole GTID as the "source".
    pub fn add_mariadb(&mut self, gtid: &str) {
        let domain = gtid.split('-').next().unwrap_or("0").to_string();
        self.0
            .retain(|k, _| k.split('-').next() != Some(domain.as_str()));
        self.0.insert(gtid.to_string(), vec![]);
    }
}

impl std::fmt::Display for GtidSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts: Vec<String> = self
            .0
            .iter()
            .map(|(u, ivs)| {
                let ivs: Vec<String> = ivs
                    .iter()
                    .map(|(a, b)| {
                        if a == b {
                            a.to_string()
                        } else {
                            format!("{a}-{b}")
                        }
                    })
                    .collect();
                if ivs.is_empty() {
                    // MariaDB: the GTID itself.
                    u.clone()
                } else {
                    format!("{u}:{}", ivs.join(":"))
                }
            })
            .collect();
        write!(f, "{}", parts.join(","))
    }
}

fn uuid(sid: &[u8; 16]) -> String {
    let h: String = sid.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// The current binlog file, position and executed GTID set.
fn binlog_status(c: &mut mysql::Conn) -> Result<(String, u64, String)> {
    for q in [
        "SHOW BINARY LOG STATUS",
        "SHOW MASTER STATUS",
        "SHOW BINLOG STATUS",
    ] {
        if let Ok(Some(row)) = c.query_first::<mysql::Row, _>(q) {
            let file: String = row.get(0).context("binlog file")?;
            let pos: u64 = row.get(1).context("binlog position")?;
            let gtids: String = row
                .get_opt::<String, usize>(4)
                .and_then(Result::ok)
                .unwrap_or_default();
            let mut gtids: String = gtids.split_whitespace().collect();
            if gtids.is_empty() {
                // MariaDB keeps its position in a variable.
                if let Ok(Some(g)) = c.query_first::<Option<String>, _>("SELECT @@gtid_binlog_pos")
                {
                    gtids = g.unwrap_or_default();
                }
            }
            return Ok((file, pos, gtids));
        }
    }
    bail!(
        "the binlog is off or unreadable: SHOW BINARY LOG STATUS returned nothing (log_bin must be ON and the \
         user needs REPLICATION CLIENT)"
    )
}

fn variable(c: &mut mysql::Conn, name: &str) -> Result<Option<String>> {
    let r: Option<(String, String)> = c.query_first(format!("SHOW VARIABLES LIKE '{name}'"))?;
    Ok(r.map(|r| r.1))
}

/// The server's defaults for the table model.
fn server_defaults(c: &mut mysql::Conn, flavor: Flavor) -> Result<ServerDefaults> {
    let mut d = match flavor {
        Flavor::MySql => ServerDefaults::mysql8(),
        Flavor::MariaDb => ServerDefaults::mariadb11(),
    };
    if let Some(cs) = variable(c, "character_set_server")? {
        d.charset = cs;
    }
    if let Some(co) = variable(c, "collation_server")? {
        d.collation = co;
    }
    if let Some(l) = variable(c, "lower_case_table_names")? {
        d.lower_case_table_names = l.parse().unwrap_or(0);
    }
    Ok(d)
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

impl Connector {
    pub fn new(
        cfg: MySqlConfig,
        filters: Filters,
        history: Box<dyn cdc_state::SchemaHistoryStore>,
        tx: Sender<SourceMsg>,
        metrics: Arc<Metrics>,
        stop: Arc<AtomicBool>,
    ) -> Result<Self> {
        let env = crate::envelope_builder(&cfg);
        let include = cfg
            .table_include_list
            .iter()
            .filter_map(|p| Regex::new(&format!("(?i)^(?:{p})$")).ok())
            .collect();
        let defaults = match cfg.flavor {
            Flavor::MySql => ServerDefaults::mysql8(),
            Flavor::MariaDb => ServerDefaults::mariadb11(),
        };
        Ok(Connector {
            cfg,
            filters,
            hist: History::new(history, defaults),
            tx,
            metrics,
            stop,
            env,
            compiled: HashMap::new(),
            include,
        })
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    fn send(&self, m: SourceMsg) -> Result<()> {
        self.tx
            .blocking_send(m)
            .map_err(|_| anyhow!("pipeline closed"))
    }

    fn captured(&self, db: &str, table: &str) -> bool {
        self.filters.table(db, table)
    }

    pub fn run(&mut self, offset: Option<Json>) -> Result<()> {
        let stored = offset.as_ref().map(Position::from_json).transpose()?;
        let mode = self.cfg.snapshot_mode;
        let start = match stored {
            Some(p) if !p.snapshot_running && mode != SnapshotMode::Always => {
                self.restore(&p)?;
                p
            }
            _ => {
                let data = matches!(
                    mode,
                    SnapshotMode::Initial
                        | SnapshotMode::InitialOnly
                        | SnapshotMode::WhenNeeded
                        | SnapshotMode::Always
                );
                let emit = mode != SnapshotMode::Never;
                let p = self.snapshot(data, emit)?;
                if mode == SnapshotMode::InitialOnly {
                    self.send(SourceMsg::Done)?;
                    return Ok(());
                }
                p
            }
        };
        if self.stopped() {
            return Ok(());
        }
        self.stream(start)
    }

    /// The model at a stored offset: from the schema history, or — with no history (an offset imported
    /// from Debezium) — from the server's current structure.
    fn restore(&mut self, p: &Position) -> Result<()> {
        if self.hist.restore(&p.file, p.pos)? {
            return Ok(());
        }
        tracing::warn!(
            "no schema history for the stored offset: reading the current table structure (correct only if \
             no DDL ran on captured tables since that position)"
        );
        let mut c = self.cfg.endpoint.connect()?;
        let defaults = server_defaults(&mut c, self.cfg.flavor)?;
        self.hist.reset(&p.file, p.pos, defaults)?;
        let tables = self.captured_tables(&mut c)?;
        self.read_structure(&mut c, &tables, &p.file, p.pos, None)?;
        Ok(())
    }

    /// Captured base tables, `(database, table)`, sorted.
    fn captured_tables(&self, c: &mut mysql::Conn) -> Result<Vec<(String, String)>> {
        let all: Vec<(String, String)> = c.query(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' \
             AND TABLE_SCHEMA NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema') \
             ORDER BY TABLE_SCHEMA, TABLE_NAME",
        )?;
        Ok(all
            .into_iter()
            .filter(|(d, t)| self.captured(d, t))
            .collect())
    }

    /// Reads the structure of `tables` into the history, and with `emit` the snapshot's schema-change
    /// records as Debezium writes them: the server's character set, `DROP TABLE` per table, then per
    /// database `DROP DATABASE`, `CREATE DATABASE`, `USE` and each table's `SHOW CREATE TABLE`.
    fn read_structure(
        &mut self,
        c: &mut mysql::Conn,
        tables: &[(String, String)],
        file: &str,
        pos: u64,
        emit: Option<&mut Vec<OutRecord>>,
    ) -> Result<()> {
        let mut dbs: Vec<&str> = tables.iter().map(|(d, _)| d.as_str()).collect();
        dbs.dedup();
        let mut stmts: Vec<Statement> = vec![];
        let d = self.hist.model.defaults().clone();
        stmts.push((
            format!(
                "SET character_set_server={}, collation_server={}",
                d.charset, d.collation
            ),
            None,
            None,
            vec![],
        ));
        for (db, t) in tables {
            stmts.push((
                format!("DROP TABLE IF EXISTS {}.{}", quote(db), quote(t)),
                Some(db.clone()),
                Some(t.clone()),
                vec![schema_change::change("DROP", db, t, None, self.cfg.flavor)],
            ));
        }
        for db in dbs {
            let (cs, co): (String, String) = c
                .exec_first(
                    "SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA \
                     WHERE SCHEMA_NAME = ?",
                    (db,),
                )?
                .with_context(|| format!("database `{db}`"))?;
            stmts.push((
                format!("DROP DATABASE IF EXISTS {}", quote(db)),
                Some(db.into()),
                None,
                vec![],
            ));
            stmts.push((
                format!("CREATE DATABASE {} CHARSET {cs} COLLATE {co}", quote(db)),
                Some(db.into()),
                None,
                vec![],
            ));
            stmts.push((format!("USE {}", quote(db)), Some(db.into()), None, vec![]));
            for (_, t) in tables.iter().filter(|(d, _)| d == db) {
                let (_, text): (String, String) = c
                    .query_first(format!("SHOW CREATE TABLE {}.{}", quote(db), quote(t)))?
                    .with_context(|| format!("SHOW CREATE TABLE {db}.{t}"))?;
                stmts.push((text, Some(db.into()), Some(t.clone()), vec![]));
            }
        }
        let mut out = vec![];
        for (ddl, db, table, mut changes) in stmts {
            if ddl.starts_with("USE ") || ddl.starts_with("SET ") {
                // Not table structure; the history needs neither.
            } else {
                match self.hist.apply(file, pos, db.as_deref(), &ddl)? {
                    Ok(ch) => {
                        for ch in ch.iter().filter(|c| c.kind == ChangeKind::Created) {
                            changes.push(schema_change::change(
                                "CREATE",
                                &ch.id.database,
                                &ch.id.table,
                                ch.after.as_ref(),
                                self.cfg.flavor,
                            ));
                        }
                    }
                    Err(e) => bail!("table structure not understood: {e}\n{ddl}"),
                }
            }
            out.push((ddl, db, table, changes));
        }
        self.compiled.clear();
        if let Some(records) = emit
            && self.cfg.include_schema_changes
        {
            for (ddl, db, table, changes) in out {
                let (ms, us, ns) = now();
                let source = self.source(&SourceAt {
                    ts: (ms, us, ns),
                    snapshot: "true",
                    db: db.as_deref().unwrap_or(""),
                    table: table.as_deref(),
                    server_id: 0,
                    gtid: None,
                    file,
                    pos,
                    row: 0,
                    thread: None,
                });
                records.push(schema_change::record(
                    &self.cfg.prefix,
                    self.cfg.flavor.name(),
                    db.as_deref().unwrap_or(""),
                    &ddl,
                    changes,
                    source,
                    now().0,
                    self.env.headers(),
                    self.cfg.schemas_enable,
                ));
            }
        }
        Ok(())
    }

    fn source(&self, a: &SourceAt<'_>) -> Json {
        json!({
            "version": cdc_core::DEBEZIUM_VERSION, "connector": self.cfg.flavor.name(),
            "name": self.cfg.prefix, "ts_ms": a.ts.0, "snapshot": a.snapshot, "db": a.db,
            "sequence": null, "ts_us": a.ts.1, "ts_ns": a.ts.2, "table": a.table,
            "server_id": a.server_id, "gtid": a.gtid, "file": a.file, "pos": a.pos, "row": a.row,
            "thread": a.thread, "query": null,
        })
    }

    fn compiled(&mut self, id: &ModelId) -> Result<Arc<Compiled>> {
        if let Some(c) = self.compiled.get(id) {
            return Ok(c.clone());
        }
        if self.hist.model.is_unknown(id) {
            bail!(
                "table {id}: a DDL statement on it was not understood, so its rows cannot be decoded (take a \
                 new snapshot)"
            );
        }
        let table = self
            .hist
            .model
            .table(id)
            .cloned()
            .with_context(|| format!("table {id} is not in the table model"))?;
        let mut columns = vec![];
        let mut cols = vec![];
        for (i, c) in table.columns.iter().enumerate() {
            if !self.filters.column(&id.database, &id.table, &c.name) {
                continue;
            }
            let Some(k) = types::kind(c) else {
                tracing::warn!(table = %id, column = %c.name, data_type = %c.data_type, "column type not supported; column skipped");
                continue;
            };
            columns.push(Column {
                name: c.name.clone(),
                schema: types::schema(c, k, &self.cfg.modes),
            });
            cols.push((k, i));
        }
        let key = match self.cfg.key_columns.for_table(&id.database, &id.table) {
            Some(k) => k.to_vec(),
            None => table.primary_key.clone(),
        };
        let def = CdcTable {
            id: TableId::new(&id.database, &id.database, &id.table),
            columns,
            key,
        };
        let compiled = Arc::new(Compiled {
            prepared: self.env.prepare(&def),
            cols,
            table,
        });
        self.compiled.insert(id.clone(), compiled.clone());
        Ok(compiled)
    }

    /// The order tables are read in: by the first `table.include.list` entry that names them, then name.
    fn read_order(&self, tables: &mut [(String, String)]) {
        tables.sort_by_key(|(d, t)| {
            let s = format!("{d}.{t}");
            (
                self.include
                    .iter()
                    .position(|r| r.is_match(&s))
                    .unwrap_or(usize::MAX),
                d.clone(),
                t.clone(),
            )
        });
    }

    /// The snapshot (RFC 0306 §5): a global read lock just long enough to start a consistent-snapshot
    /// transaction and read the binlog position and the structure, then each table's rows.
    fn snapshot(&mut self, data: bool, emit: bool) -> Result<Position> {
        self.metrics.snapshot_running.store(true, Ordering::Relaxed);
        let mut c = self.cfg.endpoint.connect()?;
        let defaults = server_defaults(&mut c, self.cfg.flavor)?;
        let locked = match c.query_drop("FLUSH TABLES WITH READ LOCK") {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(error = %e, "FLUSH TABLES WITH READ LOCK refused (RELOAD missing?): snapshot without a global lock");
                false
            }
        };
        c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
        c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")?;
        let (file, pos, gtids) = binlog_status(&mut c)?;
        let mut tables = self.captured_tables(&mut c)?;
        self.hist.reset(&file, pos, defaults)?;
        let mut records = vec![];
        self.read_structure(&mut c, &tables, &file, pos, emit.then_some(&mut records))?;
        if locked {
            c.query_drop("UNLOCK TABLES")?;
        }
        let snap_ms = (now().0 / 1000) * 1000;
        let mut position = Position {
            file: file.clone(),
            pos,
            gtids: (!gtids.is_empty()).then_some(gtids),
            ts_sec: snap_ms / 1000,
            snapshot_running: true,
            ..Default::default()
        };
        if data {
            self.read_order(&mut tables);
            // One row of lookahead: a row's marker depends on what follows it (RFC 0301 markers:
            // `last` > `first` > `last_in_data_collection` > `first_in_data_collection` > `true`).
            let mut pending: Option<Pending> = None;
            let mut first = true;
            for (ti, (db, t)) in tables.iter().enumerate() {
                if self.stopped() {
                    return Ok(position);
                }
                let id = ModelId::new(db, t);
                let comp = self.compiled(&id)?;
                let cols: Vec<String> = comp
                    .cols
                    .iter()
                    .map(|(_, i)| quote(&comp.table.columns[*i].name))
                    .collect();
                let q = format!(
                    "SELECT {} FROM {}.{}",
                    if cols.is_empty() {
                        "1".into()
                    } else {
                        cols.join(", ")
                    },
                    quote(db),
                    quote(t)
                );
                let mut rows = c.query_iter(q)?;
                let mut first_of_table = true;
                for row in rows.by_ref() {
                    let vals: Vec<MyValue> = row?.unwrap();
                    let mut after = Vec::with_capacity(comp.cols.len());
                    for (j, (k, ci)) in comp.cols.iter().enumerate() {
                        let col = &comp.table.columns[*ci];
                        after.push(
                            types::from_cell(col, *k, &self.cfg.modes, &vals[j])
                                .with_context(|| format!("{db}.{t}.{}", col.name))?,
                        );
                    }
                    if let Some(p) = pending.take() {
                        let marker = if first {
                            "first"
                        } else if p.table != ti {
                            "last_in_data_collection"
                        } else if p.first_of_table {
                            "first_in_data_collection"
                        } else {
                            "true"
                        };
                        first = false;
                        self.snapshot_record(
                            &p.comp,
                            p.after,
                            marker,
                            snap_ms,
                            &position,
                            &mut records,
                        );
                    }
                    pending = Some(Pending {
                        comp: comp.clone(),
                        after,
                        table: ti,
                        first_of_table,
                    });
                    first_of_table = false;
                    self.metrics.rows_scanned.fetch_add(1, Ordering::Relaxed);
                    if records.len() >= CHUNK {
                        self.send(SourceMsg::Records {
                            records: std::mem::take(&mut records),
                            offset: Some(position.to_json()),
                        })?;
                    }
                }
            }
            match pending.take() {
                Some(p) => {
                    self.snapshot_record(&p.comp, p.after, "last", snap_ms, &position, &mut records)
                }
                None => mark_last(&mut records),
            }
        } else {
            mark_last(&mut records);
        }
        let _ = c.query_drop("COMMIT");
        position.snapshot_running = false;
        self.send(SourceMsg::Records {
            records,
            offset: Some(position.to_json()),
        })?;
        self.metrics
            .snapshot_running
            .store(false, Ordering::Relaxed);
        self.metrics
            .snapshot_completed
            .store(true, Ordering::Relaxed);
        Ok(position)
    }

    fn snapshot_record(
        &self,
        comp: &Compiled,
        after: Vec<Json>,
        marker: &str,
        snap_ms: i64,
        p: &Position,
        out: &mut Vec<OutRecord>,
    ) {
        let id = &comp.prepared.def.id;
        let source = self.source(&SourceAt {
            ts: (snap_ms, snap_ms * 1000, snap_ms * 1_000_000),
            snapshot: marker,
            db: &id.db,
            table: Some(&id.table),
            server_id: 0,
            gtid: None,
            file: &p.file,
            pos: p.pos,
            row: 0,
            thread: None,
        });
        let ch = Change {
            table: id.clone(),
            op: Op::Read,
            before: None,
            after: Some(after),
            source,
        };
        out.extend(self.env.build_prepared(&comp.prepared, &ch, now()));
    }

    /// Reads the binlog from `start` until stopped.
    fn stream(&mut self, start: Position) -> Result<()> {
        let mut c = mysql::Conn::new(self.cfg.endpoint.opts())?;
        for q in [
            "SET @master_binlog_checksum = @@global.binlog_checksum",
            "SET @source_binlog_checksum = @@global.binlog_checksum",
            // Heartbeats every second keep a quiet stream checking whether it should stop.
            "SET @master_heartbeat_period = 1000000000",
            "SET @source_heartbeat_period = 1000000000",
            "SET @mariadb_slave_capability = 4",
        ] {
            let _ = c.query_drop(q);
        }
        let req = BinlogRequest::new(self.cfg.server_id)
            .with_filename(start.file.as_bytes().to_vec())
            .with_pos(start.pos);
        let mut stream = c.get_binlog_stream(req)?;
        self.metrics.streaming.store(true, Ordering::Relaxed);
        tracing::info!(file = %start.file, pos = start.pos, "streaming the binlog");
        let mut st = StreamState {
            file: start.file.clone(),
            reported: start.pos,
            format_seen: false,
            gtids: GtidSet::parse(start.gtids.as_deref().unwrap_or("")),
            tx: None,
            maps: HashMap::new(),
            skip: (start.event > 0 || start.row > 0).then_some((start.event, start.row)),
        };
        while !self.stopped() {
            let Some(ev) = stream.next() else { break };
            let ev = ev?;
            self.metrics
                .total_number_of_events_seen
                .fetch_add(1, Ordering::Relaxed);
            self.on_event(&mut st, &ev)?;
        }
        Ok(())
    }

    fn on_event(&mut self, st: &mut StreamState, ev: &mysql::binlog::events::Event) -> Result<()> {
        let h = ev.header();
        let end = h.log_pos() as u64;
        let at = end.saturating_sub(h.event_size() as u64);
        let server_id = h.server_id() as u64;
        let header_us = h.timestamp() as i64 * 1_000_000;
        // A heartbeat (sent after a second without events) names the binlog's current position: on a
        // quiet source, outside a transaction, it is where the offset stands, so a reader waiting for
        // the source's position (lakehouse reconcile) sees it reached.
        if ev.header().event_type_raw() == 0x1b && st.tx.is_none() && end > st.reported {
            st.reported = end;
            let gtids = st.gtids.to_string();
            let p = Position {
                file: st.file.clone(),
                pos: end,
                gtids: (!gtids.is_empty()).then_some(gtids),
                ts_sec: now().0 / 1000,
                ..Default::default()
            };
            return self.send(SourceMsg::Offset(p.to_json()));
        }
        if ev.header().event_type_raw() >= 160 {
            return self.on_mariadb_event(st, ev, at, end, server_id, header_us);
        }
        let Some(data) = ev.read_data()? else {
            return Ok(());
        };
        match data {
            // The artificial rotate event at the stream's start comes before the format description,
            // so its checksum is read as part of the name: it names the file requested anyway.
            EventData::RotateEvent(r) if st.format_seen => {
                st.file = r.name().to_string();
                st.format_seen = false;
                st.reported = 0;
            }
            EventData::FormatDescriptionEvent(_) => st.format_seen = true,
            EventData::GtidEvent(g) => {
                let commit = g.original_commit_timestamp() as i64;
                st.tx = Some(Tx {
                    gtid: Some(format!("{}:{}", uuid(&g.sid()), g.gno())),
                    start_pos: at,
                    commit_us: if commit > 0 { commit } else { header_us },
                    thread: None,
                    in_tx: false,
                    events: 0,
                    records: vec![],
                });
            }
            EventData::AnonymousGtidEvent(g) => {
                let commit = g.0.original_commit_timestamp() as i64;
                st.tx = Some(Tx {
                    gtid: None,
                    start_pos: at,
                    commit_us: if commit > 0 { commit } else { header_us },
                    thread: None,
                    in_tx: false,
                    events: 0,
                    records: vec![],
                });
            }
            EventData::QueryEvent(q) => {
                let sql = q.query();
                let tx = st.tx.get_or_insert_with(|| Tx {
                    gtid: None,
                    start_pos: at,
                    commit_us: header_us,
                    thread: None,
                    in_tx: false,
                    events: 0,
                    records: vec![],
                });
                if sql == "BEGIN" {
                    tx.thread = Some(q.thread_id());
                    tx.in_tx = true;
                    tx.events += 1;
                } else if sql == "COMMIT" {
                    self.commit(st, end, server_id)?;
                } else if sql == "ROLLBACK" {
                    // A non-transactional engine's statement rolled back: nothing of it reached the log.
                    st.tx = None;
                } else if tx.in_tx {
                    // Inside a transaction: SAVEPOINT, ROLLBACK TO and the like. DDL never is (it
                    // commits implicitly and has its own GTID).
                    tx.events += 1;
                } else {
                    let schema = q.schema().to_string();
                    self.on_ddl(st, &schema, &sql, at, server_id)?;
                    self.commit(st, end, server_id)?;
                }
            }
            EventData::TableMapEvent(t) => {
                if let Some(tx) = st.tx.as_mut() {
                    tx.events += 1;
                }
                st.maps.insert(t.table_id(), t.into_owned());
            }
            EventData::RowsEvent(r) => {
                self.on_rows(st, &r, at, server_id)?;
                if let Some(tx) = st.tx.as_mut() {
                    tx.events += 1;
                }
            }
            EventData::XidEvent(_) => self.commit(st, end, server_id)?,
            EventData::TransactionPayloadEvent(_) => bail!(
                "a compressed transaction (binlog_transaction_compression=ON) is not supported yet"
            ),
            _ => {}
        }
        Ok(())
    }

    /// MariaDB's own events (EKOS RFC 0306 §6): its GTID event starts a transaction.
    fn on_mariadb_event(
        &mut self,
        st: &mut StreamState,
        ev: &mysql::binlog::events::Event,
        at: u64,
        _end: u64,
        server_id: u64,
        header_us: i64,
    ) -> Result<()> {
        // 162: GTID_EVENT — seq_no (8), domain_id (4), flags (1).
        if ev.header().event_type_raw() == 162 {
            let d = ev.data();
            let seq = u64::from_le_bytes(d.get(0..8).context("MariaDB GTID")?.try_into()?);
            let domain = u32::from_le_bytes(d.get(8..12).context("MariaDB GTID")?.try_into()?);
            st.tx = Some(Tx {
                gtid: Some(format!("{domain}-{server_id}-{seq}")),
                start_pos: at,
                commit_us: header_us,
                thread: None,
                in_tx: d.get(12).is_some_and(|f| f & 1 == 0),
                events: 1,
                records: vec![],
            });
        }
        Ok(())
    }

    fn on_rows(
        &mut self,
        st: &mut StreamState,
        r: &RowsEventData<'_>,
        at: u64,
        server_id: u64,
    ) -> Result<()> {
        let Some(tme) = st.maps.get(&r.table_id()) else {
            bail!(
                "a rows event for table id {} without its table map",
                r.table_id()
            );
        };
        let tme: TableMapEvent<'static> = tme.clone();
        let (db, table) = (
            tme.database_name().to_string(),
            tme.table_name().to_string(),
        );
        if !self.captured(&db, &table) {
            return Ok(());
        }
        let op = match r {
            RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => Op::Create,
            RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => Op::Update,
            RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => Op::Delete,
            RowsEventData::PartialUpdateRowsEvent(_) => bail!(
                "a partial JSON update (binlog_row_value_options=PARTIAL_JSON) is not supported"
            ),
        };
        let skip_op = self.filters.skips(op.code());
        let comp = self.compiled(&ModelId::new(&db, &table))?;
        let tx = st
            .tx
            .as_ref()
            .context("a rows event outside a transaction")?;
        let k = tx.events;
        let (gtid, commit_us, thread, start_pos) =
            (tx.gtid.clone(), tx.commit_us, tx.thread, tx.start_pos);
        let gtids_before = st.gtids.to_string();
        for (i, row) in r.rows(&tme).enumerate() {
            let (before, after) = row?;
            if let Some((se, sr)) = st.skip
                && (k < se || (k == se && (i as u64) < sr))
            {
                continue;
            }
            if skip_op {
                continue;
            }
            let conv = |row: &Option<mysql::binlog::row::BinlogRow>| -> Result<Option<Vec<Json>>> {
                let Some(row) = row else { return Ok(None) };
                let mut out = Vec::with_capacity(comp.cols.len());
                for (kind, ci) in &comp.cols {
                    let col = &comp.table.columns[*ci];
                    out.push(match row.as_ref(*ci) {
                        Some(v) => types::from_binlog(col, *kind, &self.cfg.modes, v)
                            .with_context(|| format!("{db}.{table}.{}", col.name))?,
                        None => Json::Null,
                    });
                }
                Ok(Some(out))
            };
            let (b, a) = (conv(&before)?, conv(&after)?);
            let ts = (commit_us / 1000, commit_us, commit_us * 1000);
            let source = self.source(&SourceAt {
                ts,
                snapshot: "false",
                db: &db,
                table: Some(&table),
                server_id,
                gtid: gtid.as_deref(),
                file: &st.file,
                // MariaDB's connector gives the transaction's start, MySQL's the rows event's.
                pos: if self.cfg.flavor == Flavor::MariaDb {
                    start_pos
                } else {
                    at
                },
                row: i as u64,
                thread,
            });
            let ch = Change {
                table: comp.prepared.def.id.clone(),
                op,
                before: if op == Op::Create { None } else { b },
                after: if op == Op::Delete { None } else { a },
                source,
            };
            let recs = self.env.build_prepared(&comp.prepared, &ch, now());
            let tx = st.tx.as_mut().expect("checked above");
            tx.records.extend(recs);
            if self.cfg.offset_mid_transaction && tx.records.len() >= CHUNK {
                let p = Position {
                    file: st.file.clone(),
                    pos: start_pos,
                    gtids: (!gtids_before.is_empty()).then(|| gtids_before.clone()),
                    event: k,
                    row: i as u64 + 1,
                    server_id: Some(server_id),
                    ts_sec: commit_us / 1_000_000,
                    snapshot_running: false,
                };
                let records = std::mem::take(&mut tx.records);
                self.send(SourceMsg::Records {
                    records,
                    offset: Some(p.to_json()),
                })?;
            }
        }
        Ok(())
    }

    /// A statement other than `BEGIN` / `COMMIT`: DDL, applied to the model and, for captured tables,
    /// emitted as a schema-change event.
    fn on_ddl(
        &mut self,
        st: &mut StreamState,
        schema: &str,
        sql: &str,
        at: u64,
        server_id: u64,
    ) -> Result<()> {
        let db = (!schema.is_empty()).then_some(schema);
        let mut res = self.hist.apply(&st.file, at, db, sql)?;
        if let Err(ekos_ddl_replay::ReplayError::NeedsCatalog { id }) = &res {
            // `CREATE TABLE … SELECT`: the structure is the server's.
            let mut c = self.cfg.endpoint.connect()?;
            let text: Option<(String, String)> = c.query_first(format!(
                "SHOW CREATE TABLE {}.{}",
                quote(&id.database),
                quote(&id.table)
            ))?;
            if let Some((_, text)) = text {
                res = self.hist.apply(&st.file, at, Some(&id.database), &text)?;
            }
        }
        let changes = match res {
            Ok(ch) => ch,
            Err(e) => {
                tracing::warn!(error = %e, ddl = sql, "DDL statement not understood");
                return Ok(());
            }
        };
        for ch in &changes {
            self.compiled.remove(&ch.id);
            if let Some(b) = &ch.before {
                self.compiled.remove(&b.id);
            }
        }
        let captured: Vec<_> = changes
            .iter()
            .filter(|ch| self.captured(&ch.id.database, &ch.id.table))
            .collect();
        if captured.is_empty() || !self.cfg.include_schema_changes {
            return Ok(());
        }
        let first = &captured[0].id;
        let entries: Vec<Json> = captured
            .iter()
            .map(|ch| match ch.kind {
                ChangeKind::Created => schema_change::change(
                    "CREATE",
                    &ch.id.database,
                    &ch.id.table,
                    ch.after.as_ref(),
                    self.cfg.flavor,
                ),
                ChangeKind::Dropped => schema_change::change(
                    "DROP",
                    &ch.id.database,
                    &ch.id.table,
                    None,
                    self.cfg.flavor,
                ),
                ChangeKind::Altered | ChangeKind::Renamed => schema_change::change(
                    "ALTER",
                    &ch.id.database,
                    &ch.id.table,
                    ch.after.as_ref(),
                    self.cfg.flavor,
                ),
            })
            .collect();
        let tx = st.tx.as_ref();
        let commit_ms = tx.map(|t| t.commit_us).unwrap_or(0) / 1000;
        let gtid = tx.and_then(|t| t.gtid.clone());
        let source = self.source(&SourceAt {
            ts: (commit_ms, commit_ms * 1000, commit_ms * 1_000_000),
            snapshot: "false",
            db: &first.database,
            table: Some(&first.table),
            server_id,
            gtid: gtid.as_deref(),
            file: &st.file,
            pos: at,
            row: 0,
            thread: None,
        });
        let rec = schema_change::record(
            &self.cfg.prefix,
            self.cfg.flavor.name(),
            &first.database,
            sql,
            entries,
            source,
            now().0,
            self.env.headers(),
            self.cfg.schemas_enable,
        );
        if let Some(tx) = st.tx.as_mut() {
            tx.records.push(rec);
        }
        Ok(())
    }

    /// The end of a transaction: its records go out with the position after it.
    fn commit(&mut self, st: &mut StreamState, end: u64, server_id: u64) -> Result<()> {
        let Some(tx) = st.tx.take() else {
            return Ok(());
        };
        if let Some(g) = &tx.gtid {
            match self.cfg.flavor {
                Flavor::MySql => st.gtids.add(g),
                Flavor::MariaDb => st.gtids.add_mariadb(g),
            }
        }
        st.skip = None;
        st.reported = end;
        let gtids = st.gtids.to_string();
        let p = Position {
            file: st.file.clone(),
            pos: end,
            gtids: (!gtids.is_empty()).then_some(gtids),
            event: 0,
            row: 0,
            server_id: Some(server_id),
            ts_sec: tx.commit_us / 1_000_000,
            snapshot_running: false,
        };
        self.metrics
            .number_of_committed_transactions
            .fetch_add(1, Ordering::Relaxed);
        let lag = (now().0 - tx.commit_us / 1000).max(0) as u64;
        self.metrics
            .milliseconds_behind_source
            .store(lag, Ordering::Relaxed);
        let msg = if tx.records.is_empty() {
            SourceMsg::Offset(p.to_json())
        } else {
            SourceMsg::Records {
                records: tx.records,
                offset: Some(p.to_json()),
            }
        };
        self.send(msg)
    }
}

struct Pending {
    comp: Arc<Compiled>,
    after: Vec<Json>,
    table: usize,
    first_of_table: bool,
}

struct StreamState {
    file: String,
    /// The last position sent as an offset.
    reported: u64,
    /// A format description event was read since the last rotate.
    format_seen: bool,
    gtids: GtidSet,
    tx: Option<Tx>,
    maps: HashMap<u64, TableMapEvent<'static>>,
    /// From a mid-transaction offset: events and rows of the first transaction already delivered.
    skip: Option<(u64, u64)>,
}

struct SourceAt<'a> {
    ts: (i64, i64, i64),
    snapshot: &'a str,
    db: &'a str,
    table: Option<&'a str>,
    server_id: u64,
    gtid: Option<&'a str>,
    file: &'a str,
    pos: u64,
    row: u64,
    thread: Option<u32>,
}

/// With no data rows, the snapshot's last schema-change record carries `last`.
fn mark_last(records: &mut [OutRecord]) {
    if let Some(v) = records.last_mut().and_then(|r| r.value.as_mut()) {
        let p = if v.get("payload").is_some() {
            &mut v["payload"]
        } else {
            v
        };
        p["source"]["snapshot"] = json!("last");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gtid_sets_merge() {
        let mut s = GtidSet::parse("4794f9b9-fa65-11f1-a355-9aa212175a6a:1-192");
        s.add("4794f9b9-fa65-11f1-a355-9aa212175a6a:193");
        s.add("4794f9b9-fa65-11f1-a355-9aa212175a6a:195");
        assert_eq!(
            s.to_string(),
            "4794f9b9-fa65-11f1-a355-9aa212175a6a:1-193:195"
        );
    }
}
