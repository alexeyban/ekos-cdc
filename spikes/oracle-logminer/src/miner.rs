//! The LogMiner session loop. Synchronous (the `oracle` crate is blocking): it runs on its own
//! thread and hands rows to the async side over a bounded channel.
//!
//! One window: flush LGWR (update + commit the flush table), read the current SCN, pick the
//! archived and online logs that cover `(lo, hi]`, `ADD_LOGFILE` each, `START_LOGMNR` with the
//! online catalog, select the rows of `V$LOGMNR_CONTENTS` in the window, `END_LOGMNR`.

use anyhow::{Context, Result};
use oracle::Connection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

/// One row of `V$LOGMNR_CONTENTS`, as the spike reads it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    pub scn: u64,
    pub start_scn: Option<u64>,
    pub commit_scn: Option<u64>,
    pub ts: String,
    pub op_code: i32,
    pub operation: String,
    pub xid: String,
    pub owner: Option<String>,
    pub table: Option<String>,
    pub row_id: Option<String>,
    pub rs_id: Option<String>,
    pub ssn: Option<i64>,
    pub thread: i32,
    pub rollback: i32,
    pub csf: i32,
    pub username: Option<String>,
    pub sql_redo: Option<String>,
    pub con: Option<String>,
}

pub enum Msg {
    Row(Row),
    /// Every row with SCN <= hi has been sent.
    WindowEnd {
        lo: u64,
        hi: u64,
        rows: usize,
        timings: Timings,
    },
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct Timings {
    pub flush_ms: f64,
    pub logs_ms: f64,
    pub start_ms: f64,
    pub query_ms: f64,
    pub end_ms: f64,
    pub total_ms: f64,
    pub logs: usize,
}

pub struct Config {
    pub connect: String,
    pub user: String,
    pub password: String,
    pub pdb: String,
    pub owners: Vec<String>,
    pub window: u64,
    pub fetch_array: u32,
    pub poll: Duration,
    /// Stop after this SCN has been mined (for bounded runs); `None` runs until killed.
    pub until: Option<u64>,
}

pub fn connect(c: &Config) -> Result<Connection> {
    let conn = Connection::connect(&c.user, &c.password, &c.connect)
        .with_context(|| format!("connect {}@{}", c.user, c.connect))?;
    // SQL_REDO renders dates and timestamps with the mining session's NLS formats.
    conn.execute(
        "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS' \
         NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9' \
         NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM' \
         NLS_NUMERIC_CHARACTERS = '.,'",
        &[],
    )?;
    Ok(conn)
}

pub fn current_scn(conn: &Connection) -> Result<u64> {
    let s: String = conn.query_row_as("SELECT TO_CHAR(current_scn) FROM v$database", &[])?;
    Ok(s.parse()?)
}

/// Forces LGWR to write the redo buffer: a commit makes LGWR flush everything before it.
/// Without this, redo for SCNs below the current SCN can still be in memory and a window that
/// ends there would miss it.
pub fn flush(conn: &Connection) -> Result<()> {
    conn.execute(
        "UPDATE log_mining_flush SET last_scn = (SELECT current_scn FROM v$database)",
        &[],
    )?;
    conn.commit()?;
    Ok(())
}

/// Files covering (lo, hi]: archived copies where they exist, online members otherwise.
pub fn logs_for(conn: &Connection, lo: u64, hi: u64) -> Result<Vec<String>> {
    // (thread, sequence) -> file name; archived logs win over online ones.
    let mut chosen: BTreeMap<(i64, i64), String> = BTreeMap::new();
    let lo_s = lo.to_string();
    let hi_s = hi.to_string();
    let arch = conn.query(
        "SELECT thread#, sequence#, name FROM v$archived_log \
         WHERE name IS NOT NULL AND status = 'A' AND deleted = 'NO' AND dest_id = 1 \
           AND next_change# > TO_NUMBER(:1) AND first_change# <= TO_NUMBER(:2)",
        &[&lo_s, &hi_s],
    )?;
    for r in arch {
        let r = r?;
        chosen.insert((r.get(0)?, r.get(1)?), r.get(2)?);
    }
    let online = conn.query(
        "SELECT l.thread#, l.sequence#, MIN(f.member) FROM v$log l JOIN v$logfile f ON f.group# = l.group# \
         WHERE l.next_change# > TO_NUMBER(:1) AND l.first_change# <= TO_NUMBER(:2) \
         GROUP BY l.thread#, l.sequence#",
        &[&lo_s, &hi_s],
    )?;
    for r in online {
        let r = r?;
        chosen.entry((r.get(0)?, r.get(1)?)).or_insert(r.get(2)?);
    }
    Ok(chosen.into_values().collect())
}

const CONTENTS: &str = "SELECT TO_CHAR(scn), TO_CHAR(start_scn), TO_CHAR(commit_scn), \
    TO_CHAR(timestamp, 'YYYY-MM-DD\"T\"HH24:MI:SS'), operation_code, operation, RAWTOHEX(xid), \
    seg_owner, table_name, row_id, rs_id, ssn, thread#, rollback, csf, username, sql_redo, src_con_name \
    FROM v$logmnr_contents \
    WHERE scn > TO_NUMBER(:1) AND scn <= TO_NUMBER(:2) AND src_con_name = :3 \
      AND (operation_code IN (5, 6, 7, 36) \
           OR (operation_code IN (1, 2, 3, 9, 10, 11, 255) AND seg_owner IN (SELECT column_value FROM TABLE(sys.odcivarchar2list(:4, :5, :6)))))";

fn opt_u64(v: Option<String>) -> Result<Option<u64>> {
    Ok(match v {
        Some(s) => Some(s.parse()?),
        None => None,
    })
}

/// Mines one window and sends its rows. Returns the number of rows.
pub fn mine_window(
    conn: &Connection,
    c: &Config,
    lo: u64,
    hi: u64,
    tx: &Sender<Msg>,
    t: &mut Timings,
) -> Result<usize> {
    let t0 = Instant::now();
    let files = logs_for(conn, lo, hi)?;
    t.logs = files.len();
    for (i, f) in files.iter().enumerate() {
        // 1 = DBMS_LOGMNR.NEW (first file), 3 = DBMS_LOGMNR.ADDFILE.
        let opt: i32 = if i == 0 { 1 } else { 3 };
        conn.execute(
            "BEGIN SYS.DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => :2); END;",
            &[f, &opt],
        )
        .with_context(|| format!("ADD_LOGFILE {f}"))?;
    }
    t.logs_ms = ms(t0);
    let t1 = Instant::now();
    let (lo_s, hi_s) = (lo.to_string(), hi.to_string());
    conn.execute(
        "BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => TO_NUMBER(:1), ENDSCN => TO_NUMBER(:2), \
         OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG); END;",
        &[&lo_s, &hi_s],
    )
    .context("START_LOGMNR")?;
    t.start_ms = ms(t1);
    let t2 = Instant::now();
    let mut n = 0;
    let owners: Vec<&str> = (0..3)
        .map(|i| c.owners.get(i).map(String::as_str).unwrap_or(""))
        .collect();
    let result = (|| -> Result<()> {
        let mut st = conn
            .statement(CONTENTS)
            .fetch_array_size(c.fetch_array)
            .prefetch_rows(c.fetch_array)
            .build()?;
        let rows = st.query(&[&lo_s, &hi_s, &c.pdb, &owners[0], &owners[1], &owners[2]])?;
        for r in rows {
            let r = r?;
            let row = Row {
                scn: r.get::<_, String>(0)?.parse()?,
                start_scn: opt_u64(r.get(1)?)?,
                commit_scn: opt_u64(r.get(2)?)?,
                ts: r.get(3)?,
                op_code: r.get(4)?,
                operation: r.get(5)?,
                xid: r.get(6)?,
                owner: r.get(7)?,
                table: r.get(8)?,
                row_id: r.get(9)?,
                rs_id: r.get(10)?,
                ssn: r.get(11)?,
                thread: r.get(12)?,
                rollback: r.get(13)?,
                csf: r.get(14)?,
                username: r.get(15)?,
                sql_redo: r.get(16)?,
                con: r.get(17)?,
            };
            n += 1;
            tx.blocking_send(Msg::Row(row))
                .map_err(|_| anyhow::anyhow!("consumer gone"))?;
        }
        Ok(())
    })();
    t.query_ms = ms(t2);
    let t3 = Instant::now();
    // Always end the session, also after an error.
    let ended = conn.execute("BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;", &[]);
    t.end_ms = ms(t3);
    result?;
    ended.context("END_LOGMNR")?;
    Ok(n)
}

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}

/// The loop: windows of at most `c.window` SCNs from `from` on.
pub fn run(c: Config, from: u64, tx: Sender<Msg>) -> Result<()> {
    let conn = connect(&c)?;
    let mut lo = from;
    loop {
        let t0 = Instant::now();
        let mut t = Timings::default();
        // Read the SCN first, then flush: the flush commit gets an SCN above `cur`, and LGWR writes
        // every redo record before it, so all redo with SCN < cur is on disk. Redo can still be
        // allocated at `cur` itself after the read, so the window stops one below it.
        let cur = current_scn(&conn)?;
        flush(&conn)?;
        t.flush_ms = ms(t0);
        let mut hi = (cur - 1).min(lo + c.window);
        if let Some(u) = c.until {
            hi = hi.min(u);
        }
        if hi <= lo {
            if c.until.is_some_and(|u| lo >= u) {
                return Ok(());
            }
            std::thread::sleep(c.poll);
            continue;
        }
        let rows = mine_window(&conn, &c, lo, hi, &tx, &mut t)?;
        t.total_ms = ms(t0);
        tx.blocking_send(Msg::WindowEnd {
            lo,
            hi,
            rows,
            timings: t,
        })
        .map_err(|_| anyhow::anyhow!("consumer gone"))?;
        lo = hi;
        if c.until.is_some_and(|u| lo >= u) {
            return Ok(());
        }
        // A window that reached the current SCN means we are caught up: wait before the next one.
        if hi == cur - 1 {
            std::thread::sleep(c.poll);
        }
    }
}
