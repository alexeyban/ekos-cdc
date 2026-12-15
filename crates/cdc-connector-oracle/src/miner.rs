//! The LogMiner session (RFC 0302 §3): one window = flush, choose files, `START_LOGMNR`, read
//! `V$LOGMNR_CONTENTS`, `END_LOGMNR`.

use anyhow::{Context, Result, bail};
use oracle::Connection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Instant;

/// One row of `V$LOGMNR_CONTENTS`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    pub scn: u64,
    pub ts_ms: i64,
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
    pub info: Option<String>,
}

pub const OP_INSERT: i32 = 1;
pub const OP_DELETE: i32 = 2;
pub const OP_UPDATE: i32 = 3;
pub const OP_DDL: i32 = 5;
pub const OP_START: i32 = 6;
pub const OP_COMMIT: i32 = 7;
pub const OP_SEL_LOB_LOCATOR: i32 = 9;
pub const OP_LOB_WRITE: i32 = 10;
pub const OP_LOB_TRIM: i32 = 11;
pub const OP_ROLLBACK: i32 = 36;
pub const OP_UNSUPPORTED: i32 = 255;

#[derive(Debug, Default, Clone, Serialize)]
pub struct Timings {
    pub flush_ms: f64,
    pub logs_ms: f64,
    pub start_ms: f64,
    pub query_ms: f64,
    pub end_ms: f64,
    pub logs: usize,
    pub rows: usize,
}

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}

pub fn current_scn(conn: &Connection) -> Result<u64> {
    let s: String = conn.query_row_as("SELECT TO_CHAR(current_scn) FROM v$database", &[])?;
    Ok(s.parse()?)
}

/// Creates the flush table if it is missing (in the capture user's own schema).
pub fn ensure_flush_table(conn: &Connection, table: &str) -> Result<()> {
    let n: i64 = conn.query_row_as(
        "SELECT COUNT(*) FROM user_tables WHERE table_name = :1",
        &[&table.to_uppercase()],
    )?;
    if n == 0 {
        conn.execute(
            &format!("CREATE TABLE {table} (LAST_SCN NUMBER(19,0))"),
            &[],
        )
        .with_context(|| format!("create flush table {table}"))?;
    }
    let rows: i64 = conn.query_row_as(&format!("SELECT COUNT(*) FROM {table}"), &[])?;
    if rows == 0 {
        conn.execute(&format!("INSERT INTO {table} VALUES (0)"), &[])?;
        conn.commit()?;
    }
    Ok(())
}

/// A commit forces LGWR to write every redo record before it.
pub fn flush(conn: &Connection, table: &str) -> Result<()> {
    conn.execute(
        &format!("UPDATE {table} SET LAST_SCN = (SELECT current_scn FROM v$database)"),
        &[],
    )?;
    conn.commit()?;
    Ok(())
}

/// The lowest SCN still readable from an archived or online log.
pub fn oldest_available_scn(conn: &Connection) -> Result<Option<u64>> {
    let s: Option<String> = conn.query_row_as(
        "SELECT TO_CHAR(MIN(first_change#)) FROM (\
           SELECT first_change# FROM v$archived_log WHERE name IS NOT NULL AND status = 'A' AND deleted = 'NO' \
           UNION ALL SELECT first_change# FROM v$log)",
        &[],
    )?;
    Ok(s.map(|x| x.parse()).transpose()?)
}

/// Files covering `(lo, hi]`, archived copies first, one per (thread, sequence).
pub fn logs_for(conn: &Connection, lo: u64, hi: u64, dest: Option<&str>) -> Result<Vec<String>> {
    let mut chosen: BTreeMap<(i64, i64), String> = BTreeMap::new();
    let (lo_s, hi_s) = (lo.to_string(), hi.to_string());
    let dest_filter = match dest {
        Some(_) => {
            "AND dest_id IN (SELECT dest_id FROM v$archive_dest_status WHERE dest_name = :3)"
        }
        None => {
            "AND dest_id = (SELECT MIN(dest_id) FROM v$archived_log a2 WHERE a2.thread# = v$archived_log.thread# AND a2.sequence# = v$archived_log.sequence# AND a2.status = 'A')"
        }
    };
    let sql = format!(
        "SELECT thread#, sequence#, name FROM v$archived_log \
         WHERE name IS NOT NULL AND status = 'A' AND deleted = 'NO' {dest_filter} \
           AND next_change# > TO_NUMBER(:1) AND first_change# <= TO_NUMBER(:2)"
    );
    let rows = match dest {
        Some(d) => conn.query(&sql, &[&lo_s, &hi_s, &d])?,
        None => conn.query(&sql, &[&lo_s, &hi_s])?,
    };
    for r in rows {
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

pub struct Query {
    pub pdb: Option<String>,
    /// DML owners (upper case). `None`: every owner but Oracle's own.
    pub owners: Option<Vec<String>>,
    pub fetch_array: u32,
}

fn contents_sql(q: &Query) -> String {
    let con = if q.pdb.is_some() {
        "AND src_con_name = :3"
    } else {
        ""
    };
    let owners = match &q.owners {
        Some(o) if !o.is_empty() => format!("seg_owner IN ({})", o.iter().map(|x| format!("'{}'", x.replace('\'', "''"))).collect::<Vec<_>>().join(",")),
        _ => "seg_owner NOT IN ('SYS','SYSTEM','AUDSYS','CTXSYS','DBSNMP','GSMADMIN_INTERNAL','LBACSYS','MDSYS','OJVMSYS','OLAPSYS','ORDDATA','ORDSYS','OUTLN','WMSYS','XDB')".into(),
    };
    format!(
        "SELECT TO_CHAR(scn), (CAST(timestamp AS DATE) - DATE '1970-01-01') * 86400000, operation_code, operation, \
                RAWTOHEX(xid), seg_owner, table_name, row_id, rs_id, ssn, thread#, rollback, csf, username, sql_redo, info \
         FROM v$logmnr_contents \
         WHERE scn > TO_NUMBER(:1) AND scn <= TO_NUMBER(:2) {con} \
           AND (operation_code IN (6, 7, 36) \
                OR (operation_code IN (1, 2, 3, 5, 9, 10, 11, 255) AND {owners}))"
    )
}

/// Mines `(lo, hi]` and calls `f` per row in redo order.
pub fn mine_window(
    conn: &Connection,
    q: &Query,
    lo: u64,
    hi: u64,
    dest: Option<&str>,
    t: &mut Timings,
    mut f: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    let t0 = Instant::now();
    let files = logs_for(conn, lo, hi, dest)?;
    if files.is_empty() {
        bail!("no redo or archived log covers SCN {lo}..{hi}");
    }
    t.logs = files.len();
    for (i, file) in files.iter().enumerate() {
        let opt: i32 = if i == 0 { 1 } else { 3 }; // NEW, then ADDFILE
        conn.execute(
            "BEGIN SYS.DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => :2); END;",
            &[file, &opt],
        )
        .with_context(|| format!("ADD_LOGFILE {file}"))?;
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
    let sql = contents_sql(q);
    let result = (|| -> Result<()> {
        let mut st = conn
            .statement(&sql)
            .fetch_array_size(q.fetch_array)
            .prefetch_rows(q.fetch_array)
            .build()?;
        let rows = match &q.pdb {
            Some(p) => st.query(&[&lo_s, &hi_s, p])?,
            None => st.query(&[&lo_s, &hi_s])?,
        };
        for r in rows {
            let r = r?;
            let ts: f64 = r.get(1)?;
            let row = Row {
                scn: r.get::<_, String>(0)?.parse()?,
                ts_ms: ts.round() as i64,
                op_code: r.get(2)?,
                operation: r.get(3)?,
                xid: r.get(4)?,
                owner: r.get(5)?,
                table: r.get(6)?,
                row_id: r.get(7)?,
                rs_id: r.get::<_, Option<String>>(8)?.map(|s| s.trim().to_string()),
                ssn: r.get(9)?,
                thread: r.get(10)?,
                rollback: r.get(11)?,
                csf: r.get(12)?,
                username: r.get(13)?,
                sql_redo: r.get(14)?,
                info: r.get(15)?,
            };
            t.rows += 1;
            f(row)?;
        }
        Ok(())
    })();
    t.query_ms = ms(t2);
    let t3 = Instant::now();
    let ended = conn.execute("BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;", &[]);
    t.end_ms = ms(t3);
    result?;
    ended.context("END_LOGMNR")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contents_query_filters_container_and_owners() {
        let q = Query {
            pdb: Some("FREEPDB1".into()),
            owners: Some(vec!["APP".into(), "O'X".into()]),
            fetch_array: 1000,
        };
        let s = contents_sql(&q);
        assert!(s.contains("src_con_name = :3"));
        assert!(s.contains("seg_owner IN ('APP','O''X')"));
        let q = Query {
            pdb: None,
            owners: None,
            fetch_array: 1,
        };
        let s = contents_sql(&q);
        assert!(!s.contains(":3") && s.contains("NOT IN ('SYS'"));
    }
}
