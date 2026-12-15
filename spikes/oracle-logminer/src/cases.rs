//! Workloads for the spike's cases. Two application sessions (`a`, `b`) in the PDB, so
//! transactions can interleave, plus SYSTEM in CDB$ROOT for log switches and archiving.

use anyhow::{Result, bail};
use oracle::Connection;
use std::time::{Duration, Instant};

pub struct Conns {
    pub a: Connection,
    pub b: Connection,
    pub sys: Connection,
}

pub struct Targets {
    pub app_connect: String,
    pub root_connect: String,
    pub system_password: String,
}

impl Conns {
    pub fn open(t: &Targets) -> Result<Self> {
        let a = Connection::connect("app", "app", &t.app_connect)?;
        let b = Connection::connect("app", "app", &t.app_connect)?;
        let sys = Connection::connect("system", &t.system_password, &t.root_connect)?;
        // Literals below are written in these formats.
        for c in [&a, &b] {
            c.execute(
                "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS' \
                 NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9' \
                 NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'",
                &[],
            )?;
        }
        Ok(Conns { a, b, sys })
    }
}

fn x(c: &Connection, sql: &str) -> Result<()> {
    c.execute(sql, &[])
        .map_err(|e| anyhow::anyhow!("{sql}: {e}"))?;
    Ok(())
}

fn step(name: &str) {
    eprintln!("[case] {name}");
}

const TABLES: &[(&str, &str)] = &[
    (
        "INV",
        "CREATE TABLE inv (id NUMBER PRIMARY KEY, total NUMBER(12,2), note VARCHAR2(100))",
    ),
    (
        "TYPES",
        "CREATE TABLE types (id NUMBER PRIMARY KEY, n_int NUMBER(10), n_dec NUMBER(12,4), n_any NUMBER, \
         v VARCHAR2(200), nv NVARCHAR2(100), c CHAR(5), d DATE, ts TIMESTAMP(6), \
         tstz TIMESTAMP(6) WITH TIME ZONE, r RAW(16), f FLOAT, bd BINARY_DOUBLE, cl CLOB)",
    ),
    (
        "WIDE",
        "CREATE TABLE wide (id NUMBER PRIMARY KEY, a VARCHAR2(4000), b VARCHAR2(4000))",
    ),
    ("NOPK", "CREATE TABLE nopk (a NUMBER, b VARCHAR2(20))"),
    (
        "LOAD",
        "CREATE TABLE load (id NUMBER PRIMARY KEY, v VARCHAR2(50))",
    ),
    (
        "DDL",
        "CREATE TABLE ddl (id NUMBER PRIMARY KEY, a VARCHAR2(20), b VARCHAR2(20))",
    ),
];

pub fn run(c: &Conns, name: &str, n: u64) -> Result<()> {
    match name {
        "setup" => {
            for (t, ddl) in TABLES {
                let _ = c.a.execute(&format!("DROP TABLE {t} PURGE"), &[]);
                x(&c.a, ddl)?;
                x(
                    &c.a,
                    &format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
                )?;
            }
        }
        "basic" => {
            step("insert, update, delete, each committed alone");
            x(&c.a, "INSERT INTO inv VALUES (1, 10.50, 'open')")?;
            c.a.commit()?;
            x(
                &c.a,
                "UPDATE inv SET total = 11.00, note = 'changed' WHERE id = 1",
            )?;
            c.a.commit()?;
            x(&c.a, "DELETE FROM inv WHERE id = 1")?;
            c.a.commit()?;
        }
        "tx50" => {
            step("50 statements, one commit");
            for i in 0..25 {
                x(
                    &c.a,
                    &format!("INSERT INTO inv VALUES ({}, {i}.25, 'tx50')", 100 + i),
                )?;
            }
            for i in 0..25 {
                x(
                    &c.a,
                    &format!("UPDATE inv SET total = total + 1 WHERE id = {}", 100 + i),
                )?;
            }
            c.a.commit()?;
        }
        "rollback" => {
            step("three inserts, rolled back");
            for i in 0..3 {
                x(
                    &c.a,
                    &format!("INSERT INTO inv VALUES ({}, 1, 'rolled back')", 200 + i),
                )?;
            }
            c.a.rollback()?;
            x(&c.a, "INSERT INTO inv VALUES (210, 1, 'after rollback')")?;
            c.a.commit()?;
        }
        "savepoint" => {
            step("savepoint with partial rollback: expect 300 (note 'kept') and 302 only");
            x(&c.a, "INSERT INTO inv VALUES (300, 1, 'kept')")?;
            x(&c.a, "SAVEPOINT s1")?;
            x(&c.a, "INSERT INTO inv VALUES (301, 1, 'undone')")?;
            x(&c.a, "UPDATE inv SET note = 'undone too' WHERE id = 300")?;
            x(&c.a, "ROLLBACK TO SAVEPOINT s1")?;
            x(&c.a, "INSERT INTO inv VALUES (302, 1, 'after savepoint')")?;
            c.a.commit()?;
        }
        "interleaved" => {
            step("a starts, b starts, b commits, a commits: expect b's rows before a's");
            x(&c.a, "INSERT INTO inv VALUES (400, 1, 'a first statement')")?;
            x(&c.b, "INSERT INTO inv VALUES (410, 1, 'b first statement')")?;
            x(
                &c.a,
                "INSERT INTO inv VALUES (401, 1, 'a second statement')",
            )?;
            x(
                &c.b,
                "INSERT INTO inv VALUES (411, 1, 'b second statement')",
            )?;
            c.b.commit()?;
            x(
                &c.a,
                "UPDATE inv SET note = 'a after b committed' WHERE id = 400",
            )?;
            c.a.commit()?;
        }
        "logswitch" => {
            step("a open across SWITCH LOGFILE and ARCHIVE LOG CURRENT");
            x(&c.a, "INSERT INTO inv VALUES (500, 1, 'a before switch')")?;
            x(&c.sys, "ALTER SYSTEM SWITCH LOGFILE")?;
            x(&c.b, "INSERT INTO inv VALUES (510, 1, 'b between')")?;
            c.b.commit()?;
            x(&c.sys, "ALTER SYSTEM ARCHIVE LOG CURRENT")?;
            x(
                &c.a,
                "UPDATE inv SET note = 'a after archive' WHERE id = 500",
            )?;
            x(&c.sys, "ALTER SYSTEM SWITCH LOGFILE")?;
            x(
                &c.a,
                "INSERT INTO inv VALUES (501, 1, 'a after second switch')",
            )?;
            c.a.commit()?;
        }
        "addcol" => {
            step("rows before ADD COLUMN and DROP COLUMN, mined after both");
            x(&c.a, "INSERT INTO ddl VALUES (1, 'a1', 'b1')")?;
            c.a.commit()?;
            x(&c.a, "UPDATE ddl SET a = 'a1-changed' WHERE id = 1")?;
            c.a.commit()?;
            x(&c.a, "ALTER TABLE ddl ADD (extra VARCHAR2(20))")?;
            x(&c.a, "INSERT INTO ddl VALUES (2, 'a2', 'b2', 'x2')")?;
            c.a.commit()?;
            x(&c.a, "INSERT INTO ddl VALUES (3, 'a3', 'b3', 'x3')")?;
            c.a.commit()?;
            x(&c.a, "ALTER TABLE ddl DROP COLUMN b")?;
            x(&c.a, "INSERT INTO ddl VALUES (4, 'a4', 'x4')")?;
            c.a.commit()?;
        }
        "types" => {
            step("every listed type, Unicode and quotes, NULLs, a CLOB");
            x(
                &c.a,
                "INSERT INTO types VALUES (1, 42, 1234.5678, 3.14159265358979, \
                 'Zürich — ünï \"q\" it''s 日本 😀', N'Ωμέγα ★ 😀', 'ab', \
                 TO_DATE('2026-12-15 10:11:12', 'YYYY-MM-DD HH24:MI:SS'), \
                 TO_TIMESTAMP('2026-12-15 10:11:12.123456', 'YYYY-MM-DD HH24:MI:SS.FF6'), \
                 TO_TIMESTAMP_TZ('2026-12-15 10:11:12.123456 +05:30', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'), \
                 HEXTORAW('00FF10AB'), 2.5, 1.0E10, 'small clob text')",
            )?;
            x(&c.a, "INSERT INTO types (id) VALUES (2)")?;
            x(
                &c.a,
                "INSERT INTO types VALUES (3, -7, -0.0001, 1e-30, '', N'', NULL, NULL, NULL, NULL, NULL, -1.5, -2.25, EMPTY_CLOB())",
            )?;
            c.a.commit()?;
            x(
                &c.a,
                "UPDATE types SET v = 'v''2', n_dec = 99.9, d = TO_DATE('2000-01-01','YYYY-MM-DD'), r = HEXTORAW('DEADBEEF') WHERE id = 1",
            )?;
            x(&c.a, "UPDATE types SET n_int = 1 WHERE id = 2")?;
            c.a.commit()?;
            x(&c.a, "DELETE FROM types WHERE id = 1")?;
            c.a.commit()?;
        }
        "wide" => {
            step("wide row: SQL_REDO over 4000 characters (CSF continuation rows)");
            x(
                &c.a,
                "INSERT INTO wide VALUES (1, RPAD('a', 4000, 'a'), RPAD('b', 3990, 'b') || 'it''s')",
            )?;
            c.a.commit()?;
            x(
                &c.a,
                "UPDATE wide SET a = RPAD('c', 4000, 'c') WHERE id = 1",
            )?;
            c.a.commit()?;
        }
        "nopk" => {
            step("table without a primary key, two identical rows, delete one");
            x(&c.a, "INSERT INTO nopk VALUES (1, 'same')")?;
            x(&c.a, "INSERT INTO nopk VALUES (1, 'same')")?;
            c.a.commit()?;
            x(&c.a, "UPDATE nopk SET b = 'changed' WHERE ROWNUM = 1")?;
            c.a.commit()?;
            x(&c.a, "DELETE FROM nopk WHERE b = 'same'")?;
            c.a.commit()?;
        }
        "hold" => {
            // For the snapshot case: a transaction open across the snapshot SCN.
            step("a updates INV 1000 and holds the transaction open for n seconds");
            x(
                &c.a,
                "UPDATE inv SET total = total + 1, note = 'committed after snapshot' WHERE id = 1000",
            )?;
            std::thread::sleep(Duration::from_secs(n.max(1)));
            c.a.commit()?;
            step("a committed");
        }
        "bump" => {
            step("b updates INV 1001 and commits");
            x(
                &c.b,
                "UPDATE inv SET total = total + 1, note = 'committed before snapshot' WHERE id = 1001",
            )?;
            c.b.commit()?;
        }
        "seed" => {
            step("seed INV 1000..1009 for the snapshot case");
            for i in 1000..1010 {
                x(&c.a, &format!("INSERT INTO inv VALUES ({i}, {i}, 'seed')"))?;
            }
            c.a.commit()?;
        }
        "trickle" => {
            // For the restart case: n single-row transactions, one every 20 ms, ids from 1.
            step(&format!(
                "{n} single-row transactions into LOAD, 20 ms apart"
            ));
            x(&c.a, "DELETE FROM load")?;
            c.a.commit()?;
            for i in 1..=n {
                x(&c.a, &format!("INSERT INTO load VALUES ({i}, 'row {i}')"))?;
                c.a.commit()?;
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        "gen" => {
            // For throughput: n small transactions in one PL/SQL round trip.
            step(&format!(
                "{n} small transactions (insert + commit) in PL/SQL"
            ));
            let t = Instant::now();
            x(&c.a, "TRUNCATE TABLE load")?;
            c.a.execute(
                "BEGIN FOR i IN 1..:1 LOOP INSERT INTO load VALUES (i, 'generated row ' || i); COMMIT; END LOOP; END;",
                &[&(n as i64)],
            )?;
            eprintln!("[case] generated in {:.1}s", t.elapsed().as_secs_f64());
        }
        other => bail!("unknown case {other}"),
    }
    Ok(())
}
