//! `ekos-cdc preflight` (RFC 0302 §9): checks the database and prints the DBA script. It never
//! changes the database.

use anyhow::Result;
use cdc_connector_oracle::{OracleConfig, catalog};
use cdc_core::filters::Filters;
use oracle::Connection;

pub struct Check {
    pub name: String,
    pub ok: bool,
    pub detail: String,
    pub fix: Vec<String>,
}

fn one(conn: &Connection, sql: &str) -> Result<String> {
    Ok(conn
        .query_row_as::<Option<String>>(sql, &[])?
        .unwrap_or_default())
}

fn can(conn: &Connection, sql: &str) -> bool {
    conn.query(sql, &[]).is_ok()
}

pub fn run(cfg: &OracleConfig, filters: &Filters) -> Result<Vec<Check>> {
    let mut out = vec![];
    let user = cfg.user.to_uppercase();
    let conn = match Connection::connect(&cfg.user, &cfg.password, &cfg.connect) {
        Ok(c) => c,
        Err(e) => {
            out.push(Check {
                name: "connect".into(),
                ok: false,
                detail: format!("{}@{}: {e}", cfg.user, cfg.connect),
                fix: vec![
                    format!("CREATE USER {user} IDENTIFIED BY <password> CONTAINER=ALL;"),
                    format!("GRANT CREATE SESSION, SET CONTAINER TO {user} CONTAINER=ALL;"),
                ],
            });
            return Ok(out);
        }
    };
    out.push(Check {
        name: "connect".into(),
        ok: true,
        detail: format!("{}@{}", cfg.user, cfg.connect),
        fix: vec![],
    });

    match one(&conn, "SELECT log_mode FROM v$database") {
        Ok(m) => out.push(Check {
            name: "archivelog".into(),
            ok: m == "ARCHIVELOG",
            detail: format!("log_mode = {m}"),
            fix: vec![
                "SHUTDOWN IMMEDIATE;".into(),
                "STARTUP MOUNT;".into(),
                "ALTER DATABASE ARCHIVELOG;".into(),
                "ALTER DATABASE OPEN;".into(),
                "ALTER PLUGGABLE DATABASE ALL OPEN; ALTER PLUGGABLE DATABASE ALL SAVE STATE;"
                    .into(),
            ],
        }),
        Err(e) => out.push(Check {
            name: "archivelog".into(),
            ok: false,
            detail: format!("cannot read V$DATABASE: {e}"),
            fix: vec![format!(
                "GRANT SELECT ON SYS.V_$DATABASE TO {user} CONTAINER=ALL;"
            )],
        }),
    }
    if let Ok(s) = one(&conn, "SELECT supplemental_log_data_min FROM v$database") {
        out.push(Check {
            name: "supplemental logging (database)".into(),
            ok: s == "YES" || s == "IMPLICIT",
            detail: format!("supplemental_log_data_min = {s}"),
            fix: vec!["ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;".into()],
        });
    }
    // Grants, by trying what the connector does.
    let probes: &[(&str, &str, &str)] = &[
        (
            "V$LOG",
            "SELECT 1 FROM v$log WHERE ROWNUM = 1",
            "GRANT SELECT ON SYS.V_$LOG TO {u} CONTAINER=ALL;",
        ),
        (
            "V$LOGFILE",
            "SELECT 1 FROM v$logfile WHERE ROWNUM = 1",
            "GRANT SELECT ON SYS.V_$LOGFILE TO {u} CONTAINER=ALL;",
        ),
        (
            "V$ARCHIVED_LOG",
            "SELECT 1 FROM v$archived_log WHERE ROWNUM = 1",
            "GRANT SELECT ON SYS.V_$ARCHIVED_LOG TO {u} CONTAINER=ALL;",
        ),
        (
            "V$LOGMNR_CONTENTS",
            "SELECT 1 FROM v$logmnr_contents WHERE 1 = 0",
            "GRANT SELECT ON SYS.V_$LOGMNR_CONTENTS TO {u} CONTAINER=ALL;",
        ),
        (
            "V$LOGMNR_LOGS",
            "SELECT 1 FROM v$logmnr_logs WHERE 1 = 0",
            "GRANT SELECT ON SYS.V_$LOGMNR_LOGS TO {u} CONTAINER=ALL;",
        ),
        (
            "V$TRANSACTION",
            "SELECT 1 FROM v$transaction WHERE 1 = 0",
            "GRANT SELECT ON SYS.V_$TRANSACTION TO {u} CONTAINER=ALL;",
        ),
    ];
    for (name, sql, fix) in probes {
        let ok = can(&conn, sql);
        out.push(Check {
            name: "select grant".into(),
            ok,
            detail: name.to_string(),
            fix: vec![fix.replace("{u}", &user)],
        });
    }
    let privs: Vec<String> = conn
        .query("SELECT privilege FROM session_privs", &[])?
        .filter_map(|r| r.ok().and_then(|r| r.get::<_, String>(0).ok()))
        .collect();
    let has = |p: &str| privs.iter().any(|x| x == p);
    out.push(Check {
        name: "LOGMINING".into(),
        ok: has("LOGMINING"),
        detail: "system privilege".into(),
        fix: vec![format!("GRANT LOGMINING TO {user} CONTAINER=ALL;")],
    });
    out.push(Check {
        name: "CREATE TABLE".into(),
        ok: has("CREATE TABLE"),
        detail: format!("for the flush table {}", cfg.flush_table),
        fix: vec![
            format!("GRANT CREATE TABLE TO {user} CONTAINER=ALL;"),
            format!("ALTER USER {user} QUOTA 10M ON <default tablespace> CONTAINER=ALL;"),
        ],
    });
    let dbms_logmnr = conn.execute("BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; EXCEPTION WHEN OTHERS THEN IF SQLCODE IN (-1306, -1307) THEN NULL; ELSE RAISE; END IF; END;", &[]).is_ok();
    out.push(Check {
        name: "EXECUTE ON DBMS_LOGMNR".into(),
        ok: dbms_logmnr,
        detail: "package".into(),
        fix: vec![format!(
            "GRANT EXECUTE ON SYS.DBMS_LOGMNR TO {user} CONTAINER=ALL;"
        )],
    });

    // Captured tables: flashback (snapshot) and (ALL) COLUMNS logging.
    let pdb = Connection::connect(&cfg.user, &cfg.password, &cfg.connect).and_then(|c| {
        if let Some(p) = &cfg.pdb {
            c.execute(&format!("ALTER SESSION SET CONTAINER = \"{p}\""), &[])?;
        }
        Ok(c)
    });
    match pdb {
        Ok(pdb) => {
            let owners = filters.literal_schemas().unwrap_or_default();
            let tables = catalog::read_tables(&pdb, &cfg.db, &owners).unwrap_or_default();
            let captured: Vec<_> = tables
                .iter()
                .filter(|t| filters.table(&t.id.schema, &t.id.table))
                .collect();
            out.push(Check {
                name: "captured tables".into(),
                ok: !captured.is_empty(),
                detail: format!("{} matched by the include lists: {}", captured.len(), captured.iter().map(|t| t.id.schema_table()).collect::<Vec<_>>().join(", ")),
                fix: vec![format!("GRANT SELECT ANY TABLE, FLASHBACK ANY TABLE TO {user} CONTAINER=ALL;  -- or per table: GRANT SELECT, FLASHBACK ON <table> TO {user};")],
            });
            for t in captured {
                let n: i64 = pdb
                    .query_row_as("SELECT COUNT(*) FROM all_log_groups WHERE owner = :1 AND table_name = :2 AND log_group_type = 'ALL COLUMN LOGGING'", &[&t.id.schema, &t.id.table])
                    .unwrap_or(0);
                out.push(Check {
                    name: "table supplemental logging".into(),
                    ok: n > 0,
                    detail: t.id.schema_table(),
                    fix: vec![format!(
                        "ALTER TABLE \"{}\".\"{}\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;",
                        t.id.schema, t.id.table
                    )],
                });
                // ORA-01466 means the table changed definition seconds ago: readable, just not yet.
                let scn: Option<String> = pdb
                    .query_row_as("SELECT TO_CHAR(current_scn) FROM v$database", &[])
                    .ok();
                let flash = match scn {
                    Some(s) => match pdb.query(
                        &format!(
                            "SELECT 1 FROM \"{}\".\"{}\" AS OF SCN {s} WHERE ROWNUM = 1",
                            t.id.schema, t.id.table
                        ),
                        &[],
                    ) {
                        Ok(_) => true,
                        Err(e) => e.to_string().contains("ORA-01466"),
                    },
                    None => false,
                };
                out.push(Check {
                    name: "snapshot read".into(),
                    ok: flash,
                    detail: t.id.schema_table(),
                    fix: vec![format!(
                        "GRANT SELECT, FLASHBACK ON \"{}\".\"{}\" TO {user};",
                        t.id.schema, t.id.table
                    )],
                });
            }
            // RFC 0304: incremental snapshots write their watermarks to the signal table.
            if let Some(sig) = &cfg.signal_collection {
                let parts: Vec<&str> = sig.split('.').collect();
                if let [.., schema, table] = parts.as_slice() {
                    let (schema, table) = (schema.to_uppercase(), table.to_uppercase());
                    let granted = pdb
                        .query_row_as::<i64>(
                            "SELECT COUNT(*) FROM all_tab_privs WHERE table_schema = :1 AND table_name = :2 \
                             AND privilege = 'INSERT' AND grantee IN (USER, 'PUBLIC')",
                            &[&schema, &table],
                        )
                        .unwrap_or(0)
                        > 0
                        || pdb
                            .query_row_as::<i64>(
                                "SELECT COUNT(*) FROM session_privs WHERE privilege = 'INSERT ANY TABLE'",
                                &[],
                            )
                            .unwrap_or(0)
                            > 0;
                    out.push(Check {
                        name: "signal table".into(),
                        ok: granted,
                        detail: format!(
                            "INSERT on {schema}.{table} for incremental snapshot watermarks"
                        ),
                        fix: vec![format!(
                            "GRANT INSERT ON \"{schema}\".\"{table}\" TO {user};"
                        )],
                    });
                }
            }
            let ddl = pdb.query_row_as::<String>("SELECT DBMS_METADATA.GET_DDL('TABLE', table_name, owner) FROM all_tables WHERE ROWNUM = 1", &[]).is_ok();
            out.push(Check {
                name: "DDL text (optional)".into(),
                ok: ddl,
                detail: "DBMS_METADATA for schema-change events identical to Debezium's".into(),
                fix: vec![format!(
                    "GRANT SELECT_CATALOG_ROLE TO {user} CONTAINER=ALL;  -- optional"
                )],
            });
        }
        Err(e) => out.push(Check {
            name: "PDB".into(),
            ok: false,
            detail: format!("ALTER SESSION SET CONTAINER: {e}"),
            fix: vec![format!("GRANT SET CONTAINER TO {user} CONTAINER=ALL;")],
        }),
    }
    Ok(out)
}

/// Whether the checks pass: every check except the optional DDL text.
/// SQL Server's checks (crate `cdc-connector-sqlserver`) in the same shape.
pub fn from_sqlserver(v: Vec<cdc_connector_sqlserver::preflight::Check>) -> Vec<Check> {
    v.into_iter()
        .map(|c| Check {
            name: c.name,
            ok: c.ok,
            detail: c.detail,
            fix: c.fix,
        })
        .collect()
}

pub fn from_postgres(v: Vec<cdc_connector_postgres::preflight::Check>) -> Vec<Check> {
    v.into_iter()
        .map(|c| Check {
            name: c.name,
            ok: c.ok,
            detail: c.detail,
            fix: c.fix,
        })
        .collect()
}

pub fn from_mysql(v: Vec<cdc_connector_mysql::preflight::Check>) -> Vec<Check> {
    v.into_iter()
        .map(|c| Check {
            name: c.name,
            ok: c.ok,
            detail: c.detail,
            fix: c.fix,
        })
        .collect()
}

pub fn passed(checks: &[Check]) -> bool {
    checks
        .iter()
        .all(|c| c.ok || c.name.ends_with("(optional)"))
}

/// The DBA script: every failed check's fix, once each, in order.
pub fn script(checks: &[Check]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    checks
        .iter()
        .filter(|c| !c.ok)
        .flat_map(|c| c.fix.iter().cloned())
        .filter(|s| seen.insert(s.clone()))
        .collect()
}

/// `preflight --json`: what the lakehouse plan reads (RFC 0303 §7).
pub fn to_json(checks: &[Check]) -> serde_json::Value {
    serde_json::json!({
        "ok": passed(checks),
        "checks": checks.iter().map(|c| serde_json::json!({
            "name": c.name, "ok": c.ok, "detail": c.detail, "fix": c.fix,
        })).collect::<Vec<_>>(),
        "script": script(checks),
    })
}

pub fn print(checks: &[Check]) -> bool {
    let mut script = vec![];
    for c in checks {
        println!(
            "{} {:32} {}",
            if c.ok { "ok  " } else { "MISS" },
            c.name,
            c.detail
        );
        if !c.ok {
            script.extend(c.fix.iter().cloned());
        }
    }
    let all = checks
        .iter()
        .all(|c| c.ok || c.name.ends_with("(optional)"));
    if script.is_empty() {
        println!("\nNothing to change.");
    } else {
        println!(
            "\n-- DBA script (run as a DBA: SYSDBA on Oracle, sysadmin or db_owner on SQL Server, a superuser on PostgreSQL; ekos-cdc changes nothing itself):"
        );
        let mut seen = std::collections::HashSet::new();
        for s in script {
            if seen.insert(s.clone()) {
                println!("{s}");
            }
        }
    }
    all
}
