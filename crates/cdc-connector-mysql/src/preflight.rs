//! Preflight (EKOS RFC 0306 §8): what MySQL / MariaDB must provide before streaming starts, each failure
//! with the statement a DBA runs to fix it. `ekos-cdc preflight` prints them; `--json` is what
//! `lakehouse plan` reads to propose `cdc` (RFC 0303 §7). Per-table limits are optional checks named
//! `… of <db.table> (optional)`, so one table stays in batch mode without failing the source.

use crate::types;
use crate::{Flavor, MySqlConfig};
use anyhow::Result;
use cdc_core::filters::Filters;
use mysql::prelude::Queryable;

pub struct Check {
    pub name: String,
    pub ok: bool,
    pub detail: String,
    pub fix: Vec<String>,
}

fn check(name: impl Into<String>, ok: bool, detail: impl Into<String>, fix: Vec<String>) -> Check {
    Check {
        name: name.into(),
        ok,
        detail: detail.into(),
        fix,
    }
}

fn var(c: &mut mysql::Conn, name: &str) -> Option<String> {
    c.query_first::<(String, String), _>(format!("SHOW GLOBAL VARIABLES LIKE '{name}'"))
        .ok()
        .flatten()
        .map(|r| r.1)
}

fn setting(
    out: &mut Vec<Check>,
    c: &mut mysql::Conn,
    name: &str,
    want: &[&str],
    fix: &str,
    optional: bool,
) {
    let v = var(c, name).unwrap_or_default();
    let ok = want.iter().any(|w| v.eq_ignore_ascii_case(w));
    let label = if optional {
        format!("{name} (optional)")
    } else {
        name.to_string()
    };
    out.push(check(
        label,
        ok,
        format!("{name} = {}", if v.is_empty() { "(not set)" } else { &v }),
        if ok { vec![] } else { vec![fix.to_string()] },
    ));
}

pub fn run(cfg: &MySqlConfig, filters: &Filters) -> Result<Vec<Check>> {
    let mut out = Vec::new();
    let e = &cfg.endpoint;
    let mut c = match e.connect() {
        Ok(c) => c,
        Err(err) => {
            out.push(check(
                "connect",
                false,
                format!("{}:{} as {}: {err}", e.host, e.port, e.user),
                vec![],
            ));
            return Ok(out);
        }
    };
    let version: String = c.query_first("SELECT VERSION()")?.unwrap_or_default();
    out.push(check(
        "connect",
        true,
        format!("connected, server {version}"),
        vec![],
    ));
    let mariadb = version.to_ascii_lowercase().contains("mariadb");
    if mariadb != (cfg.flavor == Flavor::MariaDb) {
        out.push(check(
            "connector class",
            false,
            format!(
                "the server is {} but connector.class is the {} connector",
                if mariadb { "MariaDB" } else { "MySQL" },
                cfg.flavor.name()
            ),
            vec![],
        ));
    }
    setting(
        &mut out,
        &mut c,
        "log_bin",
        &["ON", "1"],
        "-- start the server with --log-bin (a restart)",
        false,
    );
    setting(
        &mut out,
        &mut c,
        "binlog_format",
        &["ROW"],
        "SET PERSIST binlog_format = 'ROW';",
        false,
    );
    setting(
        &mut out,
        &mut c,
        "binlog_row_image",
        &["FULL"],
        "SET PERSIST binlog_row_image = 'FULL';",
        false,
    );
    if !mariadb {
        setting(
            &mut out,
            &mut c,
            "binlog_row_value_options",
            &[""],
            "SET PERSIST binlog_row_value_options = '';",
            false,
        );
        setting(
            &mut out,
            &mut c,
            "binlog_transaction_compression",
            &["OFF", "0"],
            "SET PERSIST binlog_transaction_compression = OFF;",
            false,
        );
        setting(
            &mut out,
            &mut c,
            "gtid_mode",
            &["ON"],
            "-- GTIDs are recommended: SET PERSIST gtid_mode = ON (in steps, with enforce_gtid_consistency)",
            true,
        );
    }
    let grants: Vec<String> = c.query("SHOW GRANTS").unwrap_or_default();
    let all = grants.join("\n").to_ascii_uppercase();
    let has = |p: &str| all.contains("ALL PRIVILEGES ON *.*") || all.contains(p);
    let user = format!("'{}'@'%'", e.user);
    for (p, optional) in [
        ("REPLICATION SLAVE", false),
        ("REPLICATION CLIENT", false),
        ("RELOAD", true),
    ] {
        // MariaDB shows REPLICATION CLIENT under its newer name, BINLOG MONITOR.
        let ok = has(p) || (p == "REPLICATION CLIENT" && mariadb && has("BINLOG MONITOR"));
        let name = if optional {
            format!("{p} privilege (optional)")
        } else {
            format!("{p} privilege")
        };
        out.push(check(
            name,
            ok,
            if ok {
                "granted".to_string()
            } else if p == "RELOAD" {
                "missing: the snapshot runs without a global read lock".to_string()
            } else {
                "missing".to_string()
            },
            if ok {
                vec![]
            } else {
                vec![format!("GRANT {p} ON *.* TO {user};")]
            },
        ));
    }
    let tables: Vec<(String, String)> = c.query(
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' \
         AND TABLE_SCHEMA NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema') \
         ORDER BY TABLE_SCHEMA, TABLE_NAME",
    )?;
    let captured: Vec<(String, String)> = tables
        .into_iter()
        .filter(|(d, t)| filters.table(d, t))
        .collect();
    out.push(check(
        "captured tables",
        !captured.is_empty(),
        format!("{} table(s) match the filters", captured.len()),
        vec![],
    ));
    for (db, t) in &captured {
        let readable = c
            .query_drop(format!("SELECT 1 FROM `{db}`.`{t}` LIMIT 0"))
            .is_ok();
        if !readable {
            out.push(check(
                format!("SELECT on {db}.{t}"),
                false,
                "not readable",
                vec![format!("GRANT SELECT ON `{db}`.`{t}` TO {user};")],
            ));
            continue;
        }
        let cols: Vec<(String, String)> = c.exec(
            "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            (db, t),
        )?;
        let unsupported: Vec<String> = cols
            .iter()
            .filter(|(_, ty)| {
                types::kind(&ekos_ddl_replay::ColumnDef {
                    data_type: ty.to_ascii_lowercase(),
                    ..Default::default()
                })
                .is_none()
            })
            .map(|(n, ty)| format!("{n} ({ty})"))
            .collect();
        if !unsupported.is_empty() {
            out.push(check(
                format!("column types of {db}.{t} (optional)"),
                false,
                format!(
                    "not streamed: {} — these columns are left out of the events",
                    unsupported.join(", ")
                ),
                vec![],
            ));
        }
        let lit = |v: &str| v.replace('\\', "\\\\").replace('\'', "''");
        let keyed: Option<i64> = c.query_first(format!(
            "SELECT COUNT(*) FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}' AND INDEX_NAME = 'PRIMARY'",
            lit(db),
            lit(t)
        ))?;
        let keyed = keyed.filter(|n| *n > 0);
        if keyed.is_none() && cfg.key_columns.for_table(db, t).is_none() {
            out.push(check(
                format!("primary key of {db}.{t} (optional)"),
                false,
                "no primary key: events have a null key (set message.key.columns to give one)",
                vec![],
            ));
        }
    }
    Ok(out)
}
