//! `ekos-cdc preflight` for SQL Server (RFC 0305 §11a): checks CDC on the databases and tables, the
//! Agent, the capture user's access and the column types; prints the DBA script. Changes nothing.

use crate::catalog::{self, SqlTable};
use crate::conn;
use crate::types::{UNSUPPORTED, quote};
use crate::{Isolation, SqlServerConfig};
use anyhow::Result;
use cdc_core::filters::Filters;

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

pub async fn run(cfg: &SqlServerConfig, filters: &Filters) -> Result<Vec<Check>> {
    let mut out = vec![];
    let user = cfg.endpoint.user.clone();
    let mut c = match cfg.endpoint.connect(None).await {
        Ok(c) => c,
        Err(e) => {
            out.push(check(
                "connect",
                false,
                format!("{user}@{}: {e:#}", cfg.endpoint.host),
                vec![format!(
                    "CREATE LOGIN [{user}] WITH PASSWORD = '<password>';"
                )],
            ));
            return Ok(out);
        }
    };
    out.push(check(
        "connect",
        true,
        format!("{user}@{}", cfg.endpoint.host),
        vec![],
    ));

    // SQL Server Agent runs the capture and cleanup jobs.
    let agent = conn::rows(
        &mut c,
        "SELECT CASE WHEN status = 4 THEN 1 ELSE 0 END FROM sys.dm_server_services WHERE servicename LIKE N'SQL Server Agent (%'",
        &[],
    )
    .await;
    match agent {
        Ok(r) => {
            let running = r.first().and_then(|r| r.get::<i32, _>(0)) == Some(1);
            out.push(check(
                "SQL Server Agent",
                running,
                if running { "running" } else { "not running: no change reaches the change tables" },
                vec!["-- start SQL Server Agent (Linux: mssql-conf set sqlagent.enabled true; restart)".into()],
            ));
        }
        Err(_) => out.push(check(
            "SQL Server Agent",
            true,
            "state not visible to the capture user (needs VIEW SERVER STATE); not checked",
            vec![],
        )),
    }

    for db in &cfg.databases {
        let d = quote(db);
        let state = conn::rows(
            &mut c,
            "SELECT is_cdc_enabled, snapshot_isolation_state FROM sys.databases WHERE name = @P1",
            &[db],
        )
        .await?;
        let Some(row) = state.first() else {
            out.push(check(
                format!("{db}: exists"),
                false,
                "no such database, or the capture user cannot see it",
                vec![format!("USE {d}; CREATE USER [{user}] FOR LOGIN [{user}];")],
            ));
            continue;
        };
        let cdc_on = row.get::<bool, _>(0).unwrap_or(false);
        let snap_on = row.get::<u8, _>(1).unwrap_or(0) == 1;
        out.push(check(
            format!("{db}: CDC enabled"),
            cdc_on,
            if cdc_on {
                "is_cdc_enabled = 1"
            } else {
                "is_cdc_enabled = 0"
            },
            vec![
                format!("USE {d}; EXEC sys.sp_cdc_enable_db;"),
                format!("USE {d}; GRANT SELECT ON SCHEMA::cdc TO [{user}];"),
            ],
        ));
        if cfg.isolation == Isolation::Snapshot {
            out.push(check(
                format!("{db}: snapshot isolation"),
                snap_on,
                "snapshot.isolation.mode=snapshot needs ALLOW_SNAPSHOT_ISOLATION",
                vec![format!(
                    "ALTER DATABASE {d} SET ALLOW_SNAPSHOT_ISOLATION ON;"
                )],
            ));
        }
        let mut dc = match cfg.endpoint.connect(Some(db)).await {
            Ok(x) => x,
            Err(e) => {
                out.push(check(
                    format!("{db}: access"),
                    false,
                    format!("{e:#}"),
                    vec![format!("USE {d}; CREATE USER [{user}] FOR LOGIN [{user}];")],
                ));
                continue;
            }
        };
        let tables: Vec<SqlTable> = catalog::read_tables(&mut dc, db)
            .await?
            .into_iter()
            .filter(|t| filters.table(&t.id.schema, &t.id.table))
            .collect();
        // A capture user without grants sees no table at all (metadata visibility): the script then
        // grants by schema and enables CDC on every table there, from the DBA's side, and the next
        // preflight checks table by table.
        let by_schema = |schemas: &[String]| -> Vec<String> {
            let list = schemas
                .iter()
                .map(|x| format!("N'{}'", x.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(", ");
            let mut v: Vec<String> = schemas
                .iter()
                .map(|x| format!("USE {d}; GRANT SELECT ON SCHEMA::{} TO [{user}];", quote(x)))
                .collect();
            v.push(format!(
                "USE {d}; DECLARE @s sysname, @t sysname; DECLARE c CURSOR LOCAL FOR SELECT SCHEMA_NAME(schema_id), name FROM sys.tables \
                 WHERE is_ms_shipped = 0 AND is_tracked_by_cdc = 0 AND SCHEMA_NAME(schema_id) IN ({list}); OPEN c; FETCH NEXT FROM c INTO @s, @t; \
                 WHILE @@FETCH_STATUS = 0 BEGIN EXEC sys.sp_cdc_enable_table @source_schema = @s, @source_name = @t, @role_name = NULL, \
                 @supports_net_changes = 0; FETCH NEXT FROM c INTO @s, @t; END; CLOSE c; DEALLOCATE c;"
            ));
            v.push("-- then run `ekos-cdc preflight` again: it checks each table once the capture user can see it".into());
            v
        };
        // Alias types the capture user cannot see (no VIEW DEFINITION): their columns are captured
        // through the base type, but schema-change events then name the base type where Debezium,
        // running as db_owner, names the alias.
        let hidden = conn::rows(
            &mut dc,
            "SELECT COUNT(*) FROM sys.columns c JOIN sys.tables t ON t.object_id = c.object_id \
             WHERE c.user_type_id > 256 AND c.system_type_id <> 240 AND TYPE_NAME(c.user_type_id) IS NULL",
            &[],
        )
        .await
        .ok()
        .and_then(|r| r.first().and_then(|r| r.get::<i32, _>(0)))
        .unwrap_or(0);
        out.push(check(
            format!("{db}: alias type names (optional)"),
            hidden == 0,
            if hidden == 0 {
                "the capture user sees every column's declared type".to_string()
            } else {
                format!(
                    "{hidden} column(s) of user-defined alias types the capture user cannot see: captured by their base type; schema-change events name the base type"
                )
            },
            vec![format!("USE {d}; GRANT VIEW DEFINITION TO [{user}];")],
        ));
        out.push(check(
            format!("{db}: captured tables"),
            !tables.is_empty(),
            if tables.is_empty() {
                "the capture user sees no table the include/exclude lists match (no SELECT yet?)".to_string()
            } else {
                format!("{} table(s) match the include/exclude lists", tables.len())
            },
            match filters.literal_schemas() {
                Some(schemas) => by_schema(&schemas),
                None => vec![format!(
                    "-- grant SELECT on the captured tables to [{user}] (the include lists are patterns, so no statement is generated)"
                )],
            },
        ));
        let instances = if cdc_on {
            catalog::change_tables(&mut dc, db)
                .await
                .unwrap_or_default()
        } else {
            vec![]
        };
        let can_read_cdc = conn::rows(
            &mut dc,
            "SELECT HAS_PERMS_BY_NAME('cdc', 'SCHEMA', 'SELECT')",
            &[],
        )
        .await?
        .first()
        .and_then(|r| r.get::<i32, _>(0))
            == Some(1);
        if cdc_on {
            out.push(check(
                format!("{db}: read schema cdc"),
                can_read_cdc,
                "SELECT on schema cdc (change tables, lsn_time_mapping)",
                vec![format!("USE {d}; GRANT SELECT ON SCHEMA::cdc TO [{user}];")],
            ));
        }
        for t in &tables {
            let name = format!("{}.{}.{}", db, t.id.schema, t.id.table);
            let bad: Vec<String> = t
                .columns
                .iter()
                .filter(|c| UNSUPPORTED.contains(&c.type_name.as_str()))
                // Columns the configuration leaves out are not read at all.
                .filter(|c| filters.column(&t.id.schema, &t.id.table, &c.name))
                .map(|c| format!("{} {}", c.name, c.type_name))
                .collect();
            let excluded_key: Vec<&str> = t
                .primary_key
                .iter()
                .filter(|k| !filters.column(&t.id.schema, &t.id.table, k))
                .map(String::as_str)
                .collect();
            if !excluded_key.is_empty() {
                out.push(check(
                    format!("{name}: key (optional)"),
                    false,
                    format!(
                        "primary-key column(s) {} are left out: the record key is the rest of the key, as Debezium's, and may not be unique",
                        excluded_key.join(", ")
                    ),
                    vec![format!(
                        "-- {name}: set message.key.columns to a unique key, or keep the key column(s)"
                    )],
                ));
            }
            if !bad.is_empty() {
                out.push(check(
                    format!("{name}: types"),
                    false,
                    format!("not captured by ekos-cdc: {}", bad.join(", ")),
                    vec![format!(
                        "-- exclude them: column.exclude.list={}",
                        bad.iter()
                            .map(|b| format!(
                                "{}.{}.{}",
                                t.id.schema,
                                t.id.table,
                                b.split(' ').next().unwrap_or("")
                            ))
                            .collect::<Vec<_>>()
                            .join(",")
                    )],
                ));
            }
            let mine: Vec<&catalog::ChangeTable> =
                instances.iter().filter(|ct| ct.source == t.id).collect();
            let enable = format!(
                "USE {d}; EXEC sys.sp_cdc_enable_table @source_schema = N'{}', @source_name = N'{}', @role_name = NULL, @supports_net_changes = 0;",
                t.id.schema.replace('\'', "''"),
                t.id.table.replace('\'', "''")
            );
            let Some(newest) = mine.iter().max_by_key(|ct| ct.start_lsn) else {
                out.push(check(
                    format!("{name}: capture instance"),
                    false,
                    "no capture instance: its changes are not recorded",
                    vec![enable],
                ));
                continue;
            };
            let missing: Vec<&str> = t
                .columns
                .iter()
                .filter(|c| !newest.captured.contains(&c.name))
                .map(|c| c.name.as_str())
                .collect();
            let readable = conn::rows(
                &mut dc,
                "SELECT HAS_PERMS_BY_NAME(QUOTENAME(@P1) + '.' + QUOTENAME(@P2), 'OBJECT', 'SELECT')",
                &[&t.id.schema, &t.id.table],
            )
            .await?
            .first()
            .and_then(|r| r.get::<i32, _>(0))
                == Some(1);
            out.push(check(
                format!("{name}: readable"),
                readable,
                "SELECT on the table (snapshot)",
                vec![format!(
                    "USE {d}; GRANT SELECT ON {}.{} TO [{user}];",
                    quote(&t.id.schema),
                    quote(&t.id.table)
                )],
            ));
            out.push(check(
                format!("{name}: capture instance"),
                missing.is_empty(),
                if missing.is_empty() {
                    format!("{} captures every column", newest.capture_instance)
                } else {
                    format!(
                        "{} lacks {}: added after the instance was created, absent from events",
                        newest.capture_instance,
                        missing.join(", ")
                    )
                },
                vec![
                    format!(
                        "USE {d}; EXEC sys.sp_cdc_enable_table @source_schema = N'{}', @source_name = N'{}', @role_name = NULL, @capture_instance = N'{}_v{}';  -- a second instance with the new columns; drop the old one once ekos-cdc has switched",
                        t.id.schema.replace('\'', "''"),
                        t.id.table.replace('\'', "''"),
                        format!("{}_{}", t.id.schema, t.id.table).replace('\'', "''"),
                        mine.len() + 1
                    ),
                ],
            ));
        }
    }
    Ok(out)
}

/// A check named `… (optional)` reports without failing the preflight.
pub fn passed(checks: &[Check]) -> bool {
    checks
        .iter()
        .all(|c| c.ok || c.name.ends_with("(optional)"))
}
