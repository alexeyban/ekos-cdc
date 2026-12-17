//! Preflight (RFC 0307 §9): what PostgreSQL must provide before streaming starts, each failure with the
//! statement a DBA runs to fix it. `ekos-cdc preflight` prints them; `--json` is what `lakehouse plan`
//! reads to propose `cdc` (RFC 0303 §7).

use crate::catalog::{self, PgTable, ReplicaIdentity};
use crate::connector::quote;
use crate::{PostgresConfig, PublicationMode};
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

/// The lowest PostgreSQL major version the connector is tested on (RFC 0307, decision G2).
pub const MIN_MAJOR: i64 = 14;

async fn setting(c: &tokio_postgres::Client, name: &str) -> Result<String> {
    Ok(c.query_one("SELECT current_setting($1)", &[&name])
        .await?
        .get(0))
}

pub async fn run(cfg: &PostgresConfig, filters: &Filters) -> Result<Vec<Check>> {
    let mut out = Vec::new();
    let c = match cfg.endpoint.connect(false).await {
        Ok(c) => c,
        Err(e) => {
            out.push(check(
                "connect",
                false,
                format!(
                    "{}:{} as {}: {e}",
                    cfg.endpoint.host, cfg.endpoint.port, cfg.endpoint.user
                ),
                vec![],
            ));
            return Ok(out);
        }
    };
    out.push(check("connect", true, "connected", vec![]));
    server(&c, &mut out).await?;
    let superuser = role(&c, &cfg.endpoint.user, &mut out).await?;
    slot(&c, cfg, &mut out).await?;
    publication(&c, cfg, superuser, &mut out).await?;
    let tables = catalog::read_tables(&c, &cfg.endpoint.dbname).await?;
    let captured: Vec<&PgTable> = tables
        .values()
        .filter(|t| filters.table(&t.id.schema, &t.id.table))
        .collect();
    out.push(check(
        "captured tables",
        !captured.is_empty(),
        format!("{} table(s) match the filters", captured.len()),
        vec![],
    ));
    for t in captured {
        table(&c, &cfg.endpoint.user, t, &mut out).await?;
    }
    Ok(out)
}

async fn server(c: &tokio_postgres::Client, out: &mut Vec<Check>) -> Result<()> {
    let num: i64 = c
        .query_one("SELECT current_setting('server_version_num')::int8", &[])
        .await?
        .get(0);
    out.push(check(
        "server version",
        num / 10_000 >= MIN_MAJOR,
        format!("PostgreSQL {} (tested from {MIN_MAJOR})", num / 10_000),
        vec![],
    ));
    let wal = setting(c, "wal_level").await?;
    out.push(check(
        "wal_level = logical",
        wal == "logical",
        format!("wal_level is {wal}"),
        vec!["ALTER SYSTEM SET wal_level = logical; -- then restart PostgreSQL".into()],
    ));
    let keep = setting(c, "max_slot_wal_keep_size").await?;
    out.push(check(
        "max_slot_wal_keep_size (optional)",
        keep != "-1",
        format!(
            "{keep}: a slot holds WAL while the connector is stopped; -1 lets it fill the disk"
        ),
        vec!["ALTER SYSTEM SET max_slot_wal_keep_size = '50GB'; SELECT pg_reload_conf();".into()],
    ));
    Ok(())
}

/// The capture user's attributes; returns whether it is a superuser.
async fn role(c: &tokio_postgres::Client, user: &str, out: &mut Vec<Check>) -> Result<bool> {
    let r = c
        .query_one(
            "SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = current_user",
            &[],
        )
        .await?;
    let (repl, superuser): (bool, bool) = (r.get(0), r.get(1));
    out.push(check(
        "REPLICATION attribute",
        repl || superuser,
        format!("{user}: replication {repl}, superuser {superuser}"),
        vec![format!("ALTER ROLE {} REPLICATION;", quote(user))],
    ));
    Ok(superuser)
}

async fn slot(
    c: &tokio_postgres::Client,
    cfg: &PostgresConfig,
    out: &mut Vec<Check>,
) -> Result<()> {
    let existing = c
        .query_opt(
            "SELECT active, wal_status::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&cfg.slot],
        )
        .await?;
    let Some(r) = existing else {
        let slots: i64 = setting(c, "max_replication_slots").await?.parse()?;
        let used: i64 = c
            .query_one("SELECT count(*) FROM pg_replication_slots", &[])
            .await?
            .get(0);
        out.push(check(
            "free replication slot",
            used < slots,
            format!("{used} of max_replication_slots = {slots} in use"),
            vec![format!(
                "ALTER SYSTEM SET max_replication_slots = {}; -- then restart PostgreSQL",
                slots + 4
            )],
        ));
        return Ok(());
    };
    let active: bool = r.get(0);
    let status: Option<String> = r.get(1);
    let lost = status.as_deref() == Some("lost");
    out.push(check(
        format!("slot {}", cfg.slot),
        !active && !lost,
        format!(
            "exists, {}, WAL {}",
            if active { "in use by another client" } else { "idle" },
            status.as_deref().unwrap_or("unknown")
        ),
        if lost {
            vec![format!(
                "SELECT pg_drop_replication_slot('{}'); -- the slot lost WAL: the tables need a new snapshot",
                cfg.slot
            )]
        } else {
            vec![]
        },
    ));
    Ok(())
}

async fn publication(
    c: &tokio_postgres::Client,
    cfg: &PostgresConfig,
    superuser: bool,
    out: &mut Vec<Check>,
) -> Result<()> {
    let exists = c
        .query_opt(
            "SELECT 1 FROM pg_publication WHERE pubname = $1",
            &[&cfg.publication],
        )
        .await?
        .is_some();
    let can_create: bool = c
        .query_one(
            "SELECT has_database_privilege(current_user, current_database(), 'CREATE')",
            &[],
        )
        .await?
        .get(0);
    let ok = exists
        || match cfg.publication_mode {
            PublicationMode::Disabled => false,
            PublicationMode::AllTables => superuser,
            PublicationMode::Filtered | PublicationMode::NoTables => can_create,
        };
    let fix = match cfg.publication_mode {
        PublicationMode::AllTables | PublicationMode::Disabled => vec![format!(
            "CREATE PUBLICATION {} FOR ALL TABLES; -- as a superuser",
            quote(&cfg.publication)
        )],
        _ => vec![format!(
            "GRANT CREATE ON DATABASE {} TO {}; -- and ownership (or membership in the owner role) of each table",
            quote(&cfg.endpoint.dbname),
            quote(&cfg.endpoint.user)
        )],
    };
    out.push(check(
        format!("publication {}", cfg.publication),
        ok,
        if exists {
            "exists".to_string()
        } else {
            format!(
                "to be created ({:?}); CREATE on the database: {can_create}",
                cfg.publication_mode
            )
        },
        fix,
    ));
    Ok(())
}

async fn table(
    c: &tokio_postgres::Client,
    user: &str,
    t: &PgTable,
    out: &mut Vec<Check>,
) -> Result<()> {
    let name = format!("{}.{}", quote(&t.id.schema), quote(&t.id.table));
    let select: bool = c
        .query_one(
            "SELECT has_table_privilege(current_user, $1::text::regclass, 'SELECT')",
            &[&name],
        )
        .await?
        .get(0);
    out.push(check(
        format!("SELECT on {}.{}", t.id.schema, t.id.table),
        select,
        if select { "granted" } else { "missing" },
        vec![format!("GRANT SELECT ON {name} TO {};", quote(user))],
    ));
    let (ok, detail) = match t.replica_identity {
        ReplicaIdentity::Full => (true, "FULL: updates and deletes carry the whole old row"),
        ReplicaIdentity::Default if !t.key.is_empty() => (
            true,
            "DEFAULT with a primary key: deletes carry the key, updates no old row",
        ),
        ReplicaIdentity::Index => (true, "USING INDEX: deletes carry the index columns"),
        ReplicaIdentity::Default | ReplicaIdentity::Nothing => (
            false,
            "no key and no REPLICA IDENTITY FULL: PostgreSQL refuses UPDATE and DELETE on the table \
             while a publication publishes them",
        ),
    };
    out.push(check(
        format!("replica identity of {}.{}", t.id.schema, t.id.table),
        ok,
        detail,
        vec![format!("ALTER TABLE {name} REPLICA IDENTITY FULL;")],
    ));
    Ok(())
}
