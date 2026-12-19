//! The catalog: every table's columns, primary key and replica identity (RFC 0307 §6).

use crate::types::PgColumn;
use anyhow::Result;
use cdc_core::envelope::TableId;
use std::collections::BTreeMap;

/// `pg_class.relreplident`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaIdentity {
    Default,
    Full,
    Index,
    Nothing,
}

impl ReplicaIdentity {
    fn from_char(c: &str) -> ReplicaIdentity {
        match c {
            "f" => ReplicaIdentity::Full,
            "i" => ReplicaIdentity::Index,
            "n" => ReplicaIdentity::Nothing,
            _ => ReplicaIdentity::Default,
        }
    }
}

/// One table as the catalog states it.
#[derive(Debug, Clone)]
pub struct PgTable {
    pub id: TableId,
    pub oid: u32,
    pub columns: Vec<PgColumn>,
    /// Primary-key columns in key order.
    pub key: Vec<String>,
    pub replica_identity: ReplicaIdentity,
}

/// Every ordinary or partitioned table outside the system schemas, by id.
pub async fn read_tables(
    c: &tokio_postgres::Client,
    db: &str,
) -> Result<BTreeMap<TableId, PgTable>> {
    read(c, db, None).await
}

/// One table, without reading the whole catalog.
pub async fn read_table(
    c: &tokio_postgres::Client,
    db: &str,
    id: &TableId,
) -> Result<Option<PgTable>> {
    Ok(read(c, db, Some(id)).await?.remove(id))
}

async fn read(
    c: &tokio_postgres::Client,
    db: &str,
    only: Option<&TableId>,
) -> Result<BTreeMap<TableId, PgTable>> {
    let (schema, table) = (
        only.map(|t| t.schema.as_str()),
        only.map(|t| t.table.as_str()),
    );
    let rows = c
        .query(
            "SELECT c.oid::int8, n.nspname::text, c.relname::text, c.relreplident::text, a.attname::text, \
                    t.typname::text, a.atttypid::int8, a.atttypmod, a.attnotnull, \
                    CASE WHEN t.typcategory = 'A' THEN et.typname::text END, \
                    (SELECT array_agg(e.enumlabel::text ORDER BY e.enumsortorder) FROM pg_enum e \
                      WHERE e.enumtypid = t.oid), \
                    pg_get_expr(d.adbin, d.adrelid) \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
             JOIN pg_type t ON t.oid = a.atttypid \
             LEFT JOIN pg_type et ON et.oid = t.typelem \
             LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum \
             WHERE c.relkind IN ('r', 'p') \
               AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
               AND n.nspname NOT LIKE 'pg_toast%' AND n.nspname NOT LIKE 'pg_temp%' \
               AND ($1::text IS NULL OR n.nspname = $1) AND ($2::text IS NULL OR c.relname = $2) \
             ORDER BY n.nspname, c.relname, a.attnum",
            &[&schema, &table],
        )
        .await?;
    let mut out: BTreeMap<TableId, PgTable> = BTreeMap::new();
    for r in rows {
        let id = TableId::new(db, r.get(1), r.get(2));
        let t = out.entry(id.clone()).or_insert_with(|| PgTable {
            id,
            oid: u32::try_from(r.get::<_, i64>(0)).unwrap_or(0),
            columns: vec![],
            key: vec![],
            replica_identity: ReplicaIdentity::from_char(r.get(3)),
        });
        t.columns.push(PgColumn {
            name: r.get(4),
            type_name: r.get(5),
            type_oid: u32::try_from(r.get::<_, i64>(6)).unwrap_or(0),
            typmod: r.get(7),
            not_null: r.get(8),
            element: r.get(9),
            enum_labels: r.get::<_, Option<Vec<String>>>(10).unwrap_or_default(),
            default_expr: r.get(11),
        });
    }
    let keys = c
        .query(
            "SELECT n.nspname::text, c.relname::text, a.attname::text \
             FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum \
             WHERE i.indisprimary \
               AND ($1::text IS NULL OR n.nspname = $1) AND ($2::text IS NULL OR c.relname = $2) \
             ORDER BY n.nspname, c.relname, k.ord",
            &[&schema, &table],
        )
        .await?;
    for r in keys {
        let id = TableId::new(db, r.get(0), r.get(1));
        if let Some(t) = out.get_mut(&id) {
            t.key.push(r.get(2));
        }
    }
    Ok(out)
}
