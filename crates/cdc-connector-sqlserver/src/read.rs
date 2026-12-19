//! One table's rows, streamed (EKOS RFC 0308 §6): the snapshot and scheduled loads decode them here.

use crate::SqlServerConfig;
use crate::catalog::{self, SqlTable};
use crate::conn::{self, Conn};
use crate::types::{self, Kind, Modes, quote};
use anyhow::{Context, Result};
use cdc_core::envelope::{Column, TableId};
use cdc_core::read::{Chunks, ReadRequest, Row, RowSink, table_def};
use futures_util::StreamExt;

/// The rows of `sql` as they arrive; [`conn::rows`] would hold the whole table in memory.
pub(crate) async fn stream<'a>(
    c: &'a mut Conn,
    sql: &str,
) -> Result<futures_util::stream::BoxStream<'a, tiberius::Result<tiberius::Row>>> {
    let rows = c
        .query(sql, &[])
        .await
        .with_context(|| format!("query failed: {sql}"))?
        .into_row_stream();
    Ok(rows.boxed())
}

pub(crate) fn decode(
    row: tiberius::Row,
    kinds: impl Iterator<Item = Kind>,
    modes: &Modes,
) -> Result<Row> {
    kinds
        .zip(&conn::cells(row))
        .map(|(k, cell)| types::value(k, cell, modes))
        .collect()
}

/// Reads with one statement under `READ COMMITTED`. SQL Server has no read-only transaction: the login
/// must have no right to write.
pub async fn read(cfg: &SqlServerConfig, req: &ReadRequest, sink: &mut dyn RowSink) -> Result<u64> {
    let db = cfg.databases.first().context("database.names")?;
    let mut c = cfg.endpoint.connect(Some(db)).await?;
    let id = TableId::new(db, &req.schema, &req.table);
    let table = catalog::read_tables(&mut c, db)
        .await?
        .into_iter()
        .find(|t| t.id == id)
        .ok_or_else(|| req.missing())?;
    let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    let picked = req.pick(&names)?;
    let t = SqlTable {
        columns: picked.iter().map(|i| table.columns[*i].clone()).collect(),
        ..table.clone()
    };
    let mut kinds = vec![];
    let mut columns = vec![];
    for c in &t.columns {
        let k = c.kind().with_context(|| format!("{id}.{}", c.name))?;
        kinds.push(k);
        columns.push(Column {
            name: c.name.clone(),
            schema: types::schema(k, c.nullable, &cfg.modes),
        });
    }
    let def = table_def(id.clone(), columns, &t.primary_key);
    let mut out = Chunks::start(sink, &def, req.chunk)?;
    let list: Vec<String> = t.columns.iter().map(|c| c.select_expr("")).collect();
    let sql = format!(
        "SELECT {} FROM {}.{}.{}{}",
        list.join(", "),
        catalog::db(db),
        quote(&id.schema),
        quote(&id.table),
        req.filter()
    );
    let mut rows = stream(&mut c, &sql).await?;
    while let Some(r) = rows.next().await {
        let r = r.with_context(|| format!("read {id}"))?;
        out.push(decode(r, kinds.iter().copied(), &cfg.modes)?)?;
    }
    out.finish()
}
