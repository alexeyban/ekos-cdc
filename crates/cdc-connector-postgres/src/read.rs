//! One table's rows, streamed (EKOS RFC 0308 §6): the snapshot and scheduled loads decode them here.

use crate::PostgresConfig;
use crate::catalog;
use crate::connector::quote;
use crate::types::{Modes, PgColumn};
use anyhow::{Context, Result};
use cdc_core::envelope::{Column, TableId};
use cdc_core::read::{Chunks, ReadRequest, Row, RowSink, table_def};
use futures_util::StreamExt;
use tokio_postgres::SimpleQueryMessage;

pub(crate) fn select(id: &TableId, cols: &[PgColumn]) -> String {
    let list: Vec<String> = cols.iter().map(|c| quote(&c.name)).collect();
    format!(
        "SELECT {} FROM {}.{}",
        list.join(", "),
        quote(&id.schema),
        quote(&id.table)
    )
}

/// The rows of `sql` as they arrive. `simple_query` would hold the whole table in memory.
pub(crate) async fn stream(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<std::pin::Pin<Box<tokio_postgres::SimpleQueryStream>>> {
    Ok(Box::pin(
        client
            .simple_query_raw(sql)
            .await
            .with_context(|| sql.to_string())?,
    ))
}

/// The next message's row, `None` for a message that is not one.
pub(crate) fn decode(
    m: &SimpleQueryMessage,
    cols: &[PgColumn],
    modes: &Modes,
) -> Result<Option<Row>> {
    let SimpleQueryMessage::Row(r) = m else {
        return Ok(None);
    };
    let values = cols.iter().enumerate().map(|(i, c)| {
        c.value(r.get(i), modes)
            .with_context(|| format!("column {}", c.name))
    });
    Ok(Some(values.collect::<Result<_>>()?))
}

/// Reads in one read-only `REPEATABLE READ` transaction: the server refuses a write in the predicate.
pub async fn read(cfg: &PostgresConfig, req: &ReadRequest, sink: &mut dyn RowSink) -> Result<u64> {
    let client = cfg.endpoint.connect(false).await?;
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let id = TableId::new(&cfg.endpoint.dbname, &req.schema, &req.table);
    let table = catalog::read_tables(&client, &cfg.endpoint.dbname)
        .await?
        .remove(&id)
        .ok_or_else(|| req.missing())?;
    let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    let cols: Vec<PgColumn> = req
        .pick(&names)?
        .into_iter()
        .map(|i| table.columns[i].clone())
        .collect();
    let columns = cols.iter().map(|c| Column {
        name: c.name.clone(),
        schema: c.schema(&cfg.modes),
    });
    let def = table_def(id.clone(), columns.collect(), &table.key);
    let mut out = Chunks::start(sink, &def, req.chunk)?;
    let mut rows = stream(&client, &(select(&id, &cols) + &req.filter())).await?;
    while let Some(m) = rows.next().await {
        let m = m.with_context(|| format!("read {id}"))?;
        if let Some(r) = decode(&m, &cols, &cfg.modes)? {
            out.push(r)?;
        }
    }
    drop(rows);
    client.batch_execute("COMMIT").await?;
    out.finish()
}
