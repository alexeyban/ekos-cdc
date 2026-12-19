//! One table's rows (EKOS RFC 0308 §6): the snapshot and scheduled loads decode them here.

use crate::OracleConfig;
use crate::catalog;
use crate::types::{self, Kind, Modes};
use anyhow::{Context, Result};
use cdc_core::envelope::{Column, TableId};
use cdc_core::read::{Chunks, ReadRequest, Row, RowSink, table_def};
use serde_json::Value as Json;

pub(crate) fn decode(
    row: &oracle::Row,
    kinds: impl Iterator<Item = Kind>,
    modes: &Modes,
) -> Result<Row> {
    let mut out = vec![];
    for (i, k) in kinds.enumerate() {
        out.push(match k {
            Kind::Blob => match row.get::<_, Option<Vec<u8>>>(i)? {
                Some(b) => {
                    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
                    types::from_text(Kind::Raw, &hex, modes)?
                }
                None => Json::Null,
            },
            _ => match row.get::<_, Option<String>>(i)? {
                Some(s) => {
                    types::from_text(k, &s, modes).with_context(|| format!("value `{s}`"))?
                }
                None => Json::Null,
            },
        });
    }
    Ok(out)
}

/// Reads in one read-only transaction: the rows are the table's as it was when the read began, and the
/// server refuses a write in the predicate.
pub fn read(cfg: &OracleConfig, req: &ReadRequest, sink: &mut dyn RowSink) -> Result<u64> {
    let c = cfg.connect_pdb()?;
    let id = TableId::new(&cfg.db, &req.schema, &req.table);
    let table = catalog::read_table(&c, &id)?.ok_or_else(|| req.missing())?;
    let readable: Vec<(usize, Kind)> = table
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| Some((i, types::kind(c)?)))
        .collect();
    let names: Vec<&str> = readable
        .iter()
        .map(|(i, _)| table.columns[*i].name.as_str())
        .collect();
    let cols: Vec<(usize, Kind)> = req.pick(&names)?.into_iter().map(|i| readable[i]).collect();
    let columns = cols.iter().map(|(i, k)| Column {
        name: table.columns[*i].name.clone(),
        schema: types::schema(&table.columns[*i], *k, &cfg.modes),
    });
    let def = table_def(id.clone(), columns.collect(), &table.primary_key);
    let mut out = Chunks::start(sink, &def, req.chunk)?;
    let list: Vec<String> = cols
        .iter()
        .map(|(i, k)| types::snapshot_expr(&table.columns[*i], *k))
        .collect();
    let q = |s: &str| format!("\"{}\"", s.replace('"', ""));
    let sql = format!(
        "SELECT {} FROM {}.{}{}",
        list.join(", "),
        q(&id.schema),
        q(&id.table),
        req.filter()
    );
    c.execute("SET TRANSACTION READ ONLY", &[])?;
    let rows = c.query(&sql, &[]).with_context(|| format!("read {id}"))?;
    for row in rows {
        out.push(
            decode(&row?, cols.iter().map(|c| c.1), &cfg.modes).with_context(|| format!("{id}"))?,
        )?;
    }
    c.rollback()?;
    out.finish()
}
