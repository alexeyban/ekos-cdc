//! One table's rows (EKOS RFC 0308 §6): the snapshot and scheduled loads decode them here.

use crate::MySqlConfig;
use crate::connector::{quote, server_defaults};
use crate::types::{self, Kind, Modes};
use anyhow::{Context, Result, anyhow};
use cdc_core::envelope::{Column, TableId};
use cdc_core::read::{Chunks, ReadRequest, Row, RowSink, table_def};
use ekos_ddl_replay::{SessionContext, TableDef as Model, TableId as ModelId, TableModel};
use mysql::prelude::Queryable;

pub(crate) fn decode(
    row: mysql::Row,
    table: &Model,
    cols: &[(Kind, usize)],
    modes: &Modes,
) -> Result<Row> {
    let cells: Vec<mysql::Value> = row.unwrap();
    cols.iter()
        .zip(&cells)
        .map(|((k, i), v)| {
            let c = &table.columns[*i];
            types::from_cell(c, *k, modes, v).with_context(|| format!("column {}", c.name))
        })
        .collect()
}

/// Reads in one read-only consistent snapshot: the server refuses a write in the predicate.
pub fn read(cfg: &MySqlConfig, req: &ReadRequest, sink: &mut dyn RowSink) -> Result<u64> {
    let mut c = cfg.endpoint.connect()?;
    let defaults = server_defaults(&mut c, cfg.flavor)?;
    c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
    c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")?;
    let (db, t) = (&req.schema, &req.table);
    let known: Option<u8> = c.exec_first(
        "SELECT 1 FROM information_schema.TABLES
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE'",
        (db, t),
    )?;
    known.ok_or_else(|| req.missing())?;
    let (_, ddl): (String, String) = c
        .query_first(format!("SHOW CREATE TABLE {}.{}", quote(db), quote(t)))?
        .ok_or_else(|| req.missing())?;
    let mut model = TableModel::new(defaults);
    let at = SessionContext {
        database: Some(db.clone()),
    };
    model
        .apply(&ddl, &at)
        .map_err(|e| anyhow!("table structure not understood: {e}\n{ddl}"))?;
    let table = model
        .table(&ModelId::new(db, t))
        .cloned()
        .ok_or_else(|| req.missing())?;
    let readable: Vec<(Kind, usize)> = table
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| Some((types::read_kind(c)?, i)))
        .collect();
    let names: Vec<&str> = readable
        .iter()
        .map(|(_, i)| table.columns[*i].name.as_str())
        .collect();
    let cols: Vec<(Kind, usize)> = req.pick(&names)?.into_iter().map(|i| readable[i]).collect();
    let columns = cols.iter().map(|(k, i)| Column {
        name: table.columns[*i].name.clone(),
        schema: types::schema(&table.columns[*i], *k, &cfg.modes),
    });
    let id = TableId::new(db, db, t);
    let def = table_def(id.clone(), columns.collect(), &table.primary_key);
    let mut out = Chunks::start(sink, &def, req.chunk)?;
    let list: Vec<String> = cols
        .iter()
        .map(|(_, i)| quote(&table.columns[*i].name))
        .collect();
    let sql = format!(
        "SELECT {} FROM {}.{}{}",
        list.join(", "),
        quote(db),
        quote(t),
        req.filter()
    );
    for row in c.query_iter(sql).with_context(|| format!("read {id}"))? {
        out.push(decode(row?, &table, &cols, &cfg.modes).with_context(|| format!("{id}"))?)?;
    }
    c.query_drop("COMMIT")?;
    out.finish()
}
