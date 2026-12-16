//! Incremental snapshots (EKOS RFC 0304), as Debezium runs them: requested through the signal
//! table, read in key-ordered chunks while streaming goes on, each chunk between two watermark rows
//! the connector writes to the signal table (the DBLog algorithm).
//!
//! For a chunk: commit `<id>-open`, read the next rows by key, commit `<id>-close`. When the
//! stream reaches the open row, every change to a key of the chunk drops that row from the chunk
//! (the change is newer); at the close row the rest are emitted as `op: r` with
//! `source.snapshot = "incremental"` and the close row's position, as Debezium 3.7.1 does.

use crate::history::Compiled;
use crate::types::{self, Kind};
use anyhow::{Context, Result, bail};
use cdc_core::envelope::TableId;
use oracle::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::HashMap;

/// A running incremental snapshot, kept in the offset (`ekos_incremental`) so a restart goes on
/// after the last emitted chunk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incremental {
    /// The signal's id (Debezium's correlation id).
    pub correlation: String,
    /// Tables still to read (`DB.SCHEMA.TABLE`), the current one first.
    pub tables: Vec<String>,
    /// The key of the last row emitted from the current table, as text per key column.
    #[serde(default)]
    pub last_key: Option<Vec<String>>,
    /// The current table's largest key when its reading started: rows inserted above it later are
    /// streamed, not snapshotted.
    #[serde(default)]
    pub max_key: Option<Vec<String>>,
}

/// The chunk in flight between its two watermarks. Never in the offset: a restart reads it again.
#[derive(Debug, Clone)]
pub struct Window {
    pub id: String,
    pub table: TableId,
    pub open_seen: bool,
    /// Key (as JSON text of the event's key values) → the row's values, in key order.
    pub rows: Vec<(String, Vec<Json>)>,
    pub index: HashMap<String, usize>,
    pub dropped: Vec<bool>,
    /// The chunk's last key as text, the next chunk's lower bound.
    pub last_key: Option<Vec<String>>,
}

impl Window {
    /// A change to `key` committed inside the window: the chunk's row for it is older.
    pub fn drop_key(&mut self, key: &str) {
        if let Some(i) = self.index.get(key) {
            self.dropped[*i] = true;
        }
    }

    pub fn remaining(&self) -> impl Iterator<Item = &Vec<Json>> {
        self.rows
            .iter()
            .zip(&self.dropped)
            .filter(|(_, d)| !**d)
            .map(|((_, v), _)| v)
    }
}

/// A row of the signal table.
#[derive(Debug, Clone, PartialEq)]
pub enum Signal {
    /// `execute-snapshot` of type `incremental` for tables matching these expressions.
    Execute {
        id: String,
        collections: Vec<String>,
    },
    /// `stop-snapshot`: these tables (all, when empty) leave the running snapshot.
    Stop {
        collections: Vec<String>,
    },
    Open {
        id: String,
    },
    Close {
        id: String,
    },
    /// Another type, or a blocking snapshot: logged, not acted on.
    Other(String),
}

/// Reads a signal row (`id`, `type`, `data`).
pub fn parse_signal(id: &str, kind: &str, data: &str) -> Result<Signal> {
    let collections = |d: &Json| -> Vec<String> {
        d["data-collections"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    };
    Ok(match kind {
        "execute-snapshot" => {
            let d: Json = serde_json::from_str(data).context("execute-snapshot data")?;
            let t = d["type"].as_str().unwrap_or("incremental");
            if !t.eq_ignore_ascii_case("incremental") {
                return Ok(Signal::Other(format!("execute-snapshot of type {t}")));
            }
            if d["additional-conditions"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
                || d.get("additional-condition").is_some_and(|c| !c.is_null())
            {
                bail!(
                    "additional conditions are not supported by ekos-cdc's incremental snapshots"
                );
            }
            Signal::Execute {
                id: id.to_string(),
                collections: collections(&d),
            }
        }
        "stop-snapshot" => {
            let d: Json = serde_json::from_str(if data.is_empty() { "{}" } else { data })
                .context("stop-snapshot data")?;
            Signal::Stop {
                collections: collections(&d),
            }
        }
        "snapshot-window-open" => Signal::Open {
            id: id.trim_end_matches("-open").to_string(),
        },
        "snapshot-window-close" => Signal::Close {
            id: id.trim_end_matches("-close").to_string(),
        },
        other => Signal::Other(other.to_string()),
    })
}

/// Tables matching the signal's expressions (anchored, as Debezium matches data collections), in
/// the signal's order.
pub fn matching(collections: &[String], captured: &[TableId]) -> Result<Vec<String>> {
    let mut out = vec![];
    for c in collections {
        let re = regex::Regex::new(&format!("^(?:{c})$"))
            .with_context(|| format!("data collection `{c}`"))?;
        for t in captured {
            let name = format!("{}.{}.{}", t.db, t.schema, t.table);
            if re.is_match(&name) && !out.contains(&name) {
                out.push(name);
            }
        }
    }
    Ok(out)
}

/// The key column's text form and the comparison operand for it.
fn key_forms(data_type: &str, col: &str) -> Result<(String, String)> {
    let c = format!("\"{}\"", col.replace('"', ""));
    let base = data_type.split('(').next().unwrap_or("").trim();
    Ok(match base {
        // Every session runs with NLS_NUMERIC_CHARACTERS '.,' (`types::NLS`).
        "NUMBER" | "INTEGER" | "FLOAT" | "BINARY_FLOAT" | "BINARY_DOUBLE" => {
            (format!("TO_CHAR({c})"), "TO_NUMBER(:{n})".into())
        }
        "VARCHAR2" | "NVARCHAR2" | "CHAR" | "NCHAR" => (c.clone(), ":{n}".into()),
        "DATE" => (
            format!("TO_CHAR({c}, 'SYYYY-MM-DD HH24:MI:SS')"),
            "TO_DATE(:{n}, 'SYYYY-MM-DD HH24:MI:SS')".into(),
        ),
        b if b.starts_with("TIMESTAMP") => (
            format!("TO_CHAR({c}, 'SYYYY-MM-DD HH24:MI:SS.FF9')"),
            "TO_TIMESTAMP(:{n}, 'SYYYY-MM-DD HH24:MI:SS.FF9')".into(),
        ),
        other => {
            bail!("an incremental snapshot needs a key of numbers, text or dates; {col} is {other}")
        }
    })
}

/// `(k1, k2, …) <op> (v1, v2, …)` written out, since Oracle has no row-value comparison:
/// `k1 > v1 OR (k1 = v1 AND k2 > v2) …`, with `= ` on the last for `<=`.
fn tuple_cmp(cols: &[String], operands: &[String], strict: &str, inclusive: bool) -> String {
    let mut ors = vec![];
    for i in 0..cols.len() {
        let mut ands: Vec<String> = (0..i)
            .map(|j| format!("{} = {}", cols[j], operands[j]))
            .collect();
        let last = i == cols.len() - 1;
        let op = if last && inclusive {
            format!("{strict}=")
        } else {
            strict.to_string()
        };
        ands.push(format!("{} {op} {}", cols[i], operands[i]));
        ors.push(format!("({})", ands.join(" AND ")));
    }
    format!("({})", ors.join(" OR "))
}

/// The key columns of a table: (quoted column, its text form, its operand template).
fn key_columns(c: &Compiled) -> Result<Vec<(String, String, String)>> {
    if c.def.key.is_empty() {
        bail!(
            "{} has no key: an incremental snapshot reads by key",
            c.def.id
        );
    }
    c.def
        .key
        .iter()
        .map(|k| {
            let col = c
                .ora
                .columns
                .iter()
                .find(|o| o.name == *k)
                .with_context(|| format!("key column {k} of {}", c.def.id))?;
            let (text, operand) = key_forms(&col.data_type, k)?;
            Ok((format!("\"{}\"", k.replace('"', "")), text, operand))
        })
        .collect()
}

fn table_ref(c: &Compiled) -> String {
    format!(
        "\"{}\".\"{}\"",
        c.def.id.schema.replace('"', ""),
        c.def.id.table.replace('"', "")
    )
}

/// The table's largest key now, or `None` when it is empty.
pub fn max_key(pdb: &Connection, c: &Compiled) -> Result<Option<Vec<String>>> {
    let keys = key_columns(c)?;
    let texts: Vec<String> = keys.iter().map(|k| k.1.clone()).collect();
    let order: Vec<String> = keys.iter().map(|k| format!("{} DESC", k.0)).collect();
    let sql = format!(
        "SELECT {} FROM {} ORDER BY {} FETCH FIRST 1 ROWS ONLY",
        texts.join(", "),
        table_ref(c),
        order.join(", ")
    );
    let mut rows = pdb.query(&sql, &[])?;
    match rows.next() {
        None => Ok(None),
        Some(r) => {
            let r = r?;
            let mut out = vec![];
            for i in 0..keys.len() {
                out.push(r.get::<_, String>(i)?);
            }
            Ok(Some(out))
        }
    }
}

/// The chunk SQL: the row's columns as the snapshot reads them, then the key as text; rows after
/// `after` and at or below `max`, in key order, at most `n`.
pub fn chunk_sql(c: &Compiled, after: Option<&[String]>, n: u64) -> Result<(String, usize)> {
    let keys = key_columns(c)?;
    let exprs: Vec<String> = c
        .cols
        .iter()
        .map(|(k, i)| types::snapshot_expr(&c.ora.columns[*i], *k))
        .collect();
    let cols: Vec<String> = keys.iter().map(|k| k.0.clone()).collect();
    let texts: Vec<String> = keys.iter().map(|k| k.1.clone()).collect();
    let mut bind = 0;
    let mut operands = |_: ()| -> Vec<String> {
        keys.iter()
            .map(|k| {
                bind += 1;
                k.2.replace("{n}", &bind.to_string())
            })
            .collect()
    };
    let mut wheres = vec![];
    if after.is_some() {
        wheres.push(tuple_cmp(&cols, &operands(()), ">", false));
    }
    wheres.push(tuple_cmp(&cols, &operands(()), "<", true));
    let list = if exprs.is_empty() {
        texts.join(", ")
    } else {
        format!("{}, {}", exprs.join(", "), texts.join(", "))
    };
    Ok((
        format!(
            "SELECT {list} FROM {} WHERE {} ORDER BY {} FETCH FIRST {n} ROWS ONLY",
            table_ref(c),
            wheres.join(" AND "),
            cols.join(", ")
        ),
        c.cols.len(),
    ))
}

/// A chunk row's values (as the snapshot converts them) and its key text.
pub fn row_values(
    c: &Compiled,
    row: &oracle::Row,
    n_cols: usize,
    n_keys: usize,
    modes: &types::Modes,
) -> Result<(Vec<Json>, Vec<String>)> {
    let mut after = Vec::with_capacity(n_cols);
    for (i, (k, _)) in c.cols.iter().enumerate() {
        let v = match k {
            Kind::Blob => match row.get::<_, Option<Vec<u8>>>(i)? {
                Some(b) => types::from_text(
                    Kind::Raw,
                    &b.iter().map(|x| format!("{x:02x}")).collect::<String>(),
                    modes,
                )?,
                None => Json::Null,
            },
            _ => match row.get::<_, Option<String>>(i)? {
                Some(s) => types::from_text(*k, &s, modes)?,
                None => Json::Null,
            },
        };
        after.push(v);
    }
    let mut key = vec![];
    for j in 0..n_keys {
        key.push(row.get::<_, String>(n_cols + j)?);
    }
    Ok((after, key))
}

/// The positions of the key columns among the event's columns.
pub fn key_positions(c: &Compiled) -> Vec<usize> {
    c.def
        .key
        .iter()
        .filter_map(|k| c.def.columns.iter().position(|col| col.name == *k))
        .collect()
}

/// An event's key, comparable across a chunk row and a streamed change: its key values as JSON.
pub fn key_of(values: &[Json], positions: &[usize]) -> String {
    let k: Vec<&Json> = positions.iter().filter_map(|p| values.get(*p)).collect();
    serde_json::to_string(&k).unwrap_or_default()
}

/// The watermark row's data, shaped like Debezium's.
pub fn window_data(kind: &str, correlation: &str, tables: &[String]) -> String {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let stamp = if kind == "open" {
        "openWindowTimestamp"
    } else {
        "closeWindowTimestamp"
    };
    json!({ stamp: now, "correlationId": correlation, "dataCollections": tables }).to_string()
}

impl crate::stream::State {
    /// While a chunk's window is open, a change to one of its keys drops the chunk's row; a row
    /// of the signal table is kept for [`Self::process_signals`].
    pub(crate) fn observe_for_incremental(
        &mut self,
        c: &Compiled,
        ch: &cdc_core::envelope::Change,
    ) {
        if let Some((schema, table)) = &self.signal_table
            && ch.table.schema == *schema
            && ch.table.table == *table
            && ch.op == cdc_core::envelope::Op::Create
            && let Some(after) = &ch.after
        {
            let col = |n: &str| {
                c.def
                    .columns
                    .iter()
                    .position(|x| x.name.eq_ignore_ascii_case(n))
                    .and_then(|i| after.get(i))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string()
            };
            self.signals
                .push((col("ID"), col("TYPE"), col("DATA"), ch.source.clone()));
        }
        if let Some(w) = &mut self.window
            && w.open_seen
            && w.table == ch.table
        {
            let pos = key_positions(c);
            for side in [&ch.before, &ch.after].into_iter().flatten() {
                w.drop_key(&key_of(side, &pos));
            }
        }
    }

    /// Acts on the signal rows of the transaction just emitted.
    pub(crate) fn process_signals(&mut self) -> Result<()> {
        for (id, kind, data, source) in std::mem::take(&mut self.signals) {
            let signal = match parse_signal(&id, &kind, &data) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(signal = %id, error = %e, "signal not acted on");
                    continue;
                }
            };
            match signal {
                Signal::Execute { id, collections } => {
                    let captured: Vec<TableId> = self
                        .history
                        .known_tables()
                        .into_iter()
                        .filter(|t| self.filters.table(&t.schema, &t.table))
                        .filter(|t| {
                            self.signal_table
                                .as_ref()
                                .is_none_or(|(s, n)| !(t.schema == *s && t.table == *n))
                        })
                        .collect();
                    let tables = matching(&collections, &captured)?;
                    tracing::info!(signal = %id, ?tables, "incremental snapshot requested");
                    if tables.is_empty() {
                        continue;
                    }
                    match &mut self.pos.incremental {
                        // Debezium queues the tables of a second request behind the running one.
                        Some(run) => {
                            for t in tables {
                                if !run.tables.contains(&t) {
                                    run.tables.push(t);
                                }
                            }
                        }
                        None => {
                            self.pos.incremental = Some(Incremental {
                                correlation: id,
                                tables,
                                last_key: None,
                                max_key: None,
                            })
                        }
                    }
                }
                Signal::Stop { collections } => {
                    if let Some(run) = &mut self.pos.incremental {
                        if collections.is_empty() {
                            self.pos.incremental = None;
                            self.window = None;
                        } else {
                            let stop: Vec<String> = run
                                .tables
                                .iter()
                                .filter(|t| {
                                    collections.iter().any(|c| {
                                        regex::Regex::new(&format!("^(?:{c})$"))
                                            .is_ok_and(|r| r.is_match(t))
                                    })
                                })
                                .cloned()
                                .collect();
                            run.tables.retain(|t| !stop.contains(t));
                            if run.tables.is_empty() {
                                self.pos.incremental = None;
                                self.window = None;
                            }
                        }
                        tracing::info!("incremental snapshot stopped by signal");
                    }
                }
                Signal::Open { id } => {
                    if let Some(w) = &mut self.window
                        && w.id == id
                    {
                        w.open_seen = true;
                    }
                }
                Signal::Close { id } => {
                    if self
                        .window
                        .as_ref()
                        .is_some_and(|w| w.id == id && w.open_seen)
                    {
                        let w = self.window.take().expect("window");
                        self.emit_chunk(w, source)?;
                    }
                }
                Signal::Other(t) => tracing::info!(signal = %id, kind = %t, "signal ignored"),
            }
        }
        Ok(())
    }

    /// The chunk's remaining rows as `op: r`, with the close row's position (as Debezium does).
    fn emit_chunk(&mut self, w: Window, close_source: Json) -> Result<()> {
        let c = self
            .history
            .compiled(
                &w.table,
                u64::MAX,
                &self.filters,
                &self.cfg.key_columns,
                &self.cfg.modes,
            )
            .with_context(|| format!("no schema for {}", w.table))?;
        let prepared = c.prepared.get_or_init(|| self.builder.prepare(&c.def));
        let now = cdc_core::envelope::now();
        let mut records = vec![];
        for after in w.remaining() {
            let mut src = close_source.clone();
            src["schema"] = json!(w.table.schema);
            src["table"] = json!(w.table.table);
            src["snapshot"] = json!("incremental");
            src["ts_ms"] = json!(now.0);
            src["ts_us"] = json!(now.1);
            src["ts_ns"] = json!(now.2);
            let ch = cdc_core::envelope::Change {
                table: w.table.clone(),
                op: cdc_core::envelope::Op::Read,
                before: None,
                after: Some(after.clone()),
                source: src,
            };
            records.extend(self.builder.build_prepared(prepared, &ch, now));
        }
        let n = records.len();
        let done = w.last_key.is_none();
        if let Some(run) = &mut self.pos.incremental {
            if done {
                // An empty chunk: the table is read; the next one starts from its first key.
                run.tables.retain(|t| {
                    *t != format!("{}.{}.{}", w.table.db, w.table.schema, w.table.table)
                });
                run.last_key = None;
                run.max_key = None;
                if run.tables.is_empty() {
                    tracing::info!(correlation = %run.correlation, "incremental snapshot completed");
                    self.pos.incremental = None;
                }
            } else {
                run.last_key = w.last_key.clone();
            }
        }
        tracing::debug!(table = %w.table, rows = n, "incremental snapshot chunk");
        self.send(cdc_runtime::pipeline::SourceMsg::Records {
            records,
            offset: Some(self.pos.to_json()),
        })
    }

    /// After a mining window: with a snapshot running and no chunk in flight, read the next chunk
    /// between two committed watermarks.
    pub(crate) fn incremental_tick(&mut self) -> Result<()> {
        if self.window.is_some() {
            return Ok(());
        }
        let Some(run) = self.pos.incremental.clone() else {
            return Ok(());
        };
        let Some((sig_schema, sig_table)) = self.signal_table.clone() else {
            tracing::error!(
                "an incremental snapshot is running but signal.data.collection is not set"
            );
            self.pos.incremental = None;
            return Ok(());
        };
        let Some(current) = run.tables.first() else {
            self.pos.incremental = None;
            return Ok(());
        };
        let parts: Vec<&str> = current.split('.').collect();
        let id = TableId::new(parts[0], parts[1], parts[2]);
        let Some(c) = self.history.compiled(
            &id,
            u64::MAX,
            &self.filters,
            &self.cfg.key_columns,
            &self.cfg.modes,
        ) else {
            tracing::warn!(table = %id, "no schema; skipped by the incremental snapshot");
            if let Some(r) = &mut self.pos.incremental {
                r.tables.remove(0);
            }
            return Ok(());
        };
        // The largest key, read once per table: rows above it are new and streamed.
        let max = match &run.max_key {
            Some(m) => Some(m.clone()),
            None => {
                let m = max_key(&self.pdb, &c)?;
                if let Some(r) = &mut self.pos.incremental {
                    r.max_key = m.clone();
                }
                m
            }
        };
        let window_id = uuid::Uuid::new_v4().to_string();
        let insert = format!(
            "INSERT INTO \"{}\".\"{}\" (ID, TYPE, DATA) VALUES (:1, :2, :3)",
            sig_schema, sig_table
        );
        let watermark = |kind: &str| -> Result<()> {
            self.pdb.execute(
                &insert,
                &[
                    &format!("{window_id}-{kind}"),
                    &format!("snapshot-window-{kind}"),
                    &window_data(kind, &run.correlation, &run.tables),
                ],
            )?;
            self.pdb.commit()?;
            Ok(())
        };
        watermark("open").context("write the window's open watermark to the signal table")?;
        let mut rows = vec![];
        let mut last_key = None;
        if let Some(max) = &max {
            let (sql, n_cols) = chunk_sql(&c, run.last_key.as_deref(), self.cfg.incremental_chunk)?;
            let mut binds: Vec<String> = run.last_key.clone().unwrap_or_default();
            binds.extend(max.iter().cloned());
            let params: Vec<&dyn oracle::sql_type::ToSql> = binds
                .iter()
                .map(|b| b as &dyn oracle::sql_type::ToSql)
                .collect();
            let pos = key_positions(&c);
            for row in self.pdb.query(&sql, &params)? {
                let row = row?;
                let (after, key) = row_values(&c, &row, n_cols, c.def.key.len(), &self.cfg.modes)?;
                rows.push((key_of(&after, &pos), after));
                last_key = Some(key);
            }
        }
        watermark("close").context("write the window's close watermark to the signal table")?;
        let index = rows
            .iter()
            .enumerate()
            .map(|(i, (k, _))| (k.clone(), i))
            .collect();
        let dropped = vec![false; rows.len()];
        self.window = Some(Window {
            id: window_id,
            table: id,
            open_seen: false,
            rows,
            index,
            dropped,
            last_key,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signals_parse_as_debezium_writes_them() {
        assert_eq!(
            parse_signal(
                "s1",
                "execute-snapshot",
                r#"{"data-collections": ["FREEPDB1.APP.ISNAP"], "type": "incremental"}"#
            )
            .unwrap(),
            Signal::Execute {
                id: "s1".into(),
                collections: vec!["FREEPDB1.APP.ISNAP".into()]
            }
        );
        assert!(matches!(
            parse_signal(
                "s",
                "execute-snapshot",
                r#"{"data-collections": [], "type": "blocking"}"#
            )
            .unwrap(),
            Signal::Other(_)
        ));
        assert!(
            parse_signal(
                "s",
                "execute-snapshot",
                r#"{"data-collections": ["X"], "additional-conditions": [{"data-collection": "X", "filter": "a > 1"}]}"#
            )
            .is_err()
        );
        assert_eq!(
            parse_signal("ab-open", "snapshot-window-open", "{}").unwrap(),
            Signal::Open { id: "ab".into() }
        );
        assert_eq!(
            parse_signal("ab-close", "snapshot-window-close", "{}").unwrap(),
            Signal::Close { id: "ab".into() }
        );
    }

    #[test]
    fn data_collections_match_anchored_in_order() {
        let t = |n: &str| TableId::new("FREEPDB1", "APP", n);
        let captured = vec![t("A"), t("AB"), t("B")];
        assert_eq!(
            matching(
                &["FREEPDB1.APP.B".into(), "FREEPDB1.APP.A.*".into()],
                &captured
            )
            .unwrap(),
            vec!["FREEPDB1.APP.B", "FREEPDB1.APP.A", "FREEPDB1.APP.AB"]
        );
        assert!(
            matching(&["FREEPDB1.APP.A".into()], &[t("AB")])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn composite_keys_compare_lexicographically() {
        let c = vec!["\"A\"".to_string(), "\"B\"".to_string()];
        let v = vec![":1".to_string(), ":2".to_string()];
        assert_eq!(
            tuple_cmp(&c, &v, ">", false),
            "((\"A\" > :1) OR (\"A\" = :1 AND \"B\" > :2))"
        );
        assert_eq!(
            tuple_cmp(&c, &v, "<", true),
            "((\"A\" < :1) OR (\"A\" = :1 AND \"B\" <= :2))"
        );
    }

    #[test]
    fn a_window_drops_rows_changed_inside_it() {
        let mut w = Window {
            id: "w".into(),
            table: TableId::new("D", "S", "T"),
            open_seen: true,
            rows: vec![
                ("[1]".into(), vec![json!(1)]),
                ("[2]".into(), vec![json!(2)]),
            ],
            index: [("[1]".to_string(), 0), ("[2]".to_string(), 1)].into(),
            dropped: vec![false, false],
            last_key: None,
        };
        w.drop_key("[2]");
        w.drop_key("[9]");
        assert_eq!(w.remaining().collect::<Vec<_>>(), vec![&vec![json!(1)]]);
        assert_eq!(key_of(&[json!(7), json!("x")], &[0]), "[7]");
    }
}
