//! The initial snapshot (RFC 0302 §7).
//!
//! At SCN `S`: the oldest open transaction is read **from the PDB session** (from `CDB$ROOT` a common
//! user sees no PDB transaction, and one open across `S` would be lost — spike P1.1), schema history
//! is captured at `S`, then each captured table is read `AS OF SCN S`. Tables go in include-list
//! order, as Debezium does. Streaming then starts at the oldest open transaction, and every commit at
//! or below `S` is skipped because the snapshot already holds it.

use crate::history::Compiled;
use crate::miner;
use crate::stream::{Position, State};
use crate::types::{self, Kind};
use anyhow::{Context, Result};
use cdc_core::envelope::{Change, Op, OutRecord, TableId};
use cdc_runtime::pipeline::SourceMsg;
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Include-list order: each pattern's matches by name, then tables no pattern names (exclude lists
/// or no include list), by name.
pub fn ordered(tables: &[TableId], include: &[String]) -> Vec<TableId> {
    let mut out: Vec<TableId> = vec![];
    for p in include {
        let Ok(re) = regex::Regex::new(&format!("(?i)^(?:{p})$")) else {
            continue;
        };
        let mut m: Vec<&TableId> = tables
            .iter()
            .filter(|t| re.is_match(&t.schema_table()) && !out.contains(t))
            .collect();
        m.sort();
        out.extend(m.into_iter().cloned());
    }
    let mut rest: Vec<TableId> = tables
        .iter()
        .filter(|t| !out.contains(t))
        .cloned()
        .collect();
    rest.sort();
    out.extend(rest);
    out
}

struct Pending {
    def: Arc<Compiled>,
    change: Change,
    first_overall: bool,
    first_in_table: bool,
    /// No more rows of this table follow.
    table_end: bool,
}

/// Holds one row back so its marker can depend on what follows (Debezium's markers:
/// `last` > `first` > `last_in_data_collection` > `first_in_data_collection` > `true`).
struct Emitter<'a> {
    st: &'a State,
    pending: Option<Pending>,
    out: Vec<OutRecord>,
}

impl Emitter<'_> {
    fn flush(&mut self, last: bool) -> Result<()> {
        if let Some(mut p) = self.pending.take() {
            let m = if last {
                "last"
            } else if p.first_overall {
                "first"
            } else if p.table_end {
                "last_in_data_collection"
            } else if p.first_in_table {
                "first_in_data_collection"
            } else {
                "true"
            };
            p.change.source["snapshot"] = json!(m);
            let prepared = p
                .def
                .prepared
                .get_or_init(|| self.st.builder.prepare(&p.def.def));
            self.out.extend(self.st.builder.build_prepared(
                prepared,
                &p.change,
                cdc_core::envelope::now(),
            ));
            if self.out.len() >= 1024 {
                let records = std::mem::take(&mut self.out);
                self.st.send(SourceMsg::Records {
                    records,
                    offset: None,
                })?;
            }
        }
        Ok(())
    }

    fn push(&mut self, next: Pending) -> Result<()> {
        self.flush(false)?;
        self.pending = Some(next);
        Ok(())
    }

    fn end_table(&mut self) {
        if let Some(p) = &mut self.pending {
            p.table_end = true;
        }
    }
}

pub fn run(st: &mut State, with_data: bool) -> Result<()> {
    run_at(st, with_data, None)
}

/// Errors that say the database can no longer read a table as of an old SCN.
const TOO_OLD: [&str; 4] = ["ORA-01555", "ORA-08180", "ORA-08181", "ORA-01466"];

/// Whether every captured table can still be read as of `scn`.
fn readable_at(st: &State, scn: u64) -> Result<bool> {
    let owners = st.owners.clone();
    for t in crate::catalog::read_tables(&st.pdb, &st.cfg.db, &owners)? {
        if !st.filters.table(&t.id.schema, &t.id.table) {
            continue;
        }
        let sql = format!(
            "SELECT 1 FROM \"{}\".\"{}\" AS OF SCN {scn} WHERE ROWNUM = 1",
            t.id.schema, t.id.table
        );
        if let Err(e) = st
            .pdb
            .query(&sql, &[])
            .and_then(|mut r| r.next().transpose().map(|_| ()))
        {
            let text = e.to_string();
            if TOO_OLD.iter().any(|c| text.contains(c)) {
                tracing::warn!(table = %t.id, scn, error = %text, "the interrupted snapshot's SCN is no longer readable");
                return Ok(false);
            }
            return Err(e).with_context(|| format!("snapshot read of {}", t.id));
        }
    }
    Ok(true)
}

/// Snapshot, at `reuse = (scn, resume)` when an interrupted snapshot left them in the offset and the
/// database can still read that SCN (RFC 0303 §5), else at a new SCN.
pub fn run_at(st: &mut State, with_data: bool, reuse: Option<(u64, u64)>) -> Result<()> {
    st.metrics.snapshot_running.store(true, Ordering::Relaxed);
    let reuse = match reuse {
        Some((scn, resume)) if !with_data || readable_at(st, scn)? => Some((scn, resume)),
        _ => None,
    };
    let (scn, resume) = match reuse {
        Some(r) => {
            tracing::info!(scn = r.0, "resuming an interrupted snapshot at its SCN");
            r
        }
        None => {
            let scn = if with_data {
                stable_scn(st)?
            } else {
                miner::current_scn(st.mine())?
            };
            miner::flush(st.mine(), &st.cfg.flush_table)?;
            let oldest: Option<String> = st
                .pdb
                .query_row_as("SELECT TO_CHAR(MIN(start_scn)) FROM v$transaction", &[])?;
            let oldest: Option<u64> = oldest.map(|s| s.parse()).transpose()?;
            (
                scn,
                oldest.map(|o| o.saturating_sub(1)).unwrap_or(scn).min(scn),
            )
        }
    };
    tracing::info!(scn, resume, with_data, "snapshot");
    // Stored before the first row: a restart snapshots again at this SCN.
    st.pos = Position {
        resume_scn: resume,
        snapshot_scn: scn,
        snapshot_completed: false,
        ..Default::default()
    };
    st.send(st.offset_msg())?;
    let (tables, held_schema_event) = st.capture_schema(scn)?;
    let mut data_rows = 0u64;
    if with_data {
        let captured: Vec<TableId> = tables
            .iter()
            .filter(|t| st.filters.table(&t.id.schema, &t.id.table))
            .map(|t| t.id.clone())
            .collect();
        let include = st.cfg.include_list.clone();
        let order = ordered(&captured, &include);
        let start_ms = cdc_core::envelope::now().0;
        let mut defs = vec![];
        for id in &order {
            if let Some(c) =
                st.history
                    .compiled(id, scn + 1, &st.filters, &st.cfg.key_columns, &st.cfg.modes)
            {
                defs.push(c);
            }
        }
        let mut em = Emitter {
            st,
            pending: None,
            out: vec![],
        };
        let mut first_overall = true;
        for def in defs {
            let mut first_in_table = true;
            let sql = select_sql(&def, scn);
            let rows = em
                .st
                .pdb
                .query(&sql, &[])
                .with_context(|| format!("snapshot of {}", def.def.id))?;
            for row in rows {
                let row = row?;
                let mut after = Vec::with_capacity(def.cols.len());
                for (i, (k, _)) in def.cols.iter().enumerate() {
                    let v = match k {
                        Kind::Blob => match row.get::<_, Option<Vec<u8>>>(i)? {
                            Some(b) => types::from_text(
                                Kind::Raw,
                                &b.iter().map(|x| format!("{x:02x}")).collect::<String>(),
                                &em.st.cfg.modes,
                            )?,
                            None => Json::Null,
                        },
                        _ => match row.get::<_, Option<String>>(i)? {
                            Some(s) => types::from_text(*k, &s, &em.st.cfg.modes)
                                .with_context(|| format!("{}: value `{s}`", def.def.id))?,
                            None => Json::Null,
                        },
                    };
                    after.push(v);
                }
                let mut src =
                    em.st
                        .source_base(&def.def.id.schema, &def.def.id.table, start_ms, "true");
                src.insert("scn".into(), json!(scn.to_string()));
                let change = Change {
                    table: def.def.id.clone(),
                    op: Op::Read,
                    before: None,
                    after: Some(after),
                    source: Json::Object(src),
                };
                em.push(Pending {
                    def: def.clone(),
                    change,
                    first_overall,
                    first_in_table,
                    table_end: false,
                })?;
                data_rows += 1;
                em.st.metrics.rows_scanned.fetch_add(1, Ordering::Relaxed);
                first_overall = false;
                first_in_table = false;
            }
            em.end_table();
        }
        em.flush(true)?;
        let records = std::mem::take(&mut em.out);
        if !records.is_empty() {
            st.send(SourceMsg::Records {
                records,
                offset: None,
            })?;
        }
    }
    if let Some(mut rec) = held_schema_event {
        if data_rows == 0
            && let Some(v) = rec.value.as_mut()
        {
            let src = if st.cfg.schemas_enable {
                &mut v["payload"]["source"]
            } else {
                &mut v["source"]
            };
            src["snapshot"] = json!("last");
        }
        st.send(SourceMsg::Records {
            records: vec![rec],
            offset: None,
        })?;
    }
    st.pos = Position {
        resume_scn: resume,
        snapshot_scn: scn,
        snapshot_completed: true,
        ..Default::default()
    };
    st.metrics.snapshot_running.store(false, Ordering::Relaxed);
    st.metrics.snapshot_completed.store(true, Ordering::Relaxed);
    st.send(st.offset_msg())?;
    Ok(())
}

/// An SCN every captured table can be read at. A flashback read within a few seconds after a DDL on
/// the table fails with ORA-01466 (Oracle maps SCNs to time coarsely); wait and take a newer SCN.
fn stable_scn(st: &State) -> Result<u64> {
    let owners = st.owners.clone();
    let tables: Vec<TableId> = crate::catalog::read_tables(&st.pdb, &st.cfg.db, &owners)?
        .into_iter()
        .filter(|t| st.filters.table(&t.id.schema, &t.id.table))
        .map(|t| t.id)
        .collect();
    for attempt in 0..30 {
        let scn = miner::current_scn(st.mine())?;
        let mut changed = None;
        for id in &tables {
            let sql = format!(
                "SELECT 1 FROM \"{}\".\"{}\" AS OF SCN {scn} WHERE ROWNUM = 1",
                id.schema, id.table
            );
            if let Err(e) = st
                .pdb
                .query(&sql, &[])
                .and_then(|mut r| r.next().transpose().map(|_| ()))
            {
                if e.to_string().contains("ORA-01466") {
                    changed = Some(id.clone());
                    break;
                }
                return Err(e).with_context(|| format!("snapshot read of {id}"));
            }
        }
        match changed {
            None => return Ok(scn),
            Some(id) => {
                tracing::info!(table = %id, attempt, "table definition changed just before the snapshot SCN; waiting");
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }
    anyhow::bail!("ORA-01466 for 30 s: a table keeps changing definition; retry the snapshot later")
}

fn select_sql(c: &Compiled, scn: u64) -> String {
    let exprs: Vec<String> = c
        .cols
        .iter()
        .map(|(k, i)| types::snapshot_expr(&c.ora.columns[*i], *k))
        .collect();
    let list = if exprs.is_empty() {
        "1".to_string()
    } else {
        exprs.join(", ")
    };
    format!(
        "SELECT {list} FROM \"{}\".\"{}\" AS OF SCN {scn}",
        c.def.id.schema.replace('"', ""),
        c.def.id.table.replace('"', "")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn include_list_order_then_name() {
        let t = |n: &str| TableId::new("P", "APP", n);
        let all = vec![t("A"), t("B"), t("CONF_SENTINEL"), t("Z")];
        let o = ordered(
            &all,
            &["APP.Z".into(), "APP.A".into(), "APP.CONF_SENTINEL".into()],
        );
        assert_eq!(
            o.iter().map(|x| x.table.as_str()).collect::<Vec<_>>(),
            vec!["Z", "A", "CONF_SENTINEL", "B"]
        );
    }
}
