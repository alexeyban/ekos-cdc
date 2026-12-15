//! Transaction buffer: rows grouped by XID, released at COMMIT in commit order, dropped at
//! ROLLBACK. Holds the state needed for an exact restart.
//!
//! Restart position (the future offset):
//! - `resume_scn`: mining restarts at `SCN > resume_scn`. It is at most one below the start SCN of
//!   every transaction still open, so a transaction open across a crash is rebuilt from its START.
//! - `last_commit_scn` + `xids_at_last_commit`: a transaction whose commit is at or below this
//!   position was already emitted and is skipped on replay.

use crate::miner::Row;
use crate::redo;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Position {
    pub resume_scn: u64,
    pub last_commit_scn: u64,
    pub xids_at_last_commit: Vec<String>,
    /// Set by a snapshot: every transaction committed at or below it is in the snapshot.
    #[serde(default)]
    pub snapshot_scn: u64,
}

struct Event {
    row: Row,
    /// Full SQL_REDO with continuation rows joined.
    redo: String,
}

struct Tx {
    start_scn: u64,
    /// START was seen (false when mining began inside the transaction).
    started: bool,
    /// USERNAME is filled only in the mining session that sees the transaction's first redo;
    /// rows mined in a later window say UNKNOWN, so the name is kept here.
    username: Option<String>,
    events: Vec<Event>,
    /// A statement continued over several rows (CSF = 1): text so far and its first row.
    pending: Option<(String, Row)>,
}

pub struct Buffer {
    open: HashMap<String, Tx>,
    pub pos: Position,
    pub stats: Stats,
}

#[derive(Debug, Default, Serialize)]
pub struct Stats {
    pub rows: u64,
    pub emitted_tx: u64,
    pub emitted_events: u64,
    pub skipped_replayed_tx: u64,
    pub rolled_back_tx: u64,
    pub undone_rows: u64,
    pub undo_without_match: u64,
    pub partial_tx: u64,
    pub parse_errors: u64,
    pub max_open_tx: usize,
}

impl Buffer {
    pub fn new(pos: Position) -> Self {
        Buffer {
            open: HashMap::new(),
            pos,
            stats: Stats::default(),
        }
    }

    fn tx(&mut self, xid: &str, scn: u64) -> &mut Tx {
        self.open.entry(xid.to_string()).or_insert_with(|| Tx {
            start_scn: scn,
            started: false,
            username: None,
            events: vec![],
            pending: None,
        })
    }

    /// Feeds one row. Returns the JSON lines of a transaction committed by it, in order.
    pub fn push(&mut self, row: Row) -> Vec<Json> {
        self.stats.rows += 1;
        let out = match row.op_code {
            // START
            6 => {
                let t = self.tx(&row.xid, row.scn);
                t.started = true;
                t.start_scn = row.scn;
                if row.username.as_deref().is_some_and(|u| u != "UNKNOWN") {
                    t.username = row.username.clone();
                }
                vec![]
            }
            // COMMIT
            7 => self.commit(&row),
            // ROLLBACK of the whole transaction
            36 => {
                if self.open.remove(&row.xid).is_some() {
                    self.stats.rolled_back_tx += 1;
                }
                vec![]
            }
            _ => {
                self.data_row(row);
                vec![]
            }
        };
        self.stats.max_open_tx = self.stats.max_open_tx.max(self.open.len());
        out
    }

    fn data_row(&mut self, row: Row) {
        let undone = &mut self.stats.undone_rows;
        let unmatched = &mut self.stats.undo_without_match;
        let t = self.open.entry(row.xid.clone()).or_insert_with(|| Tx {
            start_scn: row.scn,
            started: false,
            username: None,
            events: vec![],
            pending: None,
        });
        // A row with ROLLBACK = 1 undoes an earlier change of the same transaction (rollback to a
        // savepoint, or a failed statement): drop the latest buffered event for the same row.
        if row.rollback == 1 {
            match t.events.iter().rposition(|e| e.row.row_id == row.row_id) {
                Some(i) => {
                    t.events.remove(i);
                    *undone += 1;
                }
                None => *unmatched += 1,
            }
            return;
        }
        if t.username.is_none() && row.username.as_deref().is_some_and(|u| u != "UNKNOWN") {
            t.username = row.username.clone();
        }
        let text = row.sql_redo.clone().unwrap_or_default();
        if row.csf == 1 {
            match &mut t.pending {
                Some((s, _)) => s.push_str(&text),
                None => t.pending = Some((text, row)),
            }
            return;
        }
        let (redo, first) = match t.pending.take() {
            Some((mut s, first)) => {
                s.push_str(&text);
                (s, first)
            }
            None => (text, row),
        };
        t.events.push(Event { row: first, redo });
    }

    fn commit(&mut self, row: &Row) -> Vec<Json> {
        let Some(t) = self.open.remove(&row.xid) else {
            return vec![];
        };
        let commit_scn = row.scn;
        let p = &self.pos;
        if commit_scn <= p.snapshot_scn
            || commit_scn < p.last_commit_scn
            || (commit_scn == p.last_commit_scn && p.xids_at_last_commit.contains(&row.xid))
        {
            self.stats.skipped_replayed_tx += 1;
            return vec![];
        }
        if !t.started {
            self.stats.partial_tx += 1;
        }
        let mut out = Vec::new();
        for e in &t.events {
            out.push(self.event_json(e, commit_scn, &row.xid, t.started, t.username.as_deref()));
        }
        if commit_scn == self.pos.last_commit_scn {
            self.pos.xids_at_last_commit.push(row.xid.clone());
        } else {
            self.pos.last_commit_scn = commit_scn;
            self.pos.xids_at_last_commit = vec![row.xid.clone()];
        }
        if !t.events.is_empty() {
            self.stats.emitted_tx += 1;
            self.stats.emitted_events += t.events.len() as u64;
        }
        out
    }

    fn event_json(
        &mut self,
        e: &Event,
        commit_scn: u64,
        xid: &str,
        started: bool,
        user: Option<&str>,
    ) -> Json {
        let r = &e.row;
        let mut j = json!({
            "scn": r.scn.to_string(),
            "commit_scn": commit_scn.to_string(),
            "txId": xid.to_lowercase(),
            "ts": r.ts,
            "schema": r.owner,
            "table": r.table,
            "user_name": user.or(r.username.as_deref()),
            "redo_thread": r.thread,
            "row_id": r.row_id,
            "rs_id": r.rs_id.as_deref().map(str::trim),
            "ssn": r.ssn,
        });
        match r.op_code {
            1..=3 => match redo::parse(&e.redo) {
                Ok(d) => {
                    j["op"] = json!(match d.op {
                        redo::Op::Insert => "c",
                        redo::Op::Update => "u",
                        redo::Op::Delete => "d",
                    });
                    j["before"] = if d.before.is_empty() {
                        Json::Null
                    } else {
                        redo::row_json(&d.before)
                    };
                    j["after"] = if d.after.is_empty() {
                        Json::Null
                    } else {
                        redo::row_json(&d.after)
                    };
                }
                Err(err) => {
                    self.stats.parse_errors += 1;
                    j["op"] = json!("error");
                    j["error"] = json!(err);
                    j["redo"] = json!(e.redo);
                }
            },
            5 => {
                j["op"] = json!("ddl");
                j["redo"] = json!(e.redo);
            }
            _ => {
                j["op"] = json!(r.operation.to_lowercase());
                j["redo"] = json!(e.redo);
            }
        }
        if !started {
            j["partial_tx"] = json!(true);
        }
        j
    }

    /// Called when every row up to `hi` has been pushed: moves `resume_scn`.
    pub fn window_end(&mut self, hi: u64) {
        let oldest = self.open.values().map(|t| t.start_scn).min();
        self.pos.resume_scn = match oldest {
            Some(s) => s.saturating_sub(1).min(hi),
            None => hi,
        };
    }

    pub fn open_count(&self) -> usize {
        self.open.len()
    }
}
