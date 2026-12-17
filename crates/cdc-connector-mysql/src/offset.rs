//! The stored position, in Debezium's MySQL offset fields (EKOS RFC 0306 §5), so an offset Debezium wrote
//! is read as it is:
//!
//! * `file`, `pos`: where to start reading — the start of the transaction of the last emitted change
//!   (its GTID event), or, after a whole transaction, the event after its commit;
//! * `gtids`: the GTID set executed before `pos`;
//! * `event`, `row`: inside that transaction, how many binlog events were done before the rows event of
//!   the last emitted change (`BEGIN` and table maps count), and how many of its rows;
//! * `snapshot`: `"INITIAL"` while the snapshot runs (a restart takes it again).

use anyhow::{Context, Result};
use serde_json::{Value as Json, json};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Position {
    pub file: String,
    pub pos: u64,
    pub gtids: Option<String>,
    pub event: u64,
    pub row: u64,
    pub server_id: Option<u64>,
    pub ts_sec: i64,
    pub snapshot_running: bool,
}

impl Position {
    pub fn from_json(v: &Json) -> Result<Self> {
        let num = |k: &str| {
            v.get(k)
                .and_then(|x| x.as_u64().or_else(|| x.as_str()?.parse().ok()))
        };
        Ok(Position {
            file: v
                .get("file")
                .and_then(Json::as_str)
                .context("offset without `file`")?
                .to_string(),
            pos: num("pos").context("offset without `pos`")?,
            gtids: v
                .get("gtids")
                .and_then(Json::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            event: num("event").unwrap_or(0),
            row: num("row").unwrap_or(0),
            server_id: num("server_id"),
            ts_sec: v.get("ts_sec").and_then(Json::as_i64).unwrap_or(0),
            snapshot_running: v
                .get("snapshot")
                .is_some_and(|s| s.as_str().is_some_and(|s| s != "false") || s == &json!(true)),
        })
    }

    pub fn to_json(&self) -> Json {
        let mut o = serde_json::Map::new();
        o.insert("ts_sec".into(), json!(self.ts_sec));
        o.insert("file".into(), json!(self.file));
        o.insert("pos".into(), json!(self.pos));
        if let Some(g) = &self.gtids {
            o.insert("gtids".into(), json!(g));
        }
        if self.event > 0 || self.row > 0 {
            o.insert("row".into(), json!(self.row));
            if let Some(s) = self.server_id {
                o.insert("server_id".into(), json!(s));
            }
            o.insert("event".into(), json!(self.event));
        }
        if self.snapshot_running {
            o.insert("snapshot".into(), json!("INITIAL"));
        }
        Json::Object(o)
    }
}

/// A binlog file's sequence number (`mysql-bin.000003` → 3), for ordering positions across files.
pub fn file_seq(file: &str) -> u64 {
    file.rsplit('.')
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

/// Whether binlog position `a` is at or before `b`.
pub fn at_or_before(a: (&str, u64), b: (&str, u64)) -> bool {
    (file_seq(a.0), a.1) <= (file_seq(b.0), b.1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debezium_offsets_read_as_written() {
        let d = json!({"ts_sec":1797545466,"file":"mysql-bin.000003","pos":311481,
                       "gtids":"4794f9b9-fa65-11f1-a355-9aa212175a6a:1-195","row":1,"server_id":1,"event":2});
        let p = Position::from_json(&d).unwrap();
        assert_eq!((p.pos, p.event, p.row), (311481, 2, 1));
        assert!(!p.snapshot_running);
        assert_eq!(p.to_json(), d);
        let s = json!({"ts_sec":1,"file":"mysql-bin.000003","pos":310201,"gtids":"x:1-192","snapshot":"INITIAL"});
        assert!(Position::from_json(&s).unwrap().snapshot_running);
        assert!(at_or_before(
            ("mysql-bin.000002", 900),
            ("mysql-bin.000003", 4)
        ));
    }
}
