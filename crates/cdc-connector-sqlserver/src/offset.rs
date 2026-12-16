//! Offsets (RFC 0305 §5): one Debezium offset object per database, stored together as
//! `{"<database>": {commit_lsn, change_lsn, event_serial_no, command_id[, snapshot, snapshot_completed]}}`.

use crate::lsn::Lsn;
use anyhow::{Context, Result};
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeMap;

/// The position in one database (Debezium's `TxLogPosition` plus the serial number).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Position {
    pub commit: Option<Lsn>,
    pub change: Option<Lsn>,
    pub command_id: Option<i32>,
    pub event_serial_no: i64,
    /// `Some(false)` while a snapshot runs, `Some(true)` at its end, `None` once streaming.
    pub snapshot_completed: Option<bool>,
}

fn lsn_text(l: Option<Lsn>) -> Json {
    match l {
        Some(l) => json!(l.to_string()),
        None => json!("NULL"),
    }
}

fn lsn_of(v: &Json) -> Result<Option<Lsn>> {
    match v.as_str() {
        None | Some("NULL") | Some("") => Ok(None),
        Some(s) => Ok(Some(Lsn::parse(s)?)),
    }
}

impl Position {
    pub fn to_json(&self) -> Json {
        let mut m = Map::new();
        if let Some(done) = self.snapshot_completed {
            m.insert("snapshot".into(), json!("INITIAL"));
            m.insert("snapshot_completed".into(), json!(done));
        }
        m.insert("commit_lsn".into(), lsn_text(self.commit));
        m.insert(
            "change_lsn".into(),
            match self.change {
                Some(l) => json!(l.to_string()),
                None if self.snapshot_completed.is_some() => Json::Null,
                None => json!("NULL"),
            },
        );
        m.insert("event_serial_no".into(), json!(self.event_serial_no));
        m.insert("command_id".into(), json!(self.command_id));
        Json::Object(m)
    }

    pub fn from_json(v: &Json) -> Result<Position> {
        Ok(Position {
            commit: lsn_of(&v["commit_lsn"]).context("commit_lsn")?,
            change: lsn_of(&v["change_lsn"]).context("change_lsn")?,
            command_id: v["command_id"].as_i64().map(|x| x as i32),
            event_serial_no: v["event_serial_no"].as_i64().unwrap_or(0),
            snapshot_completed: v
                .get("snapshot_completed")
                .and_then(Json::as_bool)
                .filter(|_| v.get("snapshot").is_some_and(|s| !s.is_null())),
        })
    }

    /// Debezium's `TxLogPosition.compareTo`: commit LSN, then command id when both have one, then the
    /// change LSN.
    pub fn cmp_change(
        &self,
        commit: Lsn,
        command_id: Option<i32>,
        change: Lsn,
    ) -> std::cmp::Ordering {
        let mine = self.commit.unwrap_or(Lsn::ZERO);
        mine.cmp(&commit)
            .then_with(|| match (self.command_id, command_id) {
                (Some(a), Some(b)) if a >= 0 && b >= 0 => a.cmp(&b),
                _ => std::cmp::Ordering::Equal,
            })
            .then_with(|| self.change.unwrap_or(Lsn::ZERO).cmp(&change))
    }
}

/// The stored value: every database's position.
pub fn decode(v: Option<&Json>) -> Result<BTreeMap<String, Position>> {
    let mut out = BTreeMap::new();
    if let Some(Json::Object(m)) = v {
        for (db, o) in m {
            out.insert(
                db.clone(),
                Position::from_json(o).with_context(|| format!("offset of database {db}"))?,
            );
        }
    }
    Ok(out)
}

pub fn encode(all: &BTreeMap<String, Position>) -> Json {
    Json::Object(
        all.iter()
            .map(|(db, p)| (db.clone(), p.to_json()))
            .collect(),
    )
}

/// Debezium's offsets as the Connect REST API or offsets file give them
/// (`[{partition: {server, database}, offset}]`) → the stored value.
pub fn from_debezium(entries: &[Json], prefix: &str) -> Result<Json> {
    let mut all = BTreeMap::new();
    for e in entries {
        if e["partition"]["server"] != json!(prefix) {
            continue;
        }
        let db = e["partition"]["database"]
            .as_str()
            .context("a SQL Server offset partition names its database")?;
        all.insert(db.to_string(), Position::from_json(&e["offset"])?);
    }
    anyhow::ensure!(
        !all.is_empty(),
        "no SQL Server offset for topic.prefix `{prefix}` in the file"
    );
    Ok(encode(&all))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_debeziums_offset_and_writes_it_back() {
        // GET /connectors/spk/offsets, Debezium 3.7.1 in direct mode (spike).
        let dbz = json!([{"partition":{"server":"spk","database":"conf"},
            "offset":{"event_serial_no":2,"command_id":1,"commit_lsn":"0000002b:00000be8:000c","change_lsn":"0000002b:00000be8:000b"}}]);
        let stored = from_debezium(dbz.as_array().unwrap(), "spk").unwrap();
        let p = &decode(Some(&stored)).unwrap()["conf"];
        assert_eq!(p.event_serial_no, 2);
        assert_eq!(p.command_id, Some(1));
        assert_eq!(p.commit.unwrap().to_string(), "0000002b:00000be8:000c");
        assert_eq!(p.snapshot_completed, None);
        assert_eq!(Position::from_json(&p.to_json()).unwrap(), *p);
        assert!(from_debezium(dbz.as_array().unwrap(), "other").is_err());
    }

    #[test]
    fn snapshot_offsets_carry_their_flags() {
        let p = Position {
            commit: Some(Lsn::parse("0000002b:00000530:0001").unwrap()),
            snapshot_completed: Some(false),
            ..Default::default()
        };
        let j = p.to_json();
        assert_eq!(j["snapshot"], json!("INITIAL"));
        assert_eq!(Position::from_json(&j).unwrap(), p);
    }
}
