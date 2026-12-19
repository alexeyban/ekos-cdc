//! A Debezium record as the sink needs it (RFC 0303 §3). Pure.

use crate::convert::SrcType;
use anyhow::{Result, anyhow, bail};
use cdc_core::envelope::OutRecord;
use serde_json::Value as Json;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct Field {
    pub lower: String,
    pub ty: SrcType,
    pub schema: Json,
}

/// The columns of a table's `before`/`after` struct, in the event's order.
#[derive(Debug, Clone)]
pub struct Fields {
    pub list: Vec<Field>,
    pub index: HashMap<String, usize>,
    /// Names and types, to tell one version of the struct from another cheaply.
    pub fingerprint: String,
}

impl Fields {
    pub fn of(row_schema: &Json) -> Result<Fields> {
        let arr = row_schema["fields"]
            .as_array()
            .ok_or_else(|| anyhow!("the row schema has no fields"))?;
        let mut list = Vec::with_capacity(arr.len());
        let mut fingerprint = String::new();
        for f in arr {
            let name = f["field"]
                .as_str()
                .ok_or_else(|| anyhow!("a field without a name"))?;
            fingerprint.push_str(name);
            fingerprint.push(':');
            fingerprint.push_str(f["type"].as_str().unwrap_or(""));
            fingerprint.push(':');
            fingerprint.push_str(f["name"].as_str().unwrap_or(""));
            fingerprint.push(':');
            if let Some(p) = f.get("parameters") {
                fingerprint.push_str(&p.to_string());
            }
            fingerprint.push(';');
            list.push(Field {
                lower: name.to_lowercase(),
                ty: SrcType::of(f),
                schema: f.clone(),
            });
        }
        let index = list
            .iter()
            .enumerate()
            .map(|(i, f)| (f.lower.clone(), i))
            .collect();
        Ok(Fields {
            list,
            index,
            fingerprint,
        })
    }
}

#[derive(Debug, Clone)]
pub struct Event {
    pub schema: String,
    pub table: String,
    /// `load`, `upsert` or `delete`.
    pub op: &'static str,
    pub fields: Fields,
    pub values: Vec<Json>,
    /// `_ekos_source_lsn`: the commit SCN, or the snapshot SCN for `load`.
    pub lsn: String,
    pub commit: u128,
    pub tx: String,
    /// The last snapshot row of its table.
    pub table_end: bool,
    /// An incremental-snapshot row (RFC 0304): `load`, at its close watermark's commit position,
    /// so it is written as a streamed change is.
    pub incremental: bool,
    pub run_id: String,
}

/// The source position as bronze records it (`_ekos_source_lsn`, the commit order and the transaction),
/// per connector (EKOS RFC 0305 §11, finding 5):
/// - Oracle: the commit SCN and `txId`; a snapshot row, the snapshot SCN.
/// - SQL Server: the commit LSN, which is also the transaction (one commit LSN per transaction); a
///   snapshot row, the snapshot's LSN. The LSN's 10 bytes order as a number.
/// - PostgreSQL: the `sequence` head (the previous emitted transaction's end) and `txId`; a snapshot
///   row, the slot's consistent point.
fn position(topic: &str, src: &Json, snapshot: bool) -> Result<(String, u128, String)> {
    let text = |k: &str| match &src[k] {
        Json::String(x) => x.clone(),
        Json::Number(n) => n.to_string(),
        _ => String::new(),
    };
    if src["connector"] == "sqlserver" {
        let c = text("commit_lsn");
        if snapshot {
            return Ok((c, 0, String::new()));
        }
        let hex: String = c.chars().filter(|x| *x != ':').collect();
        let commit = u128::from_str_radix(&hex, 16)
            .map_err(|_| anyhow!("{topic}: commit_lsn `{c}` is not an LSN"))?;
        return Ok((c.clone(), commit, c));
    }
    if src["connector"] == "postgresql" {
        // EKOS RFC 0307: no commit LSN in the source block. The `sequence` head is the end of the
        // previous emitted transaction: distinct per emitted transaction and rising in commit order
        // (pgoutput streams in commit order). It is null only for the first transaction a fresh
        // stream emits, which orders after the snapshot (0) as 1.
        if snapshot {
            return Ok((text("lsn"), 0, String::new()));
        }
        let head = serde_json::from_str::<Json>(&text("sequence"))
            .ok()
            .and_then(|s| s.get(0).and_then(Json::as_str).map(String::from));
        let commit: u128 = match &head {
            Some(h) => h
                .parse()
                .map_err(|_| anyhow!("{topic}: sequence head `{h}` is not an LSN"))?,
            None => 1,
        };
        return Ok((commit.to_string(), commit, text("txId")));
    }
    if src["connector"] == "mysql" || src["connector"] == "mariadb" {
        // EKOS RFC 0306: binlog file sequence and position — the rows event's (MySQL) or its
        // transaction's start (MariaDB) — rise in commit order; changes at one position keep their
        // order of arrival.
        if snapshot {
            return Ok((text("pos"), 0, String::new()));
        }
        let file = text("file");
        let seq: u128 = file
            .rsplit('.')
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| anyhow!("{topic}: binlog file `{file}` has no sequence number"))?;
        let pos: u128 = text("pos")
            .parse()
            .map_err(|_| anyhow!("{topic}: pos is not a number"))?;
        return Ok((format!("{file}:{pos}"), (seq << 64) | pos, text("gtid")));
    }
    if snapshot {
        return Ok((text("scn"), 0, String::new()));
    }
    let c = text("commit_scn");
    let commit: u128 = c
        .parse()
        .map_err(|_| anyhow!("{topic}: commit_scn `{c}` is not a number"))?;
    Ok((c, commit, text("txId")))
}

impl Event {
    /// `None` for what bronze does not hold: tombstones, truncates, schema changes, messages.
    pub fn parse(r: &OutRecord) -> Result<Option<Event>> {
        let Some(v) = &r.value else {
            return Ok(None);
        };
        let (schema, payload) = match (v.get("schema"), v.get("payload")) {
            (Some(s), Some(p)) => (s, p),
            _ => bail!(
                "an event without its schema: the iceberg sink needs value.converter.schemas.enable=true"
            ),
        };
        let op = match payload["op"].as_str() {
            Some("r") => "load",
            Some("c") | Some("u") => "upsert",
            Some("d") => "delete",
            _ => return Ok(None),
        };
        let src = &payload["source"];
        // A MySQL / MariaDB table's schema is its database (EKOS RFC 0306).
        let schema_name = src["schema"].as_str().or_else(|| src["db"].as_str());
        let (Some(s), Some(t)) = (schema_name, src["table"].as_str()) else {
            return Ok(None);
        };
        let side = if op == "delete" { "before" } else { "after" };
        let row_schema = schema["fields"]
            .as_array()
            .and_then(|fs| fs.iter().find(|f| f["field"] == side))
            .ok_or_else(|| anyhow!("{}: no `{side}` in the event schema", r.topic))?;
        let fields = Fields::of(row_schema)?;
        let row = &payload[side];
        if !row.is_object() {
            bail!("{}: a `{}` event without `{side}`", r.topic, payload["op"]);
        }
        let values = fields
            .list
            .iter()
            .map(|f| {
                let name = f.schema["field"].as_str().unwrap_or("");
                row.get(name).cloned().unwrap_or(Json::Null)
            })
            .collect();
        let text = |k: &str| match &src[k] {
            Json::String(x) => x.clone(),
            Json::Number(n) => n.to_string(),
            _ => String::new(),
        };
        let marker = text("snapshot");
        let incremental = marker == "incremental";
        let (lsn, commit, tx) = position(&r.topic, src, op == "load" && !incremental)?;
        let run_id = r
            .headers
            .iter()
            .find(|(k, _)| k == "__debezium.context.runId")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        Ok(Some(Event {
            schema: s.to_string(),
            table: t.to_string(),
            op,
            fields,
            values,
            lsn,
            commit,
            tx,
            table_end: marker == "last_in_data_collection" || marker == "last",
            incremental,
            run_id,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    pub fn record(op: &str, before: Json, after: Json, source: Json) -> OutRecord {
        let row = json!({"type": "struct", "optional": true, "fields": [
            {"field": "ID", "type": "int32", "optional": false},
            {"field": "NAME", "type": "string", "optional": true}
        ]});
        let mut b = row.clone();
        b["field"] = json!("before");
        let mut a = row;
        a["field"] = json!("after");
        OutRecord {
            topic: "p.S.T".into(),
            key: None,
            value: Some(json!({
                "schema": {"type": "struct", "fields": [b, a, {"field": "source"}, {"field": "op"}]},
                "payload": {"before": before, "after": after, "source": source, "op": op}
            })),
            headers: vec![("__debezium.context.runId".into(), "run-1".into())],
        }
    }

    #[test]
    fn ops_map_to_bronze_rows() {
        let src = json!({"schema": "S", "table": "T", "commit_scn": "120", "txId": "ab", "snapshot": "false"});
        let e = Event::parse(&record(
            "u",
            Json::Null,
            json!({"ID": 1, "NAME": "x"}),
            src.clone(),
        ))
        .unwrap()
        .unwrap();
        assert_eq!(
            (e.op, e.commit, e.tx.as_str(), e.lsn.as_str()),
            ("upsert", 120, "ab", "120")
        );
        assert_eq!(e.values, vec![json!(1), json!("x")]);
        assert_eq!(e.fields.index["name"], 1);
        assert_eq!(e.run_id, "run-1");
        let d = Event::parse(&record("d", json!({"ID": 2, "NAME": "y"}), Json::Null, src))
            .unwrap()
            .unwrap();
        assert_eq!((d.op, d.values[0].clone()), ("delete", json!(2)));
        let snap = json!({"schema": "S", "table": "T", "scn": "99", "snapshot": "last_in_data_collection"});
        let r = Event::parse(&record("r", Json::Null, json!({"ID": 3}), snap))
            .unwrap()
            .unwrap();
        assert_eq!((r.op, r.lsn.as_str(), r.table_end), ("load", "99", true));
        assert_eq!(r.values[1], Json::Null);
        assert!(!r.incremental);
        // RFC 0304: an incremental-snapshot row is a load at its close watermark's position.
        let inc = json!({"schema": "S", "table": "T", "scn": "99", "commit_scn": "130", "txId": "ff", "snapshot": "incremental"});
        let i = Event::parse(&record("r", Json::Null, json!({"ID": 4}), inc))
            .unwrap()
            .unwrap();
        assert_eq!(
            (i.op, i.incremental, i.commit, i.tx.as_str(), i.lsn.as_str()),
            ("load", true, 130, "ff", "130")
        );
    }

    #[test]
    fn sql_server_positions_are_commit_lsns() {
        let src = json!({"connector": "sqlserver", "schema": "APP", "table": "T", "snapshot": "false",
            "change_lsn": "0000002b:00000900:000c", "commit_lsn": "0000002b:00000900:0010", "event_serial_no": 2});
        let e = Event::parse(&record("u", Json::Null, json!({"ID": 1}), src))
            .unwrap()
            .unwrap();
        assert_eq!(e.lsn, "0000002b:00000900:0010");
        assert_eq!(e.tx, "0000002b:00000900:0010");
        assert_eq!(e.commit, 0x0000_002b_0000_0900_0010_u128);
        let later = json!({"connector": "sqlserver", "schema": "APP", "table": "T", "snapshot": "false",
            "commit_lsn": "0000002b:00000908:0004"});
        let l = Event::parse(&record("c", Json::Null, json!({"ID": 2}), later))
            .unwrap()
            .unwrap();
        assert!(l.commit > e.commit);
        let snap = json!({"connector": "sqlserver", "schema": "APP", "table": "T", "snapshot": "first",
            "commit_lsn": "0000002b:00000530:0001"});
        let r = Event::parse(&record("r", Json::Null, json!({"ID": 3}), snap))
            .unwrap()
            .unwrap();
        assert_eq!(
            (r.op, r.lsn.as_str(), r.commit),
            ("load", "0000002b:00000530:0001", 0)
        );
    }

    #[test]
    fn postgres_positions_are_sequence_heads() {
        let first = json!({"connector": "postgresql", "schema": "app", "table": "t", "snapshot": "false",
            "sequence": "[null,\"300\"]", "txId": 7, "lsn": 300});
        let a = Event::parse(&record("c", Json::Null, json!({"id": 1}), first))
            .unwrap()
            .unwrap();
        assert_eq!((a.commit, a.tx.as_str()), (1, "7"));
        let next = json!({"connector": "postgresql", "schema": "app", "table": "t", "snapshot": "false",
            "sequence": "[\"420\",\"480\"]", "txId": 8, "lsn": 480});
        let b = Event::parse(&record("u", Json::Null, json!({"id": 1}), next))
            .unwrap()
            .unwrap();
        assert_eq!((b.commit, b.lsn.as_str(), b.tx.as_str()), (420, "420", "8"));
        let snap = json!({"connector": "postgresql", "schema": "app", "table": "t", "snapshot": "first",
            "sequence": "[null,\"200\"]", "txId": 5, "lsn": 200});
        let r = Event::parse(&record("r", Json::Null, json!({"id": 2}), snap))
            .unwrap()
            .unwrap();
        assert_eq!((r.op, r.lsn.as_str(), r.commit), ("load", "200", 0));
    }

    #[test]
    fn tombstones_and_schema_changes_are_skipped() {
        let mut t = record("d", Json::Null, Json::Null, json!({}));
        t.value = None;
        assert!(Event::parse(&t).unwrap().is_none());
        let s = OutRecord {
            topic: "p".into(),
            key: None,
            value: Some(json!({"schema": {}, "payload": {"source": {}, "ddl": "x"}})),
            headers: vec![],
        };
        assert!(Event::parse(&s).unwrap().is_none());
        let plain = OutRecord {
            topic: "p".into(),
            key: None,
            value: Some(json!({"op": "c"})),
            headers: vec![],
        };
        assert!(Event::parse(&plain).is_err());
    }

    #[test]
    fn mysql_positions_rise_across_files() {
        let a = json!({"connector": "mysql", "db": "d", "table": "t", "snapshot": "false",
                       "file": "mysql-bin.000003", "pos": 900, "gtid": "u:5"});
        let b = json!({"connector": "mysql", "db": "d", "table": "t", "snapshot": "false",
                       "file": "mysql-bin.000004", "pos": 4, "gtid": "u:6"});
        let (_, pa, ta) = position("t", &a, false).unwrap();
        let (_, pb, _) = position("t", &b, false).unwrap();
        assert!(pb > pa);
        assert_eq!(ta, "u:5");
        let snap = json!({"connector": "mariadb", "file": "mariadb-bin.000002", "pos": 77, "snapshot": "last"});
        assert_eq!(position("t", &snap, true).unwrap().1, 0);
    }
}
