//! Normalisation and diff (RFC 0301 §Comparison rules).
//!
//! - Topic prefix and connector name become `<prefix>` wherever they appear as a name.
//! - Envelope `ts_ms`/`ts_us`/`ts_ns` (processing time) are removed; Kafka partition and offset ignored.
//! - Headers: `__debezium.context.runId` → `<runId>`, `ekos.cdc.version` dropped.
//! - Snapshot events: their position (`source.scn`, `source.ts_*`) is the moment each tool chose, so it is
//!   replaced; rows are compared as a set per table and `source.snapshot` markers by rule.
//! - Golden mode additionally replaces positions, transaction ids, ROWIDs and source times by first-seen
//!   ordinals, because a recording from another run has other values with the same structure.

use crate::record::Rec;
use serde::Deserialize;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Live,
    Golden,
}

/// One reviewed difference (`accepted-differences.yaml`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accepted {
    pub id: String,
    /// Scenario names, or `*`.
    pub scenarios: Vec<String>,
    /// Paths removed from both sides before comparing, dot-separated from the record
    /// (`value.payload.source.redo_sql`).
    pub drop: Vec<String>,
    pub reason: String,
}

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct Report {
    pub ref_records: usize,
    pub sut_records: usize,
    pub per_topic: BTreeMap<String, (usize, usize)>,
    pub differences: Vec<Json>,
    pub rule_failures: Vec<String>,
    pub stale_accepted: Vec<String>,
}

impl Report {
    pub fn passed(&self) -> bool {
        self.differences.is_empty()
            && self.rule_failures.is_empty()
            && self.stale_accepted.is_empty()
    }
}

fn replace_prefix(v: &mut Json, prefix: &str) {
    match v {
        Json::String(s) => {
            if s == prefix {
                *s = "<prefix>".into();
            } else if let Some(rest) = s.strip_prefix(&format!("{prefix}.")) {
                *s = format!("<prefix>.{rest}");
            }
        }
        Json::Array(a) => a.iter_mut().for_each(|x| replace_prefix(x, prefix)),
        Json::Object(m) => m.values_mut().for_each(|x| replace_prefix(x, prefix)),
        _ => {}
    }
}

/// Source fields an incremental-snapshot row copies from its tool's close watermark.
const INCREMENTAL_POSITION: &[&str] = &[
    "ts_ms",
    "ts_us",
    "ts_ns",
    "txId",
    "scn",
    "commit_scn",
    "rs_id",
    "row_id",
    "user_name",
    "redo_thread",
    "start_scn",
    "start_ts_ms",
    "commit_ts_ms",
    "txSeq",
];

/// A row a connector wrote to the signal table to bracket an incremental-snapshot chunk.
pub fn is_window_marker(r: &Rec) -> bool {
    let p = &r.value["payload"];
    [&p["after"], &p["before"]].iter().any(|row| {
        row["TYPE"]
            .as_str()
            .is_some_and(|t| t.starts_with("snapshot-window-"))
    }) || (r.value.is_null()
        && r.key["payload"]["ID"]
            .as_str()
            .is_some_and(|id| id.ends_with("-open") || id.ends_with("-close")))
}

pub fn is_snapshot(r: &Rec) -> bool {
    // A data event: schema-change events (MySQL writes one per table during its snapshot) carry
    // `source.snapshot` too, but no `op` (EKOS RFC 0306).
    if !r.value["payload"]["op"].is_string() {
        return false;
    }
    let s = &r.value["payload"]["source"]["snapshot"];
    matches!(
        s.as_str(),
        Some("true" | "first" | "last" | "first_in_data_collection" | "last_in_data_collection")
    )
}

fn ptr_mut<'a>(v: &'a mut Json, path: &[&str]) -> Option<&'a mut Json> {
    let mut cur = v;
    for p in path {
        cur = cur.as_object_mut()?.get_mut(*p)?;
    }
    Some(cur)
}

/// Removes `path` from the record. Returns whether it existed.
fn drop_path(r: &mut Json, path: &str) -> bool {
    let parts: Vec<&str> = path.split('.').collect();
    let (last, parent) = parts.split_last().expect("non-empty path");
    match ptr_mut(r, parent).and_then(|p| p.as_object_mut()) {
        Some(m) => m.shift_remove(*last).is_some(),
        None => false,
    }
}

struct Ordinals {
    maps: HashMap<&'static str, HashMap<String, usize>>,
}

impl Ordinals {
    fn get(&mut self, class: &'static str, v: &Json) -> Json {
        if v.is_null() {
            return Json::Null;
        }
        let key = v.to_string();
        let m = self.maps.entry(class).or_default();
        let n = m.len() + 1;
        let id = *m.entry(key).or_insert(n);
        json!(format!("<{class}#{id}>"))
    }
}

const POSITION_FIELDS: &[(&str, &str)] = &[
    ("scn", "scn"),
    ("commit_lsn", "lsn"),
    ("change_lsn", "lsn"),
    // PostgreSQL (EKOS RFC 0307).
    ("lsn", "lsn"),
    ("commit_scn", "scn"),
    ("start_scn", "scn"),
    ("txId", "tx"),
    ("rs_id", "rs"),
    ("row_id", "row"),
    ("ts_ms", "time"),
    ("ts_us", "time_us"),
    ("ts_ns", "time_ns"),
    ("commit_ts_ms", "time"),
    ("start_ts_ms", "time"),
    // MySQL / MariaDB (EKOS RFC 0306): binlog file, position, GTID and session thread.
    ("file", "binlog_file"),
    ("pos", "binlog_pos"),
    ("gtid", "gtid"),
    ("thread", "thread"),
];

/// Whether the source block says snapshot, data event or not: MySQL's snapshot also writes
/// schema-change events, whose times and positions are each tool's own (EKOS RFC 0306).
fn is_snapshot_source(r: &Rec) -> bool {
    matches!(
        r.value["payload"]["source"]["snapshot"].as_str(),
        Some("true" | "first" | "last" | "first_in_data_collection" | "last_in_data_collection")
    )
}

fn is_binlog(src: &serde_json::Map<String, Json>) -> bool {
    matches!(
        src.get("connector").and_then(Json::as_str),
        Some("mysql" | "mariadb")
    )
}

/// Turns one recording into comparable JSON documents (topic, key, value, headers).
pub fn normalise(
    recs: &[Rec],
    prefix: &str,
    mode: Mode,
    accepted: &[&Accepted],
    hits: &mut [usize],
    golden_ignore: &[String],
) -> Vec<Json> {
    let mut ord = Ordinals {
        maps: HashMap::new(),
    };
    recs.iter()
        // The sentinel table carries the harness's own readiness and quiesce markers.
        .filter(|r| !crate::db::is_sentinel_topic(&r.topic))
        // RFC 0304: each tool writes its own incremental-snapshot watermarks to the signal table
        // (ids and times of its own), and both tools see both tools' rows.
        .filter(|r| !is_window_marker(r))
        .map(|r| {
            let snapshot = is_snapshot_source(r);
            let mut headers = serde_json::Map::new();
            for (k, v) in &r.headers {
                match k.as_str() {
                    "ekos.cdc.version" => {}
                    "__debezium.context.runId" => {
                        headers.insert(k.clone(), json!("<runId>"));
                    }
                    _ => {
                        headers.insert(k.clone(), json!(v));
                    }
                }
            }
            let mut doc =
                json!({"topic": r.topic, "key": r.key, "value": r.value, "headers": headers});
            replace_prefix(&mut doc, prefix);
            if let Some(p) = doc["value"]
                .get_mut("payload")
                .and_then(Json::as_object_mut)
            {
                for f in ["ts_ms", "ts_us", "ts_ns"] {
                    // Envelope-level processing time. The schema-change event's own ts_ms is too.
                    p.shift_remove(f);
                }
                // Schema-change events carry the offset position as well.
                p.shift_remove("position");
            }
            if let Some(src) = doc["value"]["payload"]
                .get_mut("source")
                .and_then(Json::as_object_mut)
            {
                if snapshot {
                    // `commit_lsn`: SQL Server's snapshot position (EKOS RFC 0305). PostgreSQL's
                    // snapshot `lsn` / `sequence` / `txId` are each tool's own slot's consistent point
                    // and its own snapshot transaction (EKOS RFC 0307): they differ between two
                    // Debezium instances too.
                    let postgres = src.get("connector") == Some(&json!("postgresql"));
                    let pg_fields: &[&str] = if postgres {
                        &["lsn", "sequence", "txId"]
                    } else if is_binlog(src) {
                        // MySQL: each tool's own snapshot position (EKOS RFC 0306).
                        &["file", "pos"]
                    } else {
                        &[]
                    };
                    for f in ["scn", "commit_lsn", "ts_ms", "ts_us", "ts_ns", "snapshot"]
                        .iter()
                        .chain(pg_fields)
                    {
                        if src.contains_key(*f) {
                            src.insert((*f).into(), json!("<snapshot>"));
                        }
                    }
                }
                // RFC 0304: an incremental-snapshot row carries the position of its tool's own
                // close watermark (the transaction that wrote it, its user, its row).
                if src.get("snapshot") == Some(&json!("incremental")) {
                    for f in INCREMENTAL_POSITION {
                        if src.contains_key(*f) {
                            src.insert((*f).into(), json!("<incremental>"));
                        }
                    }
                }
                // SQL Server's source times are commit times at millisecond precision: whether two
                // commits share a millisecond differs from run to run, so a recording can only say
                // that a time is there (EKOS RFC 0305).
                // MySQL's and PostgreSQL's too: commit times to the microsecond, `ts_ms` shared by
                // two commits in one millisecond on one run and not on another (EKOS RFC 0306; CI's
                // PostgreSQL golden runs failed on it three times). Live runs still compare them.
                if mode == Mode::Golden
                    && (src.get("connector") == Some(&json!("sqlserver"))
                        || src.get("connector") == Some(&json!("postgresql"))
                        || is_binlog(src))
                {
                    for f in ["ts_ms", "ts_us", "ts_ns"] {
                        if src.get(f).is_some_and(|v| !v.is_null()) {
                            src.insert(f.into(), json!("<time>"));
                        }
                    }
                }
                if mode == Mode::Golden {
                    for (f, class) in POSITION_FIELDS {
                        if let Some(v) = src.get(*f).cloned() {
                            src.insert((*f).into(), ord.get(class, &v));
                        }
                    }
                    // PostgreSQL's `sequence` (EKOS RFC 0307): `["<last commit LSN>","<lsn>"]`. The head
                    // is the previous transaction's end, which lands on the next change's LSN in one
                    // run and bytes before it in another: a recording can only say it is there. The
                    // second element is the change's LSN, ordered like `lsn`.
                    if src.get("connector") == Some(&json!("postgresql"))
                        && let Some(text) = src.get("sequence").and_then(Json::as_str)
                        && let Ok(Json::Array(parts)) = serde_json::from_str::<Json>(text)
                    {
                        let head = parts
                            .first()
                            .filter(|h| !h.is_null())
                            .map(|_| json!("<lsn>"));
                        let lsn = parts
                            .get(1)
                            .and_then(Json::as_str)
                            .and_then(|l| l.parse::<u64>().ok())
                            .map(|l| ord.get("lsn", &json!(l)));
                        src.insert("sequence".into(), json!([head, lsn]));
                    }
                }
            }
            if mode == Mode::Golden {
                for f in golden_ignore {
                    for side in ["before", "after"] {
                        if let Some(row) = doc["value"]["payload"]
                            .get_mut(side)
                            .and_then(Json::as_object_mut)
                        {
                            row.shift_remove(f.as_str());
                        }
                    }
                }
            }
            for (i, a) in accepted.iter().enumerate() {
                for p in &a.drop {
                    if drop_path(&mut doc, p) {
                        hits[i] += 1;
                    }
                }
            }
            doc
        })
        .collect()
}

/// RFC 0301: snapshot markers checked by rule — per table, the last snapshot row is
/// `last_in_data_collection` (or `last`); exactly one `last` overall; `first` at most once.
pub fn check_snapshot_markers(recs: &[Rec], who: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut by_topic: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for r in recs.iter().filter(|r| is_snapshot(r)) {
        by_topic.entry(&r.topic).or_default().push(
            r.value["payload"]["source"]["snapshot"]
                .as_str()
                .unwrap_or(""),
        );
    }
    if by_topic.is_empty() {
        return out;
    }
    // One snapshot per database (SQL Server's `database.names`: each has its own `first` … `last`).
    let mut by_db: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for r in recs.iter().filter(|r| is_snapshot(r)) {
        let src = &r.value["payload"]["source"];
        by_db
            .entry(src["db"].as_str().unwrap_or(""))
            .or_default()
            .push(src["snapshot"].as_str().unwrap_or(""));
    }
    for (db, all) in &by_db {
        let lasts = all.iter().filter(|m| **m == "last").count();
        if lasts != 1 {
            out.push(format!(
                "{who}: {lasts} snapshot events marked `last` in database {db}, expected 1"
            ));
        }
        if all.iter().filter(|m| **m == "first").count() > 1 {
            out.push(format!(
                "{who}: more than one snapshot event marked `first` in database {db}"
            ));
        }
    }
    for (t, ms) in &by_topic {
        // Table topics only (`<prefix>.<schema>.<table>`); the schema-change topic is the bare prefix.
        if t.split('.').count() < 3 {
            continue;
        }
        let end = ms.last().copied().unwrap_or("");
        // The first record of the whole snapshot is `first` even when it also ends its table
        // (Debezium 3.7.1, recorded in `keys`).
        let only_first = ms.len() == 1 && end == "first";
        if !matches!(end, "last" | "last_in_data_collection") && !only_first {
            out.push(format!("{who}: last snapshot event of {t} is `{end}`"));
        }
        for m in &ms[..ms.len().saturating_sub(1)] {
            if !matches!(*m, "true" | "first" | "first_in_data_collection") {
                out.push(format!(
                    "{who}: {t} has `{m}` before its last snapshot event"
                ));
            }
        }
    }
    out
}

/// At-least-once dedupe (fault scenarios): the same event (topic, key, position, sequence, kind)
/// delivered twice keeps the first copy.
pub fn dedupe(docs: Vec<Json>) -> Vec<Json> {
    let mut seen = std::collections::HashSet::new();
    docs.into_iter()
        .filter(|d| {
            let s = &d["value"]["payload"]["source"];
            let k = format!(
                "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
                d["topic"],
                d["key"],
                s["scn"],
                s["commit_scn"],
                s["txSeq"],
                s["commit_lsn"],
                s["change_lsn"],
                s["event_serial_no"],
                d["value"]["payload"]["op"],
                d["value"].is_null()
            );
            seen.insert(k)
        })
        .collect()
}

fn canonical(v: &Json) -> String {
    // serde_json with preserve_order keeps insertion order; sort keys for a canonical text.
    fn sort(v: &Json) -> Json {
        match v {
            Json::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                Json::Object(keys.into_iter().map(|k| (k.clone(), sort(&m[k]))).collect())
            }
            Json::Array(a) => Json::Array(a.iter().map(sort).collect()),
            other => other.clone(),
        }
    }
    sort(v).to_string()
}

fn first_difference(a: &Json, b: &Json, path: &str) -> Option<(String, Json, Json)> {
    match (a, b) {
        (Json::Object(x), Json::Object(y)) => {
            let mut keys: Vec<&String> = x.keys().chain(y.keys()).collect();
            keys.sort();
            keys.dedup();
            for k in keys {
                let p = format!("{path}.{k}");
                match (x.get(k), y.get(k)) {
                    (Some(u), Some(v)) => {
                        if let Some(d) = first_difference(u, v, &p) {
                            return Some(d);
                        }
                    }
                    (u, v) => {
                        return Some((
                            p,
                            u.cloned().unwrap_or(json!("<missing>")),
                            v.cloned().unwrap_or(json!("<missing>")),
                        ));
                    }
                }
            }
            None
        }
        (Json::Array(x), Json::Array(y)) if x.len() == y.len() => x
            .iter()
            .zip(y)
            .enumerate()
            .find_map(|(i, (u, v))| first_difference(u, v, &format!("{path}[{i}]"))),
        _ if a == b => None,
        _ => Some((path.to_string(), a.clone(), b.clone())),
    }
}

fn describe(d: &Json) -> Json {
    json!({"topic": d["topic"], "key": d["key"]["payload"], "op": d["value"]["payload"]["op"]})
}

/// Compares normalised recordings: per topic, snapshot events as a set, the rest in order.
pub fn diff(reference: &[Json], sut: &[Json], report: &mut Report) {
    let mut topics: BTreeMap<String, (Vec<&Json>, Vec<&Json>)> = BTreeMap::new();
    for d in reference {
        topics
            .entry(d["topic"].as_str().unwrap_or("").into())
            .or_default()
            .0
            .push(d);
    }
    for d in sut {
        topics
            .entry(d["topic"].as_str().unwrap_or("").into())
            .or_default()
            .1
            .push(d);
    }
    let push = |report: &mut Report, v: Json| {
        if report.differences.len() < 20 {
            report.differences.push(v);
        } else if report.differences.len() == 20 {
            report
                .differences
                .push(json!("… more differences not shown"));
        }
    };
    for (topic, (r, s)) in topics {
        report.per_topic.insert(topic.clone(), (r.len(), s.len()));
        let snap = |d: &&Json| {
            let s = &d["value"]["payload"]["source"]["snapshot"];
            *s == json!("<snapshot>") || *s == json!("incremental")
        };
        let (rs, rr): (Vec<&Json>, Vec<&Json>) = r.into_iter().partition(snap);
        let (ss, sr): (Vec<&Json>, Vec<&Json>) = s.into_iter().partition(snap);
        // Snapshot: multiset.
        let mut a: Vec<String> = rs.iter().map(|d| canonical(d)).collect();
        let mut b: Vec<String> = ss.iter().map(|d| canonical(d)).collect();
        a.sort();
        b.sort();
        if a != b {
            let only_ref: Vec<&String> = a.iter().filter(|x| !b.contains(x)).take(3).collect();
            let only_sut: Vec<&String> = b.iter().filter(|x| !a.contains(x)).take(3).collect();
            push(
                report,
                json!({"topic": topic, "kind": "snapshot set", "ref_count": a.len(), "sut_count": b.len(),
                "only_in_ref": only_ref, "only_in_sut": only_sut}),
            );
        }
        // Streaming: sequence.
        for i in 0..rr.len().max(sr.len()) {
            match (rr.get(i), sr.get(i)) {
                (Some(x), Some(y)) => {
                    if let Some((path, u, v)) = first_difference(x, y, "") {
                        push(
                            report,
                            json!({"topic": topic, "index": i, "event": describe(x), "path": path, "ref": u, "sut": v}),
                        );
                    }
                }
                (Some(x), None) => push(
                    report,
                    json!({"topic": topic, "index": i, "missing_in_sut": describe(x)}),
                ),
                (None, Some(y)) => push(
                    report,
                    json!({"topic": topic, "index": i, "extra_in_sut": describe(y)}),
                ),
                (None, None) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(topic: &str, key: i64, op: &str, note: &str, scn: &str) -> Rec {
        Rec {
            topic: topic.into(),
            partition: 0,
            offset: 0,
            key: json!({"payload": {"ID": key}}),
            value: json!({"schema": {"name": format!("{}.APP.T.Envelope", topic.split('.').next().unwrap())},
              "payload": {"op": op, "after": {"ID": key, "NOTE": note}, "ts_ms": 5,
                "source": {"name": topic.split('.').next().unwrap(), "snapshot": "false", "scn": scn, "txSeq": 1}}}),
            headers: BTreeMap::from([("__debezium.context.runId".into(), "x".into())]),
        }
    }

    fn run(r: &[Rec], s: &[Rec]) -> Report {
        let mut rep = Report::default();
        let mut hits: Vec<usize> = vec![];
        let a = normalise(r, "ref", Mode::Live, &[], &mut hits, &[]);
        let b = normalise(s, "sut", Mode::Live, &[], &mut hits, &[]);
        diff(&a, &b, &mut rep);
        rep
    }

    #[test]
    fn identical_streams_with_different_prefixes_match() {
        let r = vec![rec("ref.APP.T", 1, "c", "a", "10")];
        let s = vec![rec("sut.APP.T", 1, "c", "a", "10")];
        assert!(run(&r, &s).passed());
    }

    #[test]
    fn planted_defects_fail_with_the_right_message() {
        let base = vec![
            rec("ref.APP.T", 1, "c", "a", "10"),
            rec("ref.APP.T", 2, "c", "b", "11"),
        ];
        let sut = |v: Vec<Rec>| v;
        // A changed value.
        let rep = run(
            &base,
            &sut(vec![
                rec("sut.APP.T", 1, "c", "X", "10"),
                rec("sut.APP.T", 2, "c", "b", "11"),
            ]),
        );
        assert_eq!(
            rep.differences[0]["path"],
            json!(".value.payload.after.NOTE")
        );
        // A missing event.
        let rep = run(&base, &sut(vec![rec("sut.APP.T", 1, "c", "a", "10")]));
        assert!(rep.differences[0].get("missing_in_sut").is_some());
        // A reordered pair.
        let rep = run(
            &base,
            &sut(vec![
                rec("sut.APP.T", 2, "c", "b", "11"),
                rec("sut.APP.T", 1, "c", "a", "10"),
            ]),
        );
        assert_eq!(rep.differences.len(), 2);
        // A different position.
        let rep = run(
            &base,
            &sut(vec![
                rec("sut.APP.T", 1, "c", "a", "99"),
                rec("sut.APP.T", 2, "c", "b", "11"),
            ]),
        );
        assert_eq!(
            rep.differences[0]["path"],
            json!(".value.payload.source.scn")
        );
        // A wrong schema parameter.
        let mut s2 = vec![
            rec("sut.APP.T", 1, "c", "a", "10"),
            rec("sut.APP.T", 2, "c", "b", "11"),
        ];
        s2[0].value["schema"]["name"] = json!("sut.APP.T.Wrong");
        let rep = run(&base, &s2);
        assert_eq!(rep.differences[0]["path"], json!(".value.schema.name"));
    }

    #[test]
    fn golden_mode_compares_structure_of_positions_not_values() {
        let r = vec![
            rec("ref.APP.T", 1, "c", "a", "10"),
            rec("ref.APP.T", 2, "c", "b", "10"),
        ];
        let same = vec![
            rec("sut.APP.T", 1, "c", "a", "500"),
            rec("sut.APP.T", 2, "c", "b", "500"),
        ];
        let other = vec![
            rec("sut.APP.T", 1, "c", "a", "500"),
            rec("sut.APP.T", 2, "c", "b", "501"),
        ];
        let g = |v: &[Rec], p| normalise(v, p, Mode::Golden, &[], &mut [], &[]);
        let mut rep = Report::default();
        diff(&g(&r, "ref"), &g(&same, "sut"), &mut rep);
        assert!(rep.passed());
        let mut rep = Report::default();
        diff(&g(&r, "ref"), &g(&other, "sut"), &mut rep);
        assert!(!rep.passed());
    }

    #[test]
    fn snapshot_rows_compare_as_a_set() {
        let mut a = rec("ref.APP.T", 1, "r", "a", "10");
        let mut b = rec("ref.APP.T", 2, "r", "b", "10");
        a.value["payload"]["source"]["snapshot"] = json!("true");
        b.value["payload"]["source"]["snapshot"] = json!("last");
        let mut c = rec("sut.APP.T", 2, "r", "b", "77");
        let mut d = rec("sut.APP.T", 1, "r", "a", "77");
        c.value["payload"]["source"]["snapshot"] = json!("true");
        d.value["payload"]["source"]["snapshot"] = json!("last");
        assert!(run(&[a, b], &[c, d]).passed());
    }

    #[test]
    fn accepted_difference_drops_a_path_and_counts_hits() {
        let acc = Accepted {
            id: "x".into(),
            scenarios: vec!["*".into()],
            drop: vec!["value.payload.source.txSeq".into()],
            reason: "r".into(),
        };
        let mut hits = vec![0];
        let n = normalise(
            &[rec("ref.APP.T", 1, "c", "a", "10")],
            "ref",
            Mode::Live,
            &[&acc],
            &mut hits,
            &[],
        );
        assert_eq!(hits[0], 1);
        assert!(n[0]["value"]["payload"]["source"].get("txSeq").is_none());
    }

    /// RFC 0301 H0 on every committed recording: it compares equal to itself, and one planted change
    /// to a data value makes it differ.
    #[test]
    fn every_golden_recording_agrees_with_itself_and_catches_a_planted_change() {
        let root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/golden");
        let mut seen = 0;
        for version in std::fs::read_dir(&root).unwrap() {
            let dir = version.unwrap().path().join("oracle");
            for sc in std::fs::read_dir(&dir).unwrap() {
                let f = sc.unwrap().path().join("ref.jsonl");
                let recs = crate::record::read_jsonl(&f).unwrap();
                let prefix = recs[0].topic.split('.').next().unwrap().to_string();
                for mode in [Mode::Live, Mode::Golden] {
                    let a = normalise(&recs, &prefix, mode, &[], &mut [], &[]);
                    let mut rep = Report::default();
                    diff(&a, &a.clone(), &mut rep);
                    assert!(rep.passed(), "{f:?}: {:?}", rep.differences);
                }
                let mut planted = recs.clone();
                if let Some(r) = planted.iter_mut().find(|r| {
                    r.topic.matches('.').count() >= 2
                        && !crate::db::is_sentinel_topic(&r.topic)
                        && r.value["payload"]["op"] != json!("r")
                        && r.value["payload"]["after"].is_object()
                }) {
                    let first = r.value["payload"]["after"]
                        .as_object()
                        .unwrap()
                        .keys()
                        .next()
                        .unwrap()
                        .clone();
                    r.value["payload"]["after"][&first] = json!("planted");
                    let a = normalise(&recs, &prefix, Mode::Live, &[], &mut [], &[]);
                    let b = normalise(&planted, &prefix, Mode::Live, &[], &mut [], &[]);
                    let mut rep = Report::default();
                    diff(&a, &b, &mut rep);
                    assert!(!rep.passed(), "{f:?}: planted change not caught");
                }
                seen += 1;
            }
        }
        assert!(seen >= 10, "only {seen} recordings found");
    }
}
