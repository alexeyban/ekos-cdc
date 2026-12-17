//! The stored position (RFC 0307 §5), in Debezium's field names so its offsets import directly:
//! `lsn_proc` the last change delivered, `lsn_commit` the end of the last transaction delivered whole
//! (Debezium's "last commit LSN": the head of `source.sequence`), `lsn` and `txId` as Debezium writes them. `ekos_tx_final` is the commit LSN of `lsn_proc`'s
//! transaction, which orders a partly delivered transaction against the ones streamed on resume.
//! `ekos_confirmed` is the end of the last transaction read whole, emitted or not: Debezium advances
//! its last-commit LSN only for a transaction that emitted an event (one whose changes
//! `skipped.operations` removed does not), but the slot may be confirmed past it.

use crate::lsn::Lsn;
use anyhow::Result;
use serde_json::{Value as Json, json};

/// `tx_final` of a position read from a Debezium offset.
pub const UNKNOWN_TX: Lsn = Lsn(u64::MAX);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Position {
    pub lsn_proc: Lsn,
    pub lsn_commit: Lsn,
    pub tx_final: Lsn,
    pub confirmed: Lsn,
    pub tx_id: Option<i64>,
    pub ts_usec: i64,
    pub snapshot_completed: bool,
}

impl Position {
    pub fn to_json(&self) -> Json {
        json!({
            "lsn": self.lsn_proc.0,
            "lsn_proc": self.lsn_proc.0,
            "lsn_commit": self.lsn_commit.0,
            "txId": self.tx_id,
            "ts_usec": self.ts_usec,
            "ekos_tx_final": self.tx_final.0,
            "ekos_confirmed": self.confirmed.0,
            "snapshot_completed": self.snapshot_completed,
        })
    }

    /// From an offset this connector or Debezium stored. Debezium's has no `ekos_tx_final`: its
    /// `lsn_commit` ends a whole transaction, so nothing of a later one was delivered.
    pub fn from_json(v: &Json) -> Result<Position> {
        let n = |k: &str| v.get(k).and_then(Json::as_u64).map(Lsn);
        let lsn = n("lsn").unwrap_or(Lsn::ZERO);
        let lsn_proc = n("lsn_proc").unwrap_or(lsn);
        let lsn_commit = n("lsn_commit").unwrap_or(lsn);
        Ok(Position {
            lsn_proc,
            lsn_commit,
            // Debezium's offset does not say which transaction `lsn_proc` belonged to.
            tx_final: n("ekos_tx_final").unwrap_or(UNKNOWN_TX),
            confirmed: n("ekos_confirmed").unwrap_or(lsn_commit),
            tx_id: v.get("txId").and_then(Json::as_i64),
            ts_usec: v.get("ts_usec").and_then(Json::as_i64).unwrap_or(0),
            // Debezium writes `snapshot_completed` only while a snapshot runs; a streaming offset has
            // no `snapshot` key at all.
            snapshot_completed: v
                .get("snapshot_completed")
                .and_then(Json::as_bool)
                .unwrap_or(v.get("snapshot").is_none()),
        })
    }

    /// Whether a change of the transaction committing at `commit`, at `lsn`, was delivered already.
    /// After a Debezium offset (no `ekos_tx_final`): whatever lies at or before `lsn_proc`, as
    /// Debezium's own position locator treats it.
    pub fn delivered(&self, commit: Lsn, lsn: Lsn) -> bool {
        if self.tx_final == UNKNOWN_TX {
            return lsn <= self.lsn_proc;
        }
        commit < self.tx_final || (commit == self.tx_final && lsn <= self.lsn_proc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_debezium_offsets() {
        let p = Position {
            lsn_proc: Lsn(20),
            lsn_commit: Lsn(10),
            tx_final: Lsn(30),
            confirmed: Lsn(12),
            tx_id: Some(7),
            ts_usec: 5,
            snapshot_completed: true,
        };
        assert_eq!(Position::from_json(&p.to_json()).unwrap(), p);
        assert!(p.delivered(Lsn(30), Lsn(20)));
        assert!(!p.delivered(Lsn(30), Lsn(21)));
        assert!(p.delivered(Lsn(29), Lsn(999)));
        // As Debezium 3.7.1 stores it mid-stream (recorded): no `lsn_commit`.
        let dbz = json!({"lsn_proc": 55721480, "lsn_events_processed": 1, "messageType": "INSERT",
                          "lsn": 55721480, "txId": 4011, "ts_usec": 1});
        let q = Position::from_json(&dbz).unwrap();
        assert_eq!(q.confirmed, Lsn(55721480));
        assert!(q.snapshot_completed);
        assert!(q.delivered(Lsn(55721600), Lsn(55721480)));
        assert!(!q.delivered(Lsn(55721600), Lsn(55721481)));
    }
}
