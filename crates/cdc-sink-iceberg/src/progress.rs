//! How far a table got (RFC 0303 §5), kept as the table property [`PROPERTY`] and committed in the
//! same Iceberg transaction as the data it describes. Pure.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const PROPERTY: &str = "ekos-cdc.progress";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    /// The SCN of the last snapshot whose rows this table holds, "" for none.
    #[serde(default)]
    pub snapshot_scn: String,
    #[serde(default)]
    pub snapshot_done: bool,
    /// The highest commit position of a transaction this table holds.
    #[serde(default, with = "scn_text")]
    pub commit_scn: u128,
    /// Events of each transaction committed at `commit_scn` this table holds.
    #[serde(default)]
    pub txs: BTreeMap<String, u64>,
}

mod scn_text {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let t = String::deserialize(d)?;
        if t.is_empty() {
            return Ok(0);
        }
        t.parse().map_err(serde::de::Error::custom)
    }
}

impl Progress {
    pub fn parse(text: Option<&String>) -> anyhow::Result<Progress> {
        Ok(match text {
            Some(t) if !t.is_empty() => serde_json::from_str(t)?,
            _ => Progress::default(),
        })
    }

    pub fn to_text(&self) -> String {
        serde_json::to_string(self).expect("progress serialises")
    }

    /// Record one written event of transaction `tx`, committed at `commit`.
    pub fn advance(&mut self, commit: u128, tx: &str) {
        if commit > self.commit_scn {
            self.commit_scn = commit;
            self.txs.clear();
        }
        if commit == self.commit_scn {
            *self.txs.entry(tx.to_string()).or_default() += 1;
        }
    }
}

/// Decides, event by event, whether a replayed event is already in the table.
#[derive(Debug, Default)]
pub struct Replay {
    /// Events of each transaction at the committed SCN seen in this run.
    seen: BTreeMap<String, u64>,
}

impl Replay {
    /// `true` when the event (the next one of `tx`, committed at `commit`) is already held.
    pub fn held(&mut self, committed: &Progress, commit: u128, tx: &str) -> bool {
        if commit < committed.commit_scn {
            return true;
        }
        if commit > committed.commit_scn {
            return false;
        }
        let Some(n) = committed.txs.get(tx) else {
            return false;
        };
        let seen = self.seen.entry(tx.to_string()).or_default();
        *seen += 1;
        *seen <= *n
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn round_trips_as_text() {
        let mut p = Progress {
            snapshot_scn: "42".into(),
            snapshot_done: true,
            ..Default::default()
        };
        p.advance(100, "a");
        p.advance(100, "a");
        p.advance(100, "b");
        let t = p.to_text();
        assert_eq!(
            t,
            r#"{"snapshot_scn":"42","snapshot_done":true,"commit_scn":"100","txs":{"a":2,"b":1}}"#
        );
        assert_eq!(Progress::parse(Some(&t)).unwrap(), p);
        assert_eq!(Progress::parse(None).unwrap(), Progress::default());
        p.advance(101, "c");
        assert_eq!(p.txs.len(), 1);
    }

    /// A stream of transactions in commit order: (commit SCN, tx id, events).
    fn stream() -> impl Strategy<Value = Vec<(u128, String, u64)>> {
        prop::collection::vec((0u128..3, 0usize..3, 1u64..5), 1..12).prop_map(|steps| {
            let mut scn = 10u128;
            let mut out = vec![];
            for (i, (gap, tx, n)) in steps.into_iter().enumerate() {
                scn += gap; // gap 0: two transactions committed at one SCN
                out.push((scn, format!("t{i}-{tx}"), n));
            }
            out
        })
    }

    proptest! {
        /// Crash after any committed prefix, replay from any earlier point: the table ends with
        /// every event exactly once.
        #[test]
        fn replay_from_any_point_writes_each_event_once(
            txs in stream(), cut in 0usize..64, back in 0usize..64
        ) {
            let events: Vec<(u128, String, u64)> = txs
                .iter()
                .flat_map(|(s, t, n)| (0..*n).map(move |i| (*s, t.clone(), i)))
                .collect();
            let cut = cut % (events.len() + 1);
            let mut committed = Progress::default();
            let mut table: Vec<(u128, String, u64)> = vec![];
            for e in &events[..cut] {
                committed.advance(e.0, &e.1);
                table.push(e.clone());
            }
            // The connector resumes at the start of a transaction at or before the cut.
            let mut start = cut.saturating_sub(back % (cut + 1));
            while start > 0 && start < events.len() && events[start - 1].1 == events[start].1 {
                start -= 1;
            }
            let mut replay = Replay::default();
            for e in &events[start..] {
                if !replay.held(&committed, e.0, &e.1) {
                    table.push(e.clone());
                }
            }
            prop_assert_eq!(table, events);
        }
    }
}
