//! The transaction buffer (RFC 0300 §Architecture, stage 2): rows grouped by transaction, released at
//! commit in commit order, dropped at rollback. Memory is bounded: past `memory_limit` bytes the
//! largest transaction's buffered events move to a spill file, read back at commit.
//!
//! Undo rows (a savepoint rollback) remove the latest earlier event with the same undo key. A commit
//! makes two passes over a transaction — keys first, to find which events undo rows cancel, then the
//! events — so a spilled transaction is never loaded into memory whole.

use anyhow::{Context, Result, bail};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;

pub trait Buffered: Serialize + DeserializeOwned + Send {
    /// Approximate memory size, for the limit.
    fn size(&self) -> usize;
    /// The key undo rows match on (Oracle: ROW_ID).
    fn undo_key(&self) -> Option<&str>;
}

#[derive(serde::Serialize, serde::Deserialize)]
enum Entry<E> {
    Event(E),
    Undo(String),
}

pub struct Tx<E, M> {
    pub start: u64,
    pub meta: M,
    /// START was seen (false when reading began inside the transaction).
    pub started: bool,
    mem: Vec<Entry<E>>,
    mem_bytes: usize,
    spill: Option<(PathBuf, BufWriter<std::fs::File>, u64)>,
    pub events: u64,
}

pub struct TxBuffer<E, M> {
    open: HashMap<String, Tx<E, M>>,
    mem_bytes: usize,
    pub memory_limit: usize,
    pub spill_limit: u64,
    spill_dir: PathBuf,
    spill_seq: u64,
    pub spilled_transactions: u64,
}

impl<E: Buffered, M: Default> TxBuffer<E, M> {
    pub fn new(memory_limit: usize, spill_dir: PathBuf, spill_limit: u64) -> Self {
        TxBuffer {
            open: HashMap::new(),
            mem_bytes: 0,
            memory_limit,
            spill_limit,
            spill_dir,
            spill_seq: 0,
            spilled_transactions: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.open.len()
    }
    pub fn is_empty(&self) -> bool {
        self.open.is_empty()
    }
    pub fn memory(&self) -> usize {
        self.mem_bytes
    }

    pub fn begin(&mut self, id: &str, start: u64) -> &mut Tx<E, M> {
        let t = self.open.entry(id.to_string()).or_insert_with(|| Tx {
            start,
            meta: M::default(),
            started: false,
            mem: vec![],
            mem_bytes: 0,
            spill: None,
            events: 0,
        });
        t.started = true;
        t.start = t.start.min(start);
        t
    }

    /// The transaction, opened as "not started" when its START was not seen.
    pub fn get(&mut self, id: &str, pos: u64) -> &mut Tx<E, M> {
        self.open.entry(id.to_string()).or_insert_with(|| Tx {
            start: pos,
            meta: M::default(),
            started: false,
            mem: vec![],
            mem_bytes: 0,
            spill: None,
            events: 0,
        })
    }

    pub fn push(&mut self, id: &str, pos: u64, e: E) -> Result<()> {
        let size = e.size();
        let t = self.get(id, pos);
        t.mem.push(Entry::Event(e));
        t.mem_bytes += size;
        t.events += 1;
        self.mem_bytes += size;
        self.enforce()
    }

    /// Removes the latest event with `key`; when it may be spilled, records the undo for commit time.
    pub fn undo(&mut self, id: &str, pos: u64, key: &str) -> Result<bool> {
        let t = self.get(id, pos);
        let in_mem = t
            .mem
            .iter()
            .rposition(|e| matches!(e, Entry::Event(x) if x.undo_key() == Some(key)));
        // An Undo entry in memory after the candidate means the candidate is already cancelled: only
        // remove directly when nothing undo-related follows it.
        if let Some(i) = in_mem
            && !t.mem[i + 1..].iter().any(|e| matches!(e, Entry::Undo(_)))
        {
            if let Entry::Event(x) = t.mem.remove(i) {
                let s = x.size();
                t.mem_bytes -= s;
                t.events -= 1;
                self.mem_bytes -= s;
            }
            return Ok(true);
        }
        if t.spill.is_some() || in_mem.is_some() {
            t.mem.push(Entry::Undo(key.to_string()));
            return Ok(true);
        }
        Ok(false)
    }

    pub fn rollback(&mut self, id: &str) -> bool {
        match self.open.remove(id) {
            Some(t) => {
                self.mem_bytes -= t.mem_bytes;
                if let Some((p, _, _)) = t.spill {
                    let _ = std::fs::remove_file(p);
                }
                true
            }
            None => false,
        }
    }

    pub fn oldest_start(&self) -> Option<u64> {
        self.open.values().map(|t| t.start).min()
    }

    /// Drops every open transaction (and its spill file).
    pub fn clear(&mut self) {
        let ids: Vec<String> = self.open.keys().cloned().collect();
        for id in ids {
            self.rollback(&id);
        }
    }

    /// The start position of one open transaction.
    pub fn oldest_start_of(&self, id: &str) -> Option<u64> {
        self.open.get(id).map(|t| t.start)
    }

    pub fn contains(&self, id: &str) -> bool {
        self.open.contains_key(id)
    }

    pub fn meta_mut(&mut self, id: &str) -> Option<&mut M> {
        self.open.get_mut(id).map(|t| &mut t.meta)
    }

    fn enforce(&mut self) -> Result<()> {
        while self.mem_bytes > self.memory_limit {
            let Some((id, _)) = self
                .open
                .iter()
                .filter(|(_, t)| t.mem_bytes > 0)
                .max_by_key(|(_, t)| t.mem_bytes)
                .map(|(k, t)| (k.clone(), t.mem_bytes))
            else {
                break;
            };
            self.spill(&id)?;
        }
        Ok(())
    }

    fn spill(&mut self, id: &str) -> Result<()> {
        std::fs::create_dir_all(&self.spill_dir)
            .with_context(|| format!("create {}", self.spill_dir.display()))?;
        self.spill_seq += 1;
        let seq = self.spill_seq;
        let limit = self.spill_limit;
        let t = self.open.get_mut(id).expect("present");
        if t.spill.is_none() {
            let path = self.spill_dir.join(format!(
                "tx-{}-{seq}.jsonl",
                id.replace(['/', '\\', '.'], "_")
            ));
            let f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&path)?;
            t.spill = Some((path, BufWriter::new(f), 0));
            self.spilled_transactions += 1;
        }
        let (_, w, written) = t.spill.as_mut().expect("just set");
        for e in t.mem.drain(..) {
            let mut line = serde_json::to_vec(&e)?;
            line.push(b'\n');
            *written += line.len() as u64;
            w.write_all(&line)?;
        }
        if *written > limit {
            bail!(
                "transaction {id} spilled {written} bytes, above ekos.buffer.spill.limit ({limit})"
            );
        }
        w.flush()?;
        self.mem_bytes -= t.mem_bytes;
        t.mem_bytes = 0;
        Ok(())
    }

    /// Removes the transaction and calls `f` for each surviving event, in order.
    pub fn commit(
        &mut self,
        id: &str,
        mut f: impl FnMut(E) -> Result<()>,
    ) -> Result<Option<(Tx<(), M>, u64)>> {
        let Some(mut t) = self.open.remove(id) else {
            return Ok(None);
        };
        self.mem_bytes -= t.mem_bytes;
        let spill_path = match t.spill.take() {
            Some((p, mut w, _)) => {
                w.flush()?;
                Some(p)
            }
            None => None,
        };
        let read_spill = |p: &PathBuf| -> Result<Box<dyn Iterator<Item = Result<Entry<E>>>>> {
            let r = BufReader::new(std::fs::File::open(p)?);
            Ok(Box::new(r.lines().map(|l| Ok(serde_json::from_str(&l?)?))))
        };
        // Pass 1: which event indices are cancelled by undo entries.
        let mut skip = std::collections::HashSet::new();
        {
            let mut by_key: HashMap<String, Vec<usize>> = HashMap::new();
            let mut idx = 0usize;
            let mut visit = |e: &Entry<E>, idx: &mut usize| match e {
                Entry::Event(x) => {
                    if let Some(k) = x.undo_key() {
                        by_key.entry(k.to_string()).or_default().push(*idx);
                    }
                    *idx += 1;
                }
                Entry::Undo(k) => {
                    if let Some(i) = by_key.get_mut(k).and_then(|v| v.pop()) {
                        skip.insert(i);
                    }
                }
            };
            if let Some(p) = &spill_path {
                for e in read_spill(p)? {
                    visit(&e?, &mut idx);
                }
            }
            for e in &t.mem {
                visit(e, &mut idx);
            }
        }
        // Pass 2: emit.
        let mut idx = 0usize;
        let mut emitted = 0u64;
        let mut emit = |e: Entry<E>, idx: &mut usize| -> Result<()> {
            if let Entry::Event(x) = e {
                if !skip.contains(idx) {
                    emitted += 1;
                    f(x)?;
                }
                *idx += 1;
            }
            Ok(())
        };
        if let Some(p) = &spill_path {
            for e in read_spill(p)? {
                emit(e?, &mut idx)?;
            }
            let _ = std::fs::remove_file(p);
        }
        for e in t.mem.drain(..) {
            emit(e, &mut idx)?;
        }
        let done = Tx {
            start: t.start,
            meta: t.meta,
            started: t.started,
            mem: vec![],
            mem_bytes: 0,
            spill: None,
            events: t.events,
        };
        Ok(Some((done, emitted)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Ev {
        row: String,
        v: u32,
    }
    impl Buffered for Ev {
        fn size(&self) -> usize {
            100
        }
        fn undo_key(&self) -> Option<&str> {
            Some(&self.row)
        }
    }

    fn buf(limit: usize) -> (TxBuffer<Ev, ()>, tempfile::TempDir) {
        let d = tempfile::tempdir().unwrap();
        (TxBuffer::new(limit, d.path().to_path_buf(), u64::MAX), d)
    }

    fn committed(b: &mut TxBuffer<Ev, ()>, id: &str) -> Vec<u32> {
        let mut out = vec![];
        b.commit(id, |e| {
            out.push(e.v);
            Ok(())
        })
        .unwrap();
        out
    }

    #[test]
    fn savepoint_undo_removes_the_latest_same_row_event() {
        let (mut b, _d) = buf(1 << 20);
        b.begin("t", 1);
        b.push(
            "t",
            1,
            Ev {
                row: "a".into(),
                v: 1,
            },
        )
        .unwrap();
        b.push(
            "t",
            2,
            Ev {
                row: "b".into(),
                v: 2,
            },
        )
        .unwrap();
        b.push(
            "t",
            3,
            Ev {
                row: "a".into(),
                v: 3,
            },
        )
        .unwrap();
        assert!(b.undo("t", 4, "a").unwrap());
        assert!(b.undo("t", 5, "b").unwrap());
        assert_eq!(committed(&mut b, "t"), vec![1]);
    }

    #[test]
    fn spilled_transactions_commit_identically() {
        for limit in [1 << 20, 250, 0] {
            let (mut b, _d) = buf(limit);
            b.begin("t", 1);
            b.begin("u", 2);
            for i in 0..50u32 {
                b.push(
                    "t",
                    10 + i as u64,
                    Ev {
                        row: format!("r{}", i % 7),
                        v: i,
                    },
                )
                .unwrap();
                b.push(
                    "u",
                    10 + i as u64,
                    Ev {
                        row: "x".into(),
                        v: 1000 + i,
                    },
                )
                .unwrap();
                if i % 10 == 9 {
                    b.undo("t", 100, &format!("r{}", i % 7)).unwrap();
                }
            }
            let got = committed(&mut b, "t");
            let expect: Vec<u32> = {
                let mut v: Vec<(String, u32)> = vec![];
                for i in 0..50u32 {
                    v.push((format!("r{}", i % 7), i));
                    if i % 10 == 9 {
                        let k = format!("r{}", i % 7);
                        let p = v.iter().rposition(|(r, _)| *r == k).unwrap();
                        v.remove(p);
                    }
                }
                v.into_iter().map(|(_, x)| x).collect()
            };
            assert_eq!(got, expect, "limit {limit}");
            assert!(b.rollback("u"));
            assert_eq!(b.memory(), 0);
            if limit == 0 {
                assert!(b.spilled_transactions >= 2);
            }
        }
    }

    #[test]
    fn spill_limit_stops_with_the_transaction_id() {
        let d = tempfile::tempdir().unwrap();
        let mut b: TxBuffer<Ev, ()> = TxBuffer::new(0, d.path().to_path_buf(), 10);
        let err = b
            .push(
                "big",
                1,
                Ev {
                    row: "a".into(),
                    v: 1,
                },
            )
            .unwrap_err();
        assert!(err.to_string().contains("transaction big"), "{err}");
    }

    proptest! {
        /// Any interleaving of transactions yields each committed transaction's events in order,
        /// whatever the memory limit.
        #[test]
        fn interleavings_commit_in_order(ops in proptest::collection::vec((0u8..4, 0u8..3), 1..200), limit in prop_oneof![Just(0usize), Just(300usize), Just(1usize << 20)]) {
            let (mut b, _d) = buf(limit);
            let mut model: HashMap<String, Vec<u32>> = HashMap::new();
            let mut n = 0u32;
            for (tx, action) in ops {
                let id = format!("t{tx}");
                match action {
                    0 | 1 => {
                        n += 1;
                        b.push(&id, n as u64, Ev { row: format!("{n}"), v: n }).unwrap();
                        model.entry(id).or_default().push(n);
                    }
                    _ => {
                        let got = committed(&mut b, &id);
                        prop_assert_eq!(got, model.remove(&id).unwrap_or_default());
                    }
                }
            }
        }
    }
}
