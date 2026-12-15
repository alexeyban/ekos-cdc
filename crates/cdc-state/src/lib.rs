//! Offset and schema-history stores (RFC 0300 §Offsets, schema history and delivery).
//!
//! v1 has the file stores. The offset file holds Kafka Connect's layout for one source partition,
//! `[{"partition": {"server": "<prefix>"}, "offset": {…}}]`, so it can be read by people and by
//! `ekos-cdc offsets` and moved to or from Debezium. Writes are atomic (temporary file, fsync,
//! rename): a crash leaves the previous or the new offset, never a torn one.

use anyhow::{Context, Result};
use serde_json::{Value as Json, json};
use std::io::Write;
use std::path::{Path, PathBuf};

pub trait OffsetStore: Send {
    fn load(&self) -> Result<Option<Json>>;
    fn store(&mut self, offset: &Json) -> Result<()>;
}

pub trait SchemaHistoryStore: Send {
    fn load(&self) -> Result<Vec<Json>>;
    fn append(&mut self, record: &Json) -> Result<()>;
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f =
            std::fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path).with_context(|| format!("rename to {}", path.display()))?;
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty())
        && let Ok(d) = std::fs::File::open(dir)
    {
        let _ = d.sync_all();
    }
    Ok(())
}

pub struct FileOffsetStore {
    path: PathBuf,
    server: String,
}

impl FileOffsetStore {
    pub fn new(path: impl Into<PathBuf>, server: &str) -> Self {
        FileOffsetStore {
            path: path.into(),
            server: server.into(),
        }
    }
}

impl OffsetStore for FileOffsetStore {
    fn load(&self) -> Result<Option<Json>> {
        let bytes = match std::fs::read(&self.path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("read {}", self.path.display())),
        };
        let v: Json = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse {}", self.path.display()))?;
        let entry = v.as_array().and_then(|a| {
            a.iter()
                .find(|e| e["partition"]["server"] == json!(self.server))
        });
        Ok(entry.map(|e| e["offset"].clone()))
    }

    fn store(&mut self, offset: &Json) -> Result<()> {
        let doc = json!([{"partition": {"server": self.server}, "offset": offset}]);
        write_atomic(&self.path, &serde_json::to_vec_pretty(&doc)?)
    }
}

/// Schema history as JSON lines, appended and synced record by record.
pub struct FileSchemaHistory {
    path: PathBuf,
}

impl FileSchemaHistory {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        FileSchemaHistory { path: path.into() }
    }
}

impl SchemaHistoryStore for FileSchemaHistory {
    fn load(&self) -> Result<Vec<Json>> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e).with_context(|| format!("read {}", self.path.display())),
        };
        let mut out = Vec::new();
        for (i, line) in text.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str(line) {
                Ok(v) => out.push(v),
                // A torn last line (crash during append) is dropped; anything else is corruption.
                Err(_) if i + 1 == text.lines().count() => break,
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("{} line {}", self.path.display(), i + 1));
                }
            }
        }
        Ok(out)
    }

    fn append(&mut self, record: &Json) -> Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        f.write_all(&line)?;
        f.sync_data()?;
        Ok(())
    }
}

/// In-memory stores for tests and the fake connector.
#[derive(Default)]
pub struct MemoryOffsetStore(pub Option<Json>);

impl OffsetStore for MemoryOffsetStore {
    fn load(&self) -> Result<Option<Json>> {
        Ok(self.0.clone())
    }
    fn store(&mut self, offset: &Json) -> Result<()> {
        self.0 = Some(offset.clone());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_round_trip_in_connect_layout() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("o.json");
        let mut s = FileOffsetStore::new(&p, "erp");
        assert!(s.load().unwrap().is_none());
        s.store(&json!({"scn": "10"})).unwrap();
        s.store(&json!({"scn": "11"})).unwrap();
        assert_eq!(s.load().unwrap(), Some(json!({"scn": "11"})));
        let raw: Json = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        assert_eq!(raw[0]["partition"], json!({"server": "erp"}));
        assert!(FileOffsetStore::new(&p, "other").load().unwrap().is_none());
    }

    #[test]
    fn schema_history_appends_and_survives_a_torn_tail() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h.jsonl");
        let mut h = FileSchemaHistory::new(&p);
        h.append(&json!({"a": 1})).unwrap();
        h.append(&json!({"a": 2})).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&p)
            .unwrap()
            .write_all(b"{\"a\": 3")
            .unwrap();
        assert_eq!(h.load().unwrap(), vec![json!({"a": 1}), json!({"a": 2})]);
    }
}
