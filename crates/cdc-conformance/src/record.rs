//! Recording what reached Kafka: every record under a topic prefix, in arrival order per partition.

use anyhow::{Context, Result};
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Headers;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// One Kafka record. Key and value are parsed JSON (`null` for a tombstone value).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Rec {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Json,
    pub value: Json,
    pub headers: BTreeMap<String, String>,
}

pub fn consumer(bootstrap: &str) -> Result<BaseConsumer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", "cdc-conformance-recorder")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "false")
        // Topics appear during a run; the default 5-minute refresh hid a new topic's watermark.
        .set("topic.metadata.refresh.interval.ms", "1000")
        .create()?)
}

/// Topics of one tool: the prefix itself (schema changes) and `<prefix>.*`, without the internal
/// schema-history topic.
pub fn topics_for(c: &BaseConsumer, prefix: &str) -> Result<Vec<String>> {
    let md = c.fetch_metadata(None, Duration::from_secs(10))?;
    let mut out: Vec<String> = md
        .topics()
        .iter()
        .map(|t| t.name().to_string())
        .filter(|n| {
            (n == prefix || n.starts_with(&format!("{prefix}."))) && !n.ends_with(".schemahistory")
        })
        .collect();
    out.sort();
    Ok(out)
}

fn parse(bytes: Option<&[u8]>) -> Result<Json> {
    match bytes {
        None | Some([]) => Ok(Json::Null),
        Some(b) => serde_json::from_slice(b).context("record is not JSON"),
    }
}

/// Reads every record of the topics from the beginning up to the high watermark at call time.
pub fn read_all(c: &BaseConsumer, topics: &[String]) -> Result<Vec<Rec>> {
    let md = c.fetch_metadata(None, Duration::from_secs(10))?;
    let mut tpl = TopicPartitionList::new();
    let mut remaining: BTreeMap<(String, i32), i64> = BTreeMap::new();
    for t in md
        .topics()
        .iter()
        .filter(|t| topics.iter().any(|n| n == t.name()))
    {
        for p in t.partitions() {
            let (lo, hi) = c.fetch_watermarks(t.name(), p.id(), Duration::from_secs(10))?;
            if hi > lo {
                tpl.add_partition_offset(t.name(), p.id(), Offset::Beginning)?;
                remaining.insert((t.name().to_string(), p.id()), hi);
            }
        }
    }
    let mut out = Vec::new();
    if remaining.is_empty() {
        return Ok(out);
    }
    c.assign(&tpl)?;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !remaining.is_empty() {
        anyhow::ensure!(Instant::now() < deadline, "timed out reading {remaining:?}");
        let Some(m) = c.poll(Duration::from_millis(500)) else {
            continue;
        };
        let m = m?;
        let k = (m.topic().to_string(), m.partition());
        let Some(&hi) = remaining.get(&k) else {
            continue;
        };
        let mut headers = BTreeMap::new();
        if let Some(h) = m.headers() {
            for hd in h.iter() {
                headers.insert(
                    hd.key.to_string(),
                    String::from_utf8_lossy(hd.value.unwrap_or_default()).into_owned(),
                );
            }
        }
        out.push(Rec {
            topic: m.topic().to_string(),
            partition: m.partition(),
            offset: m.offset(),
            key: parse(m.key())?,
            value: parse(m.payload())?,
            headers,
        });
        if m.offset() + 1 >= hi {
            remaining.remove(&k);
        }
    }
    c.unassign()?;
    out.sort_by(|a, b| (&a.topic, a.partition, a.offset).cmp(&(&b.topic, b.partition, b.offset)));
    Ok(out)
}

pub fn write_jsonl(path: &std::path::Path, recs: &[Rec]) -> Result<()> {
    let mut s = String::new();
    for r in recs {
        s.push_str(&serde_json::to_string(r)?);
        s.push('\n');
    }
    std::fs::write(path, s)?;
    Ok(())
}

pub fn read_jsonl(path: &std::path::Path) -> Result<Vec<Rec>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| Ok(serde_json::from_str(l)?))
        .collect()
}
