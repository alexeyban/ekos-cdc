//! Sinks (RFC 0300 §Sinks). A sink writes a batch and returns only when every record in it is
//! durable at the destination; the pipeline then commits the batch's offset. That ordering is
//! the whole at-least-once guarantee.

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use cdc_core::config::Config;
use cdc_core::envelope::OutRecord;
use serde_json::json;
use std::io::Write;
use std::time::Duration;

#[async_trait]
pub trait Sink: Send {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()>;

    /// Make everything written so far durable. The pipeline calls it before it stores an offset, so
    /// an offset never points past data the sink still holds in memory (RFC 0303 §2).
    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    /// Whether a failed [`Sink::write`] may be called again with the same batch. A sink that keeps
    /// state between writes says no: the pipeline then stops, and a restart replays from the
    /// stored offset.
    fn retry_safe(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str;
}

/// One JSON line per record: `{"topic","key","value","headers"}` — the conformance harness's
/// recording layout without partition and offset.
pub fn line(r: &OutRecord) -> String {
    let headers: serde_json::Map<String, serde_json::Value> = r
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    json!({"topic": r.topic, "key": r.key, "value": r.value, "headers": headers}).to_string()
}

pub struct StdoutSink;

#[async_trait]
impl Sink for StdoutSink {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()> {
        let mut out = std::io::stdout().lock();
        for r in batch {
            writeln!(out, "{}", line(r))?;
        }
        out.flush()?;
        Ok(())
    }
    fn name(&self) -> &'static str {
        "stdout"
    }
}

pub struct FileSink {
    file: std::fs::File,
}

impl FileSink {
    pub fn open(path: &str) -> Result<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open {path}"))?;
        Ok(FileSink { file })
    }
}

#[async_trait]
impl Sink for FileSink {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()> {
        let mut buf = String::new();
        for r in batch {
            buf.push_str(&line(r));
            buf.push('\n');
        }
        self.file.write_all(buf.as_bytes())?;
        self.file.sync_data()?;
        Ok(())
    }
    fn name(&self) -> &'static str {
        "file"
    }
}

#[cfg(feature = "kafka")]
pub struct KafkaSink {
    producer: rdkafka::producer::FutureProducer,
}

#[cfg(feature = "kafka")]
impl KafkaSink {
    /// `ekos.sink.kafka.*` keys are passed to librdkafka with the prefix removed
    /// (`ekos.sink.kafka.bootstrap.servers`, `ekos.sink.kafka.security.protocol`, …).
    pub fn from_config(c: &Config) -> Result<Self> {
        let mut cc = rdkafka::ClientConfig::new();
        cc.set("enable.idempotence", "true")
            .set("acks", "all")
            .set("compression.type", "lz4")
            .set("linger.ms", "5");
        let mut has_bootstrap = false;
        for k in c.raw().keys() {
            if let Some(rest) = k.strip_prefix("ekos.sink.kafka.") {
                cc.set(rest, c.require(k)?);
                has_bootstrap |= rest == "bootstrap.servers";
            }
        }
        if !has_bootstrap {
            bail!("the kafka sink needs ekos.sink.kafka.bootstrap.servers");
        }
        Ok(KafkaSink {
            producer: cc.create().context("create Kafka producer")?,
        })
    }
}

#[cfg(feature = "kafka")]
#[async_trait]
impl Sink for KafkaSink {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()> {
        use rdkafka::message::{Header, OwnedHeaders};
        use rdkafka::producer::FutureRecord;
        // The records borrow their key and value text, so serialise the whole batch first.
        let texts: Vec<(Option<String>, Option<String>)> = batch
            .iter()
            .map(|r| {
                (
                    r.key.as_ref().map(|k| k.to_string()),
                    r.value.as_ref().map(|v| v.to_string()),
                )
            })
            .collect();
        let mut pending = Vec::with_capacity(batch.len());
        for (r, (key, value)) in batch.iter().zip(&texts) {
            let mut headers = OwnedHeaders::new();
            for (k, v) in &r.headers {
                headers = headers.insert(Header {
                    key: k,
                    value: Some(v.as_bytes()),
                });
            }
            let mut rec: FutureRecord<'_, String, String> =
                FutureRecord::to(&r.topic).headers(headers);
            if let Some(k) = key {
                rec = rec.key(k);
            }
            if let Some(v) = value {
                rec = rec.payload(v);
            }
            // `send_result` hands the record to librdkafka now (an `async fn send` would only enqueue it
            // when its future is polled, one record per round trip). A full local queue is retried after
            // librdkafka has had a moment to deliver.
            let mut rec = rec;
            let fut = loop {
                match self.producer.send_result(rec) {
                    Ok(f) => break f,
                    Err((e, back))
                        if matches!(
                            e.rdkafka_error_code(),
                            Some(rdkafka::types::RDKafkaErrorCode::QueueFull)
                        ) =>
                    {
                        rec = back;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err((e, _)) => anyhow::bail!("Kafka produce failed: {e}"),
                }
            };
            pending.push(fut);
        }
        for p in pending {
            p.await
                .map_err(|_| anyhow::anyhow!("Kafka delivery cancelled"))?
                .map_err(|(e, _)| anyhow::anyhow!("Kafka delivery failed: {e}"))?;
        }
        Ok(())
    }
    fn name(&self) -> &'static str {
        "kafka"
    }
}

/// Debezium Server's HTTP sink: one POST per event, body = the value JSON, retried with back-off.
/// Tombstones are skipped, as Debezium Server does.
pub struct HttpSink {
    client: reqwest::Client,
    url: String,
    retries: u32,
}

impl HttpSink {
    pub fn from_config(c: &Config) -> Result<Self> {
        let url = c.require("ekos.sink.http.url")?;
        let timeout = c.u64_or("ekos.sink.http.timeout.ms", 60_000)?;
        Ok(HttpSink {
            client: reqwest::Client::builder()
                .timeout(Duration::from_millis(timeout))
                .build()?,
            url,
            retries: c.u64_or("ekos.sink.http.retries", 5)? as u32,
        })
    }
}

#[async_trait]
impl Sink for HttpSink {
    async fn write(&mut self, batch: &[OutRecord]) -> Result<()> {
        for r in batch {
            let Some(v) = &r.value else { continue };
            let mut attempt = 0;
            loop {
                let res = self
                    .client
                    .post(&self.url)
                    .header("content-type", "application/json")
                    .header("X-Topic", &r.topic)
                    .body(v.to_string())
                    .send()
                    .await;
                match res {
                    Ok(resp) if resp.status().is_success() => break,
                    other => {
                        attempt += 1;
                        if attempt > self.retries {
                            let why = match other {
                                Ok(resp) => format!("HTTP {}", resp.status()),
                                Err(e) => e.to_string(),
                            };
                            bail!("HTTP sink gave up after {} attempts: {why}", attempt);
                        }
                        tracing::warn!(attempt, "HTTP sink retry");
                        tokio::time::sleep(Duration::from_millis(200 * 2u64.pow(attempt.min(8))))
                            .await;
                    }
                }
            }
        }
        Ok(())
    }
    fn name(&self) -> &'static str {
        "http"
    }
}

/// The sink named by `ekos.sink.type` (default `stdout`).
pub fn from_config(c: &Config) -> Result<Box<dyn Sink>> {
    Ok(match c.str_or("ekos.sink.type", "stdout")?.as_str() {
        "stdout" => Box::new(StdoutSink),
        "file" => Box::new(FileSink::open(&c.require("ekos.sink.file.path")?)?),
        #[cfg(feature = "kafka")]
        "kafka" => Box::new(KafkaSink::from_config(c)?),
        "http" => Box::new(HttpSink::from_config(c)?),
        other => bail!("unknown ekos.sink.type `{other}` (stdout, file, kafka, http)"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_sink_writes_recording_lines() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("out.jsonl");
        let mut s = FileSink::open(p.to_str().unwrap()).unwrap();
        let r = OutRecord {
            topic: "t".into(),
            key: Some(json!({"a": 1})),
            value: None,
            headers: vec![("h".into(), "v".into())],
        };
        s.write(&[r.clone(), r]).await.unwrap();
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(text.lines().count(), 2);
        assert_eq!(
            text.lines().next().unwrap(),
            r#"{"topic":"t","key":{"a":1},"value":null,"headers":{"h":"v"}}"#
        );
    }
}
