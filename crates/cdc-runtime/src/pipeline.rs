//! The pipeline after the connector (RFC 0300 §Architecture, stages 4–5): batches records, writes
//! them to the sink, and commits an offset only once the sink has acknowledged every record before it.

use crate::metrics::Metrics;
use anyhow::Result;
use cdc_core::envelope::OutRecord;
use cdc_sinks::Sink;
use cdc_state::OffsetStore;
use serde_json::Value as Json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Receiver;

/// Records a connector puts in one message when there are more to come (a snapshot, a large transaction).
/// The channel holds `max.queue.size / MESSAGE_RECORDS` messages, so that setting bounds the records in
/// memory. At 1,024 a message it was sixteen times what it said.
pub const MESSAGE_RECORDS: usize = 64;

/// What a connector sends: records followed by the offset that is safe once they are delivered.
#[derive(Debug)]
pub enum SourceMsg {
    Records {
        records: Vec<OutRecord>,
        offset: Option<Json>,
    },
    /// A new position with no records (window end, heartbeat).
    Offset(Json),
    /// The connector finished (bounded runs, tests).
    Done,
}

#[derive(Debug, Clone)]
pub struct PipelineConfig {
    pub max_batch_size: usize,
    pub poll_interval: Duration,
    pub offset_flush_interval: Duration,
    /// `ekos.progress.file`: one JSON line per stored offset (RFC 0303 §6).
    pub progress_file: Option<std::path::PathBuf>,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        PipelineConfig {
            max_batch_size: 2048,
            poll_interval: Duration::from_millis(500),
            offset_flush_interval: Duration::from_millis(1000),
            progress_file: None,
        }
    }
}

pub async fn run(
    mut rx: Receiver<SourceMsg>,
    sink: &mut dyn Sink,
    offsets: &mut dyn OffsetStore,
    cfg: PipelineConfig,
    metrics: Arc<Metrics>,
) -> Result<()> {
    let mut batch: Vec<OutRecord> = Vec::new();
    let mut pending_offset: Option<Json> = None;
    let mut last_flush = Instant::now();
    let mut done = false;
    let mut progress = Progress::new(cfg.progress_file.clone());
    while !done {
        // Wait for the first message, then take whatever else is ready, up to the batch size.
        let first = tokio::time::timeout(cfg.poll_interval, rx.recv()).await;
        let mut next = match first {
            Ok(Some(m)) => Some(m),
            Ok(None) => {
                done = true;
                None
            }
            Err(_) => None,
        };
        // The batch is full by its records: a message may carry many.
        while let Some(m) = next.take() {
            match m {
                SourceMsg::Records { records, offset } => {
                    batch.extend(records);
                    if offset.is_some() {
                        pending_offset = offset;
                    }
                }
                SourceMsg::Offset(o) => pending_offset = Some(o),
                SourceMsg::Done => done = true,
            }
            if batch.len() < cfg.max_batch_size {
                next = rx.try_recv().ok();
            }
        }
        metrics
            .queue_remaining_capacity
            .store(rx.capacity() as u64, std::sync::atomic::Ordering::Relaxed);
        if !batch.is_empty() {
            let n = batch.len();
            for r in &batch {
                if r.value.is_some() {
                    *progress.events.entry(r.topic.clone()).or_default() += 1;
                }
            }
            let mut backoff = Duration::from_millis(200);
            loop {
                match sink.write(&batch).await {
                    Ok(()) => break,
                    Err(e) => {
                        metrics
                            .sink_errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if !sink.retry_safe() {
                            return Err(e.context(
                                "sink write failed; restart to replay from the stored offset",
                            ));
                        }
                        tracing::warn!(error = %e, records = n, "sink write failed, retrying");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                    }
                }
            }
            metrics
                .records_written
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            batch.clear();
        }
        if let Some(o) = &pending_offset
            && (done || last_flush.elapsed() >= cfg.offset_flush_interval)
        {
            flush_sink(sink, &metrics).await?;
            offsets.store(o)?;
            metrics.offset_stored(o);
            progress.line(o, &metrics)?;
            pending_offset = None;
            last_flush = Instant::now();
        }
    }
    flush_sink(sink, &metrics).await?;
    if let Some(o) = pending_offset {
        offsets.store(&o)?;
        metrics.offset_stored(&o);
        progress.line(&o, &metrics)?;
    }
    Ok(())
}

async fn flush_sink(sink: &mut dyn Sink, metrics: &Metrics) -> Result<()> {
    let mut backoff = Duration::from_millis(200);
    loop {
        match sink.flush().await {
            Ok(()) => return Ok(()),
            Err(e) => {
                metrics
                    .sink_errors
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if !sink.retry_safe() {
                    return Err(
                        e.context("sink flush failed; restart to replay from the stored offset")
                    );
                }
                tracing::warn!(error = %e, "sink flush failed, retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

/// Progress lines (RFC 0303 §6): counts and positions, never a row value.
struct Progress {
    path: Option<std::path::PathBuf>,
    events: std::collections::BTreeMap<String, u64>,
}

impl Progress {
    fn new(path: Option<std::path::PathBuf>) -> Self {
        Progress {
            path,
            events: Default::default(),
        }
    }

    fn line(&mut self, offset: &Json, metrics: &Metrics) -> Result<()> {
        let Some(p) = &self.path else {
            return Ok(());
        };
        use std::io::Write;
        let line = serde_json::json!({
            "ts_ms": cdc_core::envelope::now().0,
            "offset": offset,
            "events": std::mem::take(&mut self.events),
            "milliseconds_behind_source": metrics
                .milliseconds_behind_source
                .load(std::sync::atomic::Ordering::Relaxed),
            "streaming": metrics.streaming.load(std::sync::atomic::Ordering::Relaxed),
        });
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)?;
        writeln!(f, "{line}")?;
        Ok(())
    }
}
