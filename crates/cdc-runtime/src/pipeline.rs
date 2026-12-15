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
}

impl Default for PipelineConfig {
    fn default() -> Self {
        PipelineConfig {
            max_batch_size: 2048,
            poll_interval: Duration::from_millis(500),
            offset_flush_interval: Duration::from_millis(1000),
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
    while !done {
        // Wait for the first message, then take whatever else is ready, up to the batch size.
        let first = tokio::time::timeout(cfg.poll_interval, rx.recv()).await;
        let mut msgs = Vec::new();
        match first {
            Ok(Some(m)) => msgs.push(m),
            Ok(None) => done = true,
            Err(_) => {}
        }
        while batch.len() + msgs.len() < cfg.max_batch_size {
            match rx.try_recv() {
                Ok(m) => msgs.push(m),
                Err(_) => break,
            }
        }
        for m in msgs {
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
        }
        metrics
            .queue_remaining_capacity
            .store(rx.capacity() as u64, std::sync::atomic::Ordering::Relaxed);
        if !batch.is_empty() {
            let n = batch.len();
            let mut backoff = Duration::from_millis(200);
            // Sink unavailable: retry with back-off; the connector pauses through back-pressure.
            loop {
                match sink.write(&batch).await {
                    Ok(()) => break,
                    Err(e) => {
                        metrics
                            .sink_errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
        // One durable write per `offset.flush.interval.ms` (and at the end): an offset is safe to write
        // at any time after its records were acknowledged, so batching it costs nothing.
        if let Some(o) = &pending_offset
            && (done || last_flush.elapsed() >= cfg.offset_flush_interval)
        {
            offsets.store(o)?;
            pending_offset = None;
            last_flush = Instant::now();
        }
    }
    if let Some(o) = pending_offset {
        offsets.store(&o)?;
    }
    Ok(())
}
