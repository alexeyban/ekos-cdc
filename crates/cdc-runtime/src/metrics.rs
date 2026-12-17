//! Metrics with Debezium's JMX names in snake case (RFC 0300 §Metrics and health), served in the
//! Prometheus text format with `/healthz` and `/readyz` on `ekos.metrics.listen`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Default)]
pub struct Metrics {
    pub total_number_of_events_seen: AtomicU64,
    pub number_of_committed_transactions: AtomicU64,
    pub number_of_rolled_back_transactions: AtomicU64,
    pub milliseconds_behind_source: AtomicU64,
    pub queue_remaining_capacity: AtomicU64,
    pub rows_scanned: AtomicU64,
    pub snapshot_running: AtomicBool,
    pub snapshot_completed: AtomicBool,
    pub streaming: AtomicBool,
    pub records_written: AtomicU64,
    pub sink_errors: AtomicU64,
    pub number_of_active_transactions: AtomicU64,
    pub buffer_memory_bytes: AtomicU64,
    pub mining_window_ms: AtomicU64,
    pub current_scn: AtomicU64,
    /// The offset the pipeline stored last (EKOS RFC 0307 §4, finding 1): a PostgreSQL slot holds WAL
    /// until the connector confirms a flush position, and only a stored offset may be confirmed.
    pub stored_offset: std::sync::Mutex<Option<serde_json::Value>>,
}

impl Metrics {
    /// Records the offset just stored.
    pub fn offset_stored(&self, o: &serde_json::Value) {
        if let Ok(mut g) = self.stored_offset.lock() {
            *g = Some(o.clone());
        }
    }

    /// The offset stored last, if any.
    pub fn last_stored_offset(&self) -> Option<serde_json::Value> {
        self.stored_offset.lock().ok().and_then(|g| g.clone())
    }
}

impl Metrics {
    pub fn render(&self) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let b = |a: &AtomicBool| a.load(Ordering::Relaxed) as u64;
        let rows: [(&str, &str, u64); 15] = [
            (
                "total_number_of_events_seen",
                "counter",
                g(&self.total_number_of_events_seen),
            ),
            (
                "number_of_committed_transactions",
                "counter",
                g(&self.number_of_committed_transactions),
            ),
            (
                "number_of_rolled_back_transactions",
                "counter",
                g(&self.number_of_rolled_back_transactions),
            ),
            (
                "milliseconds_behind_source",
                "gauge",
                g(&self.milliseconds_behind_source),
            ),
            (
                "queue_remaining_capacity",
                "gauge",
                g(&self.queue_remaining_capacity),
            ),
            ("rows_scanned", "counter", g(&self.rows_scanned)),
            ("snapshot_running", "gauge", b(&self.snapshot_running)),
            ("snapshot_completed", "gauge", b(&self.snapshot_completed)),
            ("streaming", "gauge", b(&self.streaming)),
            ("records_written", "counter", g(&self.records_written)),
            ("sink_errors", "counter", g(&self.sink_errors)),
            (
                "number_of_active_transactions",
                "gauge",
                g(&self.number_of_active_transactions),
            ),
            ("buffer_memory_bytes", "gauge", g(&self.buffer_memory_bytes)),
            ("last_mining_window_ms", "gauge", g(&self.mining_window_ms)),
            ("current_scn", "gauge", g(&self.current_scn)),
        ];
        let mut s = String::new();
        for (n, t, v) in rows {
            s.push_str(&format!("# TYPE ekos_cdc_{n} {t}\nekos_cdc_{n} {v}\n"));
        }
        s
    }

    pub fn ready(&self, max_lag_ms: u64) -> bool {
        self.streaming.load(Ordering::Relaxed)
            && self.milliseconds_behind_source.load(Ordering::Relaxed) <= max_lag_ms
    }
}

/// Serves `/metrics`, `/healthz`, `/readyz` until the process ends.
pub async fn serve(addr: String, metrics: Arc<Metrics>, max_lag_ms: u64) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(%addr, "metrics endpoint");
    loop {
        let (mut sock, _) = listener.accept().await?;
        let m = metrics.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            let (status, body) = match path {
                "/metrics" => ("200 OK", m.render()),
                "/healthz" => ("200 OK", "ok\n".to_string()),
                "/readyz" if m.ready(max_lag_ms) => ("200 OK", "ready\n".to_string()),
                "/readyz" => ("503 Service Unavailable", "not ready\n".to_string()),
                _ => ("404 Not Found", "not found\n".to_string()),
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_prometheus_text_and_readiness() {
        let m = Metrics::default();
        m.total_number_of_events_seen.store(5, Ordering::Relaxed);
        assert!(
            m.render()
                .contains("ekos_cdc_total_number_of_events_seen 5\n")
        );
        assert!(!m.ready(1000));
        m.streaming.store(true, Ordering::Relaxed);
        assert!(m.ready(1000));
        m.milliseconds_behind_source.store(5000, Ordering::Relaxed);
        assert!(!m.ready(1000));
    }
}
