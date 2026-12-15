//! ekos-cdc's shared runtime (RFC 0300): the transaction buffer, the pipeline to the sink with
//! offset commits after acknowledgement, and metrics.

pub mod metrics;
pub mod pipeline;
pub mod txbuffer;

#[cfg(test)]
mod tests {
    use super::metrics::Metrics;
    use super::pipeline::{PipelineConfig, SourceMsg, run};
    use cdc_core::envelope::OutRecord;
    use cdc_sinks::Sink;
    use cdc_state::{MemoryOffsetStore, OffsetStore};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    /// A sink that fails its first `fail` writes, then records what it got.
    struct Flaky {
        fail: u32,
        got: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl Sink for Flaky {
        async fn write(&mut self, batch: &[OutRecord]) -> anyhow::Result<()> {
            if self.fail > 0 {
                self.fail -= 1;
                anyhow::bail!("down");
            }
            self.got
                .lock()
                .unwrap()
                .extend(batch.iter().map(|r| r.topic.clone()));
            Ok(())
        }
        fn name(&self) -> &'static str {
            "flaky"
        }
    }

    fn rec(t: &str) -> OutRecord {
        OutRecord {
            topic: t.into(),
            key: None,
            value: Some(json!({})),
            headers: vec![],
        }
    }

    #[tokio::test]
    async fn offsets_are_stored_only_after_the_sink_acknowledged() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let got = Arc::new(Mutex::new(vec![]));
        let mut sink = Flaky {
            fail: 2,
            got: got.clone(),
        };
        let mut store = MemoryOffsetStore::default();
        tx.send(SourceMsg::Records {
            records: vec![rec("a"), rec("b")],
            offset: Some(json!({"scn": "1"})),
        })
        .await
        .unwrap();
        tx.send(SourceMsg::Records {
            records: vec![rec("c")],
            offset: Some(json!({"scn": "2"})),
        })
        .await
        .unwrap();
        tx.send(SourceMsg::Offset(json!({"scn": "3"})))
            .await
            .unwrap();
        tx.send(SourceMsg::Done).await.unwrap();
        let cfg = PipelineConfig {
            poll_interval: std::time::Duration::from_millis(10),
            ..Default::default()
        };
        run(rx, &mut sink, &mut store, cfg, Arc::new(Metrics::default()))
            .await
            .unwrap();
        assert_eq!(*got.lock().unwrap(), vec!["a", "b", "c"]);
        assert_eq!(store.load().unwrap(), Some(json!({"scn": "3"})));
    }
}
