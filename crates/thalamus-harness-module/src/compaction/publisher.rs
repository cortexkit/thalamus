use super::contract::notice::AdvanceNotice;
use async_trait::async_trait;
use thalamus_runner_core::compaction::{Engine, NoticeInput};

#[async_trait]
pub trait Bus: Send + Sync {
    async fn publish_advance(&self, notice: &AdvanceNotice) -> Result<(), &'static str>;
}

/// Record before transport, including when the transport is unavailable. A crash
/// after the broker's ack but before `published` replays the identical message id.
pub async fn advance(
    engine: &Engine,
    bus: &dyn Bus,
    input: NoticeInput<'_>,
) -> Result<(), crate::Error> {
    engine.record_notice(input)?;
    replay(engine, bus).await
}

pub async fn replay(engine: &Engine, bus: &dyn Bus) -> Result<(), crate::Error> {
    for notice in engine.unpublished()? {
        bus.publish_advance(&notice).await?;
        engine.published(notice.seq)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    struct Recorder<'a> {
        engine: &'a Engine,
        seen: Mutex<Vec<AdvanceNotice>>,
        fail: bool,
    }
    #[async_trait]
    impl Bus for Recorder<'_> {
        async fn publish_advance(&self, notice: &AdvanceNotice) -> Result<(), &'static str> {
            assert!(
                self.engine.unpublished().unwrap().contains(notice),
                "notice must already be durable when publication starts"
            );
            self.seen.lock().unwrap().push(notice.clone());
            if self.fail {
                Err("broker_unavailable")
            } else {
                Ok(())
            }
        }
    }
    #[tokio::test]
    async fn advance_records_before_publish_and_crash_replays_same_sequence() {
        let root = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&root.path().join("store.db"));
        let session = "a".repeat(32);
        let engine = Engine::open(
            Arc::clone(&store).clone(),
            crate::high_water::test_handle(&Arc::clone(&store)),
            &session,
        )
        .unwrap();
        let bus = Recorder {
            engine: &engine,
            seen: Mutex::new(Vec::new()),
            fail: true,
        };
        let entry = json!({"mid":"m0","message":{"info":{"id":"m0"},"parts":[]},"tags":[]});
        assert!(advance(
            &engine,
            &bus,
            NoticeInput {
                lineage: "l1",
                descent: None,
                through_ordinal: 0,
                read_entry: &entry,
                est_tokens: 1,
                model: "test/model",
                window: Some(100),
                last_usage: None
            }
        )
        .await
        .is_err());
        let first = bus.seen.lock().unwrap()[0].clone();
        assert_eq!(first.seq, 1);
        assert_eq!(first.message_id(), format!("{session}:advanced:1"));
        assert_eq!(
            first.through_digest,
            super::super::contract::digest::content_digest(&entry)
        );
        drop(bus);
        drop(engine);
        let reopened = Engine::open(
            store.clone(),
            crate::high_water::test_handle(&store),
            &session,
        )
        .unwrap();
        let bus = Recorder {
            engine: &reopened,
            seen: Mutex::new(Vec::new()),
            fail: false,
        };
        replay(&reopened, &bus).await.unwrap();
        assert_eq!(bus.seen.lock().unwrap().as_slice(), &[first]);
        assert!(reopened.unpublished().unwrap().is_empty());
    }
}
