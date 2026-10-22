use super::{
    client::{Client, Error},
    contract::{
        notice::ViewReady,
        view::{ViewGetAnswer, ViewGetRequest},
    },
};
use async_trait::async_trait;
use std::time::Duration;
use thalamus_runner_core::compaction::{Engine, Source, Transcript};

/// The broker's existing module durable owns discovery. There is deliberately no
/// fabricated `view.get latest`: an unknown version leaves the current view intact.
#[async_trait]
pub trait Delivery: Send + Sync {
    fn ready(&self) -> &ViewReady;
    /// The module that published the event, from its subject. Only the session's own
    /// compaction provider may announce its views.
    fn provider(&self) -> &str;
    async fn ack(&self) -> Result<(), &'static str>;
}

#[async_trait]
pub trait Consumer: Send + Sync {
    async fn next(&self) -> Result<Option<Box<dyn Delivery>>, &'static str>;
}

/// The caller serializes this with session mutation. Intake records accepted,
/// discarded and refused outcomes before the broker ack; a failed fetch is retried.
pub async fn receive(
    delivery: &dyn Delivery,
    client: &Client,
    session: Option<(&Engine, &str, &[Transcript], u64)>,
) -> Result<(), crate::Error> {
    receive_from(delivery, client, session).await
}

/// [`receive`] over a [`Source`]: intake reads only the entries the view names.
pub async fn receive_from<S: Source + Sync + ?Sized>(
    delivery: &dyn Delivery,
    client: &Client,
    session: Option<(&Engine, &str, &S, u64)>,
) -> Result<(), crate::Error> {
    if let Some((engine, lineage, source, revert_below)) = session {
        let ready = delivery.ready();
        match client
            .view(&ViewGetRequest::for_ready(ready), Duration::from_secs(5))
            .await
        {
            Ok(ViewGetAnswer::View { view, .. }) => {
                engine.intake_from(ready, &view, lineage, source, revert_below)?;
            }
            Ok(ViewGetAnswer::Refuse { .. }) => {}
            Ok(_) | Err(Error::Malformed) | Err(Error::Invalid(_)) | Err(Error::Describe(_)) => {}
            Err(Error::Unavailable) => return Err("view_get_unavailable".into()),
        }
    }
    delivery.ack().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::{
        client::{Error, Transport},
        contract::{
            lineage::MessageRef,
            view::{CompactionView, ViewRange},
        },
        opencode,
    };
    use serde_json::{json, Value};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use thalamus_runner_core::compaction::{
        store::Step, Boundary, Harness, Part, Plan, SignedPolicy,
    };

    struct Fake {
        answer: Value,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl Transport for Fake {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.answer.to_string().into_bytes())
        }
    }
    struct Event {
        ready: ViewReady,
        acks: AtomicUsize,
        store: Arc<cortexkit_store::SqliteStore>,
        must_store: bool,
    }
    #[async_trait]
    impl Delivery for Event {
        fn ready(&self) -> &ViewReady {
            &self.ready
        }
        fn provider(&self) -> &str {
            "magic-context"
        }
        async fn ack(&self) -> Result<(), &'static str> {
            if self.must_store {
                let count: u64 = self
                    .store
                    .with_read(|conn| {
                        conn.query_row("SELECT COUNT(*) FROM runner_compaction_view", [], |row| {
                            row.get(0)
                        })
                    })
                    .unwrap();
                assert_eq!(count, 1, "accepted view must be durable before ack");
            }
            self.acks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct Host;
    impl Harness for Host {
        fn is_signed_reasoning(&self, _: &Part) -> bool {
            false
        }
        fn is_text(&self, _: &Part) -> bool {
            true
        }
        fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
            false
        }
    }
    fn view(version: u64) -> CompactionView {
        CompactionView::new(
            "a".repeat(32),
            version,
            "l1",
            MessageRef {
                ordinal: 0,
                mid: "m0".into(),
            },
            vec![ViewRange::keep(0, 1)],
        )
    }
    #[tokio::test]
    async fn accepted_view_is_durable_before_ack_and_stale_delivery_cannot_replace_it() {
        let root = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&root.path().join("store.db"));
        let session = "a".repeat(32);
        let engine = Engine::open(
            store.clone().clone(),
            crate::high_water::test_handle(&store.clone()),
            &session,
        )
        .unwrap();
        let ledger = thalamus_runner_core::TagLedger::from_shared(
            store.clone(),
            crate::high_water::test_handle(&store),
        )
        .unwrap();
        let transcript = opencode::transcript(&[(
            0,
            json!({"info":{"id":"m0","role":"user"},"parts":[{"type":"text","text":"hello"}]}),
        )]);
        ledger
            .assign(
                &session,
                "l1",
                thalamus_runner_core::NewPart {
                    mid: "m0",
                    part: 0,
                    kind: &thalamus_runner_core::PartKind::new("text").unwrap(),
                    digest: &thalamus_runner_core::part_digest("hello"),
                    content: "hello",
                },
            )
            .unwrap();
        for version in [2, 1] {
            let view = view(version);
            let fake = Arc::new(Fake {
                answer: json!({"answer":"view","view":view}),
                calls: AtomicUsize::new(0),
            });
            let client = Client::new(fake);
            let event = Event {
                ready: ViewReady::for_view(&view),
                acks: AtomicUsize::new(0),
                store: store.clone(),
                must_store: true,
            };
            receive(&event, &client, Some((&engine, "l1", &transcript, 0)))
                .await
                .unwrap();
            assert_eq!(event.acks.load(Ordering::SeqCst), 1);
            let boundary = engine
                .step(Step {
                    lineage: "l1",
                    transcript: &transcript,
                    ledger: &ledger,
                    render_tags: false,
                    provider: "test",
                    render_assistant_text_tags: false,
                    harness: &Host,
                    signed_policy: SignedPolicy::Refuse,
                    revert_below: 0,
                })
                .unwrap();
            assert!(matches!(boundary, Boundary::View { version: 2, .. }));
        }
        let reopened = Engine::open(
            store.clone(),
            crate::high_water::test_handle(&store),
            &session,
        )
        .unwrap();
        let boundary = reopened
            .step(Step {
                lineage: "l1",
                transcript: &transcript,
                ledger: &ledger,
                render_tags: false,
                provider: "test",
                render_assistant_text_tags: false,
                harness: &Host,
                signed_policy: SignedPolicy::Refuse,
                revert_below: 0,
            })
            .unwrap();
        assert!(matches!(boundary, Boundary::View { version: 2, .. }));
    }

    #[tokio::test]
    async fn missing_session_drops_without_fetch_and_transport_failure_leaves_event_unacked() {
        let root = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&root.path().join("store.db"));
        let engine = Engine::open(
            store.clone().clone(),
            crate::high_water::test_handle(&store.clone()),
            &"a".repeat(32),
        )
        .unwrap();
        let fake = Arc::new(Fake {
            answer: json!({"answer":"future"}),
            calls: AtomicUsize::new(0),
        });
        let client = Client::new(fake.clone());
        let event = Event {
            ready: ViewReady::for_view(&view(1)),
            acks: AtomicUsize::new(0),
            store,
            must_store: false,
        };
        receive(&event, &client, None).await.unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
        assert_eq!(event.acks.load(Ordering::SeqCst), 1);
        let unavailable = Client::new(Arc::new(Unavailable));
        assert!(receive(&event, &unavailable, Some((&engine, "l1", &[], 0)))
            .await
            .is_err());
        assert_eq!(event.acks.load(Ordering::SeqCst), 1);
    }

    struct Unavailable;
    #[async_trait]
    impl Transport for Unavailable {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
            Err(Error::Unavailable)
        }
    }

    #[tokio::test]
    async fn unknown_version_refusal_and_rejected_digest_are_acked_without_storing() {
        let root = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&root.path().join("store.db"));
        let engine = Engine::open(
            store.clone().clone(),
            crate::high_water::test_handle(&store.clone()),
            &"a".repeat(32),
        )
        .unwrap();
        let mut bad = view(1);
        bad.digest = "0".repeat(64);
        for answer in [
            json!({"answer":"refuse","code":"future_code","reason":"wait"}),
            json!({"answer":"view","view":bad}),
            json!({"answer":"future_answer"}),
        ] {
            let client = Client::new(Arc::new(Fake {
                answer,
                calls: AtomicUsize::new(0),
            }));
            let event = Event {
                ready: ViewReady::for_view(&view(1)),
                acks: AtomicUsize::new(0),
                store: store.clone(),
                must_store: false,
            };
            receive(&event, &client, Some((&engine, "l1", &[], 0)))
                .await
                .unwrap();
            assert_eq!(event.acks.load(Ordering::SeqCst), 1);
        }
        let count: u64 = store
            .with_read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM runner_compaction_view", [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        assert_eq!(count, 0);
    }
}
