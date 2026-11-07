//! A session's compaction provider is told of what the session stores
//! (`cortexkit-role-compaction`): a notice owed is kept until it goes.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use std::sync::atomic::Ordering;

/// A host that renders compaction and lists a Pi session's journal rows, so the
/// runner's compaction notices and steps run against it. It takes no prompts.
#[derive(Default)]
struct ListingHost {
    rows: std::sync::Mutex<Vec<Value>>,
    /// The error the next transcript read fails with.
    fail_next_read: std::sync::Mutex<Option<thalamus_harness::read_surface::ReadError>>,
}

#[async_trait::async_trait]
impl crate::runner::host::Host for ListingHost {
    fn renders_compaction(&self) -> bool {
        true
    }
    async fn transcript_after(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        after: Option<&str>,
    ) -> Result<
        Option<Vec<crate::runner::store::harness_content::Row>>,
        thalamus_harness::read_surface::ReadError,
    > {
        if let Some(error) = self.fail_next_read.lock().unwrap().take() {
            return Err(error);
        }
        Ok(
            crate::runner::store::harness_content::rows_after(&self.rows.lock().unwrap(), after)
                .map(|rows| rows.into_iter().map(std::sync::Arc::new).collect()),
        )
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        _model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(Some((200_000, Some(32_000))))
    }
    async fn launch(
        &self,
        _key: &str,
        _launch: &crate::runner::host::Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<crate::runner::host::Launched, Value> {
        unimplemented!("a listing host launches nothing")
    }
    async fn deliver(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a listing host takes no prompt")
    }
    async fn prepare_ids(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a listing host takes no prompt")
    }
    async fn interrupt(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), thalamus_harness::contract::InterruptError> {
        unimplemented!("a listing host runs nothing")
    }
    async fn message(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        _mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        unimplemented!("compaction lists the transcript instead")
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        unimplemented!("compaction lists the transcript instead")
    }
    async fn state(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<
        (
            crate::runner::host::HostState,
            Option<thalamus_harness::read_surface::Usage>,
        ),
        thalamus_harness::read_surface::ReadError,
    > {
        unimplemented!("compaction reads no host state")
    }
    async fn delete(&self, _key: &str, _session: &thalamus_harness::contract::SessionId) -> bool {
        unimplemented!("a listing host deletes nothing")
    }
    async fn stop(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), crate::Error> {
        unimplemented!("a listing host stops nothing")
    }
}

/// One row of a Pi journal, at second `at` of a minute.
fn pi_row(id: &str, parent: Option<&str>, role: &str, text: &str, at: u32) -> Value {
    let mut message = json!({"role": role, "content": [{"type": "text", "text": text}]});
    if role == "assistant" {
        message["stopReason"] = json!("stop");
    }
    json!({"type": "message", "id": id, "parentId": parent,
        "timestamp": format!("2026-11-05T10:00:{at:02}.000Z"), "message": message})
}

/// A Pi session whose plan names Magic Context, on a [`ListingHost`] holding its
/// journal, with the scripted provider answering its compaction calls.
struct Listed {
    f: Fixture,
    runner: Arc<Runner>,
    host: Arc<ListingHost>,
    mc: Arc<crate::runner::test_providers::Mc>,
    key: String,
}

impl Listed {
    async fn new() -> Self {
        let f = fixture();
        let owner = owner();
        f.call(&owner, "session.send", send("hello there", "first"))
            .await
            .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = "pi".into();
        let key = binding.session_ref().unwrap();
        session.harness = "pi".into();
        session.key = "listed-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&key, 1);
        session.launch.session_ref = key.clone();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        f.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let host = Arc::new(ListingHost::default());
        *host.rows.lock().unwrap() = vec![
            pi_row("e0", None, "user", "hello there", 0),
            pi_row("e1", Some("e0"), "assistant", "general kenobi", 1),
        ];
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            std::collections::BTreeMap::from([(
                "pi".into(),
                host.clone() as Arc<dyn crate::runner::host::Host>,
            )]),
            None,
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap();
        let mc = Arc::new(crate::runner::test_providers::Mc::default());
        crate::runner::test_providers::attach_to_runner(&runner, &f.store, &mc);
        Self {
            f,
            runner,
            host,
            mc,
            key,
        }
    }

    /// One model step, rendered at `at_ms`, with the same system text and tools each time.
    async fn step(&self, at_ms: u64) -> crate::neutral::session::StepPlan {
        self.runner
            .compaction_step(&self.key, "surface", Some(("system", "[]")), Some(at_ms))
            .await
            .unwrap()
            .expect("the session's plan names a compaction provider")
    }

    /// The session's compaction state as stored.
    fn stored(&self) -> crate::neutral::store::Stored {
        crate::neutral::store::CompactionStore::open(self.f.store.clone())
            .unwrap()
            .load(&self.key)
            .unwrap()
    }

    fn notices(&self) -> Vec<Value> {
        self.mc.calls_to("compaction.notice")
    }
}

/// A notice whose transcript read fails has already stored that it is owed, so the
/// failure loses nothing, and it is tried again until it goes, though the idle session
/// writes nothing more that would start another.
#[tokio::test]
async fn a_notice_whose_transcript_read_fails_stays_owed_and_is_tried_again() {
    let listed = Listed::new().await;
    listed.step(2_000_000).await;
    listed.runner.compaction_notify(&listed.key).await.unwrap();
    assert_eq!(listed.notices().len(), 1);
    assert!(!listed.stored().outbox.dirty, "the notice is still owed");

    // The model's next reply is stored, and the read for its notice fails.
    listed
        .host
        .rows
        .lock()
        .unwrap()
        .push(pi_row("e2", Some("e1"), "user", "and again", 2));
    *listed.host.fail_next_read.lock().unwrap() =
        Some(thalamus_harness::read_surface::ReadError::NotAdmitted);
    let failed = listed.runner.compaction_notify(&listed.key).await;
    assert!(failed.is_err(), "{failed:?}");
    assert!(
        listed.stored().outbox.dirty,
        "the failed read lost the notice owed"
    );

    // The background notice fails the same way once, then goes with no write to start
    // it again.
    *listed.host.fail_next_read.lock().unwrap() =
        Some(thalamus_harness::read_surface::ReadError::NotAdmitted);
    listed.runner.compaction_wrote(&listed.key);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while listed.notices().len() < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let notices = listed.notices();
    assert_eq!(notices.len(), 2, "the failed notice was never sent");
    assert_eq!(
        notices[1]["params"]["newest"]["mid"], "e2",
        "{}",
        notices[1]
    );
    assert!(!listed.stored().outbox.dirty);
}
