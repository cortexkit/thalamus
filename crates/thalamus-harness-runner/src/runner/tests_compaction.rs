//! A session's compaction provider is told of what the session stores
//! (`cortexkit-role-compaction`): a notice owed is kept until it goes.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::sqlite_integer::read_u64;
use crate::RunnerAssembly;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn recording_a_step_refusal_reports_the_store_error() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("hello", "failed-refusal"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_refusal BEFORE INSERT ON harness_runner_step_refusals
         BEGIN SELECT RAISE(ABORT,'fixture rejects step refusal'); END;",
    )
    .unwrap();
    let error = f
        .runner
        .record_step_refusal(&reference, "transcript_unreadable")
        .unwrap_err();
    assert!(error.to_string().contains("fixture rejects step refusal"));
    assert_eq!(f.runner.step_refusal(&reference), None);

    conn.execute_batch("DROP TRIGGER reject_refusal").unwrap();
    assert!(f
        .runner
        .record_step_refusal(&reference, "transcript_unreadable")
        .unwrap());
    assert_eq!(f.runner.step_refusal(&reference).unwrap().run_id, run_id);
}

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
    fn starts_sessions(&self) -> bool {
        false
    }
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
            .compaction_step(
                &self.key,
                "surface",
                Some(("system", &serde_json::json!([]))),
                Some(at_ms),
                None,
            )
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

/// A notice that waits to be tried again doesn't keep a runner that ended, whose store the next
/// one takes over.
#[tokio::test]
async fn a_waiting_notice_lets_an_ended_runner_go() {
    let listed = Listed::new().await;
    listed.step(2_000_000).await;
    listed.runner.compaction_notify(&listed.key).await.unwrap();
    let row = pi_row("e2", Some("e1"), "user", "and again", 2);
    listed.host.rows.lock().unwrap().push(row);
    *listed.host.fail_next_read.lock().unwrap() =
        Some(thalamus_harness::read_surface::ReadError::NotAdmitted);
    listed.runner.compaction_wrote(&listed.key);
    while listed.host.fail_next_read.lock().unwrap().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(listed.runner.notice_waits(&listed.key));
    let ended = Arc::downgrade(&listed.runner);
    drop(listed);
    // The first wait is a second long.
    let most = std::time::Instant::now() + std::time::Duration::from_millis(500);
    while ended.strong_count() > 0 && std::time::Instant::now() < most {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(ended.strong_count(), 0);
}

/// A managed model step whose views don't change writes none: it records its request
/// in the small progress row alone. A session's views can be megabytes, and a long
/// session takes thousands of steps.
#[tokio::test]
async fn a_managed_step_that_changes_no_view_writes_only_its_request() {
    let listed = Listed::new().await;
    listed
        .f
        .store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE written(part TEXT NOT NULL);
                 CREATE TRIGGER views_added AFTER INSERT ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER views_changed AFTER UPDATE ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER state_added AFTER INSERT ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;
                 CREATE TRIGGER state_changed AFTER UPDATE ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;",
            )
        })
        .unwrap();
    let writes = || -> (u64, u64) {
        listed
            .f
            .store
            .with_conn(|conn| {
                let counts = conn.query_row(
                    "SELECT COUNT(*) FILTER (WHERE part='views'), \
                     COUNT(*) FILTER (WHERE part='state') FROM written",
                    [],
                    |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
                )?;
                conn.execute("DELETE FROM written", [])?;
                Ok(counts)
            })
            .unwrap()
    };
    // The first step calls Setup.
    assert!(listed.step(2_000_000).await.managed);
    assert_eq!(listed.mc.calls_to("compaction.setup").len(), 1);
    writes();
    assert!(listed.step(2_001_000).await.managed);
    assert_eq!(
        writes(),
        (0, 1),
        "a step that changed no view wrote more than its request"
    );
    assert_eq!(listed.stored().requests.len(), 2);
}

/// A tool-result send as the runner stores it once delivered: it rode the tool part
/// `call_key` in message `mid`.
fn landed_send(send_id: &str, lineage: &str, mid: &str, call_key: &str, at: u64) -> Value {
    json!({
        "send_id": send_id, "lineage": lineage, "fields": {}, "delivery": "tool_result",
        "ordered": {"modes": [], "sender": "magic-context", "dedupe_key": null,
            "expires_at_ms": null, "landed_as": null,
            "tool_result": {"mid": mid, "part": 0, "call_key": call_key,
                "rendered": "note", "entry_mid": format!("entry_{send_id}"), "entry": "{}",
                "at": at}},
        "run_id": "run", "delivery_id": format!("delivery_{send_id}"), "state": "accepted",
        "first": false, "accepted_at": at,
    })
}

/// Mapping messages for compaction reads the tool-result sends that landed in those
/// messages only: the session's other tool-result sends, in messages outside a window,
/// are neither decoded nor listed.
#[tokio::test]
async fn mapping_messages_reads_only_the_tool_result_sends_that_landed_in_them() {
    let f = fixture();
    let mut params = send("hello there", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    let session = f.runner.session(&key).unwrap().unwrap();
    let sends = [
        landed_send("old_1", &session.lineage, "before_window", "call_old_1", 10),
        landed_send("old_2", &session.lineage, "before_window", "call_old_2", 20),
        landed_send("mapped", &session.lineage, "in_window", "call_mapped", 30),
    ];
    f.runner
        .store
        .write(&key, |tx| {
            for send in &sends {
                tx.put_send(send["send_id"].as_str().unwrap(), send)?;
            }
            Ok(())
        })
        .unwrap();
    crate::runner::store::records::take_cost();
    let known = f
        .runner
        .compaction_known(&key, &session, &[json!({"id": "in_window"})])
        .await
        .unwrap();
    let decoded = crate::runner::store::records::take_cost().decoded[0];
    let calls: Vec<&String> = known.delivered.keys().collect();
    assert_eq!(calls, ["call_mapped"]);
    assert_eq!(known.delivered["call_mapped"].len(), 1);
    assert_eq!(decoded, 1, "sends outside the mapped messages were decoded");
}

/// The lookup by the mapped messages searches the index of tool-result sends by the
/// message each landed in, one probe per message, instead of reading every such send.
#[tokio::test]
async fn the_tool_result_send_lookup_searches_its_index_by_message() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            let mut plan = conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                crate::runner::store::Tx::TOOL_RESULT_SENDS_ON
            ))?;
            let rows = plan.query_map(rusqlite::params!["s", r#"["m1","m2"]"#], |row| {
                row.get::<_, String>(3)
            })?;
            rows.collect()
        })
        .unwrap();
    assert!(
        plan.iter().any(|step| step.starts_with(
            "SEARCH harness_runner_send USING INDEX harness_runner_landing_mid (session_ref=? AND <expr>=?)"
        )),
        "{plan:#?}"
    );
    assert!(
        !plan
            .iter()
            .any(|step| step.starts_with("SCAN harness_runner_send")),
        "{plan:#?}"
    );
}

/// The session's plan names a compaction provider, as a session whose steps can be
/// refused `compaction_unavailable` does.
fn names_a_compaction_provider(f: &Fixture, reference: &str) {
    let mut session = f.runner.session(reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
}

/// A started run whose model step was just refused, and its stored record.
async fn run_with_a_refused_step(why: Option<&str>) -> (Fixture, String, String) {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("hello", "refused-step"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    names_a_compaction_provider(&f, &reference);
    f.runner.refuse_step_because(
        &reference,
        crate::runner::steps::COMPACTION_UNAVAILABLE,
        why,
    );
    assert_eq!(
        f.runner.step_refusal(&reference).map(|r| r.run_id),
        Some(run_id.clone())
    );
    (f, reference, run_id)
}

fn stored_run(f: &Fixture, reference: &str, run_id: &str) -> RunRecord {
    f.runner
        .store
        .read(reference, |tx| tx.run(run_id))
        .unwrap()
        .unwrap()
}

const MISSING_MESSAGE: &str =
    "message 1 of the request (4b7578) isn't in the session file after 2000 ms";

/// A run whose model step was refused for its compaction view, and whose host then sent
/// a later step of the same run that went out (Claude Code resends a request its gateway
/// refused), ends as its host reports: the model answered, so it is `completed`, not
/// `error` with the refusal. Not every attempt of the run was refused.
#[tokio::test]
async fn a_refused_step_a_later_step_of_its_run_got_past_ends_by_its_answer() {
    let (f, reference, run_id) = run_with_a_refused_step(Some(MISSING_MESSAGE)).await;
    f.runner.step_forwarded(&reference, &run_id).unwrap();
    f.host.answer(&f.host.only(), "answered after the resend");
    f.observe(&reference).await;
    let ended = stored_run(&f, &reference, &run_id);
    assert_eq!(ended.state, "completed", "{ended:?}");
    assert_eq!(ended.error, None, "{ended:?}");
    assert_eq!(f.runner.step_refusal(&reference), None);
}

/// With no later step of its run sent, a refused step still ends its run `error`,
/// `compaction_unavailable`, whether the host stopped the turn or wrote an answer, and the
/// run's error carries the refusal's own reason when the runner has it. A step forwarded
/// for another run leaves the record alone.
#[tokio::test]
async fn a_refused_step_no_later_step_got_past_ends_its_run_with_the_refusals_reason() {
    for answered in [false, true] {
        for why in [Some(MISSING_MESSAGE), None] {
            let (f, reference, run_id) = run_with_a_refused_step(why).await;
            assert!(!f.runner.step_forwarded(&reference, "another-run").unwrap());
            assert!(f.runner.step_refusal(&reference).is_some());
            if answered {
                f.host
                    .answer(&f.host.only(), "an answer the refusal outranks");
            } else {
                f.host.stop_turn(&f.host.only());
            }
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run_id);
            assert_eq!(ended.state, "error", "{answered} {why:?}: {ended:?}");
            let error = ended.error.unwrap();
            assert_eq!(error["provider_code"], "compaction_unavailable", "{error}");
            assert_eq!(error["provider"], "magic-context", "{error}");
            let generic =
                "a model step couldn't be rendered from the session's compaction view (magic-context)";
            let message = match why {
                Some(why) => format!("{generic}: {why}"),
                None => generic.to_owned(),
            };
            assert_eq!(error["message"], message, "{error}");
            assert_eq!(f.runner.step_refusal(&reference), None);
        }
    }
}
