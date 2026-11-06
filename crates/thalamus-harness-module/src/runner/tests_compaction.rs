//! A session whose plan names a compaction provider, on the in-memory host. The runner
//! keeps the plan's compaction item; these fixtures give tests a session with one.
use super::*;

pub(crate) struct Hosted {
    pub f: Fixture,
}

pub(crate) fn hosted() -> Hosted {
    Hosted { f: fixture() }
}

impl Hosted {
    pub fn restart(&mut self) {
        self.f.restart();
    }
    pub fn session_ref(&self) -> String {
        owner().session_ref().unwrap()
    }
    /// Admit a session whose plan names the provider, and answer its first turn.
    pub async fn admit(&self) -> Value {
        let mut params = send("hello there", "first");
        params["plan"] = plan();
        let reply = self.f.call(&owner(), "session.send", params).await.unwrap();
        self.f
            .host
            .answer(&self.f.host.only(), "general kenobi", Some("call_1"));
        reply
    }
    /// Freeze a compaction item naming Magic Context into the admitted session's
    /// record: the state of a session admitted with one. This build refuses such a plan
    /// at admission, so tests of what a recorded provider may do start from here.
    pub fn freeze_provider(&self) {
        let key = self.session_ref();
        let mut record = self.f.runner.session(&key).unwrap().unwrap();
        record.compaction = Some(
            serde_json::from_value(json!({"provider":"magic-context","preset":"long-session"}))
                .unwrap(),
        );
        self.f
            .runner
            .store
            .write(&key, |tx| tx.put_session(&record, self.f.runner.now()))
            .unwrap();
    }
    pub async fn read(&self) -> Value {
        self.f
            .call(&owner(), "session.read", json!({}))
            .await
            .unwrap()
    }
}

/// What one model step sends: the runner's edits, or why it sends nothing.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StepOutcome {
    Send(super::tool_result::Rendered),
    Unavailable(&'static str),
}

impl Hosted {
    /// One model step as the plugin takes it: the step is confirmed, then the window's
    /// edits are fetched for the request.
    pub async fn step(&self) -> StepOutcome {
        self.f.confirm_step().await;
        use crate::bridge::shim_v4::WindowIngest;
        match self.f.runner.hold(&self.session_ref(), 0).await {
            Ok(reply) => StepOutcome::Send(super::tool_result::Rendered {
                version: reply["view"]["view_version"].as_u64().unwrap(),
                edits: serde_json::from_value(reply["view"]["edits"].clone()).unwrap(),
            }),
            Err(reason) => StepOutcome::Unavailable(reason),
        }
    }
}

/// The plan these sessions are admitted with. This runner doesn't implement the
/// compaction contract yet, so it names no compaction provider.
pub(crate) fn plan() -> Value {
    worker_plan()
}

/// A worker plan naming a compaction provider.
pub(crate) fn compacting_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] =
        json!({"provider":"magic-context","preset":"long-session","params":{"budget":3}});
    plan
}

/// A worker plan with no compaction item.
pub(crate) fn rendering_plan() -> Value {
    worker_plan()
}

/// A plan naming a compaction provider is refused at admission, and nothing is written:
/// this runner doesn't implement the compaction contract yet.
#[tokio::test]
async fn a_plan_naming_a_compaction_provider_is_refused_at_admission() {
    let f = fixture();
    let mut params = send("hello there", "first");
    params["plan"] = compacting_plan();
    let refused = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS);
    assert_eq!(refused.detail.unwrap()["field"], "plan.compaction_item");
    assert_eq!(f.sessions_written(), 0);
}

/// A host can refuse a step before the runner has seen that run's prompt land, while
/// the run is still `pending`: the refusal is recorded against that run, which then ends
/// with it, instead of staying open until the idle backstop.
#[tokio::test]
async fn a_step_refused_before_its_prompt_lands_is_recorded_against_its_run() {
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    let reply =
        h.f.call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    h.f.runner
        .store
        .write(&key, |tx| {
            let mut run: RunRecord = tx.run(&run_id)?.unwrap();
            run.state = "pending".into();
            tx.put_run(&run_id, &run)
        })
        .unwrap();
    h.f.runner.refuse_step(&key, "plan_stale");
    assert_eq!(
        h.f.runner
            .step_refusal(&key)
            .map(|refusal| (refusal.run_id, refusal.reason)),
        Some((run_id, "plan_stale".to_owned()))
    );
}

/// A session whose plan was frozen naming a compaction provider, with no view in
/// place: its turns end `compaction_unavailable` before any model call, and a step the
/// host starts by itself (a person typing into an attached terminal) is refused too.
/// Neither reaches the model with the host's unmanaged history.
#[tokio::test]
async fn a_frozen_compacting_plan_without_a_view_never_reaches_the_model() {
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.compaction = Some(crate::neutral::session::Item {
                provider: "magic-context".into(),
                preset: "long-session".into(),
                params: Default::default(),
                composition: Default::default(),
            });
            tx.put_session(&session, 1)
        })
        .unwrap();
    let rows = |f: &Fixture| f.host.session(|host| host.rows.len());
    let before = rows(&h.f);
    let reply =
        h.f.call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
    let run =
        h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
            .await
            .unwrap();
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(
        run["error"]["provider_code"], "compaction_unavailable",
        "{run}"
    );
    assert_eq!(run["error"]["provider"], "magic-context", "{run}");
    assert_eq!(rows(&h.f), before, "the prompt reached the host");
    use crate::bridge::shim::StepHook;
    let steps = super::super::steps::Steps(Arc::downgrade(&h.f.runner));
    assert_eq!(
        steps.hold(&key).await.unwrap_err(),
        "compaction_unavailable"
    );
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
                    |row| Ok((row.get(0)?, row.get(1)?)),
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
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let sends = [
        landed_send("old_1", &session.lineage, "before_window", "call_old_1", 10),
        landed_send("old_2", &session.lineage, "before_window", "call_old_2", 20),
        landed_send("mapped", &session.lineage, "in_window", "call_mapped", 30),
    ];
    h.f.runner
        .store
        .write(&key, |tx| {
            for send in &sends {
                tx.put_send(send["send_id"].as_str().unwrap(), send)?;
            }
            Ok(())
        })
        .unwrap();
    crate::runner::store::records::take_cost();
    let known =
        h.f.runner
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
    let h = hosted();
    let plan: Vec<String> =
        h.f.store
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
