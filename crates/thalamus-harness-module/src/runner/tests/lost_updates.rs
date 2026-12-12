//! Operations that wait on a host or a provider without the session's lock, and what
//! another operation changed on the session's record meanwhile. Each test stops the
//! waiting operation at a named pause point, lets the other operation commit, and then
//! lets the first finish: the change made meanwhile must still be there.
use crate::runner::host::{self, HostState, Launch, Launched, RunLimitSupport};
use crate::runner::stand_in::{
    binding_as, fixture, owner, FakeProvider, Fixture, ProviderHandle, StandInHost,
};
use crate::runner::tests::{send, worker_plan};
use crate::runner::{Binding, Refusal, Runner};
use crate::RunnerAssembly;
use serde_json::{json, value::RawValue, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use thalamus_harness::contract::{DeliverError, InterruptError, SessionId};
use thalamus_harness::ledger::{DeliveryRequest, Receipt};
use thalamus_harness::read_surface::{ReadError, Usage};
use tokio::sync::oneshot;

/// An armed point: where it tells the test a call stopped, and where the call waits to
/// be let go.
type Armed = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// Named points where the next call stops until the test lets it go on.
#[derive(Default)]
struct Pauses {
    armed: Mutex<BTreeMap<&'static str, Armed>>,
}

/// An armed pause point: `entered` fires once a call stops there, and sending on
/// `resume` lets it go on.
struct Paused {
    entered: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
}

impl Pauses {
    /// Stop the next call that reaches `point`.
    fn arm(&self, point: &'static str) -> Paused {
        let (entered_tx, entered) = oneshot::channel();
        let (resume, resume_rx) = oneshot::channel();
        self.armed
            .lock()
            .unwrap()
            .insert(point, (entered_tx, resume_rx));
        Paused { entered, resume }
    }

    async fn reach(&self, point: &str) {
        let armed = self.armed.lock().unwrap().remove(point);
        if let Some((entered, resume)) = armed {
            let _ = entered.send(());
            let _ = resume.await;
        }
    }
}

impl Paused {
    async fn entered(&mut self) {
        (&mut self.entered)
            .await
            .expect("the pause point was never reached");
    }
    fn resume(self) {
        let _ = self.resume.send(());
    }
}

/// The OpenCode 2 stand-in, stopping at the pause points `launch`, `state` and
/// `current_model`.
struct PausingHost {
    inner: Arc<StandInHost>,
    pauses: Arc<Pauses>,
}

#[async_trait::async_trait]
impl host::Host for PausingHost {
    fn starts_sessions(&self) -> bool {
        true
    }
    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.inner.catch_up(key, session).await
    }
    async fn model_route(
        &self,
        model: &crate::management::OpenModel,
        directory: &str,
    ) -> Result<Option<String>, host::ModelsUnknown> {
        self.inner.model_route(model, directory).await
    }
    async fn current_model(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Option<thalamus_harness::ledger::RunModel> {
        self.pauses.reach("current_model").await;
        self.inner.current_model(key, session).await
    }
    fn run_limit_support(&self) -> RunLimitSupport {
        self.inner.run_limit_support()
    }
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        self.pauses.reach("launch").await;
        self.inner.launch(key, launch, stamp).await
    }
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        self.inner.deliver(key, request).await
    }
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.inner.prepare_ids(key, request).await
    }
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        self.inner.interrupt(key, session).await
    }
    async fn withdraw_unstored(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
    ) -> Result<(), crate::Error> {
        self.inner.withdraw_unstored(key, session, message).await
    }
    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        self.inner.newest(key, session).await
    }
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.inner.message(key, session, mid).await
    }
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        self.pauses.reach("state").await;
        self.inner.state(key, session).await
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.inner.delete(key, session).await
    }
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.inner.stop(key, session).await
    }
    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        self.inner.model_limits(key, session, model).await
    }
}

/// The fake tool provider, stopping at the pause point `modules`: the first thing a
/// plan's fetch asks.
struct PausingProvider {
    inner: ProviderHandle,
    pauses: Arc<Pauses>,
}

#[async_trait::async_trait]
impl crate::native_tools::Provider for PausingProvider {
    async fn modules(&self) -> Result<Vec<String>, crate::native_tools::Outcome> {
        self.pauses.reach("modules").await;
        self.inner.modules().await
    }
    async fn system_text_default_modules(
        &self,
    ) -> Result<Vec<String>, crate::native_tools::Outcome> {
        self.inner.system_text_default_modules().await
    }
    async fn execution_modes(
        &self,
    ) -> Result<
        Vec<(String, String, subc_protocol::manifest::ExecutionMode)>,
        crate::native_tools::Outcome,
    > {
        self.inner.execution_modes().await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<crate::native_tools::OpenedRoute, crate::native_tools::Outcome> {
        self.inner.open(module_id, bind, scope).await
    }
}

/// The stand-in fixture (`stand_in::fixture`), its host and tool provider able to stop
/// at the pause points the answered [`Pauses`] arms.
fn pausing_fixture() -> (Fixture, Arc<Pauses>) {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = StandInHost::new(ledger.clone(), Some(provider.clone()));
    let pauses = Arc::new(Pauses::default());
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let runner = pausing_runner(&store, &ledger, &host, &provider, &clock, &pauses);
    let fixture = Fixture {
        _dir: dir,
        runner,
        host,
        provider,
        clock,
        store,
        ledger,
    };
    (fixture, pauses)
}

/// A runner on the stand-in host and tool provider, both stopping at `pauses`.
fn pausing_runner(
    store: &Arc<cortexkit_store::SqliteStore>,
    ledger: &crate::management::SharedLedger,
    host: &Arc<StandInHost>,
    provider: &Arc<FakeProvider>,
    clock: &Arc<AtomicU64>,
    pauses: &Arc<Pauses>,
) -> Arc<Runner> {
    let tick = clock.clone();
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(store),
        ledger.clone(),
        BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            Arc::new(PausingHost {
                inner: host.clone(),
                pauses: pauses.clone(),
            }) as Arc<dyn host::Host>,
        )]),
        Some(Arc::new(PausingProvider {
            inner: ProviderHandle(provider.clone()),
            pauses: pauses.clone(),
        })),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    crate::runner::test_providers::attach_to_runner(
        &runner,
        store,
        &Arc::new(crate::runner::test_providers::Mc::default()),
    );
    host.serve(&runner);
    runner
}

/// The module restarts over the same store and host, as [`Fixture::restart`] does, with
/// the new runner's host and provider stopping at `pauses`. The host has forgotten every
/// session, so recovery launches each again.
fn restart_pausing(f: &mut Fixture, pauses: &Arc<Pauses>) {
    f.host.forget();
    f.runner = pausing_runner(&f.store, &f.ledger, &f.host, &f.provider, &f.clock, pauses);
}

/// Another writer sets the session's `readers` while the operation under test waits on
/// the host without the session's lock, as a plan change accepted meanwhile does.
fn write_readers_meanwhile(f: &Fixture, reference: &str) {
    f.runner
        .store
        .write(reference, |tx| {
            let mut session = tx
                .session::<crate::runner::SessionRecord>()?
                .expect("the session's record");
            session.readers = Some(vec!["meanwhile".into()]);
            tx.put_session(&session, 0)
        })
        .unwrap();
}

/// Admit the owner's session on the worker plan, let its first turn end, and leave a
/// second run waiting on the host, so a restart's recovery launches the host again
/// rather than parking the session.
async fn busy_on_worker_plan(f: &Fixture) -> String {
    let reference = idle_on(f, worker_plan()).await;
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "again", "send_id": "second"}),
    )
    .await
    .expect("the second send was refused");
    reference
}

/// Admit the owner's session on `plan` and let its first turn end.
async fn idle_on(f: &Fixture, plan: Value) -> String {
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a worker.".into());
    let mut params = send("hello", "first");
    params["plan"] = plan;
    f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    reference
}

/// One request to `runner`, as `Fixture::call` makes it, for a task of its own.
async fn call(
    runner: Arc<Runner>,
    binding: Binding,
    method: &'static str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    runner
        .dispatch(&binding, body.as_bytes())
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
}

/// The worker plan with its persona asked for `role`: a change of system text.
fn persona_plan(role: &str) -> Value {
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!(role);
    plan
}

/// A change to `plan` that waits for the prefix's next rebuild, so it stays pending.
fn deferred(plan: Value, generation: u64) -> Value {
    json!({"plan": plan, "policy": "on_prefix_rebuild", "generation": generation})
}

/// Park the session's idle host, as the watcher does once it has been idle long enough.
async fn park(f: &Fixture, reference: &str) {
    f.clock.fetch_add(10 * 60_000, Ordering::SeqCst);
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.park_if_idle(reference, &mut guard).await.unwrap();
    drop(guard);
    assert!(
        f.runner.session(reference).unwrap().unwrap().parked,
        "the idle session was not parked"
    );
}

/// Waking a parked session relaunches its host without the session's lock. A plan change
/// the owner made meanwhile was accepted and answered: the wake's write must keep it,
/// not put back the record from before.
#[tokio::test]
async fn waking_a_parked_session_keeps_a_plan_change_accepted_meanwhile() {
    let (f, pauses) = pausing_fixture();
    let reference = idle_on(&f, worker_plan()).await;
    park(&f, &reference).await;
    let mut launch = pauses.arm("launch");
    let sending = tokio::spawn(call(
        f.runner.clone(),
        owner(),
        "session.send",
        json!({"prompt": "again", "send_id": "second"}),
    ));
    launch.entered().await;
    f.call(
        &owner(),
        "session.refresh",
        deferred(persona_plan("reviewer"), 1),
    )
    .await
    .expect("the plan change was refused");
    launch.resume();
    sending.await.unwrap().expect("the send was refused");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.baseline.accepted_generation, 1,
        "the wake wrote back the accepted generation from before the plan change"
    );
    assert_eq!(
        session
            .change
            .pending
            .as_ref()
            .map(|pending| pending.generation),
        Some(1),
        "the wake dropped the pending plan change"
    );
    assert!(!session.parked, "the woken session is still parked");
}

/// Two plan changes, the older one slower to fetch: the newer one is accepted first, so
/// the older one is stale by the time its fetch answers, and accepting it would move
/// the accepted generation back.
#[tokio::test]
async fn a_slower_older_plan_change_never_moves_the_accepted_generation_back() {
    let (f, pauses) = pausing_fixture();
    let reference = idle_on(&f, worker_plan()).await;
    let mut fetch = pauses.arm("modules");
    let older = tokio::spawn(call(
        f.runner.clone(),
        owner(),
        "session.refresh",
        deferred(persona_plan("reviewer"), 1),
    ));
    fetch.entered().await;
    f.call(
        &owner(),
        "session.refresh",
        deferred(persona_plan("critic"), 2),
    )
    .await
    .expect("the newer plan change was refused");
    fetch.resume();
    let older = older.await.unwrap();
    assert_eq!(
        older.as_ref().map_err(|refusal| refusal.code.as_str()),
        Err(cortexkit_role_llm_runner::errors::GENERATION_STALE),
        "the older plan change was not refused as stale: {older:?}"
    );
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.accepted_generation, 2);
    let newer = crate::runner::plan::identity(persona_plan("critic").as_object().unwrap()).unwrap();
    assert_eq!(
        session
            .change
            .pending
            .as_ref()
            .map(|pending| (pending.generation, pending.plan_identity.clone())),
        Some((2, newer)),
        "the older plan change replaced the newer one"
    );
}

/// A send waits on its host (here, for the model the host runs) without the session's
/// lock. A plan change selecting another model meanwhile governs the next run: the
/// send's write must keep that selection, not the one it read before.
#[tokio::test]
async fn a_send_keeps_the_model_a_plan_change_selected_while_it_waited() {
    let (f, pauses) = pausing_fixture();
    let reference = idle_on(&f, worker_plan()).await;
    let mut host_model = pauses.arm("current_model");
    let sending = tokio::spawn(call(
        f.runner.clone(),
        owner(),
        "session.send",
        json!({"prompt": "next", "send_id": "second"}),
    ));
    host_model.entered().await;
    let mut plan = persona_plan("reviewer");
    plan["model"] = json!({"provider": "anthropic", "model": "claude-new"});
    f.call(&owner(), "session.refresh", deferred(plan, 1))
        .await
        .expect("the plan change was refused");
    host_model.resume();
    let reply = sending.await.unwrap().expect("the send was refused");
    let session = f.runner.session(&reference).unwrap().unwrap();
    let selected = session
        .head_selection
        .current
        .as_ref()
        .map(|choice| choice.model.clone());
    assert_eq!(
        selected.as_deref(),
        Some("claude-new"),
        "the send wrote back the model selection from before the plan change"
    );
    assert_eq!(
        session
            .head_selection
            .plan
            .as_ref()
            .map(|plan| plan.model.clone()),
        Some("claude-new".to_owned()),
        "the send dropped the plan's recorded model"
    );
    // And the run the send started runs under it.
    let run: crate::runner::RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .expect("the send started a run");
    assert_eq!(
        run.model.as_ref().map(|model| model.model.as_str()),
        Some("claude-new")
    );
}

/// The template `magic-context` sends with.
fn note_template() -> cortexkit_role_llm_runner::delivery_order::Template {
    crate::pi_head::open::tests::note_template()
}

/// A send's identical retry answers the send it repeats, even after a plan change took
/// away the template the send was rendered from: the stored send decides, and only a
/// new send is rendered against the plan.
#[tokio::test]
async fn an_identical_template_send_retry_answers_after_its_template_was_removed() {
    use cortexkit_role_llm_runner::delivery_order::{template_digest, PlanSender};
    let f = fixture();
    let mut plan = worker_plan();
    plan["senders"] =
        json!([PlanSender::new("magic-context").with_templates(vec![note_template()])]);
    let reference = idle_on(&f, plan.clone()).await;
    let notifier = binding_as("magic-context");
    let note = json!({"send_id": "note-1", "delivery": ["tool_result"],
        "template": {"id": "note", "digest": template_digest(&note_template()),
            "slots": {"n": 1}}});
    let first = f
        .call(&notifier, "session.send", note.clone())
        .await
        .expect("the template send was refused");
    // The owner's plan change keeps the sender but drops its template. Senders follow
    // the latest accepted plan at once.
    plan["senders"] = json!([PlanSender::new("magic-context")]);
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    f.call(&owner(), "session.refresh", deferred(plan, 1))
        .await
        .expect("the plan change was refused");
    assert!(f.runner.session(&reference).unwrap().unwrap().senders[0]
        .templates
        .is_empty());
    let retry = f
        .call(&notifier, "session.send", note)
        .await
        .expect("the identical retry was refused");
    assert_eq!(retry, first, "the retry answered another send");
}

/// What core answers at a Pi head's attach: the worker plan.
struct HeadPlan;

#[async_trait::async_trait]
impl crate::runner::plan::HeadPlanSource for HeadPlan {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<crate::runner::plan::HeadPlan, Refusal> {
        let plan = crate::pi_head::open::tests::head_plan(false, false, false);
        Ok(crate::runner::plan::HeadPlan {
            plan: plan.as_object().unwrap().clone(),
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "lost-updates-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}

/// A Pi head's attach on `model`.
fn pi_attach(model: &str) -> crate::pi_head::OpenRequest {
    serde_json::from_value(json!({
        "session_id": "lost-updates-head",
        "session_file": crate::tests::absolute_path("/must-not-be-opened/session.jsonl"),
        "cwd": crate::tests::absolute_path("/project"), "pi_version": "1.4.0",
        "model": {"provider": "test", "id": model, "context_window": 1000,
            "max_output_tokens": 200}}))
    .unwrap()
}

/// A Pi that attaches again, on another model, records that model while another writer
/// holds the session's lock between reading the record and writing it back. The attach
/// waits for that lock, so the writer's write can't put back the model from before.
#[tokio::test]
async fn a_pi_head_attach_waits_for_a_writer_holding_the_sessions_lock() {
    use std::future::Future;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    let runner = Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        host.clone(),
        Some(Arc::new(ProviderHandle(provider))),
    )
    .unwrap();
    let (reference, _) = runner
        .open_pi_head(&host, &HeadPlan, &pi_attach("first-model"))
        .await
        .unwrap();
    // A writer takes the session's lock and reads the record...
    let guard = runner.lock(&reference).await;
    let read = runner.session(&reference).unwrap().unwrap();
    // ...while Pi attaches again on another model...
    let again = pi_attach("second-model");
    let mut attach = Box::pin(runner.open_pi_head(&host, &HeadPlan, &again));
    let mut context = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let early = attach.as_mut().poll(&mut context);
    // ...and the writer writes back what it read, then lets the lock go.
    runner
        .store
        .write(&reference, |tx| tx.put_session(&read, 1))
        .unwrap();
    drop(guard);
    let _ = match early {
        std::task::Poll::Ready(attached) => attached,
        std::task::Poll::Pending => attach.await,
    }
    .expect("reattach on the second model");
    let session = runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.frozen.get("model"),
        Some(&json!({"provider": "test", "model": "second-model"})),
        "the attach's model was lost to a writer holding the session's lock"
    );
    assert_eq!(
        session.host_model.as_ref().map(|model| model.id.as_str()),
        Some("second-model")
    );
}

/// A reader a plan names opens a subscription; the owner's next plan change no longer
/// names it. The subscription ends at that change: it sends nothing the session does
/// afterwards, and a subscriber already waiting for the session's next change is woken
/// to learn it.
#[tokio::test]
async fn a_plan_change_that_drops_a_reader_ends_its_open_subscription() {
    let f = fixture();
    let mut plan = worker_plan();
    plan["readers"] = json!(["app-reader"]);
    let reference = idle_on(&f, plan.clone()).await;
    let reader = binding_as("app-reader");
    let mut waiting = f
        .runner
        .subscribe(&reader, &json!({"from": "start"}))
        .await
        .expect("a reader the plan names may subscribe");
    let mut polled = f
        .runner
        .subscribe(&reader, &json!({"from": "start"}))
        .await
        .unwrap();
    let replayed = f.runner.poll(&mut polled).unwrap();
    assert!(!replayed.is_empty(), "the replay sent nothing");
    while !f.runner.poll(&mut waiting).unwrap().is_empty() {}
    // One subscriber waits for the session's next change.
    let runner = f.runner.clone();
    let woken = tokio::spawn(async move {
        let events = runner.next_events(&mut waiting).await;
        (events.map_err(|error| error.to_string()), waiting)
    });
    plan["readers"] = json!(["another-reader"]);
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    f.call(&owner(), "session.refresh", deferred(plan, 1))
        .await
        .expect("the plan change was refused");
    // The change itself wakes the waiting subscriber, which nothing else would wake
    // until the session's next event. The timeout only bounds a failing run.
    let (events, mut waiting) = tokio::time::timeout(std::time::Duration::from_secs(30), woken)
        .await
        .expect("the waiting subscriber was never told of the change")
        .unwrap();
    assert!(
        events.is_err(),
        "the dropped reader's waiting subscription went on: {events:?}"
    );
    assert!(f.runner.poll(&mut waiting).is_err());
    // The session goes on: the owner's next turn.
    f.call(&owner(), "session.send", send("later", "second"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "a later answer");
    f.observe(&reference).await;
    let later = f.runner.poll(&mut polled);
    assert!(
        later.is_err(),
        "the dropped reader's subscription went on: {later:?}"
    );
    // The reader may not open another one either.
    assert!(f
        .runner
        .subscribe(&reader, &json!({"from": "start"}))
        .await
        .is_err());
}

/// A patch sets the members its operation changed and nothing else: another writer's
/// change to a neighbouring member of the same launch, head selection or frozen plan
/// stays, and so does every member the operation left alone.
#[tokio::test]
async fn a_patch_sets_only_the_members_its_operation_changed() {
    use crate::runner::record_patch::RecordPatch;
    let f = fixture();
    let reference = idle_on(&f, worker_plan()).await;
    let mut read = f.runner.session(&reference).unwrap().unwrap();
    let (removed, kept) = ("removed-member".to_owned(), "kept-member".to_owned());
    read.frozen.make_mut().insert(removed.clone(), json!(1));
    read.frozen.make_mut().insert(kept.clone(), json!(2));
    // The operation's own changes to its copy.
    let mut edited = read.clone();
    edited.launch.agent = Some("sample-agent".into());
    edited.head_selection.asked = Some(thalamus_harness::ledger::RunModel {
        provider: "anthropic".into(),
        model: "claude-asked".into(),
        variant: None,
    });
    edited
        .frozen
        .make_mut()
        .insert("model".into(), json!("asked"));
    edited.frozen.make_mut().remove(&removed);
    let patch = RecordPatch::between(&read, &edited);
    assert_eq!(
        patch.members(),
        vec![
            "launch.agent".to_owned(),
            "head_selection.asked".to_owned(),
            "frozen.model".to_owned(),
            format!("frozen.{removed}"),
        ]
    );
    // Another writer's changes to the record meanwhile.
    let mut stored = read.clone();
    stored.launch.selections = crate::runner::Shared::new(Vec::new());
    stored.head_selection.plan = Some(cortexkit_role_llm_runner::head_selection::PlanModel::new(
        "anthropic",
        "claude-planned",
    ));
    stored.baseline.accepted_generation = 7;
    stored
        .frozen
        .make_mut()
        .insert(kept.clone(), json!("theirs"));
    let theirs = stored.clone();
    patch.apply(&mut stored);
    assert_eq!(stored.launch.agent.as_deref(), Some("sample-agent"));
    assert_eq!(stored.head_selection.asked, edited.head_selection.asked);
    assert_eq!(stored.frozen.get("model"), Some(&json!("asked")));
    assert!(!stored.frozen.contains_key(&removed));
    assert_eq!(stored.launch.selections, theirs.launch.selections);
    assert_eq!(stored.head_selection.plan, theirs.head_selection.plan);
    assert_eq!(stored.baseline.accepted_generation, 7);
    assert_eq!(stored.frozen.get(&kept), Some(&json!("theirs")));
    assert!(RecordPatch::between(&read, &read.clone()).is_empty());
}

/// A restart's recovery launches the session's host again without the session's lock.
/// A member another writer set on the record meanwhile must still be there once recovery
/// has written what the launch changed: recovery writes only those members, never the
/// record it read before the launch.
#[tokio::test]
async fn recovery_keeps_a_member_written_while_it_launched_the_host() {
    let (mut f, pauses) = pausing_fixture();
    let reference = busy_on_worker_plan(&f).await;
    restart_pausing(&mut f, &pauses);
    let mut launch = pauses.arm("launch");
    let runner = f.runner.clone();
    let recovering = tokio::spawn(async move { runner.recover().await.map_err(|e| e.to_string()) });
    launch.entered().await;
    write_readers_meanwhile(&f, &reference);
    launch.resume();
    recovering.await.unwrap().expect("recovery failed");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.readers,
        Some(vec!["meanwhile".to_owned()]),
        "recovery wrote back the record it read before launching the host"
    );
    assert!(session.host.is_some(), "recovery didn't launch the host");
}

/// Recovery that cannot resume a deleted host session parks it after the unlocked launch
/// attempt. A member another writer set during that call must survive the failure write.
#[tokio::test]
async fn a_recovery_parking_a_gone_session_keeps_a_member_written_while_it_read_the_host() {
    let (mut f, pauses) = pausing_fixture();
    let reference = busy_on_worker_plan(&f).await;
    restart_pausing(&mut f, &pauses);
    *f.host.refuse.lock().unwrap() = Some(json!({"error": "session_gone"}));
    let mut launch = pauses.arm("launch");
    let runner = f.runner.clone();
    let recovering = tokio::spawn(async move { runner.recover().await.map_err(|e| e.to_string()) });
    launch.entered().await;
    let guard = tokio::time::timeout(std::time::Duration::from_secs(1), f.runner.lock(&reference))
        .await
        .expect("recovery held the session lock while its host resumed");
    write_readers_meanwhile(&f, &reference);
    drop(guard);
    launch.resume();
    recovering.await.unwrap().expect("recovery failed");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.parked);
    assert_eq!(session.relaunch_failure.as_deref(), Some("session_gone"));
    assert_eq!(
        session.readers,
        Some(vec!["meanwhile".to_owned()]),
        "the failed relaunch wrote back the record read before the host was asked"
    );
}
