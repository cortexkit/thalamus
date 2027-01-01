use super::*;
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::test_fakes as fakes;
use crate::{RunnerAssembly, StoreAssembly};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

mod adopted_handoffs;
mod aft_notices;
mod agent_streams;
mod attachments;
mod attest_photo;
mod cut_note;
mod export;
mod forks;
mod intake;
mod length_refusal;
mod moved;
mod output_refs;
mod release_compat;
mod reopen;
mod senders_refresh;
mod tool_versions;
mod turn_end;
mod turn_receipt;

struct Source {
    calls: AtomicUsize,
    compaction: AtomicBool,
    render_tags: AtomicBool,
    /// Whether the plan names senders (see `head_plan`).
    senders: AtomicBool,
    /// Whether the plan subscribes Magic Context's `pre_user` hook (see `with_pre_user`).
    pre_user: AtomicBool,
    /// Whether the plan also names the phone sender acting for the person (see
    /// `with_person_sender`).
    person: AtomicBool,
    /// Whether the plan carries [`PLAN_CACHE`] as its `plan.cache`.
    cache: AtomicBool,
    plan_override: std::sync::OnceLock<Value>,
}

const PHONE_SENDER: &str = "phone-sender";

/// Allow the phone sender to start a run and act for the person (`call_yield`'s `person`).
fn with_person_sender(mut plan: Value) -> Value {
    use cortexkit_role_llm_runner::delivery_order::PlanSender;
    plan["senders"]
        .as_array_mut()
        .expect("the plan names senders")
        .push(json!(PlanSender::new(PHONE_SENDER)
            .with_idle_start()
            .with_person()));
    plan
}

/// `plan` with Magic Context's `pre_user` hook subscribed, prepending and appending.
fn with_pre_user(mut plan: Value) -> Value {
    plan["step_transform_items"] = json!([{"provider": "magic-context", "preset": "head",
        "params": {}, "subscriptions": [{"hook": "pre_user", "ops": ["prepend", "append"],
            "on_unavailable": "pass", "budget_ms": 1500}]}]);
    plan
}

/// The template the plan gives `notifier`.
pub(crate) fn note_template() -> cortexkit_role_llm_runner::delivery_order::Template {
    serde_json::from_value(json!({"id": "note", "text": "NOTE {n}",
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
    .unwrap()
}

/// The plan core answers at attach: the Broca worker fixture, naming Magic Context
/// and rendering tags when asked to. With `senders` it also names `stopper`, a sender
/// allowed to interrupt as an app's Stop is, and `notifier`, a sender allowed to start
/// a run with the `note` template.
/// The cache request a plan carries when its source is asked for one.
static PLAN_CACHE: std::sync::LazyLock<Value> =
    std::sync::LazyLock::new(|| json!({"ttl": "long", "keep_warm": "auto"}));

pub(crate) fn head_plan(compaction: bool, render_tags: bool, senders: bool) -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    if compaction {
        plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    }
    if render_tags {
        plan["render_tags"] = json!(true);
    }
    if senders {
        use cortexkit_role_llm_runner::delivery_order::PlanSender;
        plan["senders"] = json!([
            PlanSender::new("stopper").with_interrupt(),
            PlanSender::new("notifier")
                .with_idle_start()
                .with_templates(vec![note_template()]),
        ]);
    }
    plan
}
#[async_trait]
impl HeadPlanSource for Source {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<HeadPlan, crate::runner::Refusal> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut plan = self.plan_override.get().cloned().unwrap_or_else(|| {
            head_plan(
                self.compaction.load(Ordering::SeqCst),
                self.render_tags.load(Ordering::SeqCst),
                self.senders.load(Ordering::SeqCst),
            )
        });
        if self.pre_user.load(Ordering::SeqCst) {
            plan = with_pre_user(plan);
        }
        if self.person.load(Ordering::SeqCst) {
            plan = with_person_sender(plan);
        }
        if self.cache.load(Ordering::SeqCst) {
            plan["cache"] = PLAN_CACHE.clone();
        }
        Ok(HeadPlan {
            plan: plan.as_object().unwrap().clone(),
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "pi-head-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}
pub(crate) struct Fixture {
    _dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    pub(crate) endpoint: Arc<Endpoint>,
    provider: Arc<fakes::FakeProvider>,
    source: Arc<Source>,
    health: Arc<crate::health::Health>,
    /// A stand-in for the RPC pipe of the Pi [`payload`]'s attach comes from.
    pi: crate::pi_hosted::rpc::tests::FakePi,
}

pub(crate) fn allow_head_forks(f: &Fixture, reference: &str, caller: &str) {
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store))
        .write(reference, |tx| tx.put_fork_callers(&[caller.to_owned()]))
        .unwrap();
}

/// The launch token [`payload`] names, and the session file it was given for.
const TEST_LAUNCH: &str = "test-launch-token";
#[cfg(unix)]
const TEST_SESSION_FILE: &str = "/must-not-be-opened/pi.jsonl";
#[cfg(windows)]
const TEST_SESSION_FILE: &str = "C:/must-not-be-opened/pi.jsonl";

mod loader;
mod not_delivered;
mod payer_refusal_fallback;
mod pre_tool;
pub(crate) fn fixture() -> Fixture {
    fixture_with(|handle| Arc::new(handle))
}

#[tokio::test]
async fn a_keyed_tool_catalog_away_is_503_and_the_same_request_runs_once_afterward() {
    use crate::native_tools::open_test_support::{refusal, Opening, Opens};
    let opens = Arc::new(Opens::default());
    let f = fixture_with(|provider| Arc::new(Opening(provider, opens.clone())));
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    *opens.catalog.lock().unwrap() = Some(("aft".into(), refusal("module_warming", Value::Null)));
    let call = json!({"protocol_version":4, "session_id":"pi-one", "request_id":uuid::Uuid::new_v4(),
        "call_id":"away", "call_key":"message/away", "tool":"bash", "args":{"command":"true"}});
    let (status, answer) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call.clone())
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer, json!({"error":"recovering"}));
    assert!(f
        .endpoint
        .runner
        .tool_call_record(&reference("pi-one"), "message/away")
        .unwrap()
        .is_none());
    assert_eq!(f.endpoint.runner.plan_calls_out(&reference("pi-one")), 0);
    assert!(f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|(_, body)| body["name"] != "bash"));
    *opens.catalog.lock().unwrap() = None;
    // The lane frozen without `aft` is kept for a moment before it is frozen again.
    tokio::time::pause();
    tokio::time::advance(crate::head_tools::ABSENT_REFREEZE).await;
    tokio::time::resume();
    let (status, answer) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call.clone())
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        f.endpoint
            .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call)
            .await
            .1,
        answer
    );
    assert_eq!(
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .count(),
        1
    );
}

/// A settled tool call's answer says what the model request after it must ask the module
/// for: `fresh` until this module instance has answered a model request of the session,
/// and then what the runner finds waiting. Each answered step says what the extension can
/// check by itself (`asks`), and a run's surface whether its first request asks
/// (`run_start`).
#[tokio::test]
async fn a_tool_answer_says_what_the_next_model_request_must_ask_for() {
    let f = fixture();
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    let call = |id: &str| {
        json!({"protocol_version":4, "session_id":"pi-one", "request_id":uuid::Uuid::new_v4(),
            "call_id":id, "call_key":format!("message/{id}"), "tool":"bash", "args":{"command":"true"}})
    };
    let (_, first) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call("one"))
        .await;
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    assert_eq!(first["step_asks"], "fresh", "{first}");

    let step = pi_route(&f, &token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    assert!(step.get("refused").is_none(), "{step}");
    assert_eq!(step["asks"]["every_step"], false, "{step}");

    let (_, later) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call("two"))
        .await;
    assert_eq!(later["result"]["outcome"], "completed", "{later}");
    assert_eq!(
        later.get("step_asks").and_then(Value::as_str),
        f.endpoint.runner.step_asks(&reference("pi-one")),
        "after a step, the answer says only what waits: {later}"
    );
    assert_ne!(later["step_asks"], "fresh", "{later}");

    let surface = pi_route(
        &f,
        &token,
        shim_v4::PI_SURFACE,
        json!({"provider": "probe", "model": "probe"}),
    )
    .await;
    assert!(
        surface["run_start"]
            .as_object()
            .is_some_and(|run_start| run_start.contains_key("asks")),
        "{surface}"
    );
}
/// A hosted Pi head takes a plan's `plan.cache` while the Pi configuration lists the
/// provider whose auth plugin reads it. The run's start answer and each model request's
/// answer then list that request, with `keep_warm` stated, for the extension to hand the
/// auth plugin through the routing handle's `cache()`; a provider the configuration
/// doesn't list is answered `null`, so its plugin keeps its own settings.
#[tokio::test]
async fn a_declared_pi_head_lists_its_plans_cache_request() {
    let f = fixture();
    f.endpoint
        .runner
        .declare_cache_policy(crate::pi_head::HARNESS, &["test".to_owned()]);
    f.source.cache.store(true, Ordering::SeqCst);
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let listed = pi_route(
        &f,
        &token,
        shim_v4::PI_SURFACE,
        json!({"provider": "test", "model": "pi-model"}),
    )
    .await;
    assert_eq!(listed["cache"], *PLAN_CACHE, "{listed}");
    let unlisted = pi_route(
        &f,
        &token,
        shim_v4::PI_SURFACE,
        json!({"provider": "probe", "model": "probe"}),
    )
    .await;
    assert_eq!(unlisted["cache"], Value::Null, "{unlisted}");
    let step = pi_route(&f, &token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    assert!(step.get("refused").is_none(), "{step}");
    assert_eq!(step["cache"], *PLAN_CACHE, "{step}");
}

/// [`fixture`], with the module reaching tool providers through what `serve` makes of the
/// fake provider's handle, so a test can change what a provider answers.
/// The endpoint handler must take up an inherited call even when the provider has
/// nothing to return for most of a minute after the module starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tools_execute_after_restart_keeps_reading_a_delayed_held_result() {
    use crate::runner::store::tool_call_records::CallState;
    use std::time::Duration;

    let f = fixture();
    open(&f, "pi-one").await;
    let reference = reference("pi-one");
    let key = "message/held-execute";
    let call = json!({"session_id":"pi-one", "call_id":"held-execute",
        "call_key":key, "tool":"bash", "args":{"command":"sleep 60"}});
    f.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held":{"reason":"running"}}),
    );
    // Dropping this runtime stops its detached tool task, not just its HTTP request.
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    // The extension learns at once that the tool's own limit no longer counts.
                    let execute = head_request(
                        &f.endpoint,
                        "pi-one",
                        shim_v4::PI_TOOLS_EXECUTE,
                        call.clone(),
                    );
                    let answer = tokio::time::timeout(Duration::from_secs(10), execute)
                        .await
                        .expect("a held call is told at once")
                        .unwrap();
                    assert_eq!(answer, json!({"pending": true, "held": true}));
                    let record = f
                        .endpoint
                        .runner
                        .tool_call_record(&reference, key)
                        .unwrap()
                        .unwrap();
                    assert_eq!(record.state, CallState::Held);
                });
            })
            .join()
            .unwrap();
    });
    crate::native_tools::end_late_feeds(&f.endpoint.host.ledger());
    tokio::task::yield_now().await;
    let endpoint = restarted(&f);
    let answer = async {
        let mut path = shim_v4::PI_TOOLS_EXECUTE;
        loop {
            let answer = head_request(&endpoint, "pi-one", path, call.clone())
                .await
                .unwrap();
            if answer["pending"] != true {
                break answer;
            }
            assert_eq!(answer, json!({"pending": true, "held": true}));
            path = shim_v4::PI_TOOLS_WAIT;
        }
    };
    tokio::pin!(answer);
    // The fixture's RPC pipe is real, so this delay uses the real clock.
    tokio::select! {
        answer = &mut answer => panic!("the provider has no result yet: {answer}"),
        _ = tokio::time::sleep(Duration::from_secs(45)) => {}
    }
    let record = endpoint
        .runner
        .tool_call_record(&reference, key)
        .unwrap()
        .unwrap();
    let scope: crate::management::SessionScope = serde_json::from_str(&record.scope).unwrap();
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("unexpected owner: {other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        key,
        "held-execute-finished",
        1,
    )
    .with_result(json!({"content":[{"type":"text","text":"AFTER RESTART"}]}));
    f.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    let answer = tokio::time::timeout(Duration::from_secs(4), answer)
        .await
        .expect("PI_TOOLS_EXECUTE must keep an inherited call at the waiting pace");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "AFTER RESTART",
        "{answer}"
    );
    assert_eq!(
        endpoint
            .runner
            .tool_call_record(&reference, key)
            .unwrap()
            .unwrap()
            .dispatches,
        1
    );
    assert_eq!(
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .count(),
        1
    );
    assert_eq!(
        head_request(&endpoint, "pi-one", shim_v4::PI_TOOLS_EXECUTE, call.clone()).await,
        Ok(answer)
    );
}

/// A module instance whose head ran plan tool calls is let go as soon as it stops: once a
/// call's answer is out, nothing of the call keeps the runner, and with it the store, while
/// the answer waits for the host to collect it. A new instance in the same process then
/// opens the store again, as the hosted Pi rigs' restarts do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instance_that_ran_plan_tool_calls_lets_its_store_go_when_it_stops() {
    let f = fixture();
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    // Pi names each call by a durable key; a call without one is known by its id alone.
    for (id, key) in [("keyed", Some("message/keyed")), ("unkeyed", None)] {
        let mut call = json!({"protocol_version":4, "session_id":"pi-one",
            "request_id":uuid::Uuid::new_v4(), "call_id":id, "tool":"bash",
            "args":{"command":"true"}});
        if let Some(key) = key {
            call["call_key"] = json!(key);
        }
        let (status, answer) = f
            .endpoint
            .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call)
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    }
    let before = epoch(&f);
    // Waits for the old instance's last store handle, and fails if it outlives the wait.
    let f = reopened(f).await;
    assert!(epoch(&f) > before);
}

fn fixture_with(
    serve: impl FnOnce(fakes::ProviderHandle) -> Arc<dyn crate::native_tools::Provider>,
) -> Fixture {
    fixture_in(tempfile::tempdir().unwrap(), serve)
}
/// [`fixture`], on the store that `dir` holds as `store.db`.
#[cfg(any(unix, windows))]
pub(crate) fn fixture_on(dir: tempfile::TempDir) -> Fixture {
    fixture_in(dir, |handle| Arc::new(handle))
}
/// The folder of `f`'s store.
#[cfg(any(unix, windows))]
pub(crate) fn store_folder(f: &Fixture) -> &std::path::Path {
    f._dir.path()
}
/// [`fixture_with`], on the store `dir` holds as `store.db`, made there if it isn't yet.
fn fixture_in(
    dir: tempfile::TempDir,
    serve: impl FnOnce(fakes::ProviderHandle) -> Arc<dyn crate::native_tools::Provider>,
) -> Fixture {
    fixture_with_clock(dir, serve, Arc::new(|| crate::now().0))
}

fn source() -> Arc<Source> {
    Arc::new(Source {
        calls: AtomicUsize::new(0),
        compaction: AtomicBool::new(false),
        render_tags: AtomicBool::new(false),
        senders: AtomicBool::new(false),
        pre_user: AtomicBool::new(false),
        person: AtomicBool::new(false),
        cache: AtomicBool::new(false),
        plan_override: std::sync::OnceLock::new(),
    })
}

/// The endpoint that the Pis of `host` attach to, on a runner a test made with other harnesses
/// beside Pi.
#[cfg(unix)]
pub(crate) fn endpoint_of(runner: &Arc<Runner>, host: &Arc<PiHeadHost>) -> Arc<Endpoint> {
    let health = Arc::new(crate::health::Health::default());
    Endpoint::new(
        runner.clone(),
        host.clone(),
        source(),
        Arc::new(HealthLiveness(health)),
    )
}

fn fixture_with_clock(
    dir: tempfile::TempDir,
    serve: impl FnOnce(fakes::ProviderHandle) -> Arc<dyn crate::native_tools::Provider>,
    clock: crate::runner::Clock,
) -> Fixture {
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
    let pi = crate::pi_hosted::rpc::tests::FakePi::start();
    let _attach = host.host_pi(TEST_LAUNCH, TEST_SESSION_FILE.into(), pi.rpc.clone());
    let provider = fakes::FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Frozen Pi system".into());
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        std::collections::BTreeMap::from([(
            crate::pi_head::HARNESS.into(),
            host.clone() as Arc<dyn crate::runner::host::Host>,
        )]),
        Some(serve(fakes::ProviderHandle(provider.clone()))),
        clock,
    )
    .unwrap();
    let source = source();
    let health = Arc::new(crate::health::Health::default());
    let endpoint = Endpoint::new(
        runner,
        host,
        source.clone(),
        Arc::new(HealthLiveness(health.clone())),
    );
    Fixture {
        _dir: dir,
        store,
        endpoint,
        provider,
        source,
        health,
        pi,
    }
}
/// The fake tool provider `f`'s module reaches, which a restarted module reaches too.
pub(crate) fn provider(f: &Fixture) -> Arc<fakes::FakeProvider> {
    f.provider.clone()
}
/// A request the extension sends to `path` for its attached session `session`, as
/// `endpoint` serves it once the session's credential is checked.
pub(crate) async fn head_request(
    endpoint: &Endpoint,
    session: &str,
    path: &str,
    value: Value,
) -> Result<Value, &'static str> {
    let reference =
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus-harness",
            harness: "pi",
            session,
        });
    endpoint.request(&reference, session, path, value).await
}
/// The runner behind `f`'s endpoint, for tests outside this module that send to a head.
pub(crate) fn runner(f: &Fixture) -> Arc<Runner> {
    f.endpoint.runner.clone()
}

/// Record the chat `reference` as an agent's, which `harness.host_start` makes.
#[cfg(any(unix, windows))]
pub(crate) fn made_by_host_start(f: &Fixture, runner: &crate::runner::Runner, reference: &str) {
    let mut session = runner.session(reference).unwrap().unwrap();
    session.head = true;
    let store = store(f);
    let store = crate::runner::store::Store::open(store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&store));
    store
        .write(reference, |tx| tx.put_session(&session, runner.now()))
        .unwrap();
}

pub(crate) fn store(f: &Fixture) -> Arc<cortexkit_store::SqliteStore> {
    f.store.clone()
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
pub(crate) async fn journal_updated(f: &Fixture, session: &str) {
    head_request(&f.endpoint, session, shim_v4::PI_WROTE, json!({}))
        .await
        .expect("the runner took in Pi's journal update");
}

#[cfg(any(unix, windows))]
pub(crate) async fn on_demand_request(
    f: &Fixture,
    reference: &str,
    native: &str,
    path: &str,
    value: Value,
) -> Result<Value, &'static str> {
    f.endpoint.request(reference, native, path, value).await
}

#[cfg(any(unix, windows))]
pub(crate) fn hold_submit_acceptance(f: &Fixture) -> Arc<tokio::sync::Semaphore> {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.endpoint.intake.submit_gate.lock().unwrap() = Some(gate.clone());
    gate
}

#[cfg(any(unix, windows))]
pub(crate) fn sqlite(f: &Fixture) -> Arc<cortexkit_store::SqliteStore> {
    f.store.clone()
}

/// The tables of `f`'s store with a row that holds `text`, for a test that a chat left
/// nothing behind.
#[cfg(any(unix, windows))]
pub(crate) fn tables_holding(f: &Fixture, text: &str) -> Vec<String> {
    use rusqlite::types::ValueRef;
    let holds = |value: ValueRef<'_>| match value {
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes
            .windows(text.len())
            .any(|window| window == text.as_bytes()),
        _ => false,
    };
    f.store
        .with_read(|db| {
            let tables = db
                .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut found = Vec::new();
            for table in tables {
                let mut rows = db.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let columns = rows.column_count();
                let mut rows = rows.query([])?;
                while let Some(row) = rows.next()? {
                    if (0..columns).any(|at| row.get_ref(at).is_ok_and(holds)) {
                        found.push(table);
                        break;
                    }
                }
            }
            Ok(found)
        })
        .unwrap()
}

/// The `send_id` of the send that wrote message `mid`, as its delivery receipt names it.
#[cfg(any(unix, windows))]
pub(crate) fn message_sent_as(f: &Fixture, reference: &str, mid: &str) -> Option<String> {
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .read(reference, |tx| tx.message_send_facts(mid))
        .unwrap()
        .send_id
}

#[cfg(any(unix, windows))]
pub(crate) fn listed_plan_calls(f: &Fixture) -> usize {
    f.source.calls.load(Ordering::SeqCst)
}
/// The Pi host behind `f`'s endpoint, which the hosted-heads supervisor drives.
pub(crate) fn host(f: &Fixture) -> Arc<PiHeadHost> {
    f.endpoint.host.clone()
}
/// Makes every plan fetch fail, so an attach is refused (`fetch_unavailable`).
#[cfg(any(unix, windows))]
pub(crate) fn refuse_plans(f: &Fixture) {
    f.provider.down.lock().unwrap().insert("aft".into());
}
/// Makes the plan `f`'s plan source answers at attach name senders, among them
/// `stopper`, which may stop a turn.
#[cfg(any(unix, windows))]
pub(crate) fn name_senders(f: &Fixture) {
    f.source.senders.store(true, Ordering::SeqCst);
}

/// Supplies the same custom plan at attach that the owner will send at adoption.
#[cfg(any(unix, windows))]
pub(crate) fn set_attach_plan(f: &Fixture, plan: Value) {
    f.source.plan_override.set(plan).unwrap();
}

/// The module as a new process opens it after `f`'s instance went: everything `f` holds is
/// dropped, including the store and its lease, and the store is opened again from its file,
/// at a higher lease epoch, under a new Pi host, runner and endpoint. Nothing of the old
/// instance's memory carries over, the store's included.
pub(crate) async fn reopened(f: Fixture) -> Fixture {
    let Fixture {
        _dir,
        store,
        endpoint,
        provider,
        source,
        health,
        pi,
    } = f;
    let old = Arc::downgrade(&store);
    drop((store, endpoint, provider, source, health, pi));
    // The lease is the old instance's until the last of its handles is gone.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while old.strong_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the old instance still holds the store: {} handles",
            old.strong_count()
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // The old store may still be closing: its lease goes last.
    let path = _dir.path().join("store.db");
    tokio::task::spawn_blocking(move || {
        crate::tests::await_lease(&path, std::time::Duration::from_secs(30))
    })
    .await
    .unwrap();
    fixture_in(_dir, |handle| Arc::new(handle))
}
/// The lease epoch of `f`'s store.
#[cfg(any(unix, windows))]
pub(crate) fn epoch(f: &Fixture) -> u64 {
    f.store.epoch()
}
/// The module after a restart: a new Pi host, runner and endpoint on `f`'s store, as a
/// new module process makes them. Nothing of the old ones' memory carries over.
pub(crate) fn restarted(f: &Fixture) -> Arc<Endpoint> {
    let ledger = f.endpoint.host.ledger();
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::pi_heads_with(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        ledger,
        host.clone(),
        Some(Arc::new(fakes::ProviderHandle(f.provider.clone()))),
    )
    .unwrap();
    Endpoint::new(
        runner,
        host,
        f.source.clone(),
        Arc::new(HealthLiveness(f.health.clone())),
    )
}
/// The runner and Pi host behind `endpoint`.
pub(crate) fn parts(endpoint: &Endpoint) -> (Arc<Runner>, Arc<PiHeadHost>) {
    (endpoint.runner.clone(), endpoint.host.clone())
}

pub(crate) fn boot(f: &Fixture) -> &str {
    &f.endpoint.boot
}
/// Whether a Pi has attached `session` to `f`'s endpoint.
#[cfg(any(unix, windows))]
pub(crate) fn attached(f: &Fixture, session: &str) -> bool {
    attached_to(&f.endpoint, session)
}
/// Whether a Pi has attached `session` to `endpoint`.
pub(crate) fn attached_to(endpoint: &Endpoint, session: &str) -> bool {
    endpoint.sessions.lock().unwrap().contains_key(session)
}
fn payload(session: &str) -> Value {
    json!({"protocol_version":4,"request_id":uuid::Uuid::new_v4(),"session_id":session,
        "session_file":TEST_SESSION_FILE,"cwd":crate::tests::absolute_path("/project"),"pi_version":crate::harness_versions::OLDEST_PI,
        "launch":TEST_LAUNCH,
        "model":{"provider":"test","id":"pi-model","context_window":1000,"max_output_tokens":200}})
}
async fn open(f: &Fixture, session: &str) -> Value {
    let (status, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload(session))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    reply
}
/// A launch token for a Pi started on `file`, tied to `f`'s stand-in pipe, for an
/// attach that names a session file of its own.
fn launch_for_file(f: &Fixture, file: &Path) -> String {
    let token = format!("launch-{}", uuid::Uuid::new_v4());
    let _attach = f
        .endpoint
        .host
        .host_pi(&token, file.to_path_buf(), f.pi.rpc.clone());
    token
}
fn reference(session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: "thalamus-harness",
        harness: "pi",
        session,
    })
}

/// After a module restart, a held Pi's attach is answered `503 recovering` until the new
/// instance has adopted the Pi's holder, which knows only its launch token's hash; once
/// adopted, the attach is taken on that hash and the Pi's session file. A token whose hash
/// names no held Pi, or a session file other than the Pi's, is still refused.
#[tokio::test]
async fn a_held_pi_s_attach_waits_for_adoption_and_is_taken_by_its_launch_hash() {
    let f = fixture();
    open(&f, "pi-one").await;
    let endpoint = restarted(&f);
    let (_, host) = parts(&endpoint);
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    assert_ne!(hash, TEST_LAUNCH);
    // At its start the new instance knows the held Pi from its holder's record alone.
    host.recovering_pi(&hash, TEST_SESSION_FILE.into());
    let (status, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    assert_eq!(reply["error"], "recovering");
    let mut stranger = payload("pi-one");
    stranger["launch"] = json!("another-launch-token");
    let (status, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, stranger)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["reason"], "pi_head_not_hosted", "{reply}");

    // Adopted: the Pi's pipe is registered under the hash its holder's record keeps.
    let _attach = host.host_pi_hashed(&hash, TEST_SESSION_FILE.into(), f.pi.rpc.clone());
    let mut elsewhere = payload("pi-one");
    elsewhere["session_file"] = json!("/must-not-be-opened/other.jsonl");
    let (status, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, elsewhere)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["reason"], "pi_head_session_mismatch", "{reply}");
    let (status, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    assert!(attached_to(&endpoint, "pi-one"));
}

/// The link to a Pi's holder closes a little later than the Pi is let go for the next module
/// instance. What the Pi asks in between waits for that instance instead of being refused,
/// also what was asked before and is answered only then.
#[tokio::test]
async fn a_pi_that_was_let_go_waits_for_the_next_module_instance() {
    let f = fixture();
    open(&f, "pi-one").await;
    let (runner, host) = parts(&f.endpoint);
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    let reference = {
        let attached = host.attached.lock().unwrap();
        attached.values().next().unwrap().reference.clone()
    };
    let busy = runner.lock(&reference).await;
    let under_way = f
        .endpoint
        .exchange_held(&hash, shim_v4::PI_OPEN, payload("pi-one"));
    tokio::pin!(under_way);
    assert!(futures_util::poll!(&mut under_way).is_pending());

    host.leave_to_next(&hash);
    host.let_go_pi_hashed(&hash);
    let rendered = json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
        "session_id": "pi-one", "phases": {}});
    for (path, body) in [
        (shim_v4::PI_OPEN, payload("pi-one")),
        (shim_v4::PI_STEP_RENDERED, rendered),
    ] {
        let (status, reply) = f.endpoint.exchange_held(&hash, path, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path} {reply}");
        assert_eq!(reply["error"], "recovering", "{path}");
    }
    drop(busy);
    let (status, reply) = under_way.await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    assert_eq!(reply["error"], "recovering");
}

/// A request that reaches the module through a held Pi's holder speaks for that Pi only:
/// an attach is checked against the Pi's launch, as any attach is, and any other request
/// must name a session bound to that Pi. A long poll comes as its query.
#[tokio::test]
async fn a_request_through_a_holder_speaks_only_for_its_own_pi() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    let other = crate::pi_head::launch_hash("another-launch-token");
    let watch = |session: &str| {
        format!(
            "{}?protocol_version=4&request_id={}&session_id={session}&after=0",
            shim_v4::WATCH,
            uuid::Uuid::new_v4()
        )
    };
    let (status, reply) = f
        .endpoint
        .exchange_held(&other, &watch("pi-one"), Value::Null)
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{reply}");
    let rendered = |session: &str| {
        json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
            "session_id": session, "phases": {}})
    };
    let (status, reply) = f
        .endpoint
        .exchange_held(&other, shim_v4::PI_STEP_RENDERED, rendered("pi-one"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{reply}");
    let (status, reply) = f
        .endpoint
        .exchange_held(&hash, shim_v4::PI_STEP_RENDERED, rendered("pi-one"))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let (status, reply) = f
        .endpoint
        .exchange_held(&other, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    assert_eq!(reply["session_token"], opened["session_token"]);
}

/// Between a held Pi's `hello` and the end of its adoption, or of its session's recovery
/// here, a request for its stored live session is answered `503 recovering`, which its
/// extension waits through, rather than refused. Its step reports aren't held back. Once
/// the Pi is adopted and the session recovered, a request for the session the Pi hasn't
/// opened here yet is refused `not_admitted`, and the extension opens it again.
#[tokio::test]
async fn a_held_pi_s_requests_wait_for_its_adoption_and_its_session_s_recovery() {
    let f = fixture();
    open(&f, "pi-one").await;
    let endpoint = restarted(&f);
    let (runner, host) = parts(&endpoint);
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    host.recovering_pi(&hash, TEST_SESSION_FILE.into());
    let surface = || {
        json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
        "session_id": "pi-one"})
    };
    let watch = format!(
        "{}?protocol_version=4&request_id={}&session_id=pi-one&after=0",
        shim_v4::WATCH,
        uuid::Uuid::new_v4()
    );
    for (path, value) in [
        (shim_v4::PI_SURFACE.to_owned(), surface()),
        (watch.clone(), Value::Null),
    ] {
        let (status, reply) = endpoint.exchange_held(&hash, &path, value).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {reply}");
        assert_eq!(reply["error"], "recovering", "{path}");
    }
    let rendered = json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
        "session_id": "pi-one", "phases": {}});
    let (status, reply) = endpoint
        .exchange_held(&hash, shim_v4::PI_STEP_RENDERED, rendered)
        .await;
    assert_ne!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a step report was held back: {reply}"
    );

    // Adopted, but the session's recovery here hasn't run: still waiting.
    let _attach = host.host_pi_hashed(&hash, TEST_SESSION_FILE.into(), f.pi.rpc.clone());
    runner.expect_recovery();
    let (status, reply) = endpoint
        .exchange_held(&hash, shim_v4::PI_SURFACE, surface())
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");

    // Recovered: the extension is told to open the session again.
    runner.recover().await.unwrap();
    let (status, reply) = endpoint
        .exchange_held(&hash, shim_v4::PI_SURFACE, surface())
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{reply}");
    assert_eq!(reply["error"], "not_admitted");
}

#[tokio::test]
async fn second_open_is_idempotent_and_refetches_nothing() {
    let f = fixture();
    let first = open(&f, "pi-one").await;
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
    let fetches = f.provider.requests.lock().unwrap().len();
    assert_eq!(fetches, 2);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "changed text".into());
    let second = open(&f, "pi-one").await;
    assert_eq!(
        f.source.calls.load(Ordering::SeqCst),
        1,
        "second open refetched the plan"
    );
    assert_eq!(f.provider.requests.lock().unwrap().len(), fetches);
    assert_eq!(first["session_token"], second["session_token"]);
    assert_eq!(first["lineage"], second["lineage"]);
    assert_eq!(second["system_text"], "Frozen Pi system");
    assert_eq!(second["tools"].as_array().unwrap().len(), 8);
    assert!(second["tools"][0]["input_schema"].is_object());
    for field in ["first_ordinal", "cut", "acked", "view", "bounds"] {
        assert!(second.get(field).is_some(), "missing {field}");
    }
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    assert!(record.awaiting_adopt && record.head);
    assert_eq!(
        record.launch.bootstrap.system.as_deref(),
        Some("Frozen Pi system")
    );
    assert_eq!(
        record.frozen["plan"]["composition_digest"],
        json!(record.baseline.composition_digest)
    );
    let limits = f
        .endpoint
        .host
        .model_limits(
            &record.key,
            &SessionId("pi-one".into()),
            &record.host_model.unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limits, Some((1000, Some(200))));
}

#[tokio::test]
async fn fetch_failure_leaves_session_unattached() {
    let f = fixture();
    f.provider.down.lock().unwrap().insert("aft".into());
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["reason"], "fetch_unavailable");
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .is_none());
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
    assert!(f.endpoint.sessions.lock().unwrap().is_empty());
    assert_eq!(f.health.report().2["sessions"], json!({}));
    f.provider.down.lock().unwrap().clear();
    open(&f, "pi-one").await;
}

#[tokio::test]
async fn liveness_uses_bare_runner_and_detach_removes_row() {
    let f = fixture();
    open(&f, "pi-one").await;
    assert_eq!(
        f.health.report().2["sessions"]["pi-one"],
        json!({"runner":"thalamus-harness","session":"pi-one"})
    );
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    f.endpoint
        .host
        .stop(&record.key, &SessionId("pi-one".into()))
        .await
        .unwrap();
    assert_eq!(f.health.report().2["sessions"], json!({}));
}

#[tokio::test]
async fn boot_token_cannot_call_non_open_route() {
    let f = fixture();
    open(&f, "pi-one").await;
    let (status, _) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::EVENTS, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_pending_stored_stop_fences_an_adopted_pi_plugin_tool() {
    let f = fixture();
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let reference = reference("pi-one");
    let record = f.endpoint.runner.session(&reference).unwrap().unwrap();
    let intent = crate::runner::store::deferred_interrupts::Intent {
        run_id: "stopped-run".into(),
        native_session: "pi-one".into(),
        expected_host: thalamus_harness::process_identity::read_identity(std::process::id())
            .unwrap()
            .unwrap(),
        restore_epoch: None,
        lineage: record.lineage,
    };
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_deferred_interrupts VALUES (?1,?2,?3)",
                rusqlite::params![
                    reference,
                    intent.run_id,
                    serde_json::to_string(&intent).unwrap()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    f.provider.requests.lock().unwrap().clear();
    let call = json!({"protocol_version":4,"request_id":uuid::Uuid::new_v4(),"session_id":"pi-one",
        "call_id":"after-stop","tool":"bash","args":{"command":"echo must-wait"}});
    let (status, reply) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call.clone())
        .await;
    assert!(
        f.provider.requests.lock().unwrap().is_empty(),
        "the stopped run reached a tool provider"
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    assert_eq!(reply, json!({"error":"recovering"}));
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_deferred_interrupts WHERE session_ref=?1",
                [&reference],
            )?;
            Ok(())
        })
        .unwrap();
    let (status, reply) = f
        .endpoint
        .exchange(&token, shim_v4::PI_TOOLS_EXECUTE, call)
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply.get("result").is_some(), "{reply}");
    assert!(
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash"),
        "the control tool call never ran"
    );
}

/// At a stop the module closes the endpoint before the runner seals its runs: from then
/// on no head can attach, start a run, apply queued reports, render a model request or call
/// a tool, and a refused attach leaves no session behind. A caller without a valid token is
/// still told so first.
#[tokio::test]
async fn a_closed_endpoint_refuses_every_route_before_its_handler() {
    let f = fixture();
    let token = open(&f, "pi-one").await["session_token"]
        .as_str()
        .unwrap()
        .to_owned();
    f.endpoint.close();
    let (status, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-two"))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply, json!({"error": "module_stopping"}));
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-two"))
        .unwrap()
        .is_none());
    for path in [
        shim_v4::PRE_USER,
        shim_v4::PI_OUTBOX,
        shim_v4::PI_MARKER,
        shim_v4::PI_SURFACE,
        shim_v4::PI_STEP,
        shim_v4::PI_STEP_REFUSED,
        shim_v4::PI_TOOLS_EXECUTE,
        shim_v4::EVENTS,
    ] {
        let (status, reply) = f.endpoint.exchange(&token, path, payload("pi-one")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(reply, json!({"error": "module_stopping"}), "{path}");
    }
    let (status, _) = f
        .endpoint
        .exchange("not-a-token", shim_v4::PI_STEP, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn pi_media_step_refusal_ends_with_the_named_limit() {
    // The pinned replies include the recorded end time.
    let f = fixture_with_clock(
        tempfile::tempdir().unwrap(),
        |handle| Arc::new(handle),
        Arc::new(|| 1_000_000),
    );
    let id = "pi-media-refusal";
    let opened = open(&f, id).await;
    let token = opened["session_token"].as_str().unwrap();
    let binding = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", id),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &binding,
        "session.adopt",
        json!({"send_id":format!("adopt:{identity}"), "plan":plan}),
    )
    .await
    .unwrap();
    let run = f.endpoint.runner.seed_held_media_run(&reference(id));
    let mut subscription = f
        .endpoint
        .runner
        .subscribe(&binding, &json!({}))
        .await
        .unwrap();
    let (status, reply) = f.endpoint.exchange(token, shim_v4::PI_STEP_REFUSED, json!({
        "protocol_version":PROTOCOL_VERSION,"session_id":id,"request_id":uuid::Uuid::new_v4(),
        "reason":"media_too_large","run_id":run,"detail":"request_bytes",
    })).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let ended = call_as(
        &f.endpoint.runner,
        &binding,
        "run.status",
        json!({"run_id":run}),
    )
    .await
    .unwrap();
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(
        ended["error"]["provider_code"], "media_limit_exceeded",
        "{ended}"
    );
    assert_eq!(
        ended["error"]["detail"],
        json!({"limit":"request_bytes","causes":[
            {"code":"too_much_attached","group":"limit","module":"llm-runner","started":"unknown"}
        ]})
    );
    crate::runner::media_limits::samples::check(
        &f.endpoint.runner,
        &binding,
        &mut subscription,
        &run,
        ended,
        &[f._dir.path()],
    )
    .await;
}

#[tokio::test]
async fn two_sessions_have_distinct_session_scoped_credentials() {
    let f = fixture();
    let (one, two) = tokio::join!(open(&f, "pi-one"), open(&f, "pi-two"));
    assert_ne!(one["session_token"], two["session_token"]);
    let token = one["session_token"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    let (status, _) = f
        .endpoint
        .exchange(token, shim_v4::EVENTS, payload("pi-two"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 2);
    let mut events = payload("pi-one");
    events["batch"] = json!([]);
    assert_eq!(
        f.endpoint.exchange(token, shim_v4::EVENTS, events).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn restart_invalidates_credentials_and_reopens_without_refetch() {
    let f = fixture();
    let first = open(&f, "pi-one").await;
    let restarted = Endpoint::new(
        f.endpoint.runner.clone(),
        f.endpoint.host.clone(),
        f.source.clone(),
        Arc::new(HealthLiveness(f.health.clone())),
    );
    assert_ne!(f.endpoint.boot, restarted.boot);
    let token = first["session_token"].as_str().unwrap();
    assert_eq!(
        restarted
            .exchange(token, shim_v4::EVENTS, payload("pi-one"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        restarted
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let (_, reopened) = restarted
        .exchange(&restarted.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_ne!(reopened["session_token"], first["session_token"]);
    assert_eq!(reopened["system_text"], "Frozen Pi system");
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_or_invalid_model_limit_is_refused_before_fetch() {
    let f = fixture();
    for field in ["context_window", "max_output_tokens"] {
        for value in [Value::Null, json!(0), json!(-1), json!(1.5)] {
            let mut request = payload("pi-one");
            request["model"][field] = value;
            let (_, reply) = f
                .endpoint
                .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, request)
                .await;
            assert_eq!(reply["reason"], "model_limits_unknown");
        }
    }
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runtime_plan_source_fails_closed() {
    let f = fixture();
    let endpoint = Endpoint::new(
        f.endpoint.runner.clone(),
        f.endpoint.host.clone(),
        Arc::new(crate::runner::plan::UnavailableHeadPlan),
        Arc::new(HealthLiveness(f.health.clone())),
    );
    let (_, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["reason"], "fetch_unavailable");
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
}

#[tokio::test]
async fn simultaneous_opens_share_one_fetch_and_credential() {
    let f = fixture();
    let (first, second) = tokio::join!(open(&f, "pi-one"), open(&f, "pi-one"));
    assert_eq!(first["session_token"], second["session_token"]);
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.provider.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn watch_observes_a_marker_the_host_asks_for_in_the_shared_transport_row() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let mut request = payload("pi-one");
    request["after_seq"] = opened["seq"].clone();
    let endpoint = f.endpoint.clone();
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let watch =
        tokio::spawn(async move { endpoint.exchange(&token, shim_v4::WATCH, request).await });
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    f.endpoint
        .host
        .place_marker(&record.key, &SessionId("pi-one".into()), "marker-1")
        .await
        .unwrap();
    let (_, reply) = tokio::time::timeout(std::time::Duration::from_secs(5), watch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["marker"], "marker-1");
}

/// The attach reply says the module controls the Pi's turns over RPC, and the attach
/// reads Pi's state through that Pi's pipe.
#[tokio::test]
async fn an_attach_names_rpc_control_and_reads_pis_state() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    assert_eq!(opened["run_control"], "rpc");
    // The answer names block order only when the runner declares it; without it the
    // extension announces no blocks.
    assert_eq!(
        opened.get("block_order").is_some(),
        crate::runner::declared_host_groups(crate::runner::host::PI)
            .contains(&cortexkit_role_llm_runner::capabilities::BLOCK_ORDER),
        "{opened}"
    );
    f.pi.until_busy(Some(false)).await;
    assert_eq!(f.pi.kinds(), ["get_state"]);
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    assert_eq!(
        f.endpoint
            .host
            .state(&record.key, &SessionId("pi-one".into()))
            .await
            .unwrap()
            .0,
        HostState::Idle
    );
}

#[tokio::test]
async fn a_listed_pi_cannot_attach_an_existing_session_from_another_journal() {
    use crate::runner::store::harness_content::ContentLocator;
    let f = fixture();
    open(&f, "pi-one").await;
    f.endpoint.host.release_pi(TEST_LAUNCH);
    let other = Path::new("/project/elsewhere.jsonl");
    let mut request = payload("pi-one");
    request["launch"] = json!(launch_for_file(&f, other));
    request["session_file"] = json!(other);
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, request)
        .await;
    assert_eq!(reply["accepted"], false, "{reply}");
    assert_eq!(reply["detail"]["field"], "session_file", "{reply}");
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    assert!(
        matches!(record.content, Some(ContentLocator::Pi { file, .. }) if file == Path::new(TEST_SESSION_FILE))
    );
}

#[tokio::test]
async fn a_listed_pi_cannot_claim_a_record_that_is_not_a_head() {
    let f = fixture();
    open(&f, "pi-one").await;
    let reference = reference("pi-one");
    let mut record = f.endpoint.runner.session(&reference).unwrap().unwrap();
    record.head = false;
    let store = crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store));
    store
        .write(&reference, |tx| {
            tx.put_session(&record, f.endpoint.runner.now())
        })
        .unwrap();
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["accepted"], false, "{reply}");
    assert_eq!(reply["detail"]["field"], "session_id", "{reply}");
}

/// Only a Pi the module started attaches: an attach naming no launch token, or one the
/// module didn't give, or naming another session file than its Pi was started on, is
/// refused, and the Pi's supervisor hears of each refusal of its Pi.
#[tokio::test]
async fn an_attach_from_a_pi_the_module_didnt_start_is_refused() {
    let f = fixture();
    let mut attach = f
        .endpoint
        .host
        .host_pi("started", TEST_SESSION_FILE.into(), f.pi.rpc.clone());
    let refused = |reply: &Value, reason: &str| {
        assert_eq!(reply["accepted"], false, "{reply}");
        assert_eq!(reply["reason"], reason, "{reply}");
    };
    let mut unnamed = payload("pi-one");
    unnamed.as_object_mut().unwrap().remove("launch");
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, unnamed)
        .await;
    refused(&reply, "pi_head_not_hosted");
    assert_eq!(
        *attach.borrow_and_update(),
        AttachState::Refused("pi_head_not_hosted".into())
    );
    let mut unknown = payload("pi-one");
    unknown["launch"] = json!("not-given");
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, unknown)
        .await;
    refused(&reply, "pi_head_not_hosted");
    let mut elsewhere = payload("pi-one");
    elsewhere["launch"] = json!("started");
    elsewhere["session_file"] = json!("/another/session.jsonl");
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, elsewhere)
        .await;
    refused(&reply, "pi_head_session_mismatch");
    // A plan refusal of a started Pi's attach reaches its supervisor too.
    let _ = attach.borrow_and_update();
    f.provider.down.lock().unwrap().insert("aft".into());
    let mut started = payload("pi-one");
    started["launch"] = json!("started");
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, started)
        .await;
    refused(&reply, "fetch_unavailable");
    assert_eq!(
        *attach.borrow_and_update(),
        AttachState::Refused("fetch_unavailable".into())
    );
    assert!(f.endpoint.sessions.lock().unwrap().is_empty());
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn compaction_plan_without_service_reports_admission_refusal() {
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["accepted"], false);
    assert_eq!(reply["reason"], "invalid_params");
    assert_eq!(reply["detail"]["field"], "plan.compaction_item");
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .is_none());
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
    assert!(f.provider.requests.lock().unwrap().is_empty());
}

/// Core, the head's scope owner, can mark its own or another sender's entry `yields`.
#[tokio::test]
async fn a_head_plan_stores_owner_or_non_owner_yields_grants() {
    /// The plan [`head_plan`] makes with senders, plus `module`'s entry marked `yields`.
    struct Marking(&'static str);
    #[async_trait]
    impl HeadPlanSource for Marking {
        async fn plan(
            &self,
            _request: &crate::pi_head::OpenRequest,
        ) -> Result<HeadPlan, crate::runner::Refusal> {
            use cortexkit_role_llm_runner::delivery_order::PlanSender;
            let mut plan = head_plan(false, false, true);
            plan["senders"]
                .as_array_mut()
                .unwrap()
                .push(json!(PlanSender::new(self.0).with_yields()));
            Ok(HeadPlan {
                plan: plan.as_object().unwrap().clone(),
                scope: crate::management::SessionScope {
                    owner: subc_protocol::Principal::Reserved {
                        module_id: "core".into(),
                    },
                    scope_ref: "pi-head-test".into(),
                    epoch: 1,
                    project_id: None,
                },
            })
        }
    }
    for module in ["peer", "core"] {
        let f = fixture();
        let endpoint = Endpoint::new(
            f.endpoint.runner.clone(),
            f.endpoint.host.clone(),
            Arc::new(Marking(module)),
            Arc::new(HealthLiveness(f.health.clone())),
        );
        let (_, reply) = endpoint
            .exchange(&endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
            .await;
        assert!(
            reply["session_token"].as_str().is_some(),
            "{module}: {reply}"
        );
        let record = f
            .endpoint
            .runner
            .session(&reference("pi-one"))
            .unwrap()
            .unwrap();
        assert!(
            record
                .senders
                .iter()
                .any(|s| s.module == module && s.yields),
            "no yields grant for {module} in {:?}",
            record.senders
        );
    }
}

/// The runner's newest transcript page for the session, or its refusal, for a failure
/// message.
async fn runner_read(runner: &crate::runner::Runner, core: &crate::runner::Binding) -> String {
    let body = serde_json::to_vec(&json!({"method": "session.read", "params": {}})).unwrap();
    match runner.dispatch(core, &body).await {
        Ok(reply) => reply,
        Err(refusal) => format!("{refusal:?}"),
    }
}

use std::io::{BufRead, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

// Own the fixture children as soon as they start. An attach timeout happens before a
// RealPi can be returned, but the model service and the holder still inherit test I/O.
struct RealPiChildren {
    mock: std::process::Child,
    holder: Option<(
        thalamus_holder::client::HolderChild,
        thalamus_holder::record::HolderRecord,
    )>,
}

impl RealPiChildren {
    fn stop_holder(&mut self) -> Option<thalamus_holder::record::HolderRecord> {
        let (mut child, record) = self.holder.take()?;
        let _ = child.kill();
        let _ = child.wait();
        Some(record)
    }
}

impl Drop for RealPiChildren {
    fn drop(&mut self) {
        let holder = self.stop_holder();
        let _ = self.mock.kill();
        let _ = self.mock.wait();
        if let Some(record) = holder {
            // After its owner exits, the keeper still has to stop the host and leave.
            let deadline = Instant::now() + Duration::from_secs(10);
            while thalamus_holder::record::absence(&record)
                != thalamus_holder::record::Absence::Gone
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

/// A real Pi in head mode, with this repository's extension, attached to a fixture's
/// endpoint and talking to a loopback stand-in for the model service
/// (probes/pi/mock_provider.py). The test holds Pi's RPC pipe as the hosted-heads
/// supervisor does for a Pi it starts, and gives Pi a launch token the same way.
/// `PI_BIN` names the pinned `pi` binary.
pub(crate) struct RealPi {
    children: RealPiChildren,
    /// Pi's RPC pipe, through which the module reads Pi's run state and stops turns.
    pub(crate) rpc: Arc<crate::pi_hosted::rpc::PiRpc>,
    /// Every record Pi writes, as the pipe reads it.
    pub(crate) rx: mpsc::Receiver<Value>,
    /// Pi's events read so far, in order.
    pub(crate) events: Vec<Value>,
    /// The stand-in model service's port.
    pub(crate) port: u16,
    /// Pi's own session id.
    pub(crate) session: String,
    /// Pi's home, agent and session folders.
    root: tempfile::TempDir,
    host: std::sync::Weak<PiHeadHost>,
    launch_hash: String,
    _attached: Arc<thalamus_holder::attached::Attached>,
    _secrets: crate::module_secrets::Secrets,
}

impl RealPi {
    pub(crate) async fn stop(&mut self) {
        if let Some(record) = self.children.stop_holder() {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while thalamus_holder::record::absence(&record)
                != thalamus_holder::record::Absence::Gone
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the stopped Pi is not proven gone"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        if let Some(host) = self.host.upgrade() {
            host.release_pi_hashed(&self.launch_hash);
        }
    }
}

/// The model requests the stand-in service has captured, oldest first.
pub(crate) fn captures(port: u16) -> Vec<Value> {
    let body = std::process::Command::new("curl")
        .args(["-s", &format!("http://127.0.0.1:{port}/")])
        .output()
        .unwrap()
        .stdout;
    serde_json::from_slice::<Value>(&body).unwrap()["captures"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// Lets the stand-in model service's `HOLD_TURN` reply that is holding its second piece
/// go on, or the next one to reach its hold.
pub(crate) fn release_held_reply(port: u16) {
    let status = std::process::Command::new("curl")
        .args([
            "-s",
            "-X",
            "POST",
            &format!("http://127.0.0.1:{port}/release"),
        ])
        .status()
        .unwrap();
    assert!(
        status.success(),
        "the stand-in model refused the release: {status}"
    );
}

// Reads Pi's events until one from `from` on matches, and returns its index.
fn wait(
    events: &mut Vec<Value>,
    rx: &mpsc::Receiver<Value>,
    predicate: impl Fn(&Value) -> bool,
    what: &str,
    from: usize,
) -> usize {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(index) = events.iter().skip(from).position(&predicate) {
            return from + index;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(event) => {
                if event["type"] == "extension_error" {
                    eprintln!("pi head test: extension error {event}");
                }
                events.push(event)
            }
            Err(_) => panic!("timed out waiting for {what}; events: {events:?}"),
        }
    }
}

thread_local! {
    /// Overrides [`record_steps`] for the rig the test on this thread starts next:
    /// `Some(true)` records every request (so the extension renders each in full) even
    /// without `THALAMUS_STEP_RECORDS_DIR`, into the rig's own folder then; `Some(false)`
    /// records nothing.
    static RECORDING: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// With `THALAMUS_STEP_RECORDS_DIR` set, have the rig's extension record every model
/// request's render under `<that folder>/<test name>/`: the request as the extension was
/// handed it, the module's answer, the entries it read and the messages it answered (the
/// extension's `head/record.ts`). The extension's tests replay those records. The switch
/// is the file the extension reads in `THALAMUS_PI_RECORD_SWITCH_DIR`, in `root`.
/// [`RECORDING`] overrides this for one rig.
fn record_steps(root: &Path) {
    let out = match (
        RECORDING.with(std::cell::Cell::get),
        std::env::var_os("THALAMUS_STEP_RECORDS_DIR"),
    ) {
        (Some(false), _) | (None, None) => return,
        (_, Some(out)) => std::path::PathBuf::from(out),
        (Some(true), None) => root.join("records"),
    };
    // A test's thread is named after the test.
    let thread = std::thread::current();
    let label = thread
        .name()
        .and_then(|name| name.rsplit("::").next())
        .unwrap_or("real-pi")
        .replace('_', "-");
    let switch = json!({"until_ms": u64::MAX / 2, "dir": Path::new(&out).join(label)});
    std::fs::write(root.join("thalamus-step-records.json"), switch.to_string()).unwrap();
}

/// Starts the stand-in model service and a real Pi with this repository's extension,
/// and waits until the extension has attached Pi's session to `f`'s endpoint.
pub(crate) async fn start_real_pi(f: &Fixture) -> RealPi {
    start_real_pi_with(f, &[]).await
}

/// [`start_real_pi`], with `extra` added to Pi's arguments, such as `--fork <file>` to
/// start from a copy of another session's history.
async fn start_real_pi_with(f: &Fixture, extra: &[std::ffi::OsString]) -> RealPi {
    start_real_pi_in(f, extra, None).await
}

/// [`start_real_pi_with`], with Pi run in `cwd` when one is named, such as the folder a
/// session file it resumes was started in.
async fn start_real_pi_in(f: &Fixture, extra: &[std::ffi::OsString], cwd: Option<&Path>) -> RealPi {
    start_real_pi_on(f, extra, cwd, ("probe", "probe")).await
}

pub(crate) fn pi_python() -> Command {
    #[cfg(unix)]
    let python = "python3";
    #[cfg(windows)]
    let python = "python";
    Command::new(python)
}

#[cfg(windows)]
pub(crate) fn windows_pi_command(node: &Path, pi: &Path, home: &Path, temp: &Path) -> Command {
    let mut command = Command::new(std::fs::canonicalize(node).expect("node.exe"));
    command
        .arg(std::fs::canonicalize(pi).expect("Pi npm CLI entry"))
        .env_clear()
        .env("USERPROFILE", home)
        .env("TMP", temp)
        .env("TEMP", temp);
    if let Some(system_root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", system_root);
    }
    command
}

/// [`start_real_pi_in`], with Pi on `model` (provider, id): `probe`'s models answer over
/// OpenAI completions, and `claude`'s, Claude model ids, over Anthropic Messages, where
/// the stand-in writes signed reasoning.
async fn start_real_pi_on(
    f: &Fixture,
    extra: &[std::ffi::OsString],
    cwd: Option<&Path>,
    model: (&str, &str),
) -> RealPi {
    start_real_pi_capturing(f, extra, cwd, model, false).await
}

async fn start_real_pi_capturing(
    f: &Fixture,
    extra: &[std::ffi::OsString],
    cwd: Option<&Path>,
    model: (&str, &str),
    raw: bool,
) -> RealPi {
    start_real_pi_configured(f, extra, cwd, model, raw, |_| {}).await
}

async fn start_real_pi_configured(
    f: &Fixture,
    extra: &[std::ffi::OsString],
    cwd: Option<&Path>,
    model: (&str, &str),
    raw: bool,
    configure: impl FnOnce(&mut Value),
) -> RealPi {
    let pi = std::env::var("PI_BIN").expect("PI_BIN names the pi binary");
    start_real_pi_binary(f, Path::new(&pi), extra, cwd, model, raw, configure).await
}

async fn start_real_pi_binary(
    f: &Fixture,
    pi: &Path,
    extra: &[std::ffi::OsString],
    cwd: Option<&Path>,
    model: (&str, &str),
    raw: bool,
    configure: impl FnOnce(&mut Value),
) -> RealPi {
    // The module's warnings, such as a refused Pi request, print with the test output.
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .try_init();
    let root = tempfile::tempdir().unwrap();
    record_steps(root.path());

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut mock = pi_python();
    mock.arg(repo.join("probes/pi/mock_provider.py"));
    if raw {
        mock.env("THALAMUS_PROBE_RAW_MODEL_REQUESTS", "1");
    }
    let mock = mock.stdout(Stdio::piped()).spawn().unwrap();
    let mut children = RealPiChildren { mock, holder: None };
    let mut port = String::new();
    std::io::BufReader::new(children.mock.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    let port: u16 = port.trim().parse().unwrap();
    eprintln!("pi head test: mock up");

    for name in ["home", "agent", "work", "tmp"] {
        std::fs::create_dir(root.path().join(name)).unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(root.path().join("sessions"))
            .unwrap();
    }
    #[cfg(windows)]
    broca_owner_only::create_dir(root.path().join("sessions")).unwrap();
    let agent = root.path().join("agent");
    let mut models = json!({"providers": {"probe": {
        "baseUrl": format!("http://127.0.0.1:{port}/v1"), "api": "openai-completions",
        "apiKey": "probe-key",
        "models": [{"id": "probe", "name": "probe", "contextWindow": 32768, "maxTokens": 1024,
            "input": ["text", "image"], "reasoning": false},
            // A second model, so a test can start a run on another route.
            {"id": "probe-b", "name": "probe-b", "contextWindow": 32768, "maxTokens": 1024,
            "input": ["text"], "reasoning": false},
            // A model that thinks, so a test can change the thinking level a head
            // runs at on the same route.
            {"id": "probe-think", "name": "probe-think", "contextWindow": 32768,
            "maxTokens": 1024, "input": ["text"], "reasoning": true}],
    }, "claude": {
        "baseUrl": format!("http://127.0.0.1:{port}"), "api": "anthropic-messages",
        "apiKey": "probe-key",
        "models": [{"id": "claude-opus-5-5", "name": "Opus 5.5", "contextWindow": 32768,
            "maxTokens": 1024, "input": ["text"], "reasoning": true}],
    }}});
    configure(&mut models);
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"defaultProvider": model.0, "defaultModel": model.1, "cacheWarming": "off",
            "compaction": {"enabled": false}, "retry": {"enabled": false}, "steeringMode": "all"})
        .to_string(),
    )
    .unwrap();
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    #[cfg(unix)]
    let mut command = Command::new(pi);
    #[cfg(unix)]
    command.env_clear();
    #[cfg(windows)]
    let mut command = {
        let node = std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
            .map(|dir| dir.join("node.exe"))
            .find(|exe| exe.is_file())
            .expect("node.exe on PATH");
        windows_pi_command(
            &node,
            pi,
            &root.path().join("home"),
            &root.path().join("tmp"),
        )
    };
    command
        .args(["--mode", "rpc", "--session-dir"])
        .arg(root.path().join("sessions"))
        .args(extra)
        .args(["--no-extensions", "--extension"])
        .arg(repo.join("pi-extension/thalamus/index.ts"))
        .args([
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--no-mcp",
            "--no-approve",
            "--offline",
            "--provider",
            model.0,
            "--model",
            model.1,
        ])
        .current_dir(cwd.map_or_else(|| root.path().join("work"), Path::to_path_buf))
        .env("PATH", std::env::var("PATH").unwrap())
        .env("HOME", root.path().join("home"))
        .env("TMPDIR", root.path().join("tmp"))
        .env("LANG", "C.UTF-8")
        .env("PI_OFFLINE", "1")
        .env("PI_SKIP_VERSION_CHECK", "1")
        .env("PI_TELEMETRY", "0")
        .env("PI_CODING_AGENT_DIR", &agent)
        .env("THALAMUS_PI_RECORD_SWITCH_DIR", root.path())
        .env(crate::pi_hosted::LAUNCH_ENV, &token)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let hash = crate::pi_head::launch_hash(&token);
    let spec = thalamus_holder::LaunchSpec {
        host_id: "real-pi".into(),
        kind: "pi".into(),
        program: command.get_program().into(),
        args: command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect(),
        env: command
            .get_envs()
            .filter_map(|(key, value)| {
                value.map(|value| {
                    (
                        key.to_string_lossy().into_owned(),
                        value.to_string_lossy().into_owned(),
                    )
                })
            })
            .collect(),
        env_clear: true,
        cwd: command.get_current_dir().map(Path::to_path_buf),
        pi: Some(thalamus_holder::record::PiEntry {
            head: "real-pi".into(),
            session_file: PathBuf::new(),
            launch_token_hash: hash.clone(),
        }),
        plugin_link: Some(thalamus_holder::plugin::PluginLink {
            url_variable: "THALAMUS_HOLDER_ENDPOINT".into(),
            token_variable: String::new(),
            token_fd_variable: Some("THALAMUS_HOLDER_TOKEN_FD".into()),
            withhold_token: false,
            model_list: None,
        }),
        rpc: true,
        ..Default::default()
    };
    let secrets = crate::module_secrets::Secrets::stand_in();
    let launched = secrets
        .launch(root.path(), &crate::holder_launch::image().unwrap(), &spec)
        .await
        .unwrap();
    children.holder = Some((launched.child, launched.record.clone()));
    f.endpoint.host.recovering_pi(&hash, PathBuf::new());
    let (sender, events) = tokio::sync::mpsc::unbounded_channel();
    let endpoint = f.endpoint.clone();
    let plugin: thalamus_holder::attached::PluginAnswerer =
        Arc::new(move |path, headers, value| {
            let endpoint = endpoint.clone();
            let hash = hash.clone();
            Box::pin(async move {
                let (status, body) = endpoint
                    .exchange_held_headers(&hash, "real-pi", &path, &headers, value)
                    .await;
                (status.as_u16(), body)
            })
                as std::pin::Pin<Box<dyn std::future::Future<Output = (u16, Value)> + Send>>
        });
    let attached = Arc::new(
        thalamus_holder::attached::Attached::attach(
            &secrets,
            &launched.record,
            1,
            Duration::from_secs(10),
            sender,
            Some(plugin),
            &crate::holder_launch::compat::Compat::default(),
        )
        .await
        .unwrap(),
    );
    eprintln!("pi head test: pi spawned");
    let (broken, _) = tokio::sync::watch::channel(None);
    let rpc = crate::pi_hosted::held_rpc("real-pi", attached.clone(), events, Arc::new(broken));
    let (tx, rx) = mpsc::channel::<Value>();
    rpc.tap(tx);
    // Pi makes its session file itself here, so the launch names none in advance.
    let _attach = f.endpoint.host.host_pi(&token, PathBuf::new(), rpc.clone());
    let mut events: Vec<Value> = Vec::new();
    // Pi answers once it has started, which takes a slow computer longer than any command.
    let state = rpc
        .call(json!({"type": "get_state"}), Duration::from_secs(60))
        .await
        .expect("Pi answers get_state");
    let session = state["sessionId"]
        .as_str()
        .expect("get_state names the session")
        .to_owned();
    // The extension attaches at session start: the module holds the session's credential.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f.endpoint.sessions.lock().unwrap().contains_key(&session) {
        if Instant::now() >= deadline {
            // Pi reports an extension's notices and errors as events on stdout.
            events.extend(rx.try_iter());
            panic!(
                "Pi never attached through its holder; events: {}",
                serde_json::to_string(&events).unwrap()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    RealPi {
        children,
        rpc,
        rx,
        events,
        port,
        session,
        host: Arc::downgrade(&f.endpoint.host),
        launch_hash: crate::pi_head::launch_hash(&token),
        root,
        _attached: attached,
        _secrets: secrets,
    }
}

/// Real Pi in head mode, with this repository's extension, against this module's Pi
/// endpoint and a loopback stand-in for the model service (probes/pi/mock_provider.py).
/// A person-started Pi attaches, gets the plan's system text and tools in place of its
/// own, runs a plan tool through the module, and takes a message the module delivers.
/// Set `PI_BIN` to the pinned `pi` binary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_attaches_runs_plan_tools_and_takes_a_delivery() {
    let f = fixture();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let rpc = pi.rpc.clone();
    let RealPi { rx, events, .. } = &mut pi;
    let captures = || captures(port);
    eprintln!("pi head test: attached");
    let mark = events.len();
    rpc.call(
        json!({"type": "prompt", "message": "TOOL_TURN"}),
        crate::pi_hosted::rpc::COMMAND_DEADLINE,
    )
    .await
    .unwrap();
    wait(
        events,
        rx,
        |e| e["type"] == "agent_settled",
        "the tool turn",
        mark,
    );
    let errors: Vec<_> = events[mark..]
        .iter()
        .filter(|e| e["type"] == "extension_error")
        .collect();
    assert!(errors.is_empty(), "extension errors: {errors:?}");

    let requests = captures();
    eprintln!("pi head test: tool turn settled");
    let first = &requests.first().expect("Pi called the model")["body"];
    let system = first["messages"][0]["content"].to_string();
    assert!(
        system.contains("Frozen Pi system"),
        "the plan's system text didn't replace Pi's: {system}"
    );
    let mut offered: Vec<String> = first["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
        .collect();
    offered.sort();
    assert_eq!(
        offered,
        [
            "ask",
            "bash",
            "browser_use",
            "computer_use",
            "edit",
            "knowhow",
            "read",
            "sidekick"
        ],
        "Pi offered tools other than the plan's"
    );
    let ran: Vec<_> = f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .cloned()
        .collect();
    assert_eq!(
        ran.len(),
        1,
        "the plan tool didn't run in the module: {ran:?}"
    );
    let last = requests.last().unwrap()["body"]["messages"].to_string();
    assert!(
        last.contains("PROBE_TOOL"),
        "the module's tool result never reached the model: {last}"
    );

    // A message the module delivers reaches Pi as a new turn and lands with Pi's entry id.
    let record = f
        .endpoint
        .runner
        .session(&reference(&session))
        .unwrap()
        .expect("runner session");
    eprintln!("pi head test: tool checks passed");
    let mark = events.len();
    let receipt = crate::runner::host::Host::deliver(
        f.endpoint.host.as_ref(),
        &record.key,
        DeliveryRequest {
            delivery_id: DeliveryId("delivered-turn".into()),
            session: SessionId(session.clone()),
            class: thalamus_harness::contract::DeliveryClass::Queue,
            origin: thalamus_harness::contract::DeliveryOrigin::Person,
            text: "DELIVERED_TURN".into(),
            text_sha256: None,
            template: None,
            caller: thalamus_harness::ledger::DeliveryCaller::Core,
            hold_limit: None,
            model: None,
        },
    )
    .await
    .unwrap();
    // An idle Pi is given the message at once, over its RPC pipe.
    assert_eq!(receipt.state, ReceiptState::HandedToHost);
    wait(
        events,
        rx,
        |e| e["type"] == "agent_settled",
        "the delivered turn",
        mark,
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    let landed = loop {
        let receipt = f
            .endpoint
            .host
            .ledger()
            .lock()
            .unwrap()
            .record(&DeliveryId("delivered-turn".into()))
            .unwrap()
            .unwrap();
        if matches!(receipt.state, ReceiptState::Landed { .. }) {
            break receipt;
        }
        assert!(
            Instant::now() < deadline,
            "the delivery never landed: {receipt:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        landed.host_metadata.unwrap().encoding,
        super::PI_ENTRY_ENCODING
    );
    let delivered = captures().last().unwrap()["body"]["messages"].to_string();
    assert!(delivered.contains("DELIVERED_TURN"), "{delivered}");
    eprintln!("pi head test: delivery landed");

    // Core adopts the attached head with the plan it answered at attach, sends a turn
    // through the runner, follows it to its end and reads the transcript.
    let core = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", &session),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let call = |method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let plan: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    // Core's own adopt shape: send_id "adopt:<plan identity>", the attach reply's plan.
    let adopted = call(
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    eprintln!("pi head test: adopted {adopted}");
    assert_eq!(adopted["applied_plan_digest"], json!(identity), "{adopted}");
    // Two readers follow core's turn live: one asks for live ids, one doesn't.
    let mut opted = f
        .endpoint
        .runner
        .subscribe(&core, &json!({"live_ids": true}))
        .await
        .unwrap_or_else(|refusal| panic!("subscribe with live ids refused: {refusal:?}"));
    let mut plain = f
        .endpoint
        .runner
        .subscribe(&core, &json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("subscribe refused: {refusal:?}"));
    let mark = events.len();
    // Core's send shape for a head: send_id, prompt and model, in the default delivery.
    // The stand-in model answers this turn slowly, in two pieces, as a real one does, so
    // the turn's run start, lifecycle and live text spread out the way they do live. It
    // holds the second piece until the test releases it, so the turn is still running
    // when core's steer below reaches Pi, however long the steer takes to get there.
    let sent = call(
        "session.send",
        json!({"send_id": "core-send", "prompt": "CORE_TURN HOLD_TURN",
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    eprintln!("pi head test: sent {sent}");
    // Core's prompt starts with its sender already on its row (runner contract
    // `message_senders`): read the row by `mid` the moment its message_started arrives,
    // before polling for anything else, as a reader acting on it would.
    let mut plain_early: Vec<Value> = Vec::new();
    let prompt_row = {
        let deadline = Instant::now() + Duration::from_secs(20);
        'found: loop {
            let frames = f.endpoint.runner.poll(&mut plain).unwrap();
            for frame in &frames {
                if frame["event"]["type"] != "message_started" {
                    continue;
                }
                let mid = frame["event"]["mid"].as_str().unwrap().to_owned();
                let row = call(
                    "session.history",
                    json!({"from_mid": mid, "limit": 1, "form": "display"}),
                )
                .await;
                // The turn handed to Pi directly above (DELIVERED_TURN) has no sender, and
                // under load its start can still arrive on this new subscription: only
                // core's prompt counts.
                if row["messages"][0]["row"]["role"] == "user"
                    && row["messages"][0]["row"]["text"] == "CORE_TURN HOLD_TURN"
                {
                    plain_early.extend(frames.iter().cloned());
                    break 'found row;
                }
            }
            plain_early.extend(frames);
            assert!(
                Instant::now() < deadline,
                "core's prompt never started: {plain_early:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    assert_eq!(
        prompt_row["messages"][0]["row"]["sender"], "prefrontal-core",
        "core's prompt started before its row named its sender: {prompt_row}"
    );
    eprintln!("pi head test: core's prompt row at message_started {prompt_row}");
    // Core steers its running turn: the steer joins that run, and Pi answers it within
    // the same run (runner contract `steer`).
    let steered = call(
        "session.send",
        json!({"send_id": "core-steer", "prompt": "STEER_TURN", "delivery": ["steer"]}),
    )
    .await;
    eprintln!("pi head test: steered {steered}");
    // A steer joins only a turn that is still running: one that reaches Pi after the
    // turn has ended returns to the queue for core's next turn. So the reply is held
    // until Pi has queued the steer in this turn, and only then let finish.
    wait(
        events,
        rx,
        |e| {
            e["type"] == "queue_update"
                && e["steering"].as_array().is_some_and(|queued| {
                    queued
                        .iter()
                        .any(|text| text.as_str().is_some_and(|t| t.contains("STEER_TURN")))
                })
        },
        "Pi to queue core's steer in the running turn",
        mark,
    );
    release_held_reply(port);
    wait(
        events,
        rx,
        |e| e["type"] == "agent_settled",
        "core's turn",
        mark,
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let run = loop {
        let status = call("send.status", json!({"send_id": "core-send"})).await;
        if let Some(run) = status["run_id"].as_str() {
            let run_status = call("run.status", json!({"run_id": run})).await;
            if run_status["state"] != "active" && run_status["state"] != "pending" {
                break run_status;
            }
        }
        if Instant::now() >= deadline {
            let page = runner_read(&f.endpoint.runner, &core).await;
            let host = f
                .endpoint
                .host
                .watch_snapshot(&record.key, &SessionId(session.clone()));
            panic!("core's run never ended: {status}; runner read: {page}; host watch: {host:?}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(run["state"], "completed", "{run}");
    let sent_status = call("send.status", json!({"send_id": "core-send"})).await;
    let steer_status = call("send.status", json!({"send_id": "core-steer"})).await;
    assert_eq!(
        steer_status["run_id"], sent_status["run_id"],
        "the steer didn't join core's run: {steer_status} vs {sent_status}"
    );
    // Pi's own `stopReason` for the turn's last step, normalized (llm-runner §6.6).
    assert_eq!(run["finish"], "stop", "{run}");
    let page = call("session.read", json!({})).await;
    let text = page.to_string();
    for turn in ["TOOL_TURN", "DELIVERED_TURN", "CORE_TURN", "STEER_TURN"] {
        assert!(text.contains(turn), "session.read lacks {turn}: {text}");
    }
    let head = call("session.head", json!({})).await;
    eprintln!("pi head test: head {head}");
    // The apps page the same transcript through session.history, raw and as display rows.
    let read_ids: Vec<Value> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].clone())
        .collect();
    let history = call("session.history", json!({"limit": 200})).await;
    let history_ids: Vec<Value> = history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].clone())
        .collect();
    assert_eq!(
        history_ids, read_ids,
        "session.history and session.read list different entries: {history}"
    );
    let display = call("session.history", json!({"limit": 200, "form": "display"})).await;
    let text = display.to_string();
    for turn in ["TOOL_TURN", "DELIVERED_TURN", "CORE_TURN", "STEER_TURN"] {
        assert!(text.contains(turn), "display rows lack {turn}: {text}");
    }
    let older = call(
        "session.history",
        json!({"before_mid": read_ids.last().unwrap(), "limit": 1}),
    )
    .await;
    assert_eq!(older["messages"].as_array().unwrap().len(), 1, "{older}");
    eprintln!("pi head test: history pages match session.read");

    // Both readers saw the turn's reply stream. The one that asked for live ids got its
    // words under a live id before Pi stored it, then the message_started naming both;
    // the other got the words under the stored id. Every frame is a contract event.
    let reply = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|m| m["message"]["message"]["role"] == "assistant")
        .and_then(|m| m["mid"].as_str())
        .expect("the turn's reply")
        .to_owned();
    let follow = |subscription: &mut crate::runner::Subscription| {
        let mut frames: Vec<Value> = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            frames.extend(f.endpoint.runner.poll(subscription).unwrap());
            if frames.iter().any(|frame| {
                frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == reply
            }) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        for frame in &frames {
            if let Some(event) = frame.get("event") {
                cortexkit_role_llm_runner::live::LiveEvent::decode_strict(event)
                    .unwrap_or_else(|error| panic!("{error:?}: {frame}"));
            }
        }
        frames
    };
    let opted_frames = follow(&mut opted);
    // The frames read while waiting for core's prompt come first.
    let mut plain_frames = plain_early;
    plain_frames.extend(follow(&mut plain));
    let position = |frames: &[Value], test: &dyn Fn(&Value) -> bool| {
        frames.iter().position(|frame| test(&frame["event"]))
    };
    let started = position(&opted_frames, &|e| {
        e["type"] == "message_started" && e["mid"] == reply
    })
    .unwrap_or_else(|| panic!("no message_started for the reply: {opted_frames:?}"));
    let live_id = opted_frames[started]["event"]["live_id"]
        .as_str()
        .unwrap_or_else(|| panic!("the reply's message_started names no live id: {opted_frames:?}"))
        .to_owned();
    // A read of the stored reply still names the id its words came under.
    let facts = call(
        "session.read",
        json!({"include_display_facts": true, "limit": 200}),
    )
    .await;
    let stored = facts["messages"].as_array().unwrap();
    let stored = stored.iter().find(|message| message["mid"] == *reply);
    assert_eq!(stored.unwrap()["live_id"], *live_id, "{facts}");
    let history = call("session.history", json!({"limit": 200, "form": "display"})).await;
    let shown = history["messages"].as_array().unwrap();
    let shown = shown.iter().find(|entry| entry["mid"] == *reply).unwrap();
    assert_eq!(shown["row"]["live_id"], *live_id, "{history}");
    if let Some(folder) = std::env::var_os("THALAMUS_RECORD_READ_NAMES") {
        let folder = std::path::Path::new(&folder);
        std::fs::create_dir_all(folder).unwrap();
        let sample = json!({"message_started": opted_frames[started], "session_read_message": stored,
            "session_history_message": shown});
        let text = serde_json::to_string_pretty(&sample).unwrap() + "\n";
        std::fs::write(folder.join("pi-live-name.json"), text).unwrap();
    }
    let first_words = position(&opted_frames, &|e| {
        e["type"] == "text_delta" && e["live_id"] == live_id.as_str()
    })
    .unwrap_or_else(|| panic!("no live text under {live_id}: {opted_frames:?}"));
    assert!(
        first_words < started,
        "the words came after their message_started: {opted_frames:?}"
    );
    assert!(
        plain_frames
            .iter()
            .all(|frame| frame["event"].get("live_id").is_none()),
        "a reader that didn't ask got a live id: {plain_frames:?}"
    );
    let plain_words: String = plain_frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "text_delta" && frame["event"]["mid"] == reply)
        .filter_map(|frame| frame["event"]["delta"].as_str())
        .collect();
    assert!(plain_words.contains("PROBE_DONE"), "{plain_frames:?}");
    // The reply's lifecycle comes before its run's end, and controls keep their durable
    // order however the live text is placed among them.
    for frames in [&opted_frames, &plain_frames] {
        let reply_end = position(frames, &|e| {
            e["type"] == "message_finished" && e["mid"] == reply
        })
        .unwrap_or_else(|| panic!("no message_finished for the reply: {frames:?}"));
        // The delivered turn's run may end after the readers subscribed; core's run is
        // the last to end.
        let run_end = frames
            .iter()
            .rposition(|frame| frame["event"]["type"] == "run_finished")
            .unwrap_or_else(|| panic!("no run_finished: {frames:?}"));
        assert!(
            reply_end < run_end,
            "the run ended before its reply: {frames:?}"
        );
        // Core's run starts when its prompt lands, before the reply streams.
        let run_start = frames
            .iter()
            .rposition(|frame| frame["event"]["type"] == "run_started")
            .unwrap_or_else(|| panic!("no run_started: {frames:?}"));
        let reply_start = position(frames, &|e| {
            e["type"] == "message_started" && e["mid"] == reply
        })
        .unwrap();
        // The reply's own words: the words of DELIVERED_TURN's reply, handed to Pi
        // before these readers subscribed, can still arrive on them under load.
        let first_text = position(frames, &|e| {
            e["type"] == "text_delta" && (e["mid"] == reply || e["live_id"] == live_id.as_str())
        })
        .unwrap_or(reply_start);
        assert!(
            run_start < reply_start.min(first_text),
            "the run started after its reply streamed: {frames:?}"
        );
        let cursors: Vec<(u64, u64)> = frames
            .iter()
            .filter_map(|frame| {
                Some((
                    frame["cursor"]["wal_seq"].as_u64()?,
                    frame["cursor"]["sub_index"].as_u64()?,
                ))
            })
            .collect();
        assert!(
            cursors.windows(2).all(|pair| pair[0] < pair[1]),
            "cursors went back: {frames:?}"
        );
    }
    eprintln!("pi head test: live text streamed under a live id and moved to {reply}");

    // A sample page set for app readers, written when a folder is named for it.
    if let Ok(out) = std::env::var("THALAMUS_PI_PAGES_OUT") {
        let out = std::path::Path::new(&out);
        std::fs::create_dir_all(out).unwrap();
        let facts = call("session.read", json!({"include_display_facts": true})).await;
        for (name, value) in [
            ("01-session-read.json", &page),
            ("02-session-read-display-facts.json", &facts),
            ("03-session-head.json", &head),
            ("04-session-history.json", &history),
            ("05-session-history-display.json", &display),
            ("06-session-history-before.json", &older),
            ("07-subscribe-live-ids.json", &json!(opted_frames)),
            ("08-subscribe-plain.json", &json!(plain_frames)),
        ] {
            std::fs::write(out.join(name), serde_json::to_vec_pretty(value).unwrap()).unwrap();
        }
    }
}

/// Tool providers as the fake serves them, except that the catalog entry of tool `tool`
/// declares `schema` as its input schema. The fake gives every tool an empty schema, and
/// a test of how a tool call's arguments are checked needs one with required arguments.
struct WithSchema {
    inner: fakes::ProviderHandle,
    tool: &'static str,
    schema: Value,
}

#[async_trait]
impl crate::native_tools::Provider for WithSchema {
    async fn modules(&self) -> Result<Vec<String>, crate::native_tools::Outcome> {
        crate::native_tools::Provider::modules(&self.inner).await
    }
    async fn system_text_default_modules(
        &self,
    ) -> Result<Vec<String>, crate::native_tools::Outcome> {
        crate::native_tools::Provider::system_text_default_modules(&self.inner).await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<crate::native_tools::OpenedRoute, crate::native_tools::Outcome> {
        let opened =
            crate::native_tools::Provider::open(&self.inner, module_id, bind, scope).await?;
        Ok(crate::native_tools::OpenedRoute {
            route: Arc::new(SchemaRoute {
                inner: opened.route,
                tool: self.tool,
                schema: self.schema.clone(),
            }),
            pushes: opened.pushes,
        })
    }
}

/// A route of [`WithSchema`]: every answer that lists tools gives `tool` its `schema`.
struct SchemaRoute {
    inner: Arc<dyn crate::native_tools::Route>,
    tool: &'static str,
    schema: Value,
}

#[async_trait]
impl crate::native_tools::Route for SchemaRoute {
    async fn request(
        &self,
        body: Value,
        timeout: Duration,
    ) -> Result<Value, crate::native_tools::Outcome> {
        let mut answer = self.inner.request(body, timeout).await?;
        if let Some(tools) = answer.get_mut("tools").and_then(Value::as_array_mut) {
            for tool in tools.iter_mut().filter(|tool| tool["name"] == self.tool) {
                tool["input_schema"] = self.schema.clone();
            }
        }
        Ok(answer)
    }
    async fn close(&self) {
        self.inner.close().await
    }
    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// Prompts Pi with `message` over its RPC pipe and waits for the turn it starts to settle,
/// with no extension error on the way.
async fn rpc_turn(pi: &mut RealPi, message: &str) {
    let mark = pi.events.len();
    pi.rpc
        .call(
            json!({"type": "prompt", "message": message}),
            crate::pi_hosted::rpc::COMMAND_DEADLINE,
        )
        .await
        .unwrap();
    let RealPi { rx, events, .. } = pi;
    wait(events, rx, |e| e["type"] == "agent_settled", message, mark);
    let errors: Vec<_> = events[mark..]
        .iter()
        .filter(|e| e["type"] == "extension_error")
        .collect();
    assert!(
        errors.is_empty(),
        "extension errors in {message}: {errors:?}"
    );
}

/// The text of the last tool result in the newest model request the stand-in model
/// service captured: what the model read as that call's result.
fn last_tool_result(port: u16) -> String {
    let requests = captures(port);
    let messages = requests.last().expect("Pi called the model")["body"]["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let content = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "tool")
        .unwrap_or_else(|| panic!("no tool result reached the model: {messages:?}"))["content"]
        .clone();
    match content {
        Value::String(text) => text,
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect(),
        other => other.to_string(),
    }
}

/// Real Pi validates a tool call against a coerced copy of its arguments and runs the
/// tool on that copy: a `null` the model sends for a required string would reach the
/// provider as the string "null". The extension checks a plan tool's arguments as the
/// model wrote them first, as OpenCode 2 does. A call with `null` for the plan's `bash`
/// tool's required `command` never reaches the provider, the model reads Pi's validation
/// failure as the call's result, and the next turn runs as usual: its valid call reaches
/// the provider with exactly the arguments the model wrote, the optional `timeout` it
/// left out still absent.
/// Set `PI_BIN` to the pinned `pi` binary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_runs_plan_tools_only_on_the_arguments_the_model_wrote() {
    let schema = json!({"type": "object", "required": ["command"], "properties": {
        "command": {"type": "string"}, "timeout": {"type": "integer"}}});
    let f = fixture_with(move |handle| {
        Arc::new(WithSchema {
            inner: handle,
            tool: "bash",
            schema,
        })
    });
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let bash_calls = || -> Vec<Value> {
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body["arguments"].clone())
            .collect()
    };
    let mut pi = start_real_pi(&f).await;

    // The stand-in model calls `bash` with `{"command": null}`.
    rpc_turn(&mut pi, "TOOL_TURN NULL_ARG").await;
    assert_eq!(
        bash_calls(),
        Vec::<Value>::new(),
        "the provider ran a call whose arguments Pi coerced"
    );
    let refused = last_tool_result(pi.port);
    assert!(
        refused.contains(
            "Validation failed for tool \"bash\":\n  - command: expected string, got null\n\n\
             Received arguments:\n{\n  \"command\": null\n}"
        ),
        "the model didn't read why its call failed: {refused}"
    );

    // The next turn's call is valid, and runs on exactly what the model wrote.
    rpc_turn(&mut pi, "TOOL_TURN").await;
    assert_eq!(
        bash_calls(),
        vec![json!({"command": "printf PROBE_TOOL"})],
        "the provider didn't get the model's arguments as written"
    );
    let result = last_tool_result(pi.port);
    assert!(
        result.contains("PROBE_TOOL"),
        "the provider's result didn't reach the model: {result}"
    );
}
/// An auth plugin in Pi reaches routing through `/pi/routing`, bound to the attached
/// session. With no run active there is nothing to admit an account for, so the answer
/// is a null choice and routing is never asked: the plugin keeps its own choice.
#[tokio::test]
async fn routing_is_relayed_for_the_attached_session_only_while_a_run_is_active() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let fake = crate::routing::tests::Fake::new();
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let mut request = payload("pi-one");
    request["op"] = json!("account_for");
    request["provider"] = json!("anthropic");
    request["model"] = json!("claude-opus-5-5");
    let (status, reply) = f
        .endpoint
        .exchange(&token, shim_v4::PI_ROUTING, request.clone())
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["choice"], Value::Null, "{reply}");
    assert!(
        fake.calls.lock().unwrap().is_empty(),
        "routing was asked with no run active"
    );
    // Another session's credential can't use this session's route.
    let other = open(&f, "pi-two").await;
    let other_token = other["session_token"].as_str().unwrap().to_owned();
    let (status, _) = f
        .endpoint
        .exchange(&other_token, shim_v4::PI_ROUTING, request)
        .await;
    assert_ne!(status, StatusCode::OK);
}

#[tokio::test]
async fn routing_unused_releases_the_choice_on_the_pi_route() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let token = opened["session_token"].as_str().unwrap();
    let fake = crate::routing::tests::Fake::new();
    let relay = crate::routing::Relay::new(fake.clone());
    f.endpoint.runner.set_routing(relay.clone());
    relay
        .account_for(
            &reference("pi-one"),
            "run-1",
            "test",
            "pi-model",
            None,
            || 100,
        )
        .await;
    let started = fake.observations(1).await;
    let mut request = payload("pi-one");
    request["op"] = json!("unused");
    request["ask"] = started[0]["admission_id"].clone();
    let (status, reply) = f
        .endpoint
        .exchange(token, shim_v4::PI_ROUTING, request)
        .await;
    assert_eq!((status, reply), (StatusCode::OK, json!({})));
    let observed = fake.observations(2).await;
    assert_eq!(observed[1]["admission_id"], started[0]["admission_id"]);
    assert_eq!(observed[1]["kind"], "run_finished");
    assert_eq!(observed[1]["terminal_reason"], "not_sent");
}

/// The plugin's own waiting flag reaches a continuation through Pi's endpoint.
#[tokio::test]
async fn a_continuation_through_pis_endpoint_waits_for_a_saved_reset() {
    use crate::opencode2::endpoint::continuation_bridge_test;

    let f = fixture();
    let core = adopted_head(&f, "pi-one").await;
    let fake = continuation_bridge_test::saved_reset_router();
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id": "saved-reset", "prompt": "synthetic prompt"}),
    )
    .await
    .unwrap();
    given_to_pi(&f, 1).await;
    let token = f
        .endpoint
        .sessions
        .lock()
        .unwrap()
        .get("pi-one")
        .unwrap()
        .clone();
    let mut ask = payload("pi-one");
    ask["op"] = json!("account_for");
    ask["provider"] = json!("test");
    ask["model"] = json!("pi-model");
    continuation_bridge_test::waits_for_a_saved_reset(&fake, ask, async |mut body: Value| {
        // The bridge sends each question as a request of its own, also a repeated one.
        body["request_id"] = payload("pi-one")["request_id"].clone();
        let (status, reply) = f.endpoint.exchange(&token, shim_v4::PI_ROUTING, body).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        reply
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Node with TypeScript support to run the Pi bridge"]
async fn routing_bridge_proof_reaches_the_pi_continuation() {
    use crate::opencode2::endpoint::continuation_bridge_test;

    let f = fixture();
    let core = adopted_head(&f, "pi-one").await;
    let (fake, [first, next], expected) =
        continuation_bridge_test::proof_calls("pi", "pi-one", "test", "pi-model", "seven_day");
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id":"routing-proof", "prompt":"synthetic prompt",
        }),
    )
    .await
    .unwrap();
    given_to_pi(&f, 1).await;
    let token = f
        .endpoint
        .sessions
        .lock()
        .unwrap()
        .get("pi-one")
        .unwrap()
        .clone();
    let envelope = |body: Value| {
        let mut request = payload("pi-one");
        request
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        request
    };
    let (status, first) = f
        .endpoint
        .exchange(&token, shim_v4::PI_ROUTING, envelope(first))
        .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["choice"]["credential_id"], "c");
    let (status, result) = f
        .endpoint
        .exchange(&token, shim_v4::PI_ROUTING, envelope(next))
        .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    continuation_bridge_test::check_proof(&fake, &first, expected).await;
}

#[tokio::test]
async fn head_turn_pi_send_marks_an_unmarked_record_before_its_account_question() {
    let f = fixture();
    let core = adopted_head(&f, "pi-one").await;
    let key = reference("pi-one");
    let record = f.endpoint.runner.session(&key).unwrap().unwrap();
    assert!(
        !record.head_scope,
        "attaching without a daemon stamp must not mark a head"
    );
    assert!(serde_json::to_value(record)
        .unwrap()
        .get("head_scope")
        .is_none());
    let token = f
        .endpoint
        .sessions
        .lock()
        .unwrap()
        .get("pi-one")
        .unwrap()
        .clone();
    let fake = crate::routing::tests::Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id": "head-turn", "prompt": "synthetic prompt"
        }),
    )
    .await
    .unwrap();
    given_to_pi(&f, 1).await;
    assert!(f.endpoint.runner.session(&key).unwrap().unwrap().head_scope);
    let mut request = payload("pi-one");
    request["op"] = json!("account_for");
    request["provider"] = json!("test");
    request["model"] = json!("pi-model");
    let (status, reply) = f
        .endpoint
        .exchange(&token, shim_v4::PI_ROUTING, request)
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply["choice"]["account_id"].is_string(), "{reply}");
    let calls = fake.calls.lock().unwrap();
    let body = &calls
        .iter()
        .find(|(_, method, _)| method == "route.account_for")
        .unwrap()
        .2;
    assert_eq!(body["head_turn"], true, "{body}");
}

#[tokio::test]
async fn head_turn_pi_reattach_preserves_the_existing_scope_mark() {
    let f = fixture();
    let core = adopted_head(&f, "pi-one").await;
    let key = reference("pi-one");
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id": "before-reattach", "prompt": "synthetic prompt"
        }),
    )
    .await
    .unwrap();
    given_to_pi(&f, 1).await;
    assert!(f.endpoint.runner.session(&key).unwrap().unwrap().head_scope);
    open(&f, "pi-one").await;
    assert!(f.endpoint.runner.session(&key).unwrap().unwrap().head_scope);
}

/// A Pi started again resumes its session's last model, and the reattach records it as
/// the session's model; the selection a send without a model runs under stays the model
/// the first attach reported.
#[tokio::test]
async fn a_reattach_records_pis_model_and_keeps_the_selection() {
    let f = fixture();
    open(&f, "pi-one").await;
    let session = |f: &Fixture| {
        f.endpoint
            .runner
            .session(&reference("pi-one"))
            .unwrap()
            .unwrap()
    };
    let selected = |f: &Fixture| {
        let record = session(f);
        let current = record.head_selection.current.as_ref().unwrap();
        (current.provider.clone(), current.model.clone())
    };
    assert_eq!(
        session(&f).frozen["model"],
        json!({"provider":"test","model":"pi-model"})
    );
    assert_eq!(selected(&f), ("test".to_owned(), "pi-model".to_owned()));
    let mut reopen = payload("pi-one");
    reopen["model"] =
        json!({"provider":"test","id":"third-model","context_window":3000,"max_output_tokens":400});
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, reopen)
        .await;
    assert_ne!(reply["accepted"], false, "{reply}");
    assert_eq!(
        session(&f).frozen["model"],
        json!({"provider":"test","model":"third-model"})
    );
    assert_eq!(selected(&f), ("test".to_owned(), "pi-model".to_owned()));
}

#[tokio::test]
async fn pi_model_attach_records_the_fleet_name_without_changing_pis_native_model() {
    for (native, fleet) in [("openai-codex", "openai"), ("anthropic", "anthropic")] {
        let f = fixture();
        let open_as = |id: &str| {
            let mut request = payload("pi-one");
            request["model"] = json!({
                "provider": native, "id": id, "context_window": 3000, "max_output_tokens": 400
            });
            request
        };
        for id in ["first", "resumed"] {
            f.pi.state.lock().unwrap().model = (native.into(), id.into());
            let (_, reply) = f
                .endpoint
                .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_as(id))
                .await;
            assert_ne!(reply["accepted"], false, "{reply}");
            let session = f
                .endpoint
                .runner
                .session(&reference("pi-one"))
                .unwrap()
                .unwrap();
            assert_eq!(
                session.frozen["model"],
                json!({"provider": fleet, "model": id})
            );
            assert_eq!(session.launch.model.unwrap().provider, fleet);
            assert_eq!(session.host_model.unwrap().provider, fleet);
            let choice = session.head_selection.current.unwrap();
            assert_eq!(choice.provider, fleet);
            assert_eq!(choice.model, "first");
            f.pi.rpc.get_state().await.unwrap();
            let ((provider, model), _) = f.endpoint.host.fork_model(&session.key).unwrap();
            assert_eq!((provider.as_str(), model.as_str()), (native, id));
        }
    }
}

#[tokio::test]
async fn a_delivered_user_message_starts_once_its_landing_names_the_sender() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};
    let f = fixture();
    open_on_journal(&f, "pi-one").await;
    let key = reference("pi-one");
    let core = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", "pi-one"),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let call = |method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let plan: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    let mut live = f
        .endpoint
        .runner
        .subscribe(&core, &json!({}))
        .await
        .unwrap();
    call(
        "session.send",
        json!({"send_id": "core-send", "prompt": "hello"}),
    )
    .await;
    given_to_pi(&f, 1).await;

    // The extension reports the message's start and finish ahead of the batch that
    // stores it, as it does: they wait while no delivery names the message's sender.
    let control = |event: Value| json!({"kind": "control", "event": event, "role": "user"});
    f.endpoint
        .runner
        .events(
            &key,
            EventBatch {
                batch: vec![
                    control(json!({"type": "message_started", "mid": "entry-user"})),
                    control(json!({"type": "message_finished", "mid": "entry-user"})),
                ],
                gap: false,
            },
        )
        .await
        .unwrap();
    let lifecycle = |frames: &[Value]| -> Vec<String> {
        frames
            .iter()
            .filter(|frame| frame["event"]["mid"] == "entry-user")
            .filter_map(|frame| frame["event"]["type"].as_str().map(str::to_owned))
            .collect()
    };
    let before = f.endpoint.runner.poll(&mut live).unwrap();
    assert!(
        lifecycle(&before).is_empty(),
        "the message started before its delivery named its sender: {before:?}"
    );

    // Pi stores the message, which the delivery lands as when the module reads the
    // journal; the start goes out now.
    let entry = json!({"type":"message","id":"entry-user","parentId":null,
        "timestamp":"2026-11-01T12:00:00.000Z",
        "message":{"role":"user","content":[{"type":"text","text":"hello"}],"timestamp":1793530800000u64}});
    store_entries(&f, &key, &[entry]).await;
    let after = f.endpoint.runner.poll(&mut live).unwrap();
    assert_eq!(
        lifecycle(&after),
        ["message_started", "message_finished"],
        "{after:?}"
    );
}

/// A Pi head on `f` whose core send `core-send` (prompt `hello`) the module has given
/// to Pi: the delivery is handed, and Pi hasn't stored it yet.
struct Handed {
    /// The session token the extension's requests carry.
    token: String,
    /// The session's runner reference.
    key: String,
    /// Core's binding on the head.
    core: crate::runner::Binding,
    /// The delivery given to Pi.
    delivery: String,
    /// The run the send started.
    run: String,
}

/// Opens `session` on a journal of its own in `f`'s folder, holding only the session
/// header Pi writes for a new session. The module reads every body it serves from that
/// journal, so a test whose entries are read back puts them there first
/// ([`store_entries`]).
async fn open_on_journal(f: &Fixture, session: &str) -> Value {
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let header = json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-07T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    let mut body = payload(session);
    body["session_file"] = json!(file);
    body["launch"] = json!(launch_for_file(f, &file));
    let (status, reply) = Box::pin(
        f.endpoint
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, body),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    reply
}

async fn handed_send(f: &Fixture) -> Handed {
    let opened = open_on_journal(f, "pi-one").await;
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let core = head_binding("pi-one", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let send = json!({"send_id": "core-send", "prompt": "hello"});
    call_as(&runner, &core, "session.send", send.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    let given = given_to_pi(f, 1).await;
    assert_eq!(given, [("prompt".to_owned(), "hello".to_owned())]);
    let sent = went_out(&runner, &core, &send).await;
    let run = sent["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{sent}"))
        .to_owned();
    let delivery = receipts_with(f, "hello")[0].request.delivery_id.0.clone();
    Handed {
        token,
        key: reference("pi-one"),
        core,
        delivery,
        run,
    }
}

/// An extension request on the session `pi-one`: its route's `fields` beside the
/// session's own.
fn report(fields: Value) -> Value {
    let mut body = payload("pi-one");
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    body
}

/// The messages the module gave the session's stand-in Pi, as `(command, text)`, once
/// there are at least `count`.
async fn given_to_pi(f: &Fixture, count: usize) -> Vec<(String, String)> {
    let given = || -> Vec<(String, String)> {
        f.pi.commands
            .lock()
            .unwrap()
            .iter()
            .filter(|command| command["type"] == "prompt" || command["type"] == "steer")
            .map(|command| {
                (
                    command["type"].as_str().unwrap().to_owned(),
                    command["message"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while given().len() < count {
        assert!(tokio::time::Instant::now() < deadline, "{:?}", given());
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    given()
}

/// A Pi journal entry `id` holding `message`, stamped `after_ms` after now, so it was
/// written after the head was hosted.
fn pi_entry(id: &str, after_ms: u64, message: Value) -> Value {
    let at = crate::now().0 + after_ms;
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": crate::runner::store::entry_codec::pi::timestamp(at), "message": message})
}

/// A user entry `id` saying `text`.
fn pi_user(id: &str, after_ms: u64, text: &str) -> Value {
    pi_entry(
        id,
        after_ms,
        json!({"role": "user", "content": [{"type": "text", "text": text}], "timestamp": 1}),
    )
}

/// A finished reply `id`, ending its turn.
fn pi_reply(id: &str, after_ms: u64) -> Value {
    pi_entry(
        id,
        after_ms,
        json!({"role": "assistant", "content": [{"type": "text", "text": "done"}],
            "stopReason": "stop", "provider": "test", "model": "pi-model", "timestamp": 2,
            "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}}),
    )
}

/// The reply Pi stores for a run it stopped before its first model request: aborted, with
/// no text (Pi 1.5.0 pi-agent-core `Agent::handleRunFailure`).
fn pi_aborted(id: &str, after_ms: u64) -> Value {
    pi_entry(
        id,
        after_ms,
        json!({"role": "assistant", "content": [{"type": "text", "text": ""}],
            "stopReason": "aborted", "errorMessage": "Request was aborted",
            "provider": "test", "model": "pi-model", "timestamp": 3,
            "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0}}),
    )
}

#[tokio::test]
async fn pi_a_live_turn_abort_is_host_interrupted() {
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = runner(&f);
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &handed.key, &[pi_user("user", 10, "hello")]).await;
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    f.pi.until_busy(Some(false)).await;
    store_entries(&f, &handed.key, &[pi_aborted("aborted", 20)]).await;
    runner.host_reported(&handed.key).await;
    let end = run_end(&runner, &handed.core, &json!(handed.run)).await;
    assert_eq!(end["state"], "interrupted", "{end}");
    assert_eq!(end["reason"], "host_interrupted", "{end}");
}

/// Pi wrote the reply of a stopped run as aborted: it is left out, and the run ends at once,
/// by Pi's own word about its turn. A read of the journal from the start says the same: the
/// module may have stopped after it left the reply out and before it ended the run.
#[tokio::test]
async fn pi_a_stopped_reply_is_left_out_and_ends_its_run() {
    for left_out_before in [false, true] {
        let f = fixture();
        let handed = handed_send(&f).await;
        let runner = runner(&f);
        f.pi.emit(json!({"type": "agent_start"}));
        f.pi.until_busy(Some(true)).await;
        store_entries(&f, &handed.key, &[pi_user("user", 10, "hello")]).await;
        runner.request_stop_for_test(&handed.key, &handed.run);
        f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
        f.pi.until_busy(Some(false)).await;
        if left_out_before {
            runner
                .exclude_host_message(&handed.key, "aborted")
                .await
                .unwrap();
            f.endpoint.intake.forget(&handed.key);
        }
        store_entries(&f, &handed.key, &[pi_aborted("aborted", 20)]).await;
        runner.host_reported(&handed.key).await;
        let status = call_as(
            &runner,
            &handed.core,
            "run.status",
            json!({"run_id": handed.run}),
        )
        .await
        .unwrap();
        assert_eq!(status["state"], "cancelled", "{left_out_before}: {status}");
        assert!(!runner.message_stored(&handed.key, "aborted").unwrap());
        assert!(runner
            .excluded_host_messages(&handed.key)
            .unwrap()
            .contains("aborted"));
    }
}

/// Entries that come with the stopped reply in one read keep their places: those before it
/// and the next prompt after it. A reply that Pi finished in the moment of the stop, one
/// whose call was handed out, and one the line already held all stay.
#[tokio::test]
async fn pi_only_an_unfinished_reply_of_a_stopped_run_is_left_out() {
    for case in [
        "left out",
        "finished",
        "handed out",
        "held before",
        "not stopped",
    ] {
        let f = fixture();
        let handed = handed_send(&f).await;
        let runner = runner(&f);
        f.pi.emit(json!({"type": "agent_start"}));
        f.pi.until_busy(Some(true)).await;
        store_entries(&f, &handed.key, &[pi_user("user", 10, "hello")]).await;
        if case == "held before" {
            crate::runner::KEEPS_STOPPED_REPLIES
                .lock()
                .unwrap()
                .insert(handed.key.clone());
        }
        if case != "not stopped" {
            runner.request_stop_for_test(&handed.key, &handed.run);
        }
        let mut reply = if case == "finished" {
            pi_reply("reply", 30)
        } else {
            pi_aborted("reply", 30)
        };
        if case == "handed out" {
            reply["message"]["content"] = json!([{"type": "toolCall", "id": "call_1",
                "name": "bash", "arguments": {"command": "true"}}]);
            hand_out(&runner, &handed.key, "reply", "call_1");
        }
        store_entries(&f, &handed.key, &[reply, pi_user("next", 40, "next")]).await;
        if case == "held before" {
            crate::runner::KEEPS_STOPPED_REPLIES
                .lock()
                .unwrap()
                .remove(&handed.key);
            f.endpoint.intake.forget(&handed.key);
            f.endpoint.take_in(&handed.key, false).await.unwrap();
        }
        let left_out = case == "left out";
        assert_eq!(
            runner.message_stored(&handed.key, "reply").unwrap(),
            !left_out,
            "{case}"
        );
        let page = call_as(
            &runner,
            &handed.core,
            "session.read",
            json!({"from_ordinal": 0}),
        )
        .await
        .unwrap();
        let mids: Vec<&str> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap())
            .collect();
        let wanted: &[&str] = if left_out {
            &["user", "next"]
        } else {
            &["user", "reply", "next"]
        };
        assert_eq!(mids, wanted, "{case}: {page}");
    }
}

/// Hand call `call` of reply `mid` to its tool, as the module's lane records it.
fn hand_out(runner: &Runner, key: &str, mid: &str, call: &str) {
    use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
    let session = runner.session(key).unwrap().unwrap().session;
    let call_key = format!("{session}/{mid}/{call}");
    let record = ToolCallRecord {
        tool_route: None,
        call_key: call_key.clone(),
        tool_call_id: call.into(),
        incarnation: "this-instance".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: Some("mutating".into()),
        scope: "{}".into(),
        deadline_at: u64::MAX / 2,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: call_key,
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(runner.record_tool_call(key, &record).unwrap());
}

#[tokio::test]
async fn pi_an_active_run_observation_needs_no_turn_ending_io() {
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = runner(&f);
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &handed.key, &[pi_user("user", 10, "hello")]).await;
    assert_eq!(
        runner.active_run_id(&handed.key).as_deref(),
        Some(handed.run.as_str())
    );
    assert_eq!(runner.turn_ending_io_for_test(&handed.key).await, 0);
}

#[tokio::test]
async fn routed_limits_are_exact_on_the_pi_surface_and_step() {
    use crate::runner::{run_params::RoutedLimits, RunRecord};
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = runner(&f);
    f.pi.emit(json!({"type":"agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &handed.key, &[pi_user("user", 10, "hello")]).await;
    runner
        .store
        .write(&handed.key, |tx| {
            let mut run = tx.run_state::<RunRecord>(&handed.run)?.unwrap();
            run.routed_limits = Some(RoutedLimits {
                context_tokens: None,
                output_tokens: Some(81_000),
            });
            tx.put_run_state(&handed.run, &run)
        })
        .unwrap();
    let surface = pi_route(
        &f,
        &handed.token,
        shim_v4::PI_SURFACE,
        json!({"provider":"probe", "model":"probe"}),
    )
    .await;
    let expected = json!({"max_output_tokens":81_000,"output_exact":true,"final_step":false});
    assert_eq!(surface["limits"], expected, "{surface}");
    assert!(surface["run_start"]["asks"].is_null(), "{surface}");
    assert_eq!(runner.step_asks(&handed.key), None);
    let step = pi_route(&f, &handed.token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    assert_eq!(step["limits"], expected, "{step}");
    assert_eq!(step["asks"]["every_step"], false, "{step}");

    runner.freeze_run_limits(&handed.key, Some(48_000), None);
    let step = pi_route(&f, &handed.token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    assert_eq!(step["limits"]["max_output_tokens"], 48_000, "{step}");
    assert_eq!(step["limits"]["output_exact"], true, "{step}");
    assert_eq!(step["asks"]["every_step"], true, "{step}");
    assert_eq!(runner.step_asks(&handed.key), None);
}

#[tokio::test]
async fn pi_output_limit_continuation_does_not_replace_the_cut_reply() {
    pi_cut_reply_after_continuation(false).await;
    pi_cut_reply_after_continuation(true).await;
}

async fn pi_cut_reply_after_continuation(intake_before_idle: bool) {
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = runner(&f);
    let reference = &handed.key;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let cut = pi_step(
        "cut",
        20,
        "length",
        json!([{"type":"text", "text":"cut reply"}]),
    );
    store_entries(&f, reference, &[pi_user("user", 10, "hello"), cut]).await;
    assert_eq!(
        runner.active_run_id(reference).as_deref(),
        Some(handed.run.as_str())
    );

    let continuation = pi_route(&f, &handed.token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    let reason = crate::runner::run_params::OUTPUT_LIMIT_REACHED;
    assert_eq!(continuation["refused"], reason, "{continuation}");

    // The failed attempt never reached the model and does not belong to the run.
    let mut refused = pi_step("refused", 30, "error", json!([]));
    refused["message"]["errorMessage"] = json!(reason);
    if intake_before_idle {
        store_entries(&f, reference, std::slice::from_ref(&refused)).await;
    }
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(reference).await;
    if !intake_before_idle {
        assert_eq!(
            runner.run_origin(reference, &handed.run).unwrap().1,
            "completed"
        );
        store_entries(&f, reference, &[refused]).await;
    }

    let result = call_as(
        &runner,
        &handed.core,
        "run.result",
        json!({"run_id":handed.run}),
    )
    .await
    .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["finish"], "length", "{result}");
    assert!(result["error"].is_null(), "{result}");
    assert_eq!(result["final_message"]["text"], "cut reply", "{result}");
}

/// The sign-in plugin sends no request while nobody can say whether a spending limit applies,
/// and Pi stores that as a failed reply. The run waits, and the step goes out again under it, so
/// the failed reply is no part of the chat. Left in, it ended the run as soon as the run went on.
#[tokio::test]
async fn the_failed_reply_of_a_step_that_waits_for_the_spending_check_is_left_out() {
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = runner(&f);
    let reference = &handed.key;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, reference, &[pi_user("user", 10, "hello")]).await;
    runner.pause_spend_for_test(reference, &handed.run);

    let mut refused = pi_step("refused", 20, "error", json!([]));
    refused["message"]["errorMessage"] = json!("spend_check_unavailable");
    store_entries(&f, reference, &[refused]).await;
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(reference).await;

    assert!(runner.excluded_host_message(reference, "refused").unwrap());
    let run = json!({"run_id": handed.run});
    let status = call_as(&runner, &handed.core, "run.status", run)
        .await
        .unwrap();
    assert_eq!(status["state"], "paused", "{status}");
    assert_eq!(status["reason"], "spend_check", "{status}");
    let read = call_as(&runner, &handed.core, "session.read", json!({}))
        .await
        .unwrap();
    assert!(
        !read.to_string().contains("spend_check_unavailable"),
        "{read}"
    );
}

/// Pi stores the journal `entries`, each as the child of the journal's newest entry,
/// and the module takes them in from the journal, as it does when a turn ends. A
/// delivery among them lands before the runner stores them.
async fn store_entries(f: &Fixture, key: &str, entries: &[Value]) {
    use crate::runner::store::harness_content::ContentLocator;
    let record = f.endpoint.runner.session(key).unwrap().unwrap();
    let Some(ContentLocator::Pi { file, .. }) = record.content.clone() else {
        panic!("{key} has no journal: open it with open_on_journal");
    };
    let journal = std::fs::read_to_string(&file).unwrap();
    let mut parent: Value = journal
        .lines()
        .last()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["id"].clone())
        .unwrap_or(Value::Null);
    let mut lines = String::new();
    for entry in entries {
        let mut entry = entry.clone();
        entry["parentId"] = parent.clone();
        parent = entry["id"].clone();
        lines.push_str(&format!("{entry}\n"));
    }
    std::fs::write(&file, journal + &lines).unwrap();
    // Each await of store_entries would otherwise reserve space for the journal reader
    // on the test thread's stack.
    Box::pin(f.endpoint.take_in(key, false)).await.unwrap();
}

/// The run each of `mids` belongs to on `key`'s history.
fn runs_of(f: &Fixture, key: &str, mids: &[&str]) -> Vec<Option<String>> {
    let owners = f.endpoint.runner.entry_runs(key);
    mids.iter()
        .map(|mid| {
            owners
                .iter()
                .find(|(stored, _)| stored == mid)
                .unwrap_or_else(|| panic!("{mid} isn't stored: {owners:?}"))
                .1
                .clone()
        })
        .collect()
}

/// A Pi reply `id` written by model step `stop`, holding `content`.
fn pi_step(id: &str, after_ms: u64, stop: &str, content: Value) -> Value {
    pi_entry(
        id,
        after_ms,
        json!({"role": "assistant", "content": content, "stopReason": stop,
            "provider": "test", "model": "pi-model", "timestamp": 2,
            "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}}),
    )
}

/// A `bash` call `id` running `command`, as a Pi reply holds it.
fn pi_call(id: &str, command: &str) -> Value {
    json!({"type": "toolCall", "id": id, "name": "bash", "arguments": {"command": command}})
}

/// The `toolResult` entry `entry` Pi stores for call `id`, answering `text`.
fn pi_tool_result(entry: &str, after_ms: u64, id: &str, text: &str, error: bool) -> Value {
    pi_entry(
        entry,
        after_ms,
        json!({"role": "toolResult", "toolCallId": id, "toolName": "bash",
            "content": [{"type": "text", "text": text}], "isError": error, "timestamp": 3}),
    )
}

/// Every entry `session.read` serves on `core`'s session, by message id.
async fn served_entries(
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
) -> std::collections::BTreeMap<String, Value> {
    let read = call_as(
        runner,
        core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (entry["mid"].as_str().unwrap().to_owned(), entry.clone()))
        .collect()
}

/// A page of a run's calls can need one reply for several of its calls. Read back from
/// Pi's journal, the reply is found for every id it is named by: the body read hands out
/// each message it returns once, so a message is read once however often it is named.
/// Reading it once per name found it gone the second time, which refused the page
/// `served_bytes_changed` as if the host no longer held it.
#[tokio::test]
async fn a_message_named_twice_is_read_back_for_both() {
    let f = fixture();
    let handed = handed_send(&f).await;
    let key = handed.key.clone();
    store_entries(
        &f,
        &key,
        &[
            pi_user("entry-user", 10, "hello"),
            pi_reply("entry-reply", 20),
        ],
    )
    .await;
    let runner = f.endpoint.runner.clone();
    runner.forget_cached_bodies(&key);
    let lineage = runner.session(&key).unwrap().unwrap().lineage;
    let messages = runner
        .messages_by_mid(
            &key,
            &lineage,
            &["entry-reply", "entry-user", "entry-reply"],
        )
        .await
        .unwrap();
    assert_eq!(messages.len(), 2, "{messages:?}");
    for mid in ["entry-user", "entry-reply"] {
        assert_eq!(
            messages[mid].as_ref().map(|message| message["id"].clone()),
            Some(json!(mid)),
            "{messages:?}"
        );
    }
}

/// Core's send that Pi would take for one of its commands goes to Pi with the mark in
/// front, and Pi stores it that way. The entry lands as the send's, and every read serves
/// it as sent, without the mark: from the batch that brought it and read back from Pi's
/// journal alike, so the body matches the digest taken when it arrived.
#[tokio::test]
async fn a_send_pi_would_take_for_a_command_is_served_as_sent() {
    let f = fixture();
    open_on_journal(&f, "pi-one").await;
    let runner = f.endpoint.runner.clone();
    let core = head_binding("pi-one", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let send = json!({"send_id": "core-slash", "prompt": "/compact now"});
    call_as(&runner, &core, "session.send", send.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    let marked = format!("{}/compact now", crate::pi_head::MARK);
    assert_eq!(
        given_to_pi(&f, 1).await,
        [("prompt".to_owned(), marked.clone())]
    );
    let run = went_out(&runner, &core, &send).await["run_id"].clone();
    let key = reference("pi-one");
    store_entries(
        &f,
        &key,
        &[
            pi_user("entry-user", 10, &marked),
            pi_reply("entry-reply", 20),
        ],
    )
    .await;
    assert_eq!(
        runs_of(&f, &key, &["entry-user"]),
        [run.as_str().map(str::to_owned)]
    );
    let text = |entries: &std::collections::BTreeMap<String, Value>| {
        entries["entry-user"]["message"]["message"]["content"][0]["text"].clone()
    };
    assert_eq!(text(&served_entries(&runner, &core).await), "/compact now");
    runner.forget_cached_bodies(&key);
    assert_eq!(text(&served_entries(&runner, &core).await), "/compact now");
}

/// `run.tool_calls` on a Pi head lists every call of the run's stored replies, rebuilt
/// from Pi's journal at each read: in reply order, then block order, each at its reply's
/// ordinal and its position among the reply's calls, under the key `session.read` serves
/// for it. A call whose `toolResult` entry Pi stored is `succeeded`, or `failed` when Pi
/// marked the result an error, with that result's size and ordinal; a call Pi ran with no
/// stored result is `indeterminate`; a call of a reply that stopped for another reason
/// than to use tools never ran, so it is `not_executed` and has no key, even when its
/// model id repeats an earlier call's. A call Pi reports running from a reply not stored
/// yet follows, `indeterminate`, at the ordinal that reply takes once stored, and keeps
/// its place, key and ordinal when it is. A call is dispatched to the module its dispatch
/// record names. Pages follow `next`, and the list and its cursors read the same from a
/// restarted module.
#[tokio::test]
async fn a_pi_runs_tool_calls_are_listed_from_its_replies_and_results() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};
    let f = fixture();
    let handed = handed_send(&f).await;
    let key = handed.key.clone();
    let runner = f.endpoint.runner.clone();
    store_entries(
        &f,
        &key,
        &[
            pi_user("entry-user", 10, "hello"),
            pi_step(
                "entry-a",
                20,
                "toolUse",
                json!([{"type": "text", "text": "running"}, pi_call("call_1", "one"),
                    pi_call("call_2", "two"), pi_call("call_3", "three")]),
            ),
            pi_tool_result("entry-r1", 30, "call_1", "ONE", false),
            pi_tool_result("entry-r2", 40, "call_2", "TWO FAILED", true),
        ],
    )
    .await;
    // The module records where it sends each plan call. `call_2` has no record, as a call
    // of one of Pi's own tools has none.
    for call in [
        "pi-one/entry-a/call_1",
        "pi-one/entry-a/call_3",
        "pi-one/entry-c/call_9",
    ] {
        runner
            .record_call_dispatch(&key, call, "aft", "pin-1")
            .unwrap();
    }
    // Pi runs its next reply's call before that reply is stored.
    let started = json!({"kind": "control", "event": {"type": "tool_started", "mid": "entry-c",
        "tool_call_id": "call_9", "name": "bash", "arguments": {"command": "nine"}}});
    runner
        .events(
            &key,
            EventBatch {
                batch: vec![started],
                gap: false,
            },
        )
        .await
        .unwrap();
    let list = |runner: Arc<crate::runner::Runner>, params: Value| {
        let core = handed.core.clone();
        async move {
            call_as(&runner, &core, "run.tool_calls", params)
                .await
                .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"))
        }
    };
    let size = |text: &str| json!([{"type": "text", "text": text}]).to_string().len();

    let entries = served_entries(&runner, &handed.core).await;
    let ordinal = |mid: &str| entries[mid]["ordinal"].as_u64().unwrap();
    let mut expected = json!([
        {"tool_call_id": "call_1", "call_key": "pi-one/entry-a/call_1", "name": "bash",
         "args": {"command": "one"}, "outcome": "succeeded", "result_bytes": size("ONE"),
         "dispatched_to": "aft", "ordinal": ordinal("entry-a"), "position": 0,
         "result_ordinal": ordinal("entry-r1")},
        {"tool_call_id": "call_2", "call_key": "pi-one/entry-a/call_2", "name": "bash",
         "args": {"command": "two"}, "outcome": "failed", "result_bytes": size("TWO FAILED"),
         "ordinal": ordinal("entry-a"), "position": 1, "result_ordinal": ordinal("entry-r2")},
        {"tool_call_id": "call_3", "call_key": "pi-one/entry-a/call_3", "name": "bash",
         "args": {"command": "three"}, "outcome": "indeterminate", "dispatched_to": "aft",
         "ordinal": ordinal("entry-a"), "position": 2},
        {"tool_call_id": "call_9", "call_key": "pi-one/entry-c/call_9", "name": "bash",
         "args": {"command": "nine"}, "outcome": "indeterminate", "dispatched_to": "aft",
         "ordinal": ordinal("entry-r2") + 1, "position": 0},
    ]);
    // The keys are the ones `session.read` serves for the same calls.
    let served: Vec<&Value> = entries["entry-a"]["tool_calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| &call["call_key"])
        .collect();
    assert_eq!(
        served,
        [
            &expected[0]["call_key"],
            &expected[1]["call_key"],
            &expected[2]["call_key"]
        ],
        "{entries:?}"
    );
    let running = list(runner.clone(), json!({"run_id": handed.run})).await;
    assert_eq!(running["calls"], expected, "{running}");

    // Pi stores the reply and its call's result: the call keeps its place, key and
    // ordinal, and is now `succeeded`. A later reply cut off at its length limit holds a
    // call that never ran, under a model id an earlier call had.
    store_entries(
        &f,
        &key,
        &[
            pi_step("entry-c", 60, "toolUse", json!([pi_call("call_9", "nine")])),
            pi_tool_result("entry-r9", 70, "call_9", "NINE", false),
            pi_step("entry-d", 80, "length", json!([pi_call("call_1", "cut")])),
        ],
    )
    .await;
    let entries = served_entries(&runner, &handed.core).await;
    let ordinal = |mid: &str| entries[mid]["ordinal"].as_u64().unwrap();
    assert_eq!(expected[3]["ordinal"], ordinal("entry-c"));
    expected[3]["outcome"] = json!("succeeded");
    expected[3]["result_bytes"] = json!(size("NINE"));
    expected[3]["result_ordinal"] = json!(ordinal("entry-r9"));
    expected.as_array_mut().unwrap().push(
        json!({"tool_call_id": "call_1", "name": "bash", "args": {"command": "cut"},
            "outcome": "not_executed", "ordinal": ordinal("entry-d"), "position": 0}),
    );
    let whole = list(runner.clone(), json!({"run_id": handed.run})).await;
    assert_eq!(whole["calls"], expected, "{whole}");
    assert!(whole.get("next").is_none(), "{whole}");
    let first = list(runner.clone(), json!({"run_id": handed.run, "limit": 2})).await;
    assert_eq!(
        first["calls"],
        json!(expected.as_array().unwrap()[..2]),
        "{first}"
    );
    let after = first["next"].clone();
    assert!(after.is_string(), "{first}");
    let rest = json!({"run_id": handed.run, "after": after});
    let second = list(runner.clone(), rest.clone()).await;
    assert_eq!(
        second["calls"],
        json!(expected.as_array().unwrap()[2..]),
        "{second}"
    );
    assert!(second.get("next").is_none(), "{second}");

    // A restarted module reads the same list, and takes the cursor handed out before.
    let restarted = restarted(&f);
    restarted.runner.forget_cached_bodies(&key);
    assert_eq!(
        list(restarted.runner.clone(), json!({"run_id": handed.run})).await,
        whole
    );
    assert_eq!(list(restarted.runner.clone(), rest).await, second);
}

/// Pi's extension leaves out the arguments of a call that is too large for one of its events.
/// Nothing is told of that call until the reply that holds it is stored, and then its start
/// has the whole arguments, ahead of its finish. A later call of the reply waits too, or its
/// place among the calls would change.
#[tokio::test]
async fn a_pi_call_too_large_for_an_event_starts_once_its_reply_is_stored() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};
    let f = fixture();
    let handed = handed_send(&f).await;
    let runner = f.endpoint.runner.clone();
    let key = &handed.key;
    store_entries(&f, key, &[pi_user("entry-user", 10, "hello")]).await;
    for call in ["pi-one/entry-a/call_1", "pi-one/entry-a/call_2"] {
        runner
            .record_call_dispatch(key, call, "aft", "pin-1")
            .unwrap();
    }
    let mut follow = runner
        .subscribe(&handed.core, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut told = || {
        let frames = runner.poll(&mut follow).unwrap();
        let events = frames.into_iter().map(|frame| frame["event"].clone());
        events
            .filter(|event| event["tool_call_id"].is_string() || event["type"] == "display_gap")
            .collect::<Vec<_>>()
    };
    let event = |event: Value| EventBatch {
        batch: vec![json!({"kind": "control", "event": event})],
        gap: false,
    };
    let start = json!({"type": "tool_started", "mid": "entry-a", "tool_call_id": "call_1",
        "name": "bash", "arguments": "", "arguments_truncated": true});
    let finish = json!({"type": "tool_finished", "mid": "entry-a", "tool_call_id": "call_1",
        "outcome": "ok", "output_bytes": 3});
    let next = json!({"type": "tool_started", "mid": "entry-a", "tool_call_id": "call_2",
        "name": "bash", "arguments": "{}", "arguments_truncated": false});
    for sent in [start, next, finish] {
        runner.events(key, event(sent)).await.unwrap();
    }
    assert_eq!(told(), Vec::<Value>::new());
    let run = json!({"run_id": handed.run});
    let calls = call_as(&runner, &handed.core, "run.tool_calls", run)
        .await
        .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"));
    assert!(calls.to_string().find("\"args\":\"\"").is_none(), "{calls}");

    let reply = json!([
        pi_call("call_1", "a very long one"),
        pi_call("call_2", "ls")
    ]);
    store_entries(&f, key, &[pi_step("entry-a", 20, "toolUse", reply)]).await;
    let told = told();
    let kinds = told
        .iter()
        .map(|event| (&event["type"], &event["tool_call_id"]));
    let expected = [
        (&json!("tool_started"), &json!("call_1")),
        (&json!("tool_started"), &json!("call_2")),
        (&json!("tool_finished"), &json!("call_1")),
    ];
    assert_eq!(kinds.collect::<Vec<_>>(), expected, "{told:?}");
    assert_eq!(
        told[0]["arguments"], r#"{"command":"a very long one"}"#,
        "{told:?}"
    );
    assert_eq!(told[0]["arguments_truncated"], false, "{told:?}");
}

/// Pi runs a call as soon as it has written the reply, which can be before the runner has read
/// the reply from the journal. The call's start and finish then wait, so that a reader hears of
/// the reply first.
#[tokio::test]
async fn a_pi_call_is_told_after_the_reply_that_holds_it() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};
    for finishes_first in [false, true] {
        let f = fixture();
        let handed = handed_send(&f).await;
        let runner = f.endpoint.runner.clone();
        let key = &handed.key;
        store_entries(&f, key, &[pi_user("entry-user", 10, "hello")]).await;
        let mut follow = runner
            .subscribe(&handed.core, &json!({"from": "live"}))
            .await
            .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
        let mut told = || {
            let frames = runner.poll(&mut follow).unwrap();
            let events = frames.into_iter().map(|frame| frame["event"].clone());
            events
                .filter(|event| event["mid"] == "entry-a")
                .map(|event| event["type"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let send = async |event: Value| {
            let batch = vec![json!({"kind": "control", "event": event})];
            let batch = EventBatch { batch, gap: false };
            runner.events(key, batch).await.unwrap();
        };
        let call = |kind: &str| json!({"type": kind, "mid": "entry-a", "tool_call_id": "call_1"});
        let mut start = call("tool_started");
        start["name"] = json!("bash");
        start["arguments"] = json!(r#"{"command":"ls"}"#);
        let mut finish = call("tool_finished");
        finish["outcome"] = json!("ok");
        finish["output_bytes"] = json!(3);

        send(json!({"type": "message_started", "mid": "entry-a", "role": "assistant"})).await;
        send(json!({"type": "message_finished", "mid": "entry-a", "role": "assistant"})).await;
        send(start).await;
        runner
            .record_call_dispatch(key, "pi-one/entry-a/call_1", "aft", "pin-1")
            .unwrap();
        if finishes_first {
            send(finish.clone()).await;
        }
        assert_eq!(told(), Vec::<String>::new());

        let reply = json!([pi_call("call_1", "ls")]);
        store_entries(&f, key, &[pi_step("entry-a", 20, "toolUse", reply)]).await;
        if !finishes_first {
            assert_eq!(
                told(),
                ["message_started", "message_finished", "tool_started"]
            );
            send(finish).await;
            assert_eq!(told(), ["tool_finished"]);
            continue;
        }
        let order = [
            "message_started",
            "message_finished",
            "tool_started",
            "tool_finished",
        ];
        assert_eq!(told(), order);
    }
}

/// The batch that brings core's delivery's entry lands the delivery before the runner
/// stores it, so the entry and its reply are the send's run, no person's run is started
/// for them, and the send's run ends. The same holds when the entry and its reply come
/// in separate batches.
#[tokio::test]
async fn a_sends_entry_is_the_sends_turn() {
    for split in [false, true] {
        let f = fixture();
        let handed = handed_send(&f).await;
        let key = handed.key.clone();
        let (user, reply) = (
            pi_user("entry-user", 10, "hello"),
            pi_reply("entry-reply", 20),
        );
        if split {
            store_entries(&f, &key, &[user]).await;
            store_entries(&f, &key, &[reply]).await;
        } else {
            store_entries(&f, &key, &[user, reply]).await;
        }
        let send = Some(handed.run.clone());
        assert_eq!(
            runs_of(&f, &key, &["entry-user", "entry-reply"]),
            [send.clone(), send],
            "split {split}"
        );
        let person = f.endpoint.runner.person_run_of(&key, "entry-user");
        assert_eq!(
            f.endpoint.runner.run_origin(&key, &person),
            None,
            "split {split}: the send's entry started a person's run"
        );
        f.pi.until_busy(Some(false)).await;
        f.endpoint.runner.host_reported(&key).await;
        let status = run_end(&f.endpoint.runner, &handed.core, &json!(handed.run)).await;
        assert_eq!(status["state"], "completed", "split {split}: {status}");
    }
}

#[tokio::test]
async fn a_translated_prompt_cannot_land_a_new_delivery_of_the_same_words() {
    let f = fixture();
    let handed = handed_send(&f).await;
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_moved_message(session_ref,mid,written_at) VALUES(?1,'old',10)", [&handed.key])?;
        Ok(())
    }).unwrap();
    assert!(!f
        .endpoint
        .land(&handed.key, "pi-one", vec![pi_user("old", 10, "hello")])
        .unwrap());
    assert!(f
        .endpoint
        .land(&handed.key, "pi-one", vec![pi_user("new", 30, "hello")])
        .unwrap());
    assert!(matches!(
        receipt_of(&f, &handed.delivery).state,
        thalamus_harness::ledger::ReceiptState::Landed { .. }
    ));
}

/// A user message Pi stored that isn't the delivery given to it (one typed into Pi
/// itself) lands nothing: core's delivery lands on its own entry in the same batch, and
/// the typed entry and its reply are a run of their own, with no send. Both runs end.
#[tokio::test]
async fn a_turn_typed_while_a_delivery_is_out_is_a_run_of_its_own() {
    let f = fixture();
    let handed = handed_send(&f).await;
    let key = handed.key.clone();
    let mids = [
        "entry-typed",
        "entry-typed-reply",
        "entry-user",
        "entry-reply",
    ];
    store_entries(
        &f,
        &key,
        &[
            pi_user("entry-typed", 10, "typed by the person"),
            pi_reply("entry-typed-reply", 20),
            pi_user("entry-user", 30, "hello"),
            pi_reply("entry-reply", 40),
        ],
    )
    .await;
    let person = f.endpoint.runner.person_run_of(&key, "entry-typed");
    let (typed, send) = (Some(person.clone()), Some(handed.run.clone()));
    assert_eq!(
        runs_of(&f, &key, &mids),
        [typed.clone(), typed, send.clone(), send]
    );
    assert_eq!(
        f.endpoint
            .runner
            .run_origin(&key, &person)
            .map(|(send, _)| send),
        Some(String::new()),
        "the typed turn's run names a send"
    );
    f.pi.until_busy(Some(false)).await;
    f.endpoint.runner.host_reported(&key).await;
    for run in [&handed.run, &person] {
        let status = run_end(&f.endpoint.runner, &handed.core, &json!(run)).await;
        assert_eq!(status["state"], "completed", "{run}: {status}");
    }
}

/// A person types into Pi while core's delivery is handed to it, and a stop then clears
/// that delivery from Pi's queue unsent. The typed entry waits for no landing: once the
/// delivery is settled unsent it is the person's run, which ends with its reply.
#[tokio::test]
async fn a_turn_typed_while_a_delivery_is_out_gets_its_run_once_the_delivery_is_cleared() {
    use thalamus_harness::contract::DeliveryId;
    use thalamus_harness::ledger::{NotSentReason, ReceiptState};
    let f = fixture();
    let handed = handed_send(&f).await;
    let key = handed.key.clone();
    let mids = ["entry-typed", "entry-typed-reply"];
    store_entries(
        &f,
        &key,
        &[
            pi_user("entry-typed", 10, "typed by the person"),
            pi_reply("entry-typed-reply", 20),
        ],
    )
    .await;
    assert_eq!(runs_of(&f, &key, &mids), [None, None]);

    // What `PiHeadHost::interrupt` records for a delivery its stop cleared.
    f.endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .transition(
            &DeliveryId(handed.delivery.clone()),
            ReceiptState::NotSent {
                reason: NotSentReason::WithdrawnByInterrupt,
            },
            crate::now(),
        )
        .unwrap();
    f.endpoint.runner.host_reported(&key).await;
    let person = f.endpoint.runner.person_run_of(&key, "entry-typed");
    let typed = Some(person.clone());
    assert_eq!(runs_of(&f, &key, &mids), [typed.clone(), typed]);
    assert_eq!(
        f.endpoint
            .runner
            .run_origin(&key, &person)
            .map(|(send, _)| send),
        Some(String::new()),
        "the typed turn's run names a send"
    );
    f.pi.until_busy(Some(false)).await;
    f.endpoint.runner.host_reported(&key).await;
    let status = run_end(&f.endpoint.runner, &handed.core, &json!(person)).await;
    assert_eq!(status["state"], "completed", "{status}");
}
/// The ledger's receipt of delivery `id`.
fn receipt_of(f: &Fixture, id: &str) -> thalamus_harness::ledger::Receipt {
    f.endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .record(&thalamus_harness::contract::DeliveryId(id.into()))
        .unwrap()
        .unwrap()
}

/// The ledger's receipts of the deliveries on session `pi-one` carrying `text`.
fn receipts_with(f: &Fixture, text: &str) -> Vec<thalamus_harness::ledger::Receipt> {
    f.endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .session_receipts(&SessionId("pi-one".into()))
        .unwrap()
        .into_iter()
        .filter(|receipt| receipt.request.text == text)
        .collect()
}

/// Core steers its turn on a Pi head after Pi settled: a steer only joins a running turn,
/// so it never reaches Pi. The module takes it back (`no_longer_current`) and returns the
/// steer to the queue, where it waits, `pending`, for a later run: a steer never starts a
/// run of its own. Core's turn ends `completed` without it, and the steer holds nothing
/// up: core's next turn goes to Pi, the steer is given to Pi for that run, joins it and
/// lands in it.
#[tokio::test]
async fn a_steer_after_pi_settled_waits_for_the_next_turn_and_joins_it() {
    use thalamus_harness::ledger::{NotSentReason, ReceiptState};
    let f = fixture();
    let handed = handed_send(&f).await;
    let (key, core) = (handed.key.clone(), handed.core.clone());
    let runner = f.endpoint.runner.clone();
    // Pi runs core's turn, stores its prompt and reply, and settles.
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &key, &[pi_user("entry-user", 10, "hello")]).await;
    store_entries(&f, &key, &[pi_reply("entry-reply", 20)]).await;
    f.pi.emit(json!({"type": "agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&key).await;
    let ended = run_end(&runner, &core, &json!(handed.run)).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    // Core steers now.
    let steer = json!({"send_id": "core-steer", "prompt": "steer me", "delivery": ["steer"]});
    let steered = call_as(&runner, &core, "session.send", steer)
        .await
        .unwrap_or_else(|refusal| panic!("the steer was refused: {refusal:?}"));
    assert_eq!(steered["state"], "pending", "{steered}");
    runner.host_reported(&key).await;
    let offered = receipts_with(&f, "steer me");
    assert!(
        offered
            .iter()
            .all(|receipt| receipt.state == ReceiptState::Accepted
                || receipt.state
                    == ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent
                    }),
        "{offered:?}"
    );
    assert_eq!(
        given_to_pi(&f, 1).await.len(),
        1,
        "the steer went to an idle Pi"
    );
    let call_status = || async {
        call_as(
            &runner,
            &core,
            "send.status",
            json!({"send_id": "core-steer"}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("send.status refused: {refusal:?}"))
    };
    let waiting = call_status().await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    assert!(waiting.get("run_id").is_none(), "{waiting}");

    // Core's next turn: its prompt goes to Pi, which starts running it.
    let next = json!({"send_id": "core-next", "prompt": "next"});
    call_as(&runner, &core, "session.send", next.clone())
        .await
        .unwrap_or_else(|refusal| panic!("the next send was refused: {refusal:?}"));
    // The prompt can be offered on a later observation pass than the send's own. Running,
    // the module's background sweep makes those passes; here the test asks for passes
    // until the prompt is given to Pi.
    for _ in 0..10 {
        if given_to_pi(&f, 1).await.len() >= 2 {
            break;
        }
        runner.host_reported(&key).await;
    }
    assert_eq!(
        given_to_pi(&f, 2).await[1],
        ("prompt".to_owned(), "next".to_owned())
    );
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &key, &[pi_user("entry-next", 30, "next")]).await;
    let next_run = went_out(&runner, &core, &next).await["run_id"].clone();
    assert!(next_run.is_string(), "{next_run}");
    // The steer is given to Pi for the run now running.
    for _ in 0..10 {
        if given_to_pi(&f, 2).await.len() >= 3 {
            break;
        }
        runner.host_reported(&key).await;
    }
    assert_eq!(
        given_to_pi(&f, 3).await[2],
        ("steer".to_owned(), "steer me".to_owned())
    );
    store_entries(
        &f,
        &key,
        &[
            pi_reply("entry-next-reply", 40),
            pi_user("entry-steer", 50, "steer me"),
        ],
    )
    .await;
    store_entries(&f, &key, &[pi_reply("entry-steer-reply", 60)]).await;
    f.pi.emit(json!({"type": "agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&key).await;
    let joined = call_status().await;
    assert_eq!(joined["run_id"], next_run, "{joined}");
    assert!(joined["delivered"].is_object(), "{joined}");
    let ended = run_end(&runner, &core, &next_run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
}

/// A steer Pi holds after the ending turn starts its own run, without another send.
#[tokio::test]
async fn a_steer_pi_kept_queued_past_its_turn_starts_its_own_run() {
    kept_steer_joins_the_next_run(json!("steer")).await;
}

/// The same for an ordered steer, which chose to join core's running turn.
#[tokio::test]
async fn an_ordered_steer_pi_kept_queued_past_its_turn_starts_its_own_run() {
    kept_steer_joins_the_next_run(json!(["steer"])).await;
}

/// [`a_steer_pi_kept_queued_past_its_turn_starts_its_own_run`], for a steer sent with
/// `delivery`.
async fn kept_steer_joins_the_next_run(delivery: Value) {
    let f = fixture();
    let handed = handed_send(&f).await;
    let (key, core) = (handed.key.clone(), handed.core.clone());
    let runner = f.endpoint.runner.clone();
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &key, &[pi_user("entry-user", 10, "hello")]).await;
    let steer = json!({"send_id": "late-steer", "prompt": "late steer", "delivery": delivery});
    call_as(&runner, &core, "session.send", steer)
        .await
        .unwrap_or_else(|refusal| panic!("the steer was refused: {refusal:?}"));
    for _ in 0..10 {
        if given_to_pi(&f, 1).await.len() >= 2 {
            break;
        }
        runner.host_reported(&key).await;
    }
    assert_eq!(
        given_to_pi(&f, 2).await[1],
        ("steer".to_owned(), "late steer".to_owned())
    );
    // The turn ends without the steer, which stays in Pi's queue.
    store_entries(&f, &key, &[pi_reply("entry-reply", 20)]).await;
    f.pi.emit(json!({"type": "agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&key).await;
    let ended = run_end(&runner, &core, &json!(handed.run)).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    for _ in 0..10 {
        if given_to_pi(&f, 2).await.len() >= 3 {
            break;
        }
        runner.host_reported(&key).await;
    }
    assert_eq!(
        given_to_pi(&f, 3).await[2],
        ("prompt".to_owned(), "late steer".to_owned()),
        "the held steer did not start its own turn"
    );
    // Pi runs the successor turn with the steer as its first user message.
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.pi.state.lock().unwrap().queued.clear();
    store_entries(&f, &key, &[pi_user("entry-late", 40, "late steer")]).await;
    let status = call_as(
        &runner,
        &core,
        "session.send_status",
        json!({"send_id":"late-steer"}),
    )
    .await
    .unwrap();
    let next_run = status["run_id"].clone();
    assert_ne!(next_run, json!(handed.run), "{status}");
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    store_entries(&f, &key, &[pi_reply("entry-next-reply", 50)]).await;
    f.pi.emit(json!({"type": "agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&key).await;
    let ended = run_end(&runner, &core, &next_run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let run = next_run.as_str().unwrap().to_owned();
    assert_eq!(
        runs_of(&f, &key, &["entry-late", "entry-next-reply"]),
        [Some(run.clone()), Some(run)]
    );
    let status = call_as(
        &runner,
        &core,
        "send.status",
        json!({"send_id": "late-steer"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("send.status refused: {refusal:?}"));
    assert_eq!(status["run_id"], next_run, "{status}");
    assert!(status["delivered"].is_object(), "{status}");
}

/// Every file under `dir`, recursively.
fn walkdir_files(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walkdir_files(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// A binding for `module` on the Pi head `session`, in core's head scope.
/// The one session file Pi wrote under `root`'s session folder.
fn session_file(root: &Path) -> std::path::PathBuf {
    let mut found = Vec::new();
    let mut folders = vec![root.join("sessions")];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|ext| ext == "jsonl") {
                found.push(path);
            }
        }
    }
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

pub(crate) fn head_binding(session: &str, module: &str) -> crate::runner::Binding {
    crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", session),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: module.into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    }
}

/// Opens the Pi head `session` on `f` and has core adopt it with the plan `f`'s plan
/// source answered at the attach ([`head_plan`], with the `pre_user` hook once
/// [`subscribe_pre_user`] asked for it), as core does once a Pi attaches. Returns core's
/// binding on the head, which may then send to it.
pub(crate) async fn adopted_head(f: &Fixture, session: &str) -> crate::runner::Binding {
    open(f, session).await;
    let core = head_binding(session, "prefrontal-core");
    let mut plan = head_plan(false, false, false);
    if f.source.pre_user.load(Ordering::SeqCst) {
        plan = with_pre_user(plan);
    }
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core
}

/// Makes the plan `f`'s plan source answers at attach subscribe Magic Context's `pre_user`
/// hook, and routes Magic Context's calls to `mc`, which answers the hook by prepending
/// `HOOKED: ` to the prompt.
pub(crate) fn subscribe_pre_user(f: &Fixture, mc: &Arc<crate::runner::test_providers::Mc>) {
    f.source.pre_user.store(true, Ordering::SeqCst);
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [{"hook": "pre_user",
        "ops": ["prepend", "append"], "on_unavailable": "pass", "budget_ms": 1500}]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops",
        "ops": [{"op": "prepend", "block": 0, "text": "HOOKED: "}]}));
    crate::runner::test_providers::attach_to_runner(&f.endpoint.runner, &f.store, mc);
}

/// How many `transient` refusals [`call_as`] has got in this process.
pub(crate) static REFUSED_FOR_NOW: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Calls `method` as `binding`. A `transient` refusal (the session changed while the
/// runner waited on its host) is asked again, as a caller does; every other answer is
/// returned.
pub(crate) async fn call_as(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Result<Value, crate::runner::Refusal> {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    let mut attempts = 0;
    loop {
        match runner.dispatch(binding, &body).await {
            Err(refusal) if refusal.code == "transient" && attempts < 20 => {
                attempts += 1;
                REFUSED_FOR_NOW.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            answer => return answer.map(|reply| serde_json::from_str(&reply).unwrap()),
        }
    }
}

/// The apps' Stop on a Pi head (runner contract `run_cancel_by_interrupt`): a sender
/// the plan names with `interrupt` cancels core's running turn while its reply is still
/// streaming. Pi aborts the turn, the run ends `cancelled`, a module the plan doesn't
/// name is refused, and Pi takes core's next turn normally.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn a_plan_named_sender_stops_a_running_pi_turn() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let mark = pi.events.len();
    // The send's reply names its run once the extension has claimed its prompt.
    let sent = went_out(
        &runner,
        &core,
        &json!({"send_id": "stop-send", "prompt": "STOP_ME STALL_TURN",
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    let run_id = sent["run_id"].clone();
    // Wait until the reply is streaming: the provider has the request and has sent its
    // first piece.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !captures(port)
        .iter()
        .any(|capture| capture["body"].to_string().contains("STOP_ME"))
    {
        assert!(
            Instant::now() < deadline,
            "the turn never reached the model"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stopped_at = Instant::now();

    // A module the plan doesn't name may not stop the turn.
    let refusal = call_as(
        &runner,
        &head_binding(&session, "aft"),
        "run.cancel",
        json!({"run_id": run_id}),
    )
    .await
    .unwrap_err();
    eprintln!("pi stop test: unnamed refusal {refusal:?}");
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");

    let cancelled = call_as(
        &runner,
        &head_binding(&session, "stopper"),
        "run.cancel",
        json!({"run_id": run_id}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the plan-named sender's run.cancel refused: {refusal:?}"));
    eprintln!("pi stop test: cancel {cancelled}");
    let status = loop {
        let status = call_as(&runner, &core, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        if status["state"] != "active" {
            break status;
        }
        assert!(
            Instant::now() < deadline + Duration::from_secs(30),
            "the run never ended: {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    eprintln!("pi stop test: status {status}");
    assert_eq!(status["state"], "cancelled", "{status}");
    // Pi itself stopped the turn, well before the stalled reply would have finished.
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "the stopped turn",
            mark,
        );
    }
    assert!(
        stopped_at.elapsed() < Duration::from_secs(20),
        "Pi didn't abort the turn: it settled {:?} after Stop",
        stopped_at.elapsed()
    );

    // Pi takes core's next turn normally. The send's first answer may not name its run:
    // the run starts only once the extension has claimed the prompt from the module, and
    // right after a stopped turn that often hasn't happened yet when the send answers.
    // Until then the send answers `pending` with its submission id and no run id, as
    // llm-runner's queued-send rule has it (a send not yet started stays withdrawable),
    // and a `run.status` without a run id would answer for the session instead. So the
    // send is re-sent until it names its run, as the first send above is.
    let next = went_out(
        &runner,
        &core,
        &json!({"send_id": "after-stop", "prompt": "AFTER_STOP",
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    assert!(
        next["run_id"].is_string(),
        "the next send named no run: {next}"
    );
    let status = run_end(&runner, &core, &next["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
}

/// On a Pi head, each user message a module's send wrote names, beside its sender, the
/// `send_id` that send carried (llm-runner `send_ids`), on reads with display facts and on
/// raw history: core's key on core's prompt, the plan-named sender's own key on its
/// message. Exactly the entries naming a sender carry one, so Pi's replies carry none,
/// and a default read serves neither fact over the same message bytes. This runner admits
/// no unkeyed send, so no `submission_id` ever stands in for a key: the plan-named
/// sender's unkeyed send is refused `scope_owner_mismatch` and leaves no message behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_module_messages_name_their_send_ids() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    let pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let sent = went_out(
        &runner,
        &core,
        &json!({"send_id": "core-wake-1", "prompt": "CORE_KEYED",
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    let status = run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let refused = call_as(
        &runner,
        &notifier,
        "session.send",
        json!({"prompt": "NOTIFIER_UNKEYED", "delivery": ["idle_start"]}),
    )
    .await
    .expect_err("an unkeyed send from a plan-named sender was taken");
    assert_eq!(refused.code, "scope_owner_mismatch", "{refused:?}");
    let sent = went_out(
        &runner,
        &notifier,
        &json!({"send_id": "notifier-wake-7", "prompt": "NOTIFIER_KEYED",
            "delivery": ["idle_start"]}),
    )
    .await;
    let status = run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");

    let call = |params: Value, method: &'static str| {
        let runner = runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let facts = call(
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        "session.read",
    )
    .await;
    let history = call(json!({"limit": 100}), "session.history").await;
    let plain = call(json!({"from_ordinal": 1, "limit": 100}), "session.read").await;
    let user = |page: &Value, text: &str| -> Value {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["role"] == "user" && entry["message"].to_string().contains(text))
            .cloned()
            .unwrap_or_else(|| panic!("no user entry holds {text}: {page}"))
    };
    for (text, sender, key) in [
        ("CORE_KEYED", "prefrontal-core", "core-wake-1"),
        ("NOTIFIER_KEYED", "notifier", "notifier-wake-7"),
    ] {
        let default = user(&plain, text);
        assert!(
            default.get("send_id").is_none() && default.get("sender").is_none(),
            "{default}"
        );
        for surface in [user(&facts, text), user(&history, text)] {
            assert_eq!(surface["sender"], sender, "{surface}");
            assert_eq!(surface["send_id"], key, "{surface}");
            assert_eq!(surface["message"], default["message"], "{surface}");
        }
    }
    for page in [&facts, &history] {
        let entries = page["messages"].as_array().unwrap();
        assert!(
            entries.iter().any(|entry| entry["role"] == "assistant"),
            "{page}"
        );
        for entry in entries {
            assert_eq!(
                entry.get("send_id").is_some(),
                entry.get("sender").is_some(),
                "{entry}"
            );
            assert!(
                !entry["message"].to_string().contains("NOTIFIER_UNKEYED"),
                "the refused send left a message: {entry}"
            );
        }
    }
    assert_eq!(facts["history_version"], plain["history_version"]);
}

/// Sends `params` as `binding` and re-sends the same send until it has gone out. A
/// send waiting for its boundary answers `pending`; once it goes out, a re-send answers
/// how, naming its run.
pub(crate) async fn went_out(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    params: &Value,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let reply = call_as(runner, binding, "session.send", params.clone())
            .await
            .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
        if reply["state"] != "pending" {
            return reply;
        }
        assert!(
            Instant::now() < deadline,
            "the send never went out: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Follows run `run_id` as `binding` until it leaves `pending` and `active`.
pub(crate) async fn run_end(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    run_id: &Value,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = call_as(runner, binding, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap_or_else(|refusal| panic!("run.status refused: {refusal:?}"));
        if status["state"] != "active" && status["state"] != "pending" {
            return status;
        }
        assert!(Instant::now() < deadline, "the run never ended: {status}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Ordered delivery on a Pi head (runner contract `delivery_order`), from a sender the
/// plan names. A list Pi can't take is refused at once; a template send that may start
/// a run starts one, and Pi stores its rendered text as a user message, as it does every
/// message it takes over RPC (Pi's RPC has no way to store an extension message); a
/// steer list waits while Pi is idle and starts nothing; a later send with the same
/// dedupe key replaces it; an expired send never goes out; core's next turn takes the
/// waiting steer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn a_plan_named_sender_delivers_ordered_and_template_sends() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    let pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let send = |params: Value| call_as(&runner, &notifier, "session.send", params);

    // Pi takes turn-scoped system text as a turn note, which the Anthropic auth plugin
    // places only once it reports that the session's model takes notes. Pi's stand-in
    // model reported nothing, so a list naming only `turn_system_cleared` is accepted and
    // waits, queued, never refused for the route.
    let waiting =
        send(json!({"send_id": "system-only", "prompt": "x", "delivery": ["turn_system_cleared"]}))
            .await
            .unwrap_or_else(|refusal| {
                panic!("a turn_system_cleared send was refused: {refusal:?}")
            });
    assert_eq!(waiting["state"], "pending", "{waiting}");

    // A template send that may start a run starts one.
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&note_template());
    let note = json!({"send_id": "note-1", "delivery": ["idle_start"],
        "template": {"id": "note", "digest": digest, "slots": {"n": 3}}});
    let started = went_out(&runner, &notifier, &note).await;
    eprintln!("pi delivery test: template send went out {started}");
    let status = run_end(&runner, &core, &started["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        captures(port)
            .iter()
            .any(|capture| capture["body"].to_string().contains("NOTE 3")),
        "the template's text never reached the model"
    );
    let journal: String = walkdir_files(&pi.root.path().join("sessions"))
        .into_iter()
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    let stored = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|entry| {
            entry["type"] == "message"
                && entry["message"]["role"] == "user"
                && entry["message"]["content"].to_string().contains("NOTE 3")
        })
        .unwrap_or_else(|| {
            panic!("the template's text isn't a user message in Pi's journal: {journal}")
        });
    assert!(
        !stored["message"]["content"]
            .to_string()
            .contains('\u{e000}'),
        "text not starting with a slash is sent as written: {stored}"
    );
    let again = send(note).await.unwrap();
    eprintln!("pi delivery test: template send after delivery {again}");
    assert_ne!(again["state"], "pending", "{again}");

    // A steer list waits while Pi is idle, starting nothing, and a later send with the
    // same dedupe key replaces it.
    let requests = captures(port).len();
    let waiting = json!({"send_id": "steer-1", "prompt": "WAITING_STEER",
        "delivery": ["steer"], "dedupe_key": "k"});
    let first = send(waiting.clone()).await.unwrap();
    assert_eq!(first["state"], "pending", "{first}");
    let replacing = json!({"send_id": "steer-2", "prompt": "REPLACING_STEER",
        "delivery": ["steer"], "dedupe_key": "k"});
    send(replacing.clone()).await.unwrap();
    let superseded = send(waiting).await.unwrap();
    assert_eq!(superseded["state"], "superseded", "{superseded}");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let expired = json!({"send_id": "steer-3", "prompt": "EXPIRED_STEER",
        "delivery": ["steer"], "expires_at_ms": now_ms - 1});
    send(expired.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        captures(port).len(),
        requests,
        "a steer list started a run on an idle head"
    );

    // Core's next turn takes the waiting steer.
    let turn = went_out(
        &runner,
        &core,
        &json!({"send_id": "core-turn", "prompt": "CORE_TURN SLOW_TURN",
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    eprintln!("pi delivery test: core's turn went out {turn}");
    let status = run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let seen: String = captures(port)
        .iter()
        .map(|capture| capture["body"].to_string())
        .collect();
    assert!(
        seen.contains("REPLACING_STEER"),
        "the waiting steer never reached the model"
    );
    assert!(
        !seen.contains("WAITING_STEER"),
        "the replaced steer reached the model"
    );
    assert!(
        !seen.contains("EXPIRED_STEER"),
        "the expired steer reached the model"
    );
    // The steer went out with a model step of core's run: its receipt names that step's
    // stored row.
    let delivered = send(replacing).await.unwrap();
    eprintln!("pi delivery test: steer after core's turn {delivered}");
    assert_eq!(delivered["delivered"]["as"], "step", "{delivered}");
    assert!(delivered["delivered"]["ref"].is_string(), "{delivered}");
    let dropped = send(expired).await.unwrap();
    assert_eq!(dropped["state"], "expired", "{dropped}");
}

/// `plan` changed in both surfaces: prefrontal-core's persona asks for a reviewer, and
/// its `knowhow` tool is gone from the composition.
fn changed_plan(mut plan: Value) -> Value {
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if let Some(tools) = provider["tools"].as_array_mut() {
            tools.retain(|tool| tool["name"] != "knowhow");
        }
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// Real Pi under core's plan, changed mid-session (llm-runner `session_change` with
/// `refresh_relaunch`). Pi can't be restarted, so the extension installs the new tools
/// and system text itself at the next run's start and reads them back: that run's model
/// request carries them, and the session reports the change applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_applies_a_plan_change_at_the_next_run() {
    let f = fixture();
    // The next message waits for the end of the first run, which only a later look may find.
    let watcher = f.endpoint.runner.spawn_watcher();
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", &session),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let call = |method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan.clone()}),
    )
    .await;
    let admission = call("session.baseline", json!({})).await;
    for surface in ["tools", "system_text"] {
        assert_eq!(
            admission["baseline"]["rungs"][surface][3], "on_next_view",
            "{admission}"
        );
    }
    let turn = |pi: &mut RealPi, label: &'static str, mark: usize| {
        let RealPi { rx, events, .. } = pi;
        wait(events, rx, |e| e["type"] == "agent_settled", label, mark);
        let errors: Vec<_> = events[mark..]
            .iter()
            .filter(|e| e["type"] == "extension_error")
            .collect();
        assert!(errors.is_empty(), "extension errors: {errors:?}");
    };
    let mark = pi.events.len();
    call(
        "session.send",
        json!({"send_id": "first", "prompt": "FIRST_TURN"}),
    )
    .await;
    turn(&mut pi, "the first turn", mark);
    let first = captures(port).last().cloned().unwrap();
    assert!(
        first["body"].to_string().contains("Frozen Pi system"),
        "the first run didn't use the plan's system text: {first}"
    );
    assert!(
        first["body"]["tools"].to_string().contains("knowhow"),
        "the first run didn't offer the plan's tools: {first}"
    );

    // Core changes the plan, to apply from the next run.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed Pi system".into());
    let accepted = call(
        "session.refresh",
        json!({"plan": changed_plan(plan), "policy": "immediately", "generation": 1}),
    )
    .await;
    eprintln!("pi change test: refresh {accepted}");
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");

    let mark = pi.events.len();
    call(
        "session.send",
        json!({"send_id": "second", "prompt": "SECOND_TURN"}),
    )
    .await;
    turn(&mut pi, "the second turn", mark);
    let second = captures(port).last().cloned().unwrap();
    eprintln!(
        "pi change test: second request tools {}",
        second["body"]["tools"]
    );
    let baseline = call("session.baseline", json!({})).await;
    eprintln!("pi change test: baseline {baseline}");
    assert!(
        second["body"].to_string().contains("Changed Pi system")
            && !second["body"].to_string().contains("Frozen Pi system"),
        "the next run didn't use the changed system text: {second}"
    );
    let tools = second["body"]["tools"].to_string();
    assert!(
        !tools.contains("knowhow") && tools.contains("sidekick"),
        "the next run didn't offer the changed tools: {tools}"
    );
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(
        baseline["baseline"].get("pending").is_none(),
        "the change still reads pending: {baseline}"
    );
    watcher.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_no_surface_refresh_changes_no_request_bytes() {
    let mut requests = Vec::new();
    for refresh in [false, true] {
        let f = fixture();
        let mut pi = start_real_pi(&f).await;
        let core = head_binding(&pi.session, "prefrontal-core");
        let runner = &f.endpoint.runner;
        let plan = head_plan(false, false, false);
        let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
        call_as(
            runner,
            &core,
            "session.adopt",
            json!({
                "send_id": format!("adopt:{identity}"), "plan": plan.clone()
            }),
        )
        .await
        .unwrap();
        for (send_id, prompt) in [
            ("first", "FIRST_NO_SURFACE"),
            ("second", "SECOND_NO_SURFACE"),
        ] {
            if send_id == "second" && refresh {
                let reply = call_as(
                    runner,
                    &core,
                    "session.refresh",
                    json!({
                        "plan": plan.clone(), "policy": "on_prefix_rebuild", "generation": 1
                    }),
                )
                .await
                .unwrap();
                assert_eq!(reply["accepted_generation"], 1, "{reply}");
                assert_eq!(reply["applies_from_next_run"], true, "{reply}");
                let baseline = call_as(runner, &core, "session.baseline", json!({}))
                    .await
                    .unwrap();
                assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
            }
            let mark = pi.events.len();
            call_as(
                runner,
                &core,
                "session.send",
                json!({"send_id": send_id, "prompt": prompt}),
            )
            .await
            .unwrap();
            let RealPi { rx, events, .. } = &mut pi;
            wait(
                events,
                rx,
                |event| event["type"] == "agent_settled",
                prompt,
                mark,
            );
            assert!(
                !events[mark..]
                    .iter()
                    .any(|event| event["type"] == "extension_error"),
                "{events:?}"
            );
        }
        let baseline = call_as(runner, &core, "session.baseline", json!({}))
            .await
            .unwrap();
        assert_eq!(
            baseline["baseline"]["applied_generation"],
            u64::from(refresh),
            "{baseline}"
        );
        let reference = core.session_ref().unwrap();
        let session = runner.session(&reference).unwrap().unwrap();
        assert!(session.change.notes.is_empty());
        assert!(!session.change.ride_due);
        assert!(runner.stored_floor(&reference).is_none());
        #[derive(serde::Deserialize)]
        struct Captures {
            captures: Vec<Capture>,
        }
        #[derive(serde::Deserialize)]
        struct Capture {
            path: String,
            body: Box<serde_json::value::RawValue>,
        }
        let output = std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", pi.port)])
            .output()
            .unwrap();
        assert!(output.status.success());
        requests.push(
            serde_json::from_slice::<Captures>(&output.stdout)
                .unwrap()
                .captures
                .into_iter()
                .map(|capture| (capture.path, capture.body.get().to_owned()))
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(requests[0].len(), 2, "one request per turn");
    assert_eq!(
        requests[1], requests[0],
        "a no-surface refresh changed the provider's request bytes"
    );
}

/// The signed floor (llm-runner §11.1.1) on real Pi, on Claude Opus 5.5 over Anthropic
/// Messages, whose signed reasoning the stand-in writes with a marker in its text and
/// signature (`THINK_SIGNED:<marker>`). Pi's session has no compaction provider, so the
/// extension takes the floor's parts out of Pi's messages through the rides-only plan.
/// A plan change that removes a tool leaves the reasoning from before it out of the next
/// run's first request and every later one, keeps the answer's text and later reasoning,
/// and Pi restarted on the same session sends the same history bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_tool_change_strips_earlier_signed_reasoning() {
    let f = fixture();
    let claude = ("claude", "claude-opus-5-5");
    let mut pi = start_real_pi_on(&f, &[], None, claude).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan.clone()}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("adopt refused: {refusal:?}"));
    let carrying = |port: u16, marker: &str| -> Vec<Value> {
        let all = captures(port);
        let found: Vec<Value> = all
            .iter()
            .filter(|request| {
                request["path"]
                    .as_str()
                    .is_some_and(|p| p.split('?').next().unwrap_or(p).ends_with("/messages"))
            })
            .map(|request| request["body"].clone())
            .filter(|body| body["messages"].to_string().contains(marker))
            .collect();
        assert!(
            !found.is_empty(),
            "no Anthropic request carries {marker}; requests: {:?}",
            all.iter()
                .map(|r| (r["path"].clone(), r["body"]["model"].clone()))
                .collect::<Vec<_>>()
        );
        found
    };
    core_turn(
        &runner,
        &core,
        &mut pi,
        "first",
        "THINK_SIGNED:PIFLOOR First turn.",
    )
    .await;
    core_turn(&runner, &core, &mut pi, "second", "Second turn.").await;
    let before = carrying(port, "Second turn.").remove(0);
    assert!(before.to_string().contains("SIG_PIFLOOR"), "{before}");
    assert!(before.to_string().contains("Thought PIFLOOR"), "{before}");

    let accepted = call_as(
        &runner,
        &core,
        "session.refresh",
        json!({"plan": changed_plan(plan), "policy": "immediately", "generation": 1}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("refresh refused: {refusal:?}"));
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    core_turn(&runner, &core, &mut pi, "third", "Third turn.").await;
    let after = carrying(port, "Third turn.").remove(0);
    assert!(!after["tools"].to_string().contains("knowhow"), "{after}");
    for retired in ["SIG_PIFLOOR", "Thought PIFLOOR"] {
        assert!(
            !after.to_string().contains(retired),
            "the first request with the new tools carries {retired}: {after}"
        );
    }
    assert!(
        after.to_string().contains("Said PIFLOOR"),
        "the answer's text went too: {after}"
    );
    let floor = runner
        .stored_floor(&reference)
        .expect("the tool change recorded no floor");

    core_turn(
        &runner,
        &core,
        &mut pi,
        "fourth",
        "THINK_SIGNED:PITWO Fourth turn.",
    )
    .await;
    core_turn(&runner, &core, &mut pi, "fifth", "Fifth turn.").await;
    let fifth = carrying(port, "Fifth turn.").remove(0);
    assert!(fifth.to_string().contains("SIG_PITWO"), "{fifth}");
    assert!(!fifth.to_string().contains("SIG_PIFLOOR"), "{fifth}");

    // Pi restarts on the same session, as a hosted head does when its module restarts.
    let original = session_file(pi.root.path());
    pi.stop().await;
    let mut again =
        start_real_pi_on(&f, &["--session".into(), original.into()], None, claude).await;
    core_turn(&runner, &core, &mut again, "sixth", "Sixth turn.").await;
    let sixth = carrying(again.port, "Sixth turn.").remove(0);
    let shared = fifth["messages"].as_array().unwrap().len() - 1;
    assert_eq!(
        sixth["messages"].as_array().unwrap()[..shared],
        fifth["messages"].as_array().unwrap()[..shared],
        "the history before the restart renders other bytes"
    );
    assert!(!sixth.to_string().contains("SIG_PIFLOOR"), "{sixth}");
    assert_eq!(runner.stored_floor(&reference), Some(floor));
}

/// The extension's request to `path` on the session `pi-one`, with `fields`, as `token`
/// authorizes it: the module's answer.
async fn pi_route(f: &Fixture, token: &str, path: &'static str, fields: Value) -> Value {
    // The route future has room for its largest handler. Box it here so tests that
    // exercise several routes don't keep a copy in each call site's stack slot.
    Box::pin(f.endpoint.exchange(token, path, report(fields)))
        .await
        .1
}

/// Pi's first run on `pi-one` has made its model request on `probe` and finished, but
/// the extension's report of its reply hasn't landed, so the runner still holds it active.
/// Core has changed the plan meanwhile under `policy` (`required` as given), and sent its
/// next turn, which the module has given the idle Pi. Answers the first run's handover,
/// the next turn's delivery and its send.
async fn a_lingering_run_and_a_pending_change(
    f: &Fixture,
    policy: &str,
    required: bool,
) -> (Handed, String, Value) {
    let handed = handed_send(f).await;
    let (key, token, core) = (&handed.key, &handed.token, &handed.core);
    let runner = f.endpoint.runner.clone();

    // Core's first turn runs on `probe` and makes its model request.
    pi_route(
        f,
        token,
        shim_v4::PI_SURFACE,
        json!({"provider": "probe", "model": "probe"}),
    )
    .await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(f, key, &[pi_user("entry-user", 10, "hello")]).await;
    let step = pi_route(f, token, shim_v4::PI_STEP, json!({"at_ms": 1})).await;
    assert!(step.get("refused").is_none(), "{step}");

    // Core changes the plan.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed Pi system".into());
    let refresh = json!({"plan": changed_plan(head_plan(false, false, false)),
        "policy": policy, "generation": 1, "required": required});
    let accepted = call_as(&runner, core, "session.refresh", refresh)
        .await
        .unwrap_or_else(|refusal| panic!("session.refresh refused: {refusal:?}"));
    assert_eq!(
        accepted["applies_from_next_run"],
        policy == "immediately",
        "{accepted}"
    );

    // Pi answers and settles, but the extension's report of the reply hasn't landed: the
    // runner still holds the run active, and gives core's next turn to the idle Pi, so
    // the send's own run is active at once.
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(key).await;
    assert_eq!(runner.run_origin(key, &handed.run).unwrap().1, "active");
    let next = json!({"send_id": "core-next", "prompt": "next"});
    let queued = call_as(&runner, core, "session.send", next.clone())
        .await
        .unwrap_or_else(|refusal| panic!("the next send was refused: {refusal:?}"));
    assert_eq!(queued["state"], "active", "{queued}");
    let mut offered = receipts_with(f, "next");
    for _ in 0..10 {
        if !offered.is_empty() {
            break;
        }
        runner.host_reported(key).await;
        offered = receipts_with(f, "next");
    }
    assert_eq!(offered.len(), 1, "{offered:?}");
    let push = offered[0].request.delivery_id.0.clone();
    assert_eq!(
        given_to_pi(f, 2).await[1],
        ("prompt".to_owned(), "next".to_owned())
    );
    (handed, push, next)
}

/// Pi starts its next run before the runner has seen the previous one end: the extension
/// reports a run's final reply after Pi settles, and Pi doesn't wait for that report before
/// it starts the next run. That run still asks for its surface from Pi's
/// `before_agent_start`, once, before its first request, so a deferred plan change reaches
/// its reconcile point there when the run goes to another model, though the runner still
/// holds the previous run active. The change applies to the run Pi is starting and names
/// no run, since that run hasn't landed yet; the lingering run is left alone, ends by its
/// own reply, and ends in the event log before the next run starts.
#[tokio::test]
async fn a_run_pi_starts_before_the_last_run_ends_in_the_runner_applies_a_model_change() {
    let f = fixture();
    let (handed, push, next) =
        a_lingering_run_and_a_pending_change(&f, "on_prefix_rebuild", false).await;
    let (key, token, core) = (
        handed.key.clone(),
        handed.token.clone(),
        handed.core.clone(),
    );
    let runner = f.endpoint.runner.clone();
    let exchange = |path: &'static str, fields: Value| pi_route(&f, &token, path, fields);
    let state = |run: &str| runner.run_origin(&key, run).unwrap().1;

    // Pi was switched to `probe-b` and starts the next run, which asks for its surface:
    // the change is offered there.
    let offer = exchange(
        shim_v4::PI_SURFACE,
        json!({"provider": "probe", "model": "probe-b"}),
    )
    .await;
    assert_eq!(offer["install"], true, "the change wasn't offered: {offer}");
    assert_eq!(offer["generation"], 1, "{offer}");
    assert_eq!(offer["system_text"], "Changed Pi system", "{offer}");
    assert_eq!(state(&handed.run), "active");

    // Pi starts the run and confirms the install while the runner still holds the first
    // run active: the change applies, naming no run.
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let confirmed = exchange(
        shim_v4::PI_SURFACE_CONFIRM,
        json!({"generation": 1, "verified": true}),
    )
    .await;
    assert_eq!(confirmed["generation"], 1, "{confirmed}");
    let baseline = call_as(&runner, &core, "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert_eq!(state(&handed.run), "active");
    let applied: Vec<Value> = runner
        .event_log(&key)
        .into_iter()
        .filter(|event| event["event"] == "plan_applied")
        .collect();
    assert_eq!(applied.len(), 1, "{applied:?}");
    assert_eq!(applied[0]["reason"], "route_changed", "{applied:?}");
    assert_eq!(applied[0]["run_id"], Value::Null, "{applied:?}");

    // The first run's reply lands late, then the next run's prompt: the first run ends by
    // its reply, before the next run starts.
    store_entries(&f, &key, &[pi_reply("entry-reply", 20)]).await;
    store_entries(&f, &key, &[pi_user("entry-next", 30, "next")]).await;
    assert!(matches!(
        receipt_of(&f, &push).state,
        thalamus_harness::ledger::ReceiptState::Landed { .. }
    ));
    let started = went_out(&runner, &core, &next).await;
    let next_run = started["run_id"].as_str().unwrap().to_owned();
    assert_eq!(state(&next_run), "active");
    let ended = run_end(&runner, &core, &json!(handed.run)).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let log: Vec<Value> = runner
        .event_log(&key)
        .into_iter()
        .filter(|event| {
            matches!(
                event["event"].as_str(),
                Some("run_started" | "run_ended" | "plan_applied")
            )
        })
        .collect();
    let at = |kind: &str, run: &str| {
        log.iter()
            .position(|event| event["event"] == kind && event["run_id"] == run)
            .unwrap_or_else(|| panic!("no {kind} for {run}: {log:?}"))
    };
    assert!(
        at("run_ended", &handed.run) < at("run_started", &next_run),
        "the next run started before the first ended: {log:?}"
    );
}

/// A required plan change whose in-place install fails at a run's start stops that run
/// before its first request, and that run ends `error` with `host_relaunch_failed`. Pi
/// can start the run while the runner still holds the previous one active, waiting for
/// its reply to land: that run already finished on Pi, and ends by its reply,
/// `completed`, never by the failed install. Deferred, the change is due at this run's
/// start because the run goes to another model.
#[tokio::test]
async fn a_failed_required_install_ends_the_run_pi_starts_not_the_one_still_landing() {
    failed_required_install_under("on_prefix_rebuild").await;
}

/// [`a_failed_required_install_ends_the_run_pi_starts_not_the_one_still_landing`], for
/// a change refreshed `immediately`, which is due at any run's start.
#[tokio::test]
async fn a_failed_immediate_install_ends_the_run_pi_starts_not_the_one_still_landing() {
    failed_required_install_under("immediately").await;
}

/// A required change refreshed under `policy` fails to install at the start of a run Pi
/// begins while the runner still holds the previous run active.
async fn failed_required_install_under(policy: &str) {
    let f = fixture();
    let (handed, push, next) = a_lingering_run_and_a_pending_change(&f, policy, true).await;
    let (key, token, core) = (
        handed.key.clone(),
        handed.token.clone(),
        handed.core.clone(),
    );
    let runner = f.endpoint.runner.clone();
    let state = |run: &str| runner.run_origin(&key, run).unwrap().1;

    // Pi starts the next run on `probe-b`: the required change is offered, and its install
    // fails while the runner still holds the first run active. The module answers that
    // the starting run must stop.
    let offer = pi_route(
        &f,
        &token,
        shim_v4::PI_SURFACE,
        json!({"provider": "probe", "model": "probe-b"}),
    )
    .await;
    assert_eq!(
        offer["install"], true,
        "{policy}: the change wasn't offered: {offer}"
    );
    assert_eq!(offer["required"], true, "{policy}: {offer}");
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let refused = pi_route(
        &f,
        &token,
        shim_v4::PI_SURFACE_CONFIRM,
        json!({"generation": 1, "verified": false, "reason": "install_not_verified"}),
    )
    .await;
    assert_eq!(
        refused["abort"], "host_relaunch_failed",
        "{policy}: {refused}"
    );
    assert_eq!(state(&handed.run), "active", "{policy}");

    // The first run's reply lands late. Pi stores the next run's prompt and, stopped
    // before its first request, an aborted reply, and settles.
    store_entries(&f, &key, &[pi_reply("entry-reply", 20)]).await;
    store_entries(&f, &key, &[pi_user("entry-next", 30, "next")]).await;
    assert!(matches!(
        receipt_of(&f, &push).state,
        thalamus_harness::ledger::ReceiptState::Landed { .. }
    ));
    store_entries(&f, &key, &[pi_aborted("entry-next-aborted", 40)]).await;
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&key).await;

    let first = run_end(&runner, &core, &json!(handed.run)).await;
    assert_eq!(
        first["state"], "completed",
        "{policy}: the failed install ended the run still landing: {first}"
    );
    let next_run = went_out(&runner, &core, &next).await["run_id"].clone();
    let stopped = run_end(&runner, &core, &next_run).await;
    assert_eq!(stopped["state"], "error", "{policy}: {stopped}");
    assert_eq!(
        stopped["error"]["class"], "host_relaunch_failed",
        "{policy}: the stopped run didn't end host_relaunch_failed: {stopped}"
    );
}

/// Real Pi under core's plan, changed mid-session under a deferred policy
/// (`on_prefix_rebuild`). A run on the same model keeps the old system text and tools,
/// so the provider's cache holds; the run after the person switches Pi to another model
/// has no cache to keep, and applies the change at its start (llm-runner `plan_notes`'
/// reconcile point, which every deferred policy waits for).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_applies_a_deferred_plan_change_when_the_model_changes() {
    use cortexkit_role_tool_provider::catalog::ToolVersion;

    let f = fixture();
    let bash = ("aft".into(), "bash".into());
    f.provider
        .tool_versions
        .lock()
        .unwrap()
        .insert(bash.clone(), ToolVersion::new(2, 1, 0));
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", &session),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let call = |method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan.clone()}),
    )
    .await;
    let turn = |pi: &mut RealPi, label: &'static str, mark: usize| {
        let RealPi { rx, events, .. } = pi;
        wait(events, rx, |e| e["type"] == "agent_settled", label, mark);
        let errors: Vec<_> = events[mark..]
            .iter()
            .filter(|e| e["type"] == "extension_error")
            .collect();
        assert!(errors.is_empty(), "extension errors: {errors:?}");
    };
    let mark = pi.events.len();
    call(
        "session.send",
        json!({"send_id": "first", "prompt": "FIRST_TURN"}),
    )
    .await;
    turn(&mut pi, "the first turn", mark);
    let first = captures(port).last().cloned().unwrap();
    assert!(
        first["body"].to_string().contains("Frozen Pi system"),
        "{first}"
    );

    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed Pi system".into());
    let accepted = call(
        "session.refresh",
        json!({"plan": changed_plan(plan), "policy": "on_prefix_rebuild", "generation": 1}),
    )
    .await;
    assert_eq!(accepted["applies_from_next_run"], false, "{accepted}");
    f.provider
        .tool_versions
        .lock()
        .unwrap()
        .insert(bash.clone(), ToolVersion::new(2, 2, 0));
    f.provider
        .tool_descriptions
        .lock()
        .unwrap()
        .insert(bash, "Compatible Pi tool".into());
    f.provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-minor".into());
    let runner = &f.endpoint.runner;
    runner
        .warm_tool_catalogs_after_probe_interval_for_test(&reference(&session))
        .await;

    // The same model: the change waits, and the request keeps the old surface.
    let mark = pi.events.len();
    call(
        "session.send",
        json!({"send_id": "second", "prompt": "SECOND_TURN"}),
    )
    .await;
    turn(&mut pi, "the second turn", mark);
    let second = captures(port).last().cloned().unwrap();
    assert_eq!(second["body"]["model"], "probe", "{second}");
    assert!(
        second["body"].to_string().contains("Frozen Pi system")
            && second["body"]["tools"].to_string().contains("knowhow"),
        "the change applied on the same model: {second}"
    );
    assert_eq!(
        second["body"]["tools"], first["body"]["tools"],
        "the tool list changed"
    );
    let baseline = call("session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");

    // The person switches Pi to another model: the next run applies the change.
    pi.rpc
        .call(
            json!({"type": "set_model", "provider": "probe", "modelId": "probe-b"}),
            crate::pi_hosted::rpc::COMMAND_DEADLINE,
        )
        .await
        .unwrap();
    let mark = pi.events.len();
    call(
        "session.send",
        json!({"send_id": "third", "prompt": "THIRD_TURN"}),
    )
    .await;
    turn(&mut pi, "the third turn", mark);
    let third = captures(port).last().cloned().unwrap();
    assert_eq!(third["body"]["model"], "probe-b", "{third}");
    assert!(
        third["body"]["tools"]
            .to_string()
            .contains("Compatible Pi tool"),
        "{third}"
    );
    assert!(
        third["body"].to_string().contains("Changed Pi system")
            && !third["body"]["tools"].to_string().contains("knowhow"),
        "the change didn't apply with the new model: {third}"
    );
    let baseline = call("session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    // Under load the runner may still hold the second run active when Pi starts the
    // third. Either way the second run ends in the event log before the third starts, and
    // the change names no run: it applies as the third run starts, before its prompt
    // lands.
    let runner = f.endpoint.runner.clone();
    let run_of = |send_id: &'static str, prompt: &'static str| {
        let (runner, core) = (runner.clone(), core.clone());
        async move {
            went_out(
                &runner,
                &core,
                &json!({"send_id": send_id, "prompt": prompt}),
            )
            .await
        }
    };
    let second_run = run_of("second", "SECOND_TURN").await["run_id"].clone();
    let third_run = run_of("third", "THIRD_TURN").await["run_id"].clone();
    let ended = run_end(&runner, &core, &third_run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let log = runner.event_log(&reference(&session));
    let at = |kind: &str, run: &Value| {
        log.iter()
            .position(|event| event["event"] == kind && event["run_id"] == *run)
            .unwrap_or_else(|| panic!("no {kind} for {run}: {log:?}"))
    };
    assert!(
        at("run_ended", &second_run) < at("run_started", &third_run),
        "the third run started before the second ended: {log:?}"
    );
    let applied: Vec<&Value> = log
        .iter()
        .filter(|event| event["event"] == "plan_applied")
        .collect();
    assert_eq!(applied.len(), 1, "{applied:?}");
    assert_eq!(applied[0]["reason"], "route_changed", "{applied:?}");
    assert_eq!(applied[0]["run_id"], Value::Null, "{applied:?}");
}

/// Real Pi under a plan subscribing Magic Context's `pre_user` hook. Core's send passes
/// the hook once, in the runner, and never again when the module gives it to Pi. A prompt
/// reaching Pi over its RPC pipe from anywhere else passes no hook in the extension: the
/// module is the only client of a hosted head's pipe, so RPC input is the runner's own.
/// (Only input typed into an interactive Pi passes the extension's hook; a hosted head
/// has no terminal, and the extension's own tests cover that path.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_passes_sent_prompts_through_pre_user_once() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.pre_user.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [{"hook": "pre_user",
        "ops": ["prepend", "append"], "on_unavailable": "pass", "budget_ms": 1500}]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops",
        "ops": [{"op": "prepend", "block": 0, "text": "HOOKED: "}]}));
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let hooks = |mc: &Mc| mc.calls_to("transform.hook");

    // A prompt over Pi's RPC pipe that the runner didn't send passes no hook.
    let mark = pi.events.len();
    pi.rpc
        .call(
            json!({"type": "prompt", "message": "RPC_TURN"}),
            crate::pi_hosted::rpc::COMMAND_DEADLINE,
        )
        .await
        .unwrap();
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "the RPC turn",
            mark,
        );
        let errors: Vec<_> = events[mark..]
            .iter()
            .filter(|e| e["type"] == "extension_error")
            .collect();
        assert!(errors.is_empty(), "extension errors: {errors:?}");
    }
    assert!(
        hooks(&mc).is_empty(),
        "an RPC prompt passed the hook: {:?}",
        hooks(&mc)
    );

    // Core sends a prompt: the runner passes it through the hook once, and the extension
    // doesn't run the hook again when it hands the prompt to Pi.
    let core = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", &session),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "core".into(),
            },
            "pi-head-test",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let call = |method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            call_as(&runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let plan = with_pre_user(head_plan(false, false, false));
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    let mark = pi.events.len();
    let sent = call(
        "session.send",
        json!({"send_id": "core-send", "prompt": "CORE_TURN"}),
    )
    .await;
    eprintln!("pi pre_user test: sent {sent}");
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "core's turn",
            mark,
        );
    }
    let all = hooks(&mc);
    eprintln!("pi pre_user test: hook calls after core's turn {all:?}");
    assert_eq!(
        all.len(),
        1,
        "core's prompt didn't pass the hook exactly once: {all:?}"
    );
    assert_eq!(all[0]["params"]["hook"], "pre_user", "{}", all[0]);
    assert_eq!(
        all[0]["params"]["blocks"],
        json!(["CORE_TURN"]),
        "{}",
        all[0]
    );
    // The hook's route is bound to the Pi session.
    assert_eq!(all[0]["harness"], "pi", "{}", all[0]);
    let requests: Vec<String> = captures(port)
        .iter()
        .map(|capture| capture["body"]["messages"].to_string())
        .collect();
    let last = requests.last().unwrap();
    assert!(
        last.contains("HOOKED: CORE_TURN") && !last.contains("HOOKED: HOOKED:"),
        "the model didn't see core's prompt hooked exactly once: {last}"
    );
}

/// Real Pi under a plan naming a compaction provider (a stand-in Magic Context). Each
/// model request asks the module first, so the provider's view decides what Pi sends:
/// after the provider cuts the first turn and puts a summary at the start, the next
/// request carries the summary and not the cut turn. The module then asks Pi for its own
/// compaction marker at the cut: Pi writes it at a turn boundary, with the numbering
/// checkpoint, and without a model call of its own; the request after it keeps every
/// message the one before it had, and a later notice reports the marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_renders_its_compaction_view_and_writes_a_marker() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = head_binding(&session, "prefrontal-core");
    let call = |binding: crate::runner::Binding, method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        core.clone(),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    let runner = f.endpoint.runner.clone();
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    core_turn(&runner, &core, &mut pi, "second", "SECOND_TURN").await;
    core_turn(&runner, &core, &mut pi, "third", "THIRD_TURN").await;
    assert!(
        !mc.calls_to("compaction.setup").is_empty(),
        "Setup never ran before the first request"
    );
    // The fixture hosts only Pi, so no hosted harness can start the provider's children.
    for setup in mc.calls_to("compaction.setup") {
        assert!(setup["params"].get("child_harness").is_none(), "{setup}");
    }

    // The provider cuts the first turn and puts a summary at the start.
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = call(
        provider.clone(),
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let mid_at = |ordinal: u64| -> String {
        entries
            .iter()
            .find(|entry| entry["ordinal"] == ordinal)
            .unwrap_or_else(|| panic!("no entry {ordinal}: {page}"))["mid"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // Pi stores the session's system prompt as its first entry, with no parts, so the
    // first turn's prompt and reply are entries 2 and 3.
    let through = mid_at(3);
    let first_kept = mid_at(4);
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
        ],
    );
    let accepted = call(
        provider.clone(),
        "session.apply_view",
        json!({"view": view}),
    )
    .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    core_turn(&runner, &core, &mut pi, "fourth", "FOURTH_TURN").await;
    let request_with = |marker: &str| -> Vec<Value> {
        captures(port)
            .iter()
            .rfind(|request| request["body"]["messages"].to_string().contains(marker))
            .unwrap_or_else(|| panic!("no request carried {marker}"))["body"]["messages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let before = request_with("FOURTH_TURN");
    assert!(
        before
            .iter()
            .any(|m| m.to_string().contains("SUMMARY_MARKER")),
        "the view's summary didn't reach the model: {before:?}"
    );
    assert!(
        !before.iter().any(|m| m.to_string().contains("FIRST_TURN")),
        "the cut turn reached the model: {before:?}"
    );

    // Pi writes the marker at a turn boundary once the module asks for it.
    core_turn(&runner, &core, &mut pi, "fifth", "FIFTH_TURN").await;
    let sessions = pi.root.path().join("sessions");
    let rows: Vec<Value> = walkdir_files(&sessions)
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .flat_map(|path| {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .collect::<Vec<_>>()
        })
        .collect();
    let marker = rows
        .iter()
        .find(|row| row["type"] == "compaction")
        .unwrap_or_else(|| panic!("Pi wrote no compaction marker: {rows:?}"));
    assert!(
        marker["details"][crate::pi_head::MARKER_DETAIL].is_string(),
        "{marker}"
    );
    assert_eq!(marker["firstKeptEntryId"], json!(first_kept), "{marker}");
    // The first turn's prompt and reply hold numbers 1 and 2.
    assert_eq!(
        marker["details"]["cortexkit_checkpoint"]["checkpoint"], 2,
        "{marker}"
    );
    assert_eq!(
        marker["details"]["cortexkit_checkpoint"]["through"],
        json!(through),
        "{marker}"
    );
    // Five turns, one model request each: the marker cost no model call.
    assert_eq!(captures(port).len(), 5, "{:?}", captures(port));
    let after = request_with("FIFTH_TURN");
    assert!(after.len() > before.len(), "{after:?}");
    assert_eq!(
        after[..before.len()],
        before[..],
        "the request after the marker changed the messages before it"
    );
    // A compaction entry isn't one of the session's entries, so the provider hears of
    // the marker in the notice the next stored entries bring.
    core_turn(&runner, &core, &mut pi, "sixth", "SIXTH_TURN").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !mc
        .calls_to("compaction.notice")
        .iter()
        .any(|call| call.to_string().contains("marker_written"))
    {
        assert!(
            Instant::now() < deadline,
            "no notice reported the marker: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // A newer view cuts past Pi's compaction marker, as a moved-in head's first view cuts
    // past the compactions its history already holds: the marker's entry stays out of
    // what's rendered, nothing below it is needed, and the turn renders from the newer
    // view. The cut stops just before the sixth turn: the compaction contract forbids a
    // view that cuts the newest entry, the turn a request would end on, so the sixth turn
    // stays whole.
    let page = call(
        provider.clone(),
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let sixth = entries
        .iter()
        .filter(|entry| entry.to_string().contains("SIXTH_TURN"))
        .filter_map(|entry| entry["ordinal"].as_u64())
        .min()
        .unwrap_or_else(|| panic!("no entry holds the sixth turn: {page}"));
    let through = entries
        .iter()
        .filter(|entry| {
            entry["ordinal"]
                .as_u64()
                .is_some_and(|ordinal| ordinal < sixth)
        })
        .max_by_key(|entry| entry["ordinal"].as_u64())
        .and_then(|entry| entry["mid"].as_str())
        .unwrap()
        .to_owned();
    let view = View::seal(
        2,
        vec![
            Edit::new(
                2,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head2",
                        Role::User,
                        vec!["SECOND_SUMMARY of six turns.".into()],
                    ),
                },
            ),
            Edit::new(2, EditOp::Cut { through }),
        ],
    );
    let accepted = call(
        provider.clone(),
        "session.apply_view",
        json!({"view": view}),
    )
    .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    core_turn(&runner, &core, &mut pi, "seventh", "SEVENTH_TURN").await;
    let seventh = request_with("SEVENTH_TURN");
    let seventh = Value::Array(seventh).to_string();
    assert!(seventh.contains("SECOND_SUMMARY"), "{seventh}");
    assert!(
        seventh.contains("SIXTH_TURN"),
        "the kept sixth turn is missing: {seventh}"
    );
    for cut in ["FOURTH_TURN", "FIFTH_TURN"] {
        assert!(
            !seventh.contains(cut),
            "{cut} reached the model past the cut: {seventh}"
        );
    }

    // A head moved in from another Pi: a second Pi starts from a copy of this session's
    // history (Pi's own `--fork`), which holds Pi's compaction entry from before. Its moved
    // first view, cutting through its newest entry, waits as a file in the moved-views
    // folder, where the module's `install-moved-view` command puts a moved session's view
    // for the runner to install at the first step. Its first turn renders from that view:
    // the compaction entry and everything before the cut stay out of the request.
    let original = session_file(pi.root.path());
    let mut moved = start_real_pi_with(&f, &["--fork".into(), original.clone().into()]).await;
    let forked = std::fs::read_to_string(session_file(moved.root.path())).unwrap();
    assert!(
        forked.contains("\"type\":\"compaction\""),
        "the forked history holds no compaction entry"
    );
    let moved_core = head_binding(&moved.session, "prefrontal-core");
    call(
        moved_core.clone(),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    let mut moved_provider = moved_core.clone();
    moved_provider.principal = provider.principal.clone();
    moved_provider.role_versions = provider.role_versions.clone();
    let page = call(
        moved_provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let newest = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .max_by_key(|entry| entry["ordinal"].as_u64())
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("the moved session has no entries: {page}"))
        .to_owned();
    let moved_view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["MOVED_SUMMARY of the moved history.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through: newest }),
        ],
    );
    let folder = moved.root.path().join("moved-views");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{}.json", moved.session)),
        serde_json::to_vec(&json!({"view": moved_view, "tag_checkpoint": 100})).unwrap(),
    )
    .unwrap();
    crate::runner::test_providers::attach_with_moved_views(
        &f.endpoint.runner,
        &f.store,
        &mc,
        Some(folder.clone()),
    );
    core_turn(&runner, &moved_core, &mut moved, "moved", "MOVED_TURN").await;
    assert!(
        !folder.join(format!("{}.json", moved.session)).exists(),
        "the moved view was never installed"
    );
    let request = captures(moved.port)
        .iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("MOVED_TURN")
        })
        .unwrap_or_else(|| panic!("no request carried MOVED_TURN"))["body"]["messages"]
        .to_string();
    assert!(request.contains("MOVED_SUMMARY"), "{request}");
    for cut in ["FIRST_TURN", "SIXTH_TURN", "SEVENTH_TURN", "SECOND_SUMMARY"] {
        assert!(
            !request.contains(cut),
            "{cut} reached the moved head's model past its cut: {request}"
        );
    }
}

/// Ask the runner for a notice of session `reference` until one that `mc`, the session's
/// compaction provider, received passes `wanted`; answers its params. A notice the
/// session's own writes started may be in flight meanwhile.
async fn notice_where(
    runner: &crate::runner::Runner,
    mc: &crate::runner::test_providers::Mc,
    reference: &str,
    wanted: &dyn Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        runner.compaction_notify(reference).await.unwrap();
        if let Some(notice) = mc
            .calls_to("compaction.notice")
            .into_iter()
            .rev()
            .map(|call| call["params"].clone())
            .find(|params| wanted(params))
        {
            return notice;
        }
        assert!(
            Instant::now() < deadline,
            "no such notice: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Real Pi under a compaction provider: the prompt-size reading a notice carries names the
/// view its model request was rendered with, 0 for a request rendered with none, else the
/// view applied at it. A newer view, applied at a request the stand-in model holds in
/// flight, doesn't change that: a notice built meanwhile still reports the previous
/// reply's reading and names the older view it was measured under, so the provider doesn't
/// take it as measured under the newer one and build another view for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_reading_names_the_view_its_request_rendered_with() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = head_binding(&session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let runner = f.endpoint.runner.clone();
    let call = |binding: crate::runner::Binding, method: &'static str, params: Value| {
        let runner = runner.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        core.clone(),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    // The provider's own route, which reads the session and hands views over.
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    // A view that only puts a summary first, so it cuts nothing and asks for no marker.
    let hand_over = |version: u64| {
        let view = View::seal(
            version,
            vec![Edit::new(
                version,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec![format!("SUMMARY_{version} of what came before.")],
                    ),
                },
            )],
        );
        let accepted = call(
            provider.clone(),
            "session.apply_view",
            json!({"view": view}),
        );
        async move {
            let accepted = accepted.await;
            assert_eq!(accepted["answer"], "accepted", "{accepted}");
        }
    };
    // The session's newest entry as the provider reads it.
    let newest_entry = || {
        let page = call(
            provider.clone(),
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        );
        async move {
            let page = page.await;
            page["entries"]
                .as_array()
                .and_then(|entries| entries.last())
                .cloned()
                .unwrap_or_else(|| panic!("{page}"))
        }
    };

    // A request rendered with no view applied.
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    let first = newest_entry().await;
    assert_eq!(first["role"], "assistant", "{first}");
    let notice = notice_where(&runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == first["ordinal"]
    })
    .await;
    assert!(
        notice["conditions"]["last_prompt_tokens"].as_u64() > Some(0),
        "{notice}"
    );
    assert_eq!(notice["conditions"]["last_prompt_view"], 0, "{notice}");

    // A request rendered with view 1.
    hand_over(1).await;
    core_turn(&runner, &core, &mut pi, "second", "SECOND_TURN").await;
    let second = newest_entry().await;
    assert_eq!(second["role"], "assistant", "{second}");
    let measured = notice_where(&runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == second["ordinal"]
    })
    .await;
    assert_eq!(measured["applied_view"]["version"], 1, "{measured}");
    assert_eq!(measured["conditions"]["last_prompt_view"], 1, "{measured}");

    // View 2 applies at the next request, whose reply the stand-in model holds until it
    // is released: that reply isn't in while the notice below is built.
    hand_over(2).await;
    let mark = pi.events.len();
    call(
        core.clone(),
        "session.send",
        json!({"send_id": "third", "prompt": "THIRD_TURN HOLD_TURN"}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !captures(port)
        .iter()
        .any(|request| request["body"].to_string().contains("HOLD_TURN"))
    {
        assert!(
            Instant::now() < deadline,
            "the third request never reached the model"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let applied = call(provider.clone(), "session.applied_view", json!({})).await;
    assert_eq!(applied["view"]["version"], 2, "{applied}");
    let stale = notice_where(&runner, &mc, &reference, &|params| {
        params["applied_view"]["version"] == 2
    })
    .await;
    let prompt = newest_entry().await;
    assert_eq!(
        (prompt["role"].as_str(), &stale["newest"]["ordinal"]),
        (Some("user"), &prompt["ordinal"]),
        "the held request's reply is in: {prompt} {stale}"
    );
    assert_eq!(
        stale["conditions"]["last_prompt_tokens"], measured["conditions"]["last_prompt_tokens"],
        "{stale}"
    );
    assert_eq!(
        stale["conditions"]["last_prompt_view"], 1,
        "the reading was taken on the request rendered with view 1: {stale}"
    );

    // Once the held reply is in, its reading names view 2.
    release_held_reply(port);
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "THIRD_TURN",
            mark,
        );
    }
    let third = newest_entry().await;
    assert_eq!(third["role"], "assistant", "{third}");
    let current = notice_where(&runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == third["ordinal"]
    })
    .await;
    assert_eq!(current["conditions"]["last_prompt_view"], 2, "{current}");
}

/// Real Pi under a compaction provider: a step that thinks before it answers, its
/// thinking billed only inside its output tokens as Anthropic reports it
/// (`THINK_USAGE`), so Pi stores no reasoning count. The provider's page carries the
/// step's reasoning estimate, the output less its counted reply, under the family the
/// page names: the provider weighs the kept thinking by what it costs, not by its short
/// visible text. Every notice carrying a count names the same family.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_pages_carry_a_steps_reasoning_estimate() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let core = head_binding(&session, "prefrontal-core");
    let call = |binding: crate::runner::Binding, method: &'static str, params: Value| {
        let runner = f.endpoint.runner.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        core.clone(),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    let runner = f.endpoint.runner.clone();
    core_turn(
        &runner,
        &core,
        &mut pi,
        "thinks",
        "THINK_USAGE, then answer.",
    )
    .await;

    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = call(
        provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let family = page["token_family"]
        .as_str()
        .unwrap_or_else(|| panic!("a page of counts names no family: {page}"))
        .to_owned();
    assert!(page["token_family_exact"].is_boolean(), "{page}");
    let step = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find(|entry| entry.to_string().contains("Thought it through."))
        .unwrap_or_else(|| panic!("no reply: {page}"));
    let parts = step["parts"].as_array().unwrap();
    assert!(
        parts.iter().any(|part| part["kind"] == "reasoning"
            && part["text"] == "Weigh the request before answering it."
            && part.get("tokens").is_none()),
        "the step kept its thinking, which has no count of its own: {step}"
    );
    assert_eq!(step["usage"]["output_tokens"], 400, "{step}");
    assert!(step["usage"].get("reasoning_tokens").is_none(), "{step}");
    let text: u64 = parts
        .iter()
        .filter(|part| part["kind"] == "text")
        .map(|part| {
            part["tokens"]["count"]
                .as_u64()
                .unwrap_or_else(|| panic!("an uncounted reply: {step}"))
        })
        .sum();
    assert!(text > 0, "{step}");
    assert_eq!(
        step["reasoning_tokens"],
        json!({"count": 400 - text, "measured": false}),
        "{step}"
    );

    let deadline = Instant::now() + Duration::from_secs(20);
    while mc.calls_to("compaction.notice").is_empty() {
        assert!(Instant::now() < deadline, "no notice: {:?}", mc.calls);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let notices = mc.calls_to("compaction.notice");
    let mut counted_notices = 0;
    for notice in &notices {
        let params = &notice["params"];
        let counted = params["conditions"].get("system_tokens").is_some()
            || params["entries"].to_string().contains("\"tokens\"")
            || params["entries"].to_string().contains("reasoning_tokens");
        if counted {
            counted_notices += 1;
            assert_eq!(params["token_family"], json!(family), "{params}");
        }
    }
    assert!(
        counted_notices > 0,
        "no notice carried a count: {notices:?}"
    );
}

/// Real Pi, adopted under a plan without a compaction provider, gains one by
/// `session.refresh` (compaction contract W2.5). Its runs so far asked the module once
/// each and learned their later requests needn't ask. The provider may not call the
/// runner while the change waits. The change applies at the next run's start, and that
/// run's first request asks the module again: Setup goes to the provider for the history
/// already there, and the request carries that history unreduced. A view the provider
/// then hands over renders on the run after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_refresh_adds_a_compaction_provider() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = head_binding(&session, "prefrontal-core");
    let runner = f.endpoint.runner.clone();
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    core_turn(&runner, &core, &mut pi, "second", "SECOND_TURN").await;
    assert!(
        mc.calls_to("compaction.setup").is_empty() && mc.calls_to("compaction.notice").is_empty(),
        "a session without a compaction provider called one: {:?}",
        mc.calls.lock().unwrap()
    );

    let reply = call_as(
        &runner,
        &core,
        "session.refresh",
        json!({"plan": head_plan(true, false, false), "policy": "immediately", "generation": 1}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the added provider was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let entries = json!({"select": {"by": "after"}, "detail": "full"});
    // The applied plan still names no provider.
    let refused = call_as(&runner, &provider, "session.entries", entries.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "compaction_not_permitted", "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "no_compaction_item"}))
    );

    core_turn(&runner, &core, &mut pi, "third", "THIRD_TURN").await;
    let baseline = call_as(&runner, &core, "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{:?}", mc.calls.lock().unwrap());
    assert_eq!(setups[0]["params"]["preset"], "head", "{setups:?}");
    assert!(
        setups[0]["params"]["newest"].is_object(),
        "Setup didn't name the history already there: {setups:?}"
    );
    let request_with = |marker: &str| -> String {
        captures(port)
            .iter()
            .rfind(|request| request["body"]["messages"].to_string().contains(marker))
            .unwrap_or_else(|| panic!("no request carried {marker}"))["body"]["messages"]
            .to_string()
    };
    // With no view yet, the request carries the history from before the provider whole.
    let third = request_with("THIRD_TURN");
    for earlier in ["FIRST_TURN", "SECOND_TURN"] {
        assert!(third.contains(earlier), "{earlier} is missing: {third}");
    }

    // The provider cuts the first turn and puts a summary at the start.
    let page = call_as(&runner, &provider, "session.entries", entries)
        .await
        .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let listed = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    // Pi stores the session's system prompt as its first entry, with no parts, so the
    // first turn's prompt and reply are entries 2 and 3.
    let through = listed
        .iter()
        .find(|entry| entry["ordinal"] == 3)
        .unwrap_or_else(|| panic!("no entry 3: {page}"))["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = call_as(
        &runner,
        &provider,
        "session.apply_view",
        json!({"view": view}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.apply_view refused: {refusal:?}"));
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    core_turn(&runner, &core, &mut pi, "fourth", "FOURTH_TURN").await;
    let fourth = request_with("FOURTH_TURN");
    assert!(fourth.contains("SUMMARY_MARKER"), "{fourth}");
    assert!(
        !fourth.contains("FIRST_TURN"),
        "the cut turn reached the model: {fourth}"
    );
    assert!(fourth.contains("SECOND_TURN"), "{fourth}");
}

/// A model request that has nothing to ask the module for goes out without asking: the
/// extension joins it from the session's last request and the entries Pi appended since,
/// numbered by counting on. The same three turns (the first with a tool call) run on a Pi
/// whose session is recorded, which renders every request in full and asks every time
/// (head/record.ts), and on one that isn't. Every request the model received must be the
/// same bytes on both. On the second, only the session's first request asks the module,
/// each later one goes out joined without asking, and the compaction provider still hears
/// of every entry Pi wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_request_that_doesnt_ask_is_the_full_render() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let recording = crate::opencode2::retry_observation::start().await;
    let mut received: Vec<Vec<Value>> = Vec::new();
    for recorded in [true, false] {
        RECORDING.with(|mode| mode.set(Some(recorded)));
        let f = fixture();
        f.source.compaction.store(true, Ordering::SeqCst);
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.endpoint.runner, &f.store, &mc);
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text","text":"UNASKED_OUTPUT"}]}),
        );
        let mut pi = start_real_pi(&f).await;
        RECORDING.with(|mode| mode.set(None));
        let session = pi.session.clone();
        let core = head_binding(&session, "prefrontal-core");
        let runner = f.endpoint.runner.clone();
        let plan = head_plan(true, false, false);
        let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
        let body = serde_json::to_vec(&json!({"method": "session.adopt",
            "params": {"send_id": format!("adopt:{identity}"), "plan": plan}}))
        .unwrap();
        runner
            .dispatch(&core, &body)
            .await
            .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
        for (n, prompt) in [
            "TOOL_TURN, then answer.",
            "A second turn, with no tool.",
            "A third turn, with no tool.",
        ]
        .into_iter()
        .enumerate()
        {
            core_turn(&runner, &core, &mut pi, &format!("one-path-{n}"), prompt).await;
        }
        let requests: Vec<Value> = captures(pi.port)
            .into_iter()
            .map(|request| {
                let messages = request["body"]["messages"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                Value::Array(
                    messages
                        .into_iter()
                        .filter(|message| message["role"] != "system")
                        .collect(),
                )
            })
            .collect();
        assert_eq!(
            requests.len(),
            4,
            "a tool call and its answer, then one request a turn: {requests:?}"
        );
        // A render's report is sent after its request has gone out.
        let rows = |kind: &str| -> Vec<Value> {
            recording
                .rows(&session)
                .into_iter()
                .filter(|row| row["kind"] == kind)
                .collect()
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while rows("step_report").len() < requests.len() {
            assert!(
                Instant::now() < deadline,
                "a render went unreported: {:?}",
                rows("step_report")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let reports = rows("step_report");
        let asked: Vec<&Value> = reports.iter().map(|row| &row["asked"]).collect();
        let joined: Vec<&Value> = reports.iter().map(|row| &row["joined"]).collect();
        let went_unasked = asked
            .iter()
            .filter(|report| report["unasked_at_ms"].is_u64())
            .count();
        if recorded {
            assert_eq!(went_unasked, 0, "{asked:?}");
            assert_eq!(rows("step_asked").len(), 4, "{asked:?}");
            assert!(
                joined
                    .iter()
                    .skip(1)
                    .all(|report| report["not"] == "recorded"),
                "a recorded session joined a request: {joined:?}"
            );
        } else {
            assert_eq!(asked[0]["must"], "no_facts", "{asked:?}");
            assert_eq!(went_unasked, 3, "{asked:?}");
            assert_eq!(rows("step_asked").len(), 1, "{asked:?}");
            assert_eq!(*joined[0], json!({"not": "nothing_kept"}), "{joined:?}");
            for (n, report) in joined.iter().enumerate().skip(1) {
                assert_eq!(
                    **report,
                    json!({"short": true, "tail": 2}),
                    "request {} didn't go out joined: {joined:?}",
                    n + 1
                );
            }
        }
        // The module read what Pi wrote without being asked at a request: the newest
        // entry is stored, and the compaction provider was told of it.
        let reference = core.session_ref().unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let newest = runner.newest_stored_mid(&reference).unwrap();
            let told = newest.as_ref().is_some_and(|mid| {
                mc.calls.lock().unwrap().iter().any(|call| {
                    call["method"] == "compaction.notice"
                        && call["params"]["entries"].to_string().contains(mid.as_str())
                })
            });
            if told {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the provider wasn't told of the newest entry {newest:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        received.push(requests);
    }
    assert_eq!(
        received[0], received[1],
        "a request that went out joined without asking differs from the full render"
    );
    assert!(
        received[1][1].to_string().contains("UNASKED_OUTPUT"),
        "{}",
        received[1][1]
    );
}

struct EndsWatching<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for EndsWatching<'_> {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Core sends `prompt` and the test waits for Pi to settle the turn it starts, with no
/// extension error on the way.
async fn core_turn(
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
    pi: &mut RealPi,
    send_id: &str,
    prompt: &str,
) {
    let mark = pi.events.len();
    let body = serde_json::to_vec(
        &json!({"method": "session.send", "params": {"send_id": send_id, "prompt": prompt}}),
    )
    .unwrap();
    runner
        .dispatch(core, &body)
        .await
        .unwrap_or_else(|refusal| panic!("{prompt} refused: {refusal:?}"));
    let RealPi { rx, events, .. } = pi;
    // A message that waits for the turn before it to be stored goes out when the module's watcher
    // looks again. This fixture has none, so the test looks.
    let settled = std::sync::atomic::AtomicBool::new(false);
    let runtime = tokio::runtime::Handle::current();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !settled.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(250));
                runtime.block_on(runner.sweep());
            }
        });
        // Also when the wait panics, or the scope would wait for the watcher for ever.
        let ended = EndsWatching(&settled);
        wait(events, rx, |e| e["type"] == "agent_settled", prompt, mark);
        drop(ended);
    });
    let errors: Vec<_> = events[mark..]
        .iter()
        .filter(|e| e["type"] == "extension_error")
        .collect();
    assert!(
        errors.is_empty(),
        "extension errors in {prompt}: {errors:?}"
    );
}

/// Real Pi 1.5.0: a turn of two model steps (a `bash` call, then the answer) publishes
/// one step hint per step (`step.finished.v1`, `runner::step_events`), each a body a
/// reader decodes from the live subject, naming the step's journal entry, keyed as the
/// usage feed records it (`pi_step_ref`), and the nonzero token counts Pi stored for it,
/// all ahead of the turn's end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_two_step_turn_publishes_a_step_hint_per_step() {
    use crate::session_events::STEP_FINISHED;
    let f = fixture();
    f.endpoint.runner.set_step_message_id(true);
    let publisher =
        crate::session_events::Publisher::open(f.store.clone(), &crate::health::Health::default())
            .unwrap();
    f.endpoint.runner.set_step_publisher(publisher.clone());
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let mark = pi.events.len();
    let sent = went_out(
        &runner,
        &core,
        &json!({"send_id": "steps", "prompt": "TOOL_TURN go"}),
    )
    .await;
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "TOOL_TURN go",
            mark,
        );
    }
    let status = run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let ended = |queued: &[crate::session_events::Notice]| {
        queued.iter().position(|n| n.event_name == "turn_ended")
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let queued = loop {
        let queued = publisher.pending_for_test(0).await;
        if ended(&queued).is_some() {
            break queued;
        }
        assert!(
            Instant::now() < deadline,
            "the turn's end never reached the publisher: {queued:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let end = ended(&queued).unwrap();
    let steps: Vec<(usize, &crate::session_events::Notice)> = queued
        .iter()
        .enumerate()
        .filter(|(_, n)| n.event_name == STEP_FINISHED)
        .collect();
    assert_eq!(steps.len(), 2, "{queued:?}");
    println!("REAL_PI_STEP_FINISHED_BODY {}", steps[1].1.body);
    let hints: Vec<cortexkit_role_llm_runner::step_events::StepFinished> = steps
        .iter()
        .map(|(position, notice)| {
            assert!(
                *position < end,
                "a step hint after the turn's end: {queued:?}"
            );
            let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
            cortexkit_role_llm_runner::step_events::decode_step_finished(
                &subject,
                notice.body.as_bytes(),
            )
            .unwrap()
        })
        .collect();
    let read = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50}),
    )
    .await
    .unwrap();
    let journal: Vec<Value> = std::fs::read_to_string(session_file(pi.root.path()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for hint in &hints {
        assert_eq!(hint.view_version, Some(0), "{hint:?}");
        assert!(
            hint.tools_digest.is_some() && hint.system_digest.is_some(),
            "{hint:?}"
        );
        let reply = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == hint.step_id)
            .unwrap();
        assert_eq!(hint.message_id.as_deref(), reply["mid"].as_str());
        assert_eq!(hint.run_id, sent["run_id"].as_str().unwrap(), "{hint:?}");
        assert_eq!(hint.session_ref, core.session_ref().unwrap(), "{hint:?}");
        assert_eq!(
            (hint.harness.as_str(), hint.session.as_str()),
            ("pi", session.as_str())
        );
        assert_eq!(hint.terminal_status, "completed", "{hint:?}");
        // The hint names its step by the key the usage feed records the step under, the
        // shared derivation over the journal entry Pi wrote, never the bare entry id,
        // which is unique only within one session file.
        let entry = journal
            .iter()
            .find(|entry| entry["id"] == hint.step_id.as_str())
            .unwrap_or_else(|| panic!("no journal entry {}: {journal:?}", hint.step_id));
        let message = &entry["message"];
        let usage = &message["usage"];
        let mut recorded =
            cortexkit_usage_steps::PiEntry::new(message["provider"].as_str().unwrap());
        recorded.id = entry["id"].as_str();
        recorded.timestamp = entry["timestamp"].as_str();
        recorded.is_assistant_message = true;
        recorded.response_id = message["responseId"].as_str();
        recorded.model = message["model"].as_str();
        recorded.input = usage["input"].as_u64();
        recorded.output = usage["output"].as_u64();
        recorded.cache_read = usage["cacheRead"].as_u64();
        recorded.cache_write = usage["cacheWrite"].as_u64();
        recorded.reasoning = usage["reasoning"].as_u64();
        let key = cortexkit_usage_steps::pi_step_ref(&recorded);
        assert!(
            key.as_ref().is_some_and(|key| key.starts_with("pi:")),
            "{entry}"
        );
        assert_eq!(hint.harness_step_ref, key, "{hint:?}");
        assert_ne!(hint.harness_step_ref.as_ref(), Some(&hint.step_id));
        assert_eq!(
            (hint.provider.as_str(), hint.model.as_str()),
            ("probe", "probe")
        );
        assert!(hint.input_tokens.is_some_and(|n| n > 0), "{hint:?}");
        assert!(hint.output_tokens.is_some_and(|n| n > 0), "{hint:?}");
        // The stand-in model reports no cache or reasoning counts. Pi stores zero for
        // each, and the hint carries the counts Pi stored.
        assert_eq!(
            (
                recorded.cache_read,
                recorded.cache_write,
                recorded.reasoning
            ),
            (Some(0), Some(0), Some(0)),
            "{entry}"
        );
        assert_eq!(
            (
                hint.cached_input_tokens,
                hint.cache_write_tokens,
                hint.reasoning_tokens
            ),
            (
                recorded.cache_read,
                recorded.cache_write,
                recorded.reasoning
            ),
            "{hint:?}"
        );
        assert!(
            0 < hint.started_at_ms && hint.started_at_ms <= hint.finished_at_ms,
            "{hint:?}"
        );
    }
    assert!(hints[0].seq < hints[1].seq, "{hints:?}");
    assert_ne!(hints[0].step_id, hints[1].step_id);
    assert_eq!(hints[0].finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(hints[1].finish_reason.as_deref(), Some("stop"));
}

/// Pi stores a call's result as an entry of its own after the reply that made the call, and
/// the receipt of a send that went out with the result names that entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_rides_receipt_names_the_message_that_holds_the_result() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&pi.session, "prefrontal-core");
    let notifier = head_binding(&pi.session, "notifier");
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let ride = json!({"send_id": "ride-1", "prompt": "RIDE_REMINDER", "delivery": ["tool_result"]});
    call_as(&runner, &notifier, "session.send", ride)
        .await
        .unwrap_or_else(|refusal| panic!("the reminder was refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN go").await;
    let status = call_as(
        &runner,
        &notifier,
        "session.send_status",
        json!({"send_id": "ride-1"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.send_status refused: {refusal:?}"));
    let page = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    let message =
        crate::runner::tests_ride_receipt::named_message(&status, &page, "ride-1", "PROBE_TOOL");
    assert_eq!(message["message"]["role"], "toolResult", "{message}");
}

/// Real Pi with a plan-named sender, under a compaction provider (a stand-in Magic
/// Context). A send whose delivery list is `tool_result` waits while Pi is idle, then
/// goes out with the first request that sends a tool result: its text follows that
/// result. Every later request carries it the same way, so the request bytes before it
/// never change. The send reads as delivered with that call, the provider reads it in
/// that tool part's `delivered` list, and no message of its own holds its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_sends_a_reminder_with_the_next_tool_result() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let plan = head_plan(true, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));

    // While Pi is idle the reminder waits: it never starts a run.
    let ride = json!({"send_id": "ride-1", "prompt": "RIDE_REMINDER", "delivery": ["tool_result"]});
    let waiting = call_as(&runner, &notifier, "session.send", ride.clone())
        .await
        .unwrap_or_else(|refusal| panic!("the reminder was refused: {refusal:?}"));
    assert_eq!(waiting["state"], "pending", "{waiting}");

    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN go").await;
    let with_result: Vec<Value> = captures(port)
        .into_iter()
        .filter(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("PROBE_TOOL")
        })
        .collect();
    assert!(
        !with_result.is_empty(),
        "no request carried the tool result"
    );
    let tool_message = |request: &Value| -> String {
        request["body"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] == "tool")
            .unwrap_or_else(|| panic!("no tool message: {request}"))["content"]
            .to_string()
    };
    let first = tool_message(&with_result[0]);
    assert!(
        first.contains("PROBE_TOOL") && first.contains("RIDE_REMINDER"),
        "the reminder didn't follow the tool result: {first}"
    );
    assert!(
        first.find("PROBE_TOOL") < first.find("RIDE_REMINDER"),
        "the reminder came before the result: {first}"
    );
    // The send reads back delivered with the call it rode, and the session holds it as
    // an entry of its own, delivered with that call.
    let again = call_as(&runner, &notifier, "session.send", ride)
        .await
        .unwrap_or_else(|refusal| panic!("the reminder's status was refused: {refusal:?}"));
    assert_eq!(again["delivered"]["as"], "step", "{again}");
    assert!(again["delivered"]["call_key"].is_string(), "{again}");
    let page = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    assert!(
        page["messages"].as_array().is_some_and(|m| !m.is_empty()),
        "{page}"
    );
    // Its text lives in the tool result it rode, never in a message of its own.
    let own = page["messages"].as_array().unwrap().iter().find(|entry| {
        entry["message"].to_string().contains("RIDE_REMINDER")
            || entry["delivered_as"]["mode"] == "tool_result"
    });
    assert!(
        own.is_none(),
        "the reminder became a message of its own: {own:?}"
    );
    // The provider reads it in the carrying tool part's `delivered` list.
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let entries = call_as(
        &runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let carrying: Vec<Vec<Value>> = entries["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().cloned().unwrap_or_default())
        .filter_map(|part| part.get("delivered").and_then(Value::as_array).cloned())
        .filter(|delivered| !delivered.is_empty())
        .collect();
    assert_eq!(
        carrying.len(),
        1,
        "one tool part carries the reminder: {entries}"
    );
    let delivered = &carrying[0];
    assert_eq!(delivered.len(), 1, "{entries}");
    assert_eq!(delivered[0]["sender"], "notifier", "{entries}");
    assert_eq!(delivered[0]["text"], "RIDE_REMINDER", "{entries}");

    // A later request carries it in the same place, the same way.
    core_turn(&runner, &core, &mut pi, "after", "AFTER_TURN").await;
    let after = captures(port)
        .into_iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("AFTER_TURN")
        })
        .expect("the later turn's request");
    assert_eq!(
        tool_message(&after),
        first,
        "the later request changed the reminder"
    );
    let reminders = after["body"]["messages"]
        .to_string()
        .matches("RIDE_REMINDER")
        .count();
    assert_eq!(
        reminders, 1,
        "the reminder went out more than once: {after}"
    );

    // Pi restarts on the same session, as a hosted head does when its module restarts.
    // The reattach still opens, and the head takes a turn. Opening once looked the
    // reminder's carrier up among the tool part's stored ids, which on Pi are positions,
    // not call ids, and refused every reattach after a reminder had ridden.
    let original = session_file(pi.root.path());
    pi.stop().await;
    let mut again = start_real_pi_with(&f, &["--session".into(), original.into()]).await;
    core_turn(&runner, &core, &mut again, "reattached", "REATTACHED_TURN").await;
}

/// Real Pi with a stand-in for the Anthropic auth plugin loaded beside the extension
/// (`tests/fixtures/turn-notes-auth-pi.mjs`), which reports whether the request's model
/// takes turn notes and places each note the routing accessor's `turn_notes()` lists as a
/// system message right after its call's result. While the stand-in reports the model
/// unsupported, a template reminder listing `turn_system_cleared` first rides its tool
/// result. Once it reports the model supported, the next one lands as a note on the call
/// whose result the next request sends first, anchored by Pi's `toolCallId`, and every
/// later request lists it with the same anchor and text and carries it at the same place,
/// never appended to the result. A plain-prompt reminder with the same list still rides,
/// and the note shows to readers as a notice on its call's result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_turn_notes_reach_the_auth_plugin_on_every_later_request() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let stand_in =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/turn-notes-auth-pi.mjs");
    let mut pi = start_real_pi_with(&f, &["--extension".into(), stand_in.into()]).await;
    let port = pi.port;
    let session = pi.session.clone();
    let work = pi.root.path().join("work");
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&note_template());
    let note = |n: u64| {
        json!({"send_id": format!("note-{n}"), "delivery": ["turn_system_cleared", "tool_result"],
            "template": {"id": "note", "digest": digest, "slots": {"n": n}}})
    };
    let send = |params: Value| {
        let runner = runner.clone();
        let notifier = notifier.clone();
        async move {
            call_as(&runner, &notifier, "session.send", params)
                .await
                .unwrap_or_else(|refusal| panic!("the reminder was refused: {refusal:?}"))
        }
    };
    let support = || {
        runner
            .session(&reference)
            .unwrap()
            .and_then(|session| session.turn_notes.models.get("probe").copied())
    };
    // The stand-in's reports go out without waiting, so they are polled for.
    let reported = |expected: bool| async move {
        let deadline = Instant::now() + Duration::from_secs(30);
        while support() != Some(expected) {
            assert!(
                Instant::now() < deadline,
                "the stand-in's report never arrived: {:?}",
                support()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };

    // The model is not known to take notes: the reminder rides its tool result.
    assert_eq!(send(note(1)).await["state"], "pending");
    core_turn(&runner, &core, &mut pi, "tool-1", "TOOL_TURN one").await;
    reported(false).await;
    assert!(
        captures(port)
            .iter()
            .any(|capture| capture["body"]["messages"]
                .to_string()
                .contains("PROBE_TOOL\\n\\nNOTE 1")),
        "the reminder did not ride its tool result while the model took no notes"
    );

    // The stand-in reports the model as taking notes on the next request it sees.
    std::fs::write(work.join("supported.json"), r#"{"probe": true}"#).unwrap();
    core_turn(&runner, &core, &mut pi, "switch", "SWITCH_TURN").await;
    reported(true).await;
    assert_eq!(send(note(2)).await["state"], "pending");
    // Free text never takes system authority: the same list falls through to a ride.
    let plain = json!({"send_id": "plain-1", "prompt": "PLAIN_REMINDER",
        "delivery": ["turn_system_cleared", "tool_result"]});
    assert_eq!(send(plain).await["state"], "pending");
    core_turn(&runner, &core, &mut pi, "tool-2", "TOOL_TURN two").await;
    core_turn(&runner, &core, &mut pi, "after", "AFTER_TURN").await;

    // What the stand-in was given: from the request that landed the note on, every
    // request lists exactly that note, with the same anchor and text.
    let seen: Vec<Value> = std::fs::read_to_string(work.join("seen.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let first = seen
        .iter()
        .position(|line| {
            line["notes"]
                .as_array()
                .is_some_and(|notes| !notes.is_empty())
        })
        .unwrap_or_else(|| panic!("no request listed a note: {seen:?}"));
    let anchor = seen[first]["notes"][0]["after_tool_use_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(anchor.starts_with("call_probe_"), "{seen:?}");
    assert!(seen.len() >= first + 2, "no later request: {seen:?}");
    for line in &seen[first..] {
        assert_eq!(
            line["notes"],
            json!([{"after_tool_use_id": anchor, "text": "NOTE 2"}]),
            "{seen:?}"
        );
        assert_eq!(line["placed"], json!([anchor]), "{seen:?}");
    }
    // What the model received: each of those requests carries the note right after the
    // result of its call, once, and never inside a tool result.
    let carrying: Vec<Vec<Value>> = captures(port)
        .iter()
        .map(|capture| {
            capture["body"]["messages"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|list| {
            list.iter()
                .any(|m| m["role"] == "system" && m["content"] == "NOTE 2")
        })
        .collect();
    assert_eq!(carrying.len(), seen.len() - first, "{carrying:?}");
    for list in &carrying {
        let at = list
            .iter()
            .position(|m| m["role"] == "tool" && m["tool_call_id"] == anchor.as_str())
            .unwrap_or_else(|| panic!("no result of {anchor}: {list:?}"));
        assert_eq!(
            list[at + 1],
            json!({"role": "system", "content": "NOTE 2"}),
            "{list:?}"
        );
        let text = Value::Array(list.clone()).to_string();
        assert_eq!(text.matches("NOTE 2").count(), 1, "{text}");
        assert!(text.contains("PLAIN_REMINDER"), "{text}");
    }
    // The note's receipt names the stored result of its call, and readers see it as a notice
    // on that result.
    let receipt = send(note(2)).await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    let facts = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    let notices: Vec<Value> = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["message"]["message"]["toolCallId"] == anchor.as_str())
        .inspect(|entry| assert_eq!(receipt["delivered"]["ref"], entry["mid"], "{receipt}"))
        .flat_map(|entry| entry["notices"].as_array().cloned().unwrap_or_default())
        .filter(|notice| notice["send_id"] == "note-2")
        .collect();
    assert_eq!(notices.len(), 1, "{facts}");
    assert_eq!(notices[0]["delivered_as"], "turn_system_cleared", "{facts}");
    assert_eq!(notices[0]["text"], "NOTE 2", "{facts}");
    assert!(
        !facts
            .to_string()
            .contains("\"mode\":\"turn_system_cleared\""),
        "the note became a message of its own: {facts}"
    );
}

/// Real Pi with the auth-plugin stand-in (`tests/fixtures/turn-notes-auth-pi.mjs`), which
/// reports that it places plan notes for the model and places each one the routing
/// accessor's `plan_notes()` lists right after the user message its timestamp names. A
/// plan change under `notes_until_rebuild` keeps the run's system text and tools in effect;
/// the next run's first request carries the owner's note and the tool-removal sentence
/// right after that run's prompt, and every later request, of that run and the next,
/// carries them at the same place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), python3 and --features test-support"]
async fn real_pi_head_a_waiting_plan_change_reaches_the_model_as_a_plan_note() {
    let f = fixture();
    let stand_in =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/turn-notes-auth-pi.mjs");
    let mut pi = start_real_pi_with(&f, &["--extension".into(), stand_in.into()]).await;
    let port = pi.port;
    let session = pi.session.clone();
    std::fs::write(
        pi.root.path().join("work/supported.json"),
        r#"{"probe": true}"#,
    )
    .unwrap();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan.clone()}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    // The stand-in's report goes out without waiting, so it is polled for.
    let deadline = Instant::now() + Duration::from_secs(30);
    while runner
        .reported_plan_note_form(&reference, Some("probe"))
        .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "the stand-in never reported plan-note support"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed Pi system".into());
    const NOTE: &str = "PLAN_NOTE: you now review code.";
    // Samples for the plan owner's readers: set THALAMUS_RECORD_PI_PLAN_NOTES to a folder
    // to write Pi's describe, a refresh refused for its missing note, and the accepted one.
    let record = std::env::var_os("THALAMUS_RECORD_PI_PLAN_NOTES").map(std::path::PathBuf::from);
    let write = |name: &str, body: &Value| {
        if let Some(dir) = &record {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join(name), serde_json::to_vec_pretty(body).unwrap()).unwrap();
        }
    };
    let describe = call_as(&runner, &core, "role.describe", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("role.describe refused: {refusal:?}"));
    write("pi-describe.reply.json", &describe);
    let missing = json!({"plan": changed_plan(plan.clone()), "policy": "notes_until_rebuild",
        "generation": 1});
    let refused = call_as(&runner, &core, "session.refresh", missing.clone())
        .await
        .expect_err("a system-text change without its note is refused");
    assert_eq!(refused.code, "invalid_params", "{refused:?}");
    assert_eq!(refused.detail.as_ref().unwrap()["field"], "system_note");
    write("refresh-missing-note.request.json", &missing);
    write(
        "refresh-missing-note.refusal.json",
        &json!({"code": refused.code, "message": refused.message, "detail": refused.detail}),
    );
    let request = json!({"plan": changed_plan(plan), "policy": "notes_until_rebuild",
        "generation": 1, "system_note": NOTE});
    let accepted = call_as(&runner, &core, "session.refresh", request.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.refresh refused: {refusal:?}"));
    write("refresh-notes-until-rebuild.request.json", &request);
    write("refresh-notes-until-rebuild.reply.json", &accepted);
    assert_eq!(accepted["applies_from_next_run"], false, "{accepted}");

    let before = captures(port).len();
    core_turn(&runner, &core, &mut pi, "noted", "NOTED_TURN").await;
    core_turn(&runner, &core, &mut pi, "after", "AFTER_TURN").await;
    let removal = cortexkit_role_llm_runner::plan_notes::tool_removal("knowhow");
    let requests: Vec<Value> = captures(port).split_off(before);
    assert!(requests.len() >= 2, "{requests:?}");
    for request in &requests {
        let body = &request["body"];
        let text = body.to_string();
        assert!(
            text.contains("Frozen Pi system") && !text.contains("Changed Pi system"),
            "the change applied before its reconcile point: {body}"
        );
        let messages = body["messages"].as_array().unwrap();
        let prompt = messages
            .iter()
            .position(|m| m["role"] == "user" && m["content"].to_string().contains("NOTED_TURN"))
            .unwrap_or_else(|| panic!("the run's prompt is missing: {body}"));
        assert_eq!(
            messages[prompt + 1],
            json!({"role": "system", "content": NOTE}),
            "{body}"
        );
        assert_eq!(
            messages[prompt + 2],
            json!({"role": "system", "content": removal}),
            "{body}"
        );
        let notes = messages
            .iter()
            .filter(|m| m["role"] == "system" && m["content"] == NOTE)
            .count();
        assert_eq!(
            notes, 1,
            "the note is placed once, after its run's prompt: {body}"
        );
    }
    let baseline = call_as(&runner, &core, "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
    assert_eq!(runner.listed_plan_notes(&reference).unwrap().len(), 1);
}

/// The time Pi wrote journal entry `entry`, in Unix milliseconds.
fn pi_written_at(entry: &Value) -> u64 {
    let stamp = entry["timestamp"].as_str().unwrap();
    let at = async_nats::datetime::parse_rfc3339(stamp).unwrap();
    u64::try_from(at.unix_timestamp_nanos() / 1_000_000).unwrap()
}

/// Real Pi: each tool call is served with its key, `<Pi session id>/<reply entry
/// id>/<call id>`, on read display facts, display rows and live tool events. Read display
/// facts and display rows also carry the schema pin it ran under (the digest of the tool
/// definition the plan froze for it) and its two times, when the module dispatched the
/// call and when its answer was recorded: after Pi stored the reply making the call, and
/// before Pi stored the call's result. A send that rode the call's result is
/// served as a notice on the result entry that carried it, under the same key, and
/// announced live when it landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_serves_call_keys_times_and_ride_notices() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let plan = head_plan(false, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let ride = json!({"send_id": "ride-1", "prompt": "RIDE_REMINDER", "delivery": ["tool_result"]});
    call_as(&runner, &notifier, "session.send", ride.clone())
        .await
        .unwrap_or_else(|refusal| panic!("the reminder was refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN go").await;

    let facts = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    let entries = facts["messages"].as_array().unwrap();
    let reply = entries
        .iter()
        .find(|entry| !entry["tool_times"].is_null())
        .unwrap_or_else(|| panic!("no reply made a call: {facts}"));
    let call = reply["message"]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "toolCall")
        .unwrap();
    let call_id = call["id"].as_str().unwrap();
    let key = format!("{session}/{}/{call_id}", reply["mid"].as_str().unwrap());
    let result = entries
        .iter()
        .find(|entry| entry["message"]["message"]["toolCallId"] == call_id)
        .unwrap_or_else(|| panic!("no result entry for {call_id}: {facts}"));
    let time = &reply["tool_times"][0];
    assert_eq!(time["tool_call_id"], call_id, "{reply}");
    assert_eq!(time["call_key"], key, "{reply}");
    let at = |member: &str| {
        time[member]
            .as_u64()
            .unwrap_or_else(|| panic!("no {member}: {reply}"))
    };
    assert!(
        pi_written_at(&reply["message"]) <= at("started_at")
            && at("started_at") <= at("finished_at")
            && at("finished_at") <= pi_written_at(&result["message"]),
        "the call's times fall between the reply's and the result's writes: {reply}"
    );
    assert!(
        time["schema_pin"]
            .as_str()
            .is_some_and(|pin| !pin.is_empty()),
        "the call ran in the module under a recorded pin: {reply}"
    );
    assert_eq!(reply["tool_calls"][0]["call_key"], key, "{reply}");
    // The ride is a notice on the result entry that carried it, and nowhere else.
    let notice = json!([{"part": 0, "call_key": key, "send_id": "ride-1", "sender": "notifier",
        "text": "RIDE_REMINDER", "delivered_as": "tool_result"}]);
    assert_eq!(result["notices"], notice, "{result}");
    assert_eq!(
        entries
            .iter()
            .filter(|entry| entry.get("notices").is_some())
            .count(),
        1,
        "{facts}"
    );
    let receipt = call_as(&runner, &notifier, "session.send", ride)
        .await
        .unwrap_or_else(|refusal| panic!("the reminder's status was refused: {refusal:?}"));
    assert_eq!(receipt["delivered"]["call_key"], key, "{receipt}");

    let display = call_as(
        &runner,
        &core,
        "session.history",
        json!({"limit": 50, "form": "display"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.history refused: {refusal:?}"));
    let row = |mid: &Value| {
        display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == *mid)
            .unwrap()["row"]
            .clone()
    };
    let shown = row(&reply["mid"]);
    let part = shown["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_call")
        .unwrap();
    assert_eq!(part["call_key"], key, "{shown}");
    assert_eq!(part["schema_pin"], time["schema_pin"], "{shown}");
    assert_eq!(part["started_at"], time["started_at"], "{shown}");
    assert_eq!(part["finished_at"], time["finished_at"], "{shown}");
    assert_eq!(row(&result["mid"])["notices"], notice);

    let mut live = runner
        .subscribe(&core, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let events: Vec<Value> = runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .map(|frame| frame["event"].clone())
        .filter(|event| event["type"].is_string())
        .collect();
    for kind in ["tool_started", "tool_finished"] {
        let event = events
            .iter()
            .find(|event| event["type"] == kind && event["tool_call_id"] == call_id)
            .unwrap_or_else(|| panic!("no {kind}: {events:?}"));
        assert_eq!(event["call_key"], key, "{event}");
    }
    let delivered: Vec<&Value> = events
        .iter()
        .filter(|event| event["type"] == "notice_delivered")
        .collect();
    assert_eq!(
        delivered,
        [
            &json!({"type": "notice_delivered", "mid": result["mid"], "part": 0, "call_key": key,
            "send_id": "ride-1", "sender": "notifier", "text": "RIDE_REMINDER"})
        ],
        "{events:?}"
    );
}

/// Real Pi 1.5.0: a run that calls a plan tool lists the call on `run.tool_calls` with its
/// key, `<Pi session id>/<reply entry id>/<call id>` (the key `session.read` serves for
/// it), the module it ran in, its outcome and the size of the result Pi stored for it, at
/// the ordinals of the reply making it and of that result. A restarted module, reading
/// Pi's journal cold, lists it the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_lists_a_runs_tool_calls() {
    let f = fixture();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN go").await;
    // Pi settles the turn before the extension has handed the module its entries, so the
    // run's history is read once the runner has ended the run, which waits for them.
    let sent = went_out(
        &runner,
        &core,
        &json!({"send_id": "tool", "prompt": "TOOL_TURN go"}),
    )
    .await;
    let ended = run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    let head = call_as(&runner, &core, "session.head", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.head refused: {refusal:?}"));
    let run_id = head["last_run_state"]["run_id"].clone();
    assert!(run_id.is_string(), "{head}");
    let entries = served_entries(&runner, &core).await;
    let reply = entries
        .values()
        .find(|entry| {
            entry["message"]["message"]["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "toolCall"))
        })
        .unwrap_or_else(|| panic!("no reply made a call: {entries:?}"));
    let call = reply["message"]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "toolCall")
        .unwrap();
    let call_id = call["id"].as_str().unwrap();
    let result = entries
        .values()
        .find(|entry| entry["message"]["message"]["toolCallId"] == call_id)
        .unwrap_or_else(|| panic!("no result entry for {call_id}: {entries:?}"));
    let key = format!("{session}/{}/{call_id}", reply["mid"].as_str().unwrap());
    assert_eq!(reply["tool_calls"][0]["call_key"], key, "{reply}");
    let result_bytes = serde_json::to_vec(&result["message"]["message"]["content"])
        .unwrap()
        .len();
    let listed = call_as(&runner, &core, "run.tool_calls", json!({"run_id": run_id}))
        .await
        .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"));
    assert_eq!(
        listed,
        json!({"run_id": run_id, "calls": [{"tool_call_id": call_id, "call_key": key,
            "name": "bash", "args": call["arguments"], "outcome": "succeeded",
            "result_bytes": result_bytes, "dispatched_to": "aft", "ordinal": reply["ordinal"],
            "position": 0, "result_ordinal": result["ordinal"]}]}),
        "{listed}"
    );

    let restarted = restarted(&f);
    restarted.runner.forget_cached_bodies(&reference(&session));
    let again = call_as(
        &restarted.runner,
        &core,
        "run.tool_calls",
        json!({"run_id": run_id}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("run.tool_calls refused after a restart: {refusal:?}"));
    assert_eq!(again, listed);
}

/// Real Pi: a reader that opens a session while one of its calls runs attaches `"live"`,
/// as an app does, and first gets the running step's controls, under the cursors they
/// were stored with, then the display snapshot: the call's start, with its name,
/// arguments and key, and the reply's start if it went out. Without them the reader
/// would show nothing running until the call returned. Pi runs a reply's calls before
/// the runner stores the reply, and the reply's start waits for that, so the step's
/// first control is the call's start. The call's finish and the reply's start follow
/// live, nothing starts twice, and with the run over a live attach replays nothing. Set
/// `PI_BIN` to the pinned `pi` binary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_live_attach_mid_call_replays_the_steps_controls() {
    let control_frames = |frames: &[Value]| -> Vec<(Value, Value)> {
        frames
            .iter()
            .filter(|frame| frame["kind"] == "control")
            .map(|frame| (frame["cursor"].clone(), frame["event"].clone()))
            .collect()
    };
    let f = fixture();
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    // The call runs until the test lets it return.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let mut before_turn = runner
        .subscribe(&core, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mark = pi.events.len();
    let before_dispatch = crate::now().0;
    call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "mid-call", "prompt": "TOOL_TURN go"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the turn was refused: {refusal:?}"));
    let live_start = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(frame) = runner
                .poll(&mut before_turn)
                .unwrap()
                .into_iter()
                .find(|frame| {
                    frame["event"]["type"] == "tool_started" && frame["event"]["name"] == "bash"
                })
            {
                break frame;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the already attached subscriber never got the running call's start");
    println!("PI_LIVE_START {live_start}");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            Instant::now() < deadline,
            "the call never reached its provider"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let running_at = crate::now().0;
    // The session's history so far, once it holds the running call's start.
    let mut from_start = runner
        .subscribe(&core, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut history: Vec<Value> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    let (holder, call) = loop {
        history.extend(runner.poll(&mut from_start).unwrap());
        if let Some((_, started)) = control_frames(&history)
            .into_iter()
            .find(|(_, event)| event["type"] == "tool_started")
        {
            break (
                started["mid"].as_str().unwrap().to_owned(),
                started["tool_call_id"].as_str().unwrap().to_owned(),
            );
        }
        assert!(
            Instant::now() < deadline,
            "the running call never started: {history:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let history = control_frames(&history);
    let start = history
        .iter()
        .find(|(_, event)| {
            event["type"] == "tool_started" && event["tool_call_id"] == call.as_str()
        })
        .unwrap()
        .1
        .clone();
    // The step's controls as stored: from the first control of its reply to now.
    let first = history
        .iter()
        .position(|(_, event)| {
            event["mid"] == holder.as_str()
                && matches!(
                    event["type"].as_str(),
                    Some("message_started" | "tool_started")
                )
        })
        .unwrap();
    let step = &history[first..];

    let mut live = runner
        .subscribe(&core, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let attached = runner.poll(&mut live).unwrap();
    let snapshot = attached
        .iter()
        .position(|frame| frame["kind"] == "display")
        .unwrap_or_else(|| panic!("no display snapshot while the call runs: {attached:?}"));
    assert_eq!(
        attached[snapshot]["event"]["type"], "display_reset",
        "{attached:?}"
    );
    let replayed = control_frames(&attached[..snapshot]);
    // Anything stored since the history was read follows the step's controls read there.
    assert!(
        replayed.starts_with(step),
        "a live attach mid-call replays the step's stored controls, with their cursors, \
         before the display snapshot; expected {step:?}: {attached:?}"
    );
    assert!(
        control_frames(&attached[snapshot..]).is_empty(),
        "{attached:?}"
    );
    let replayed_start = replayed
        .iter()
        .find(|(_, event)| {
            event["type"] == "tool_started" && event["tool_call_id"] == call.as_str()
        })
        .unwrap_or_else(|| panic!("the running call's start wasn't replayed: {attached:?}"))
        .1
        .clone();
    assert_eq!(replayed_start["name"], "bash", "{replayed_start}");
    let started_at = replayed_start["started_at"]
        .as_u64()
        .expect("recorded Pi dispatch time");
    assert!(
        (before_dispatch..=running_at).contains(&started_at),
        "{replayed_start}"
    );
    assert_eq!(
        replayed_start["call_key"],
        json!(format!("{session}/{holder}/{call}")),
        "{replayed_start}"
    );
    assert_eq!(
        replayed_start["arguments"], start["arguments"],
        "{replayed_start}"
    );
    assert!(
        serde_json::from_str::<Value>(replayed_start["arguments"].as_str().unwrap_or_default())
            .is_ok_and(|arguments| arguments.is_object()),
        "{replayed_start}"
    );
    let live_event = &live_start["event"];
    assert_eq!(live_event["call_key"], replayed_start["call_key"]);
    let arguments: Value = serde_json::from_str(live_event["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(
        arguments,
        json!({"command": "printf PROBE_TOOL"}),
        "{live_start}"
    );
    assert_eq!(live_event["arguments_truncated"], false, "{live_start}");
    assert!(
        live_event["schema_pin"]
            .as_str()
            .is_some_and(|pin| pin.starts_with("tp1:bash:")),
        "no schema pin on the live start: {live_start}"
    );

    // The call returns: the live events follow the replay, the call's finish among them.
    let before_answer = crate::now().0;
    gate.add_permits(1);
    wait(
        &mut pi.events,
        &pi.rx,
        |e| e["type"] == "agent_settled",
        "the turn",
        mark,
    );
    let mut events: Vec<Value> = replayed.iter().map(|(_, event)| event.clone()).collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !events.iter().any(|e| e["type"] == "run_finished") {
        assert!(
            Instant::now() < deadline,
            "the run never finished: {events:?}"
        );
        events.extend(
            runner
                .poll(&mut live)
                .unwrap()
                .into_iter()
                .map(|frame| frame["event"].clone())
                .filter(|event| event["type"].is_string()),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
    let of_call = |kind: &str| {
        events
            .iter()
            .filter(|e| e["type"] == kind && e["tool_call_id"] == call.as_str())
            .count()
    };
    assert_eq!(of_call("tool_started"), 1, "{kinds:?}");
    assert_eq!(of_call("tool_finished"), 1, "{kinds:?}");
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "message_started" && e["mid"] == holder.as_str())
            .count(),
        1,
        "{kinds:?}"
    );
    let finished = events
        .iter()
        .find(|e| e["type"] == "tool_finished" && e["tool_call_id"] == call.as_str())
        .unwrap();
    assert_eq!(finished["outcome"], "ok", "{finished}");
    let finished_at = finished["finished_at"]
        .as_u64()
        .expect("recorded Pi answer time");
    assert!(
        (before_answer..=crate::now().0).contains(&finished_at),
        "{finished}"
    );
    crate::runner::subscribe::print_call_times_sample("pi", &replayed_start, finished);
    assert_eq!(
        finished["call_key"], replayed_start["call_key"],
        "{finished}"
    );

    // With the run over, nothing is in flight: a live attach replays no control.
    let mut idle = runner
        .subscribe(&core, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let frames = runner.poll(&mut idle).unwrap();
    assert!(control_frames(&frames).is_empty(), "{frames:?}");
}

/// Process CPU time used so far, every thread, user and system, in microseconds.
fn process_cpu_us() -> u64 {
    crate::tests::process_cpu_us()
}

/// Wait until no notice is being prepared or sent for `session_ref`.
async fn wait_for_notices(runner: &Arc<crate::runner::Runner>, session_ref: &str) {
    let compaction = runner.compaction().unwrap();
    for _ in 0..4_000 {
        if !compaction
            .notices
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(session_ref)
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("the notice for {session_ref} didn't finish");
}

/// Pi has written the journal `rows` to `session`'s file (any the file doesn't hold yet
/// are appended, as Pi wrote them): the module takes them in from there, which fills the
/// runner's index of the session's entries.
async fn hand_over_entries(
    endpoint: &Arc<Endpoint>,
    _token: &str,
    session: &str,
    _lineage: &str,
    rows: &[Value],
) {
    use crate::runner::store::harness_content::ContentLocator;
    let key = reference(session);
    let record = endpoint.runner.session(&key).unwrap().unwrap();
    let Some(ContentLocator::Pi { file, .. }) = record.content else {
        panic!("{session} has no journal");
    };
    let mut journal = std::fs::read_to_string(&file).unwrap();
    let held: std::collections::BTreeSet<String> = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|entry| entry["id"].as_str().map(str::to_owned))
        .collect();
    let mut appended = false;
    for row in rows {
        if !row["id"].as_str().is_some_and(|id| held.contains(id)) {
            journal.push_str(&format!("{row}\n"));
            appended = true;
        }
    }
    if appended {
        std::fs::write(&file, journal).unwrap();
    }
    endpoint.take_in(&key, false).await.unwrap();
}

/// Appends `count` journal entries to `lines` in Pi 1.4.0's shape, in turns of four: a
/// prompt, a reply calling a tool, its result and a final reply. Answers the newest id.
fn pi_turns(
    lines: &mut Vec<String>,
    parent: Option<String>,
    from: usize,
    count: usize,
) -> Option<String> {
    pi_turns_at(lines, parent, from, count, "2026-11-04T10:00:00.000Z")
}

/// [`pi_turns`], with the journal entries stamped `at` (RFC 3339).
fn pi_turns_at(
    lines: &mut Vec<String>,
    parent: Option<String>,
    from: usize,
    count: usize,
    at: &str,
) -> Option<String> {
    pi_turns_sized(lines, parent, from, count, at, 200)
}

/// [`pi_turns_at`], with `text_bytes` of text in each prompt, result and reply.
fn pi_turns_sized(
    lines: &mut Vec<String>,
    mut parent: Option<String>,
    from: usize,
    count: usize,
    at: &str,
    text_bytes: usize,
) -> Option<String> {
    let text = "x".repeat(text_bytes);
    for n in from..from + count {
        let id = format!("e{n}");
        let message = match n % 4 {
            0 => json!({"role": "user", "content": format!("prompt {n} {text}"), "timestamp": 1}),
            1 => {
                json!({"role": "assistant", "content": [{"type": "toolCall", "id": format!("call{n}"),
                "name": "read", "arguments": {"path": format!("f{n}")}}], "stopReason": "toolUse",
                "provider": "test", "model": "pi-model", "timestamp": 2,
                "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
            }
            2 => {
                json!({"role": "toolResult", "toolCallId": format!("call{}", n - 1), "toolName": "read",
                "content": [{"type": "text", "text": format!("result {n} {text}")}], "isError": false, "timestamp": 3})
            }
            _ => {
                json!({"role": "assistant", "content": [{"type": "text", "text": format!("reply {n} {text}")}],
                "stopReason": "stop", "provider": "test", "model": "pi-model", "timestamp": 4,
                "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
            }
        };
        lines.push(json!({"type": "message", "id": id, "parentId": parent, "timestamp": at, "message": message}).to_string());
        parent = Some(id);
    }
    parent
}

/// The module's process CPU per model step of a Pi head under a compaction provider, at
/// 1,000, 150,000 and 500,000 journal entries. Pi appends one turn before each step and
/// reports its loop busy, as its extension does; the extension hands the module the
/// turn's new entries on the batch route, the module sends the provider the notice that
/// batch starts and serves the step, and Pi reports idle. At every size the provider's
/// view keeps the newest 500 entries, and every 50 steps it hands over a new view that
/// cuts back to the newest 500, as a provider folding a growing session does: so every
/// size renders the same window, and only the history before the cut differs. 200
/// measured steps per size after 3 warm-up steps, which shows whether what a longer
/// history adds is constant or grows with it. The step that runs Setup, the first view's
/// handover, the first step under it and each later handover are reported apart. Where
/// the whole history is over the model's window, the step that runs Setup asks the
/// provider for a view, and the provider answers with the view the handover after the
/// step brings again under the next version (`setup_step_ride_brought_a_view`). Prints
/// the median, the 95th percentile, peak memory and every step's CPU. Run in release mode
/// with `--nocapture`; `THALAMUS_COST_SIZES` (comma-separated) measures only those sizes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn pi_step_cost_at_1k_and_150k_entries() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    const KEPT: usize = 500;
    const WARM_UP: usize = 3;
    const EVERY: usize = 50;
    // `THALAMUS_COST_SIZES` (comma-separated) measures only those sizes.
    let chosen: Option<Vec<usize>> = std::env::var("THALAMUS_COST_SIZES").ok().map(|sizes| {
        sizes
            .split(',')
            .map(|size| size.trim().parse().unwrap())
            .collect()
    });
    let sizes: Vec<(usize, usize)> = match &chosen {
        Some(chosen) => chosen.iter().map(|size| (*size, 200)).collect(),
        None => [1_000, 150_000, 500_000].map(|size| (size, 200)).to_vec(),
    };
    let resident = || {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("VmRSS"))
                    .map(|line| {
                        line.split_whitespace()
                            .nth(1)
                            .unwrap_or("0")
                            .parse::<u64>()
                            .unwrap_or(0)
                    })
            })
            .unwrap_or(0)
    };
    for (size, steps) in sizes {
        let f = fixture();
        f.source.compaction.store(true, Ordering::SeqCst);
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.endpoint.runner, &f.store, &mc);
        let session = format!("bench-{size}");
        let reference = reference(&session);
        let file = f._dir.path().join(format!("{session}.jsonl"));
        let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
            "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
        .to_string()];
        let mut leaf = pi_turns(&mut lines, None, 0, size);
        std::fs::write(&file, lines.join("\n") + "\n").unwrap();
        let mut open_payload = payload(&session);
        open_payload["session_file"] = json!(file);
        open_payload["launch"] = json!(launch_for_file(&f, &file));
        open_payload["model"]["context_window"] = json!(1_000_000);
        open_payload["model"]["max_output_tokens"] = json!(32_000);
        let (_, opened) = f
            .endpoint
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
            .await;
        assert_ne!(opened["accepted"], false, "{opened}");
        let token = opened["session_token"].as_str().unwrap().to_owned();
        let runner = f.endpoint.runner.clone();
        let lineage = runner.session(&reference).unwrap().unwrap().lineage;
        let history: Vec<Value> = lines[1..]
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
        drop(history);
        // Each step: Pi's extension hands over the turn's new entries, the module sends
        // the provider their notice, and serves the step.
        let pi = &f.pi;
        let step = |at: u64, appended: Vec<Value>| {
            let endpoint = f.endpoint.clone();
            let runner = runner.clone();
            let token = token.clone();
            let session = session.clone();
            let reference = reference.clone();
            let lineage = lineage.clone();
            async move {
                let started = Instant::now();
                let cpu = process_cpu_us();
                // Pi's loop is busy while a turn runs and idle once it settles, as Pi's
                // RPC events say; settling is what ends the person's run.
                if !appended.is_empty() {
                    pi.emit(json!({"type": "agent_start"}));
                    pi.until_busy(Some(true)).await;
                }
                hand_over_entries(&endpoint, &token, &session, &lineage, &appended).await;
                // The batch starts the provider's notice in the background, as it does in
                // production; the step waits until it's sent, so its cost lands here.
                wait_for_notices(&runner, &reference).await;
                let (_, answer) = endpoint
                    .exchange(
                        &token,
                        shim_v4::PI_STEP,
                        json!({"protocol_version": 4,
                        "request_id": uuid::Uuid::new_v4(), "session_id": session, "at_ms": at}),
                    )
                    .await;
                assert!(answer.get("refused").is_none(), "{answer}");
                if !appended.is_empty() {
                    pi.emit(json!({"type": "agent_settled", "aborted": false}));
                    pi.until_busy(Some(false)).await;
                    runner.host_reported(&reference).await;
                }
                (process_cpu_us() - cpu, started.elapsed().as_micros() as u64)
            }
        };
        let mut provider = head_binding(&session, "magic-context");
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        // The provider's view: a summary at the start, and a cut that keeps the newest
        // `KEPT` entries of `total`. Each turn is four entries, so the cut falls on a
        // turn's final reply and never splits a tool call from its result.
        let view_of = |total: usize, version: u64| {
            View::seal(
                version,
                vec![
                    Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "head",
                                Role::User,
                                vec!["summary".into()],
                            ),
                        },
                    ),
                    Edit::new(
                        version,
                        EditOp::Cut {
                            through: format!("e{}", total - KEPT - 1),
                        },
                    ),
                ],
            )
        };
        let mut version = 0u64;
        let hand_over = |total: usize, version: u64| {
            let runner = runner.clone();
            let provider = provider.clone();
            let view = view_of(total, version);
            async move {
                let cpu = process_cpu_us();
                let accepted = call_as(
                    &runner,
                    &provider,
                    "session.apply_view",
                    json!({"view": view}),
                )
                .await
                .unwrap_or_else(|refusal| panic!("apply_view refused: {refusal:?}"));
                assert_eq!(accepted["answer"], "accepted", "{accepted}");
                process_cpu_us() - cpu
            }
        };
        eprintln!(
            "pi step cost: entries={size} after handover rss_kib={}",
            resident()
        );
        // The step that runs Setup renders the whole history. Its size never makes it ride
        // or keeps it from the model: the runner's estimate decides nothing, so no ride is
        // asked whatever the size, and the first view comes in the handover after the
        // step. A scripted ride answer is kept for a ride some other cause would make.
        *mc.ride_view.lock().unwrap() = Some(json!(view_of(size, 1)));
        let (setup_cpu, _) = step(1, Vec::new()).await;
        // Every later view comes in a handover.
        mc.ride_view.lock().unwrap().take();
        let setup_ride = !mc.calls_to("compaction.ride").is_empty();
        if setup_ride {
            version = 1;
        }
        eprintln!(
            "pi step cost: entries={size} after setup step rss_kib={}",
            resident()
        );
        version += 1;
        let first_handover = hand_over(size, version).await;
        let mut next = size;
        // A turn typed on the head after it attached: stamped now, so the runner counts
        // it a person's turn (history from before the attach starts no run).
        let turn = |leaf: Option<String>, next: &mut usize| {
            let mut appended = Vec::new();
            let at = now_rfc3339();
            let leaf = pi_turns_at(&mut appended, leaf, *next, 4, &at);
            *next += 4;
            let mut journal = std::fs::OpenOptions::new()
                .append(true)
                .open(&file)
                .unwrap();
            writeln!(journal, "{}", appended.join("\n")).unwrap();
            let rows: Vec<Value> = appended
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            (leaf, rows)
        };
        let appended;
        (leaf, appended) = turn(leaf, &mut next);
        eprintln!(
            "pi step cost: entries={size} after first view rss_kib={}",
            resident()
        );
        let (applies_cpu, _) = step(2, appended).await;
        eprintln!(
            "pi step cost: entries={size} after first step under it rss_kib={}",
            resident()
        );
        for n in 0..WARM_UP {
            let appended;
            (leaf, appended) = turn(leaf, &mut next);
            step(3 + n as u64, appended).await;
        }
        let mut cpus = Vec::with_capacity(steps);
        let mut walls = Vec::with_capacity(steps);
        let mut handovers = Vec::new();
        for n in 0..steps {
            if n > 0 && n % EVERY == 0 {
                version += 1;
                handovers.push(hand_over(next, version).await);
            }
            let appended;
            (leaf, appended) = turn(leaf, &mut next);
            let (cpu, wall) = step(10 + n as u64, appended).await;
            if n % 10 == 0 {
                eprintln!(
                    "pi step cost: entries={size} step {n} rss_kib={}",
                    resident()
                );
            }
            cpus.push(cpu);
            walls.push(wall);
        }
        let mut sorted = cpus.clone();
        sorted.sort_unstable();
        let at = |q: f64| sorted[((sorted.len() as f64 - 1.0) * q).round() as usize];
        eprintln!("pi step cost: entries={size} setup_step_cpu_us={setup_cpu} first_view_handover_cpu_us={first_handover} first_step_under_a_view_cpu_us={applies_cpu} setup_step_ride_brought_a_view={setup_ride}");
        eprintln!("pi step cost: entries={size} later_view_handovers_cpu_us={handovers:?}");
        // The process's peak resident memory so far, where the system reports it.
        let peak = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("VmHWM"))
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        eprintln!("pi step cost: entries={size} peak_memory {peak}");
        eprintln!(
            "pi step cost: entries={size} steps={steps} cpu_us median={} p95={} min={} max={}",
            at(0.5),
            at(0.95),
            sorted[0],
            sorted[sorted.len() - 1]
        );
        let mut first: Vec<u64> = cpus[..EVERY.min(cpus.len())].to_vec();
        first.sort_unstable();
        eprintln!(
            "pi step cost: entries={size} first_{EVERY}_steps cpu_us median={} p95={}",
            first[first.len() / 2],
            first[((first.len() as f64 - 1.0) * 0.95).round() as usize]
        );
        eprintln!("pi step cost: entries={size} raw_cpu_us={cpus:?}");
        eprintln!("pi step cost: entries={size} raw_wall_us={walls:?}");
    }
}

/// Now, as Pi stamps a journal entry (RFC 3339, milliseconds, UTC).
fn now_rfc3339() -> String {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let (days, rest) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest / 60_000 % 60,
        rest / 1_000 % 60,
        rest % 1_000
    )
}

/// What each model request's step answer costs on a Pi head, by the size of its window.
/// A head holds 1,400 journal entries in turns of four (a prompt, a tool call, its result
/// and a reply), each text about 3 KB; the compaction provider's view keeps the newest
/// 100, 500 or 1,000 entries. Before each step Pi appends one turn and its extension
/// hands the entries over on the batch route, and the step goes through Pi's step route
/// as in production; a new view cuts back to the same size every 50 steps. Each step's
/// time is read from the `step answer` line the module logs for it (the whole answer,
/// and its compaction part), and its CPU is the process's CPU while the step route
/// answers. `THALAMUS_COST_TURNS` measured steps per size (100 by default) after 3
/// warm-up steps; `THALAMUS_COST_WINDOWS` (comma-separated) measures only those window
/// sizes. Prints the median and 95th percentile of each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn pi_step_compaction_cost_by_window_size() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    const SIZE: usize = 1_400;
    const WARM_UP: usize = 3;
    const EVERY: usize = 50;
    const TEXT: usize = 3_000;
    let steps: usize = std::env::var("THALAMUS_COST_TURNS")
        .ok()
        .and_then(|turns| turns.parse().ok())
        .unwrap_or(100);
    let windows: Vec<usize> = std::env::var("THALAMUS_COST_WINDOWS")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|size| size.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![100, 500, 1_000]);
    // The step is served on this thread, where its `step answer` line is captured.
    let (answers, _guard) = crate::logging::tests::Lines::of(&["step answer"]);
    let median_p95 = |values: &[u64]| {
        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        let at = |q: f64| sorted[((sorted.len() as f64 - 1.0) * q).round() as usize];
        (at(0.5), at(0.95))
    };
    for window in windows {
        let f = fixture();
        f.source.compaction.store(true, Ordering::SeqCst);
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.endpoint.runner, &f.store, &mc);
        let session = format!("phases-{window}");
        let reference = reference(&session);
        let file = f._dir.path().join(format!("{session}.jsonl"));
        let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
            "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
        .to_string()];
        let mut leaf = pi_turns_sized(&mut lines, None, 0, SIZE, "2026-11-04T10:00:00.000Z", TEXT);
        std::fs::write(&file, lines.join("\n") + "\n").unwrap();
        let mut open_payload = payload(&session);
        open_payload["session_file"] = json!(file);
        open_payload["launch"] = json!(launch_for_file(&f, &file));
        open_payload["model"]["context_window"] = json!(1_000_000);
        open_payload["model"]["max_output_tokens"] = json!(32_000);
        let (_, opened) = f
            .endpoint
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
            .await;
        assert_ne!(opened["accepted"], false, "{opened}");
        let token = opened["session_token"].as_str().unwrap().to_owned();
        let runner = f.endpoint.runner.clone();
        let lineage = runner.session(&reference).unwrap().unwrap().lineage;
        let history: Vec<Value> = lines[1..]
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
        drop(history);
        let pi = &f.pi;
        // One step: Pi's extension hands over the turn's new entries, the module sends the
        // provider their notice, and the step is served. Answers the process's CPU while
        // the step route answered, in microseconds.
        let step = |at: u64, appended: Vec<Value>| {
            let endpoint = f.endpoint.clone();
            let runner = runner.clone();
            let token = token.clone();
            let session = session.clone();
            let reference = reference.clone();
            let lineage = lineage.clone();
            async move {
                if !appended.is_empty() {
                    pi.emit(json!({"type": "agent_start"}));
                    pi.until_busy(Some(true)).await;
                }
                hand_over_entries(&endpoint, &token, &session, &lineage, &appended).await;
                wait_for_notices(&runner, &reference).await;
                let cpu = process_cpu_us();
                let (_, answer) = endpoint
                    .exchange(
                        &token,
                        shim_v4::PI_STEP,
                        json!({"protocol_version": 4,
                        "request_id": uuid::Uuid::new_v4(), "session_id": session, "at_ms": at}),
                    )
                    .await;
                let cpu = process_cpu_us() - cpu;
                assert!(answer.get("refused").is_none(), "{answer}");
                if !appended.is_empty() {
                    pi.emit(json!({"type": "agent_settled", "aborted": false}));
                    pi.until_busy(Some(false)).await;
                    runner.host_reported(&reference).await;
                }
                cpu
            }
        };
        let mut provider = head_binding(&session, "magic-context");
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        // The provider's view: a summary at the start, and a cut that keeps the newest
        // `window` entries of `total`, on a turn's final reply.
        let hand_over = |total: usize, version: u64| {
            let runner = runner.clone();
            let provider = provider.clone();
            async move {
                let view = View::seal(
                    version,
                    vec![
                        Edit::new(
                            1,
                            EditOp::Insert {
                                at: InsertAt::Start,
                                message: InsertedMessage::new(
                                    "head",
                                    Role::User,
                                    vec!["summary".into()],
                                ),
                            },
                        ),
                        Edit::new(
                            version,
                            EditOp::Cut {
                                through: format!("e{}", total - window - 1),
                            },
                        ),
                    ],
                );
                let accepted = call_as(
                    &runner,
                    &provider,
                    "session.apply_view",
                    json!({"view": view}),
                )
                .await
                .unwrap_or_else(|refusal| panic!("apply_view refused: {refusal:?}"));
                assert_eq!(accepted["answer"], "accepted", "{accepted}");
            }
        };
        // Setup, then the first view.
        step(1, Vec::new()).await;
        let mut version = 1u64;
        hand_over(SIZE, version).await;
        let mut next = SIZE;
        let turn = |leaf: Option<String>, next: &mut usize| {
            let mut appended = Vec::new();
            let leaf = pi_turns_sized(&mut appended, leaf, *next, 4, &now_rfc3339(), TEXT);
            *next += 4;
            let mut journal = std::fs::OpenOptions::new()
                .append(true)
                .open(&file)
                .unwrap();
            writeln!(journal, "{}", appended.join("\n")).unwrap();
            let rows: Vec<Value> = appended
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            (leaf, rows)
        };
        for n in 0..=WARM_UP {
            let appended;
            (leaf, appended) = turn(leaf, &mut next);
            step(2 + n as u64, appended).await;
        }
        answers.taken();
        let (mut cpus, mut elapsed, mut compaction) = (Vec::new(), Vec::new(), Vec::new());
        for n in 0..steps {
            if n > 0 && n % EVERY == 0 {
                version += 1;
                hand_over(next, version).await;
            }
            let appended;
            (leaf, appended) = turn(leaf, &mut next);
            cpus.push(step(10 + n as u64, appended).await);
            let logged = answers.taken();
            assert_eq!(
                logged.len(),
                1,
                "one step answer per model step: {logged:?}"
            );
            let ms = |field: &str| logged[0].fields[field].parse::<u64>().unwrap();
            elapsed.push(ms("elapsed_ms"));
            compaction.push(ms("compaction_ms"));
        }
        let label = format!("pi step cost: window={window} steps={steps}");
        for (name, values) in [
            ("step answer elapsed_ms", &elapsed),
            ("step answer compaction_ms", &compaction),
            ("step route process cpu_us", &cpus),
        ] {
            let (median, p95) = median_p95(values);
            eprintln!("{label} {name}: median={median} p95={p95}");
        }
    }
}

/// Each `session.entries` page the compaction provider reads logs one line, with the
/// session and how long the page took from the call to its answer, transcript read
/// included, and how many entries it holds. A step's render report logs the step render
/// line once, with the fields the extension reported, under Pi's own session id.
#[tokio::test]
async fn an_entries_page_and_a_render_report_each_log_one_line() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "timed-page".to_owned();
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    pi_turns(&mut lines, None, 0, 4);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let lineage = runner
        .session(&reference(&session))
        .unwrap()
        .unwrap()
        .lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
    let mut provider = head_binding(&session, "magic-context");
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));

    let (logged, _guard) =
        crate::logging::tests::Lines::of(&["session.entries page served", "step render"]);
    let page = call_as(
        &runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let served = logged.taken();
    assert_eq!(served.len(), 1, "{served:?}");
    assert_eq!(served[0].target, "compaction");
    assert_eq!(served[0].fields["session"], reference(&session));
    assert!(
        served[0].fields["elapsed_ms"].parse::<u64>().is_ok(),
        "{served:?}"
    );
    assert_eq!(
        served[0].fields["entries"],
        page["entries"].as_array().unwrap().len().to_string()
    );
    // The line also says what the read asked for: this one named nothing and set no
    // limit of its own.
    assert_eq!(served[0].fields["select"], "after");
    assert_eq!(served[0].fields["named"], "-");
    assert_eq!(served[0].fields["limit"], "-");
    // A read that names messages says how many, never which.
    let first = page["entries"][0]["mid"].as_str().unwrap().to_owned();
    call_as(
        &runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "mids", "mids": [first.clone()]}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("a named read refused: {refusal:?}"));
    let named = logged.taken();
    assert_eq!(named.len(), 1, "{named:?}");
    assert_eq!(named[0].fields["select"], "mids");
    assert_eq!(named[0].fields["named"], "1");
    assert!(
        !format!("{:?}", named[0].fields).contains(&first),
        "{named:?}"
    );

    let (_, answer) = f
        .endpoint
        .exchange(
            &token,
            shim_v4::PI_STEP_RENDERED,
            json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(), "session_id": session,
                "elapsed_ms": 52, "wait_ms": 40, "entries": 4, "view_version": null, "cached": false}),
        )
        .await;
    assert!(answer.get("accepted").is_none(), "{answer}");
    let rendered = logged.taken();
    assert_eq!(rendered.len(), 1, "{rendered:?}");
    assert_eq!(
        rendered[0].fields,
        crate::logging::tests::fields(&[
            ("session", session.as_str()),
            ("elapsed_ms", "52"),
            ("wait_ms", "40"),
            ("entries", "4"),
            ("view", "none"),
            ("cached", "false")
        ])
    );
}

/// A long session's first view starts its window without reading the whole transcript:
/// the cut's ordinal comes from the runner's index and its checkpoint from the part
/// numbers the earlier request showed. The window it stores is the one the whole
/// transcript gives, and the step after it renders the provider's summary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_view_starts_its_window_where_the_whole_transcript_would() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "derived-window".to_owned();
    let reference = reference(&session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    let leaf = pi_turns(&mut lines, None, 0, 2_000);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    open_payload["model"]["context_window"] = json!(1_000_000);
    open_payload["model"]["max_output_tokens"] = json!(32_000);
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
    let step = |at: u64| {
        let endpoint = f.endpoint.clone();
        let runner = runner.clone();
        let token = token.clone();
        let session = session.clone();
        let reference = reference.clone();
        async move {
            runner.compaction_notify(&reference).await.unwrap();
            let (_, answer) = endpoint
                .exchange(
                    &token,
                    shim_v4::PI_STEP,
                    json!({"protocol_version": 4,
                    "request_id": uuid::Uuid::new_v4(), "session_id": session, "at_ms": at}),
                )
                .await;
            assert!(answer.get("refused").is_none(), "{answer}");
            answer
        }
    };
    // The first step runs Setup and shows every part, as a session's first request does.
    step(1).await;
    let through = "e1499".to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_OF_EARLIER".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
        ],
    );
    let mut provider = head_binding(&session, "magic-context");
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let accepted = call_as(
        &runner,
        &provider,
        "session.apply_view",
        json!({"view": view}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("apply_view refused: {refusal:?}"));
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let mut appended = Vec::new();
    pi_turns(&mut appended, leaf, 2_000, 4);
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    writeln!(journal, "{}", appended.join("\n")).unwrap();
    let rows: Vec<Value> = appended
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &rows).await;
    let answer = step(2).await;
    assert!(
        answer.to_string().contains("SUMMARY_OF_EARLIER"),
        "{answer}"
    );

    let stored = runner
        .compaction()
        .unwrap()
        .sessions
        .window_base(&reference)
        .unwrap()
        .expect("the view's cut starts the window");
    let rows: Vec<Value> = thalamus_harness_pi::content::Journal::new(&file, &session)
        .path()
        .unwrap()
        .into_iter()
        .map(|found| found.entry)
        .filter(|row| {
            matches!(
                row["type"].as_str(),
                Some("message" | "custom_message" | "branch_summary")
            )
        })
        .collect();
    let mut whole =
        crate::neutral::pi::entries(&rows, 1, &crate::neutral::Known::default()).unwrap();
    crate::neutral::number_session(&mut whole, None);
    let ordinal = whole
        .iter()
        .find(|entry| entry.mid == through)
        .unwrap()
        .ordinal;
    let checkpoint =
        crate::neutral::views::checkpoint_through(&whole, &through, None, None).unwrap();
    assert_eq!(
        stored,
        crate::neutral::views::WindowBase {
            through,
            ordinal,
            checkpoint
        },
        "the window the whole transcript gives"
    );
}

/// How the module's memory and time grow as Pi's extension hands over a long history in
/// batches, as it does when a head attaches: prints resident memory and the time per
/// 5,000 entries. A diagnostic: run in release mode with `--nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn pi_history_handover_memory() {
    let resident = || {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("VmRSS"))
                    .map(|line| {
                        line.split_whitespace()
                            .nth(1)
                            .unwrap_or("0")
                            .parse::<u64>()
                            .unwrap_or(0)
                    })
            })
            .unwrap_or(0)
    };
    let size: usize = std::env::var("THALAMUS_HANDOVER_SIZE")
        .ok()
        .and_then(|size| size.parse().ok())
        .unwrap_or(30_000);
    let f = fixture();
    let session = "handover".to_owned();
    let reference = reference(&session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    pi_turns(&mut lines, None, 0, size);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let lineage = f
        .endpoint
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .lineage;
    let rows: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    drop(lines);
    eprintln!("handover: start rss_kib={}", resident());
    let started = Instant::now();
    let mut lap = Instant::now();
    for (index, chunk) in rows.chunks(5_000).enumerate() {
        hand_over_entries(&f.endpoint, &token, &session, &lineage, chunk).await;
        eprintln!(
            "handover: entries={} rss_kib={} last_5000_ms={}",
            (index + 1) * 5_000,
            resident(),
            lap.elapsed().as_millis()
        );
        lap = Instant::now();
    }
    eprintln!(
        "handover: done in {:?} rss_kib={}",
        started.elapsed(),
        resident()
    );
}

/// History a Pi head arrives with is stored and numbered, but it is no person's turn on
/// this runner, so it starts no run. A turn typed after the head attached does, and Pi
/// settling ends it. Before, every user message handed over at attach started a run,
/// and the head's history folded into a few runs of thousands of entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_a_head_arrives_with_starts_no_run() {
    let f = fixture();
    let session = "history-runs".to_owned();
    let reference = reference(&session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    let leaf = pi_turns(&mut lines, None, 0, 40);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
    let runs = |store: &cortexkit_store::SqliteStore| -> Vec<(String, i64)> {
        store
            .with_read(|conn| {
                conn.prepare("SELECT run_id, count(*) FROM harness_runner_entry WHERE session_ref=?1 AND run_id IS NOT NULL GROUP BY run_id")?
                    .query_map([&reference], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect()
            })
            .unwrap()
    };
    assert_eq!(runs(&f.store), vec![], "history started a run");

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Stamped well after the attach, whatever the clock's sub-second part.
    let at = format!("2099-01-01T00:00:{:02}.000Z", now % 60);
    let mut typed = Vec::new();
    pi_turns_at(&mut typed, leaf, 40, 4, &at);
    let typed: Vec<Value> = typed
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &typed).await;
    // Pi settling, as its RPC events say, ends the typed turn's run.
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    runner.host_reported(&reference).await;
    let typed_runs = runs(&f.store);
    assert_eq!(typed_runs.len(), 1, "{typed_runs:?}");
    assert_eq!(
        typed_runs[0].1, 4,
        "the typed turn's entries, and only those: {typed_runs:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_ends_that_wrote_nothing_do_not_read_the_transcript_or_owe_compaction_notices() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "empty-notice-batches";
    let reference = reference(session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    let parent = pi_turns(&mut lines, None, 0, 4);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap();
    let runner = &f.endpoint.runner;
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, token, session, &lineage, &history).await;
    wait_for_notices(runner, &reference).await;
    let (_, step) = f
        .endpoint
        .exchange(
            token,
            shim_v4::PI_STEP,
            json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
                "session_id": session, "at_ms": 1}),
        )
        .await;
    assert!(step.get("refused").is_none(), "{step}");
    // The step's own read of the journal starts a notice pass in the background, beside
    // the step. The step is this session's first, so it calls the compaction provider's
    // Setup, and no notice goes out before Setup is answered. The pass in the background
    // usually comes before that and sends nothing, and the pass asked for here sends the
    // one notice. When it comes after, it sends the entries with the counts of the
    // request before this step's (none, here), and the pass asked for here then sends
    // this request's counts alone: two notices. Both are right, so the pass in the
    // background is waited for, and what follows is counted from whatever the session
    // had sent by then.
    wait_for_notices(runner, &reference).await;
    runner.compaction_notify(&reference).await.unwrap();
    let sent = mc.calls_to("compaction.notice");
    assert!((1..=2).contains(&sent.len()), "{sent:#?}");
    let sent = sent.len();
    let before = runner.transcript_reads.load(Ordering::Relaxed);
    for _ in 0..80 {
        let (_, reply) = f
            .endpoint
            .exchange(
                token,
                shim_v4::PI_WROTE,
                json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
                    "session_id": session}),
            )
            .await;
        assert_ne!(reply["accepted"], false, "{reply}");
        wait_for_notices(runner, &reference).await;
    }
    assert_eq!(
        runner.transcript_reads.load(Ordering::Relaxed) - before,
        0,
        "a turn end at which Pi wrote nothing must not trigger a compaction transcript read"
    );
    assert_eq!(mc.calls_to("compaction.notice").len(), sent);

    pi_turns(&mut lines, parent, 4, 1);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let newest = serde_json::from_str(lines.last().unwrap()).unwrap();
    hand_over_entries(&f.endpoint, token, session, &lineage, &[newest]).await;
    wait_for_notices(runner, &reference).await;
    assert_eq!(mc.calls_to("compaction.notice").len(), sent + 1);
}

/// A provider that doesn't manage a session yet gets no notice, so the batches a Pi head
/// hands over before its first step don't read the transcript to build one. Before, each
/// batch read the whole transcript for a notice that was then dropped unsent, so handing
/// over a long history cost the square of its length.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_before_setup_send_no_notice() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "no-notice-before-setup".to_owned();
    let reference = reference(&session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    pi_turns(&mut lines, None, 0, 40);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    open_payload["model"]["context_window"] = json!(1_000_000);
    open_payload["model"]["max_output_tokens"] = json!(32_000);
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let reads = || runner.transcript_reads.load(Ordering::Relaxed);
    let before = reads();
    for chunk in history.chunks(4) {
        hand_over_entries(&f.endpoint, &token, &session, &lineage, chunk).await;
        wait_for_notices(&runner, &reference).await;
    }
    assert!(
        mc.calls_to("compaction.setup").is_empty(),
        "no step has run yet"
    );
    assert_eq!(
        mc.calls_to("compaction.notice").len(),
        0,
        "a notice went before Setup"
    );
    assert_eq!(
        reads() - before,
        0,
        "a batch before Setup read the transcript"
    );
    let (_, answer) = f
        .endpoint
        .exchange(
            &token,
            shim_v4::PI_STEP,
            json!({"protocol_version": 4,
            "request_id": uuid::Uuid::new_v4(), "session_id": session, "at_ms": 1}),
        )
        .await;
    assert!(answer.get("refused").is_none(), "{answer}");
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
}

#[test]
fn the_module_default_matches_the_extension_pi_pin() {
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../../pi-extension/thalamus/package.json"
    ))
    .unwrap();
    let pin = &manifest["devDependencies"]["@earendil-works/pi-coding-agent"];
    assert_eq!(pin.as_str(), Some(super::DEFAULT_PI_VERSION));
}

/// A send may name its run's model, and Pi runs that model for the run. The run's steps
/// are sized by that model's limits, which Pi lists, not by the model Pi attached with:
/// the provider's Setup names the run's model and its window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runs_steps_are_sized_by_the_model_it_runs_on() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    // Pi attaches on `pi-model`, with a 1000-token window; it lists `other-model` with
    // a 4000-token one.
    let opened = open(&f, "pi-one").await;
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let core = head_binding("pi-one", "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id": "other", "prompt": "ON ANOTHER MODEL",
            "model": {"provider": "test", "model": "other-model"}}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    // The send is answered once it is saved; its hand-over to Pi follows.
    f.endpoint
        .runner
        .handover_finished_for_test(&reference("pi-one"))
        .await;
    // The step its prompt goes out with.
    let (_, answer) = f
        .endpoint
        .exchange(
            &token,
            shim_v4::PI_STEP,
            json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
                "session_id": "pi-one", "at_ms": 1, "model": "other-model"}),
        )
        .await;
    assert!(answer.get("refused").is_none(), "{answer}");
    let setup = mc.calls_to("compaction.setup");
    assert_eq!(setup.len(), 1, "{setup:?}");
    let params = &setup[0]["params"];
    assert_eq!(params["context_window"], 4000, "{params}");
    assert!(
        params["model"].to_string().contains("other-model"),
        "{params}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_a_large_inventory_does_not_stop_a_non_default_models_step() {
    // The first list comes through the holder whole, the second is longer than it keeps.
    for (name, readable) in [("x".repeat(160), true), ("x".repeat(1024), false)] {
        Box::pin(a_step_beside_a_large_inventory(&name, readable)).await;
    }
}

async fn a_step_beside_a_large_inventory(name: &str, readable: bool) {
    use crate::pi_hosted::rpc::RpcError;
    use crate::runner::test_providers::{attach_to_runner, Mc};

    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    let runner = &f.endpoint.runner;
    attach_to_runner(runner, &f.store, &mc);
    let mut pi = start_real_pi_configured(&f, &[], None, ("probe", "probe"), false, |config| {
        let models = config["providers"]["probe"]["models"]
            .as_array_mut()
            .unwrap();
        let chosen = models
            .iter_mut()
            .find(|row| row["id"] == "probe-b")
            .unwrap();
        chosen["contextWindow"] = json!(65536);
        chosen["maxTokens"] = json!(2048);
        let mut extra = chosen.clone();
        for i in 0..4096 {
            extra["id"] = json!(format!("inventory-{i}"));
            extra["name"] = json!(format!("Inventory model {i}: {name}"));
            models.push(extra.clone());
        }
    })
    .await;
    assert_eq!(pi.rpc.get_state().await.unwrap()["model"]["id"], "probe");
    match pi.rpc.available_models().await {
        Ok(models) => assert!(readable && models.len() > 4096, "{} models", models.len()),
        Err(error) => assert_eq!((readable, error), (false, RpcError::Unreadable)),
    }

    // Let admission use the last known folder route; this doesn't populate the Pi
    // RPC's inventory cache, so the step itself still has to get its model's limits.
    f.endpoint.host.models.lock().unwrap().insert(
        pi.root.path().join("work").to_string_lossy().into_owned(),
        pi.rpc.model_roster_for_test(vec![
            json!({"provider": "probe", "id": "probe-b", "api": "openai-completions"}),
        ]),
    );
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let prompt = "OVERSIZED INVENTORY TURN";
    call_as(
        runner,
        &core,
        "session.send",
        json!({"send_id": "other-model", "prompt": prompt,
            "model": {"provider": "probe", "model": "probe-b"}}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    wait(
        &mut pi.events,
        &pi.rx,
        |e| e["type"] == "agent_settled",
        prompt,
        0,
    );

    let setup = mc.calls_to("compaction.setup");
    assert_eq!(
        setup.len(),
        1,
        "no Setup for the step; Pi events: {:?}",
        pi.events
    );
    assert_eq!(setup[0]["params"]["context_window"], 65536, "{setup:?}");
    assert_eq!(setup[0]["params"]["output_reserve"], 2048, "{setup:?}");
    let requests = captures(pi.port);
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0]["body"]["model"], "probe-b", "{requests:?}");
    assert!(
        requests[0]["body"]["messages"].to_string().contains(prompt),
        "{requests:?}"
    );
}

/// Pi writes an entry to its journal before the extension hands it over, so the module
/// keeps no body for it: it records the entry's id, number and digest, and serves the
/// body read back from the journal. A reply carrying a small cost figure is the case that
/// broke: its stored digest is the contract's content digest, which writes 6.8e-6 as
/// `0.0000068`, and reads checked it against the runner's own printing (`6.8e-6`), so
/// the reply could never be read back, and a held copy of it was never released.
#[tokio::test]
async fn a_pi_entry_is_indexed_without_its_body_and_read_back_from_the_journal() {
    let f = fixture();
    let session = "no-copies".to_owned();
    open_on_journal(&f, &session).await;
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    // Lines as Pi writes them.
    let user = r#"{"type":"message","id":"u1","parentId":null,"timestamp":"2026-11-07T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hi"}],"timestamp":1}}"#;
    let reply = r#"{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-11-07T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"done"}],"stopReason":"stop","provider":"test","model":"pi-model","timestamp":2,"usage":{"input":10,"output":5,"cacheRead":0,"cacheWrite":0,"totalTokens":15,"cost":{"input":0.00005,"output":0.0000068,"total":0.0000568}}}}"#;
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let header = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, format!("{header}{user}\n{reply}\n")).unwrap();
    let key = reference(&session);
    f.endpoint.take_in(&key, false).await.unwrap();
    let store = || {
        rusqlite::Connection::open_with_flags(
            f._dir.path().join("store.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    };
    let held: i64 = store()
        .query_row(
            "SELECT count(*) FROM harness_runner_entry WHERE session_ref=?1 AND raw IS NOT NULL",
            [&key],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(held, 0, "the module kept a body Pi's journal holds");
    // Read cold, as a later process does: nothing the intake left in memory answers it.
    f.endpoint.runner.forget_cached_bodies(&key);
    let page = call_as(&f.endpoint.runner, &core, "session.read", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    let text = page.to_string();
    assert!(text.contains("\"hi\""), "{text}");
    assert!(text.contains("\"done\""), "{text}");

    // A reply an earlier build held, because its digest never matched: the next process's
    // release pass finds the journal holding the same message and drops the body.
    let served = serde_json::from_str::<Value>(reply).unwrap();
    let write = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    write
        .execute(
            "UPDATE harness_runner_entry SET raw=?2 WHERE session_ref=?1 AND mid='a1'",
            rusqlite::params![key, served.to_string()],
        )
        .unwrap();
    let restarted = restarted(&f);
    restarted.runner.sweep().await;
    let raw: Option<String> = store()
        .query_row(
            "SELECT raw FROM harness_runner_entry WHERE session_ref=?1 AND mid='a1'",
            [&key],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(raw, None, "the held reply was kept");
    restarted.runner.forget_cached_bodies(&key);
    let page = call_as(&restarted.runner, &core, "session.read", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused after the release: {refusal:?}"));
    let text = page.to_string();
    assert!(text.contains("\"hi\""), "{text}");
    assert!(text.contains("\"done\""), "{text}");

    // A row an earlier build stored under the runner's own JSON printing of the message
    // still reads.
    write
        .execute(
            "UPDATE harness_runner_entry SET entry_digest=?2 WHERE session_ref=?1 AND mid='a1'",
            rusqlite::params![key, crate::runner::store::transcript::digest(&served)],
        )
        .unwrap();
    restarted.runner.forget_cached_bodies(&key);
    let page = call_as(&restarted.runner, &core, "session.read", json!({}))
        .await
        .unwrap_or_else(|refusal| {
            panic!("session.read refused an earlier build's row: {refusal:?}")
        });
    assert!(page.to_string().contains("\"done\""), "{page}");
}

/// llm-runner `tag_read` on a real Pi head under a compaction provider: a person's
/// message, sent by the plan's `person: true` sender with the app's `client_message_id`,
/// is shown to the model under a number; core's next turn makes a plan tool call, and
/// `session.read {tag, call_key}` answers that message exactly as an opted-in read
/// serves it, with that sender and the same `client_message_id`, and the position of the
/// numbered part.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_tag_read_answers_a_person_message() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.source.person.store(true, Ordering::SeqCst);
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let phone = head_binding(&session, PHONE_SENDER);
    let reference = core.session_ref().unwrap();
    let plan = with_person_sender(head_plan(true, false, true));
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    // The person's words arrive from their app through its module, as on a phone. Pi's
    // settling of that turn is waited for, so the next turn's own settling is the one
    // `core_turn` sees.
    let mark = pi.events.len();
    let sent = went_out(
        &runner,
        &phone,
        &json!({"send_id": "person-1", "prompt": "PERSON_WORDS",
            "client_message_id": "app-person-1", "delivery": ["idle_start"]}),
    )
    .await;
    let status = run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "PERSON_WORDS",
            mark,
        );
    }
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN cite").await;

    let facts = call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    let person = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["role"] == "user" && entry["message"].to_string().contains("PERSON_WORDS")
        })
        .cloned()
        .unwrap_or_else(|| panic!("no person entry: {facts}"));
    let requests = captures(port);
    let citing = requests
        .iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("TOOL_TURN cite")
        })
        .unwrap_or_else(|| panic!("no request carried the citing turn: {requests:?}"));
    // The number the model was shown in front of the person's words. Requests that go out
    // without asking the module record no shown numbers, so the request itself is where
    // the number comes from; the tag read must resolve it all the same.
    let shown = citing["body"]["messages"].to_string();
    let before = shown
        .find("PERSON_WORDS")
        .map(|at| &shown[..at])
        .unwrap_or_else(|| panic!("the citing request doesn't hold the person's words: {citing}"));
    let tag: u64 = before
        .rsplit('\u{a7}')
        .nth(1)
        .and_then(|number| number.parse().ok())
        .unwrap_or_else(|| panic!("no number shown before the person's words: {citing}"));
    let call_key: String = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    let answer = call_as(
        &runner,
        &core,
        "session.read",
        json!({"tag": tag, "call_key": call_key}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the tag read was refused: {refusal:?}"));
    assert_eq!(answer["entry"], person, "{answer}");
    assert_eq!(answer["entry"]["client_message_id"], "app-person-1");
    assert_eq!(answer["entry"]["sender"], PHONE_SENDER);
    assert_eq!(answer["part"], 0, "{answer}");

    let through = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["ordinal"].as_u64() == Some(person["ordinal"].as_u64().unwrap() + 1))
        .expect("the reply following the person's words");
    assert_eq!(through["role"], "assistant", "{through}");
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "history-summary",
                        Role::User,
                        vec!["HISTORY_SUMMARY of the opening turns.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through["mid"].as_str().unwrap().into(),
                },
            ),
        ],
    );
    let mut compaction = head_binding(&session, "magic-context");
    compaction.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let applied = call_as(
        &runner,
        &compaction,
        "session.apply_view",
        json!({"view":view}),
    )
    .await
    .unwrap();
    assert_eq!(applied["answer"], "accepted", "{applied}");

    let since = captures(port).len();
    core_turn(
        &runner,
        &core,
        &mut pi,
        "history-cite",
        "TOOL_TURN cite after cut",
    )
    .await;
    let requests = captures(port);
    let citing = &requests[since]["body"]["messages"].to_string();
    assert!(
        citing.contains("HISTORY_SUMMARY") && !citing.contains("PERSON_WORDS"),
        "{citing}"
    );
    let after_cut: String = f
        .store
        .with_read(|conn| {
            conn.query_row(
            "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key<>?2",
            [&reference, &call_key], |row| row.get(0),
        )
        })
        .unwrap();
    let refused = call_as(
        &runner,
        &core,
        "session.read",
        json!({"tag":tag,"call_key":after_cut}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "unknown_tag", "{refused:?}");
    let history = call_as(
        &runner,
        &core,
        "session.read",
        json!({"tag":tag,"call_key":after_cut,"window":"history"}),
    )
    .await
    .unwrap();
    assert_eq!(history, answer);
    if let Some(folder) = std::env::var_os("THALAMUS_TAG_READ_HISTORY_SAMPLES") {
        let describe = call_as(&runner, &core, "role.describe", json!({}))
            .await
            .unwrap();
        std::fs::write(
            std::path::PathBuf::from(folder).join("role-describe-pi.json"),
            serde_json::to_string_pretty(&describe).unwrap() + "\n",
        )
        .unwrap();
    }
}

/// A Pi route whose effects each find themselves already committed on a repeat of the
/// identical request is answered the same when the module stopped after the route's
/// effects and before keeping its answer: the plugin's retry, under the same request id,
/// computes the same answer from what the first attempt committed, commits nothing more
/// than the answer itself and sends no second Setup. The run's start surface, a compacted
/// step with its Setup, the marker question and a diverged surface.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pi_routes_retry_after_a_stop_answers_the_same_and_commits_nothing_twice() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "retried-after-a-stop".to_owned();
    let reference = reference(&session);
    let file = f._dir.path().join(format!("{session}.jsonl"));
    let mut lines = vec![json!({"type": "session", "version": 3, "id": session,
        "timestamp": "2026-11-04T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")})
    .to_string()];
    pi_turns(&mut lines, None, 0, 6);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    let mut open_payload = payload(&session);
    open_payload["session_file"] = json!(file);
    open_payload["launch"] = json!(launch_for_file(&f, &file));
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, open_payload)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let runner = f.endpoint.runner.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    let history: Vec<Value> = lines[1..]
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    hand_over_entries(&f.endpoint, &token, &session, &lineage, &history).await;
    wait_for_notices(&runner, &reference).await;

    // Setup isn't sent again once the provider is set up. A Ride (asking the compaction
    // provider for a fresh view) may be: provider calls carry no id the provider could
    // recognise a repeat by, so a Ride whose cause still holds (a cache the unsent request
    // never touched) is asked again, and its result replaces the first's.
    let provider_calls = || mc.calls_to("compaction.setup").len();
    let writes_outside_answers = || -> u64 {
        runner
            .write_sites_for_test()
            .iter()
            .filter(|(site, _)| !site.replace('\\', "/").contains("runner/answers.rs"))
            .map(|(_, count)| count)
            .sum()
    };
    let routes = [
        (
            shim_v4::PI_SURFACE,
            json!({"provider": "anthropic", "model": "opus"}),
        ),
        (shim_v4::PI_STEP, json!({"at_ms": 1, "model": "opus"})),
        (shim_v4::PI_MARKER, json!({})),
        (shim_v4::PI_SURFACE_DIVERGED, json!({})),
    ];
    for (path, fields) in routes {
        let mut body = json!({"protocol_version": 4, "session_id": session,
            "request_id": uuid::Uuid::new_v4().to_string()});
        for (key, value) in fields.as_object().unwrap() {
            body[key] = value.clone();
        }
        runner.stop_before_keeping(&reference);
        let (status, mut first) = f.endpoint.exchange(&token, path, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{path}: {first}");
        assert_ne!(first["accepted"], false, "{path}: {first}");
        let (calls, writes) = (provider_calls(), writes_outside_answers());
        let (_, mut retried) = f.endpoint.exchange(&token, path, body).await;
        // A step's `asks` is read from the session as it is when the step is answered, as
        // OpenCode 2's are, and is no effect of the step: the first answer's step sent the
        // provider its Setup (`set_up`), the retry's sent none. Everything else is the same.
        let asks = (first["asks"].take(), retried["asks"].take());
        if path == shim_v4::PI_STEP {
            assert_eq!(asks.0["set_up"], true, "{path}: {first}");
            assert!(asks.1.get("set_up").is_none(), "{path}: {retried}");
        }
        assert_eq!(retried, first, "{path}: the retry answered differently");
        assert_eq!(
            provider_calls(),
            calls,
            "{path}: the retry sent Setup again"
        );
        assert_eq!(
            writes_outside_answers(),
            writes,
            "{path}: the retry committed more than its answer: {:?}",
            runner.write_sites_for_test()
        );
    }
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        1,
        "the step's Setup didn't run once"
    );
}

/// An extension that keeps a report queue says so in its open and gets the token to keep
/// with each report; its queue is applied once per report key, a report made against a
/// store since restored is discarded, and an open that doesn't say so is served as before.
#[tokio::test]
async fn an_extensions_report_queue_is_declared_at_open_and_applied_once() {
    let f = fixture();
    let mut declared = payload("pi-one");
    declared["outbox"] = json!(1);
    let (_, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, declared)
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let token = opened["store_epoch"]
        .as_str()
        .expect("the store token")
        .to_owned();
    let reference = reference("pi-one");
    assert!(f.endpoint.runner.outbox_declared(&reference));
    let credential = opened["session_token"].as_str().unwrap().to_owned();
    let entry = |step: u64, made: &str| {
        json!({"kind": "refused", "key": {"run_id": "", "step": step, "attempt": 0},
            "store_epoch": made, "reason": "thalamus_unavailable"})
    };
    let queue = json!({"protocol_version": 4, "session_id": "pi-one",
        "entries": [entry(1, &token), entry(2, "a-restored-store")]});
    // Until its queue reaches this instance, the extension's other requests wait.
    let surface = || {
        json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
            "session_id": "pi-one"})
    };
    let (status, reply) = f
        .endpoint
        .exchange(&credential, shim_v4::PI_SURFACE, surface())
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    assert_eq!(reply["error"], "recovering");
    for _ in 0..2 {
        let mut body = queue.clone();
        body["request_id"] = json!(uuid::Uuid::new_v4());
        let (status, acks) = f
            .endpoint
            .exchange(&credential, shim_v4::PI_OUTBOX, body)
            .await;
        assert_eq!(status, StatusCode::OK, "{acks}");
        assert_eq!(
            acks["acks"],
            json!([{"acked": true}, {"discarded": true}]),
            "{acks}"
        );
    }
    let (status, reply) = f
        .endpoint
        .exchange(&credential, shim_v4::PI_SURFACE, surface())
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    // An open that doesn't say so: the extension was rolled back.
    open(&f, "pi-one").await;
    assert!(!f.endpoint.runner.outbox_declared(&reference));
}

/// Payer records on real Pi (`crate::payer`), with a stand-in for the auth plugin's
/// `billing` report loaded beside the extension (`tests/fixtures/payer-billing-pi.mjs`):
/// the head is declared in the payer store before its first request, and the report of
/// the turn's request comes out as a `main` row tied to the reply Pi stored by the
/// provider's response id, its `step_ref` the reply's `pi_step_ref` key, whichever of the
/// report and the stored reply reached the module first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_billing_report_matches_its_row_by_response_id() {
    let f = fixture();
    let payer_root = tempfile::tempdir().unwrap();
    // As a configuration naming Pi in `payer.declare` does.
    let payer =
        crate::payer::Payer::open_declaring(payer_root.path(), None, ["pi"].into()).unwrap();
    f.endpoint.runner.enable_payer(payer.clone()).unwrap();
    let stand_in =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/payer-billing-pi.mjs");
    let mut pi = start_real_pi_with(&f, &["--extension".into(), stand_in.into()]).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "billing", "Say hello.").await;
    type Stored = (
        String,
        Option<String>,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        i64,
    );
    let rows =
        || -> Vec<Stored> {
            payer
                .store()
                .with_read(|c| {
                    c.prepare(
                    "SELECT request_kind, step_ref, harness, session, auth_selection, account_ref,
                            provider_response_id, recorded_at_ms FROM payer_record ORDER BY seq",
                )?
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?,
                        r.get(6)?, r.get(7)?))
                })?
                .collect()
                })
                .unwrap()
        };
    let work = pi.root.path().join("work");
    let deadline = Instant::now() + Duration::from_secs(60);
    while rows().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the payer row never came; reported {:?}",
            std::fs::read_to_string(work.join("billing.jsonl")).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let journal: Vec<Value> = std::fs::read_to_string(session_file(pi.root.path()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let replies: Vec<&str> = journal
        .iter()
        .filter(|entry| entry["type"] == "message" && entry["message"]["role"] == "assistant")
        .filter_map(|entry| entry["message"]["responseId"].as_str())
        .collect();
    assert_eq!(replies.len(), 1, "one reply: {journal:?}");
    let record = runner.session(&reference).unwrap().unwrap();
    let native = record.host.as_ref().unwrap().native_id.0.clone();
    let rows = rows();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.0, "main", "{row:?}");
    assert_eq!(
        row.1.as_deref(),
        Some(format!("pi:response:{}", replies[0]).as_str()),
        "the row names the stored reply by its pi_step_ref key: {row:?}"
    );
    assert_eq!((row.2.as_str(), row.3.as_str()), ("pi", native.as_str()));
    assert_eq!(
        (row.4.as_str(), row.5.as_deref()),
        ("vault:stand-in", Some("acct-stand-in"))
    );
    assert_eq!(row.6.as_deref(), Some(replies[0]));
    let declared: (Option<String>, i64) = payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT owner_principal, declared_at_ms FROM payer_session WHERE harness='pi' AND session=?1",
                [&native],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        declared.0,
        crate::payer::owner_principal(&serde_json::to_value(&record.owner).unwrap()),
        "the adopter owns the head"
    );
    assert!(
        declared.1 <= row.7,
        "declared before its row: {declared:?} {row:?}"
    );
}

/// The extension and module agree on the original epoch and the start of result edits,
/// independently of a later build raising the newest render epoch.
#[test]
fn the_extension_renders_by_the_modules_render_epochs() {
    use crate::neutral::views::{
        RENDER_EPOCH_OWN_BYTES, RENDER_EPOCH_RESULT_EDITS, UNRECORDED_RENDER_EPOCH,
    };
    let source = include_str!("../../../../../pi-extension/thalamus/head/plan.ts");
    let declared = |name: &str| -> u32 {
        source
            .lines()
            .find_map(|line| {
                let value = line.strip_prefix(&format!("export const {name} = "))?;
                Some(value.trim_end_matches(';').parse().unwrap())
            })
            .unwrap_or_else(|| panic!("{name} not found"))
    };
    assert_eq!(declared("UNRECORDED_RENDER_EPOCH"), UNRECORDED_RENDER_EPOCH);
    assert_eq!(
        declared("RENDER_EPOCH_RESULT_EDITS"),
        RENDER_EPOCH_RESULT_EDITS
    );
    assert_eq!(declared("RENDER_EPOCH_OWN_BYTES"), RENDER_EPOCH_OWN_BYTES);
}

#[cfg(windows)]
#[tokio::test]
async fn windows_pi_head_rejects_an_unbound_holder_link() {
    let f = fixture();
    let (status, body) = f
        .endpoint
        .exchange_held_headers(
            "a held launch hash",
            "example head",
            shim_v4::PI_STEP,
            &[],
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, json!({"error": "not_admitted"}));
}
