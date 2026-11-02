//! The runner hosting a compaction provider: Setup, tags, advance notices, views,
//! the step boundary, the ceiling, the native marker, lost runner state, provider
//! reads and deletion, against a scripted provider and an in-memory host.
use super::*;
use crate::bridge::shim::Edit as ShimEdit;
use crate::compaction::{
    client::{Client, Error as ClientError, Transport},
    consumer::Delivery,
    contract::{
        lineage::MessageRef,
        notice::{AdvanceNotice, ViewReady},
        view::{CompactionView, ViewCut, ViewRange},
    },
    publisher,
    service::{Compaction, LostFloors, Project, Routes, StepOutcome, StepRefusal},
};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use thalamus_runner_core::compaction::notice::message_digest;

#[cfg(feature = "runner-crash-hooks")]
#[path = "tests_model_capture.rs"]
mod model_capture_tests;

/// A compaction provider written to the 0.3.1 contract's wire shapes, scripted per test.
/// (This whole file is test code; the attribute tells the shipped-slot audit so.)
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Mc {
    pub calls: Mutex<Vec<Value>>,
    pub roots: Mutex<Vec<String>>,
    pub project_ids: Mutex<Vec<Option<String>>>,
    /// The scope each route was opened under: `(owner, ref, epoch)`, or `None` for a
    /// module-level route.
    pub scopes: Mutex<Vec<Option<(String, String, u64)>>>,
    pub setup: Mutex<Option<Value>>,
    /// When set, `compaction.setup` is refused as a module error with this code, as a
    /// provider refuses a request it finds invalid.
    pub refuse_setup: Mutex<Option<String>>,
    /// When set, `compaction.setup` fails as unavailable, as a provider does that
    /// answers nothing in time.
    pub unavailable_setup: AtomicBool,
    pub views: Mutex<BTreeMap<u64, CompactionView>>,
    pub ride: Mutex<Option<Value>>,
    pub down: AtomicBool,
    pub hold_setup: AtomicBool,
    pub setup_started: tokio::sync::Notify,
    pub setup_release: tokio::sync::Notify,
    pub hold_view: AtomicBool,
    pub view_started: tokio::sync::Notify,
    pub view_release: tokio::sync::Notify,
    /// The provider's step-transform declaration (`transform.declare`) and its answer to
    /// every `transform.hook`, for plans with step-transform items.
    pub declaration: Mutex<Option<Value>>,
    pub hook_answer: Mutex<Option<Value>>,
}
struct McTransport(Arc<Mc>);
#[async_trait::async_trait]
impl Transport for McTransport {
    async fn request(&self, body: Vec<u8>, _: std::time::Duration) -> Result<Vec<u8>, ClientError> {
        if self.0.down.load(Ordering::SeqCst) {
            return Err(ClientError::Unavailable);
        }
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.0.calls.lock().unwrap().push(body.clone());
        let params = &body["params"];
        let answer = match body["method"].as_str().unwrap() {
            "role.describe" => {
                json!({"majors":[{"version":"compaction-provider/v1","ops":crate::compaction::contract::REQUIRED_OPS}],"implementation_version":"test","capabilities":[]})
            }
            "compaction.setup" => {
                if self.0.unavailable_setup.load(Ordering::SeqCst) {
                    return Err(ClientError::Unavailable);
                }
                if let Some(code) = self.0.refuse_setup.lock().unwrap().clone() {
                    return Err(ClientError::Refused {
                        code,
                        message: "async setup plan is frozen".into(),
                    });
                }
                if self.0.hold_setup.swap(false, Ordering::SeqCst) {
                    self.0.setup_started.notify_one();
                    self.0.setup_release.notified().await;
                }
                let mut answer = self.0.setup.lock().unwrap().clone().unwrap_or_else(|| {
                    json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]},"ceiling":{"at_share":0.5,"on_overflow":true,"wait_ms":2000}})
                });
                answer["request_id"] = params["request_id"].clone();
                answer
            }
            "view.get" => {
                if self.0.hold_view.swap(false, Ordering::SeqCst) {
                    self.0.view_started.notify_one();
                    self.0.view_release.notified().await;
                }
                match self
                    .0
                    .views
                    .lock()
                    .unwrap()
                    .get(&params["view_version"].as_u64().unwrap())
                {
                    Some(view) => json!({"answer":"view","view":view}),
                    None => json!({"answer":"refuse","code":"unknown_version","reason":"none"}),
                }
            }
            "transform.declare" => self
                .0
                .declaration
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(json!({})),
            "transform.hook" => self
                .0
                .hook_answer
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(json!({"answer": "pass"})),
            "compaction.ride" => self
                .0
                .ride
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| json!({"answer":"nothing"})),
            _ => json!({}),
        };
        Ok(answer.to_string().into_bytes())
    }
}
struct McRoutes(Arc<Mc>);
impl Routes for McRoutes {
    fn client(&self, _provider: &str, project: Project<'_>) -> Client {
        self.0.roots.lock().unwrap().push(project.root.into());
        self.0
            .project_ids
            .lock()
            .unwrap()
            .push(project.id.map(str::to_owned));
        self.0
            .scopes
            .lock()
            .unwrap()
            .push(project.scope.map(|scope| {
                (
                    format!("{:?}", scope.owner),
                    scope.scope_ref.clone(),
                    scope.epoch,
                )
            }));
        Client::new(Arc::new(McTransport(self.0.clone())))
    }
}

/// A bus that records published notices, and can be made unavailable.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Bus {
    pub notices: Mutex<Vec<AdvanceNotice>>,
    pub down: AtomicBool,
}
#[async_trait::async_trait]
impl publisher::Bus for Bus {
    async fn publish_advance(&self, notice: &AdvanceNotice) -> Result<(), &'static str> {
        if self.down.load(Ordering::SeqCst) {
            return Err("bus_down");
        }
        self.notices.lock().unwrap().push(notice.clone());
        Ok(())
    }
}

struct Ready {
    ready: ViewReady,
    provider: String,
    acks: AtomicUsize,
}
#[async_trait::async_trait]
impl Delivery for Ready {
    fn ready(&self) -> &ViewReady {
        &self.ready
    }
    fn provider(&self) -> &str {
        &self.provider
    }
    async fn ack(&self) -> Result<(), &'static str> {
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

pub(super) struct Hosted {
    pub f: Fixture,
    pub mc: Arc<Mc>,
    pub bus: Arc<Bus>,
}

fn attach(f: &Fixture, mc: &Arc<Mc>, bus: &Arc<Bus>) {
    let tick = f.clock.clone();
    attach_to_runner(
        &f.runner,
        &f.store,
        Arc::new(move || tick.load(Ordering::SeqCst)),
        mc,
        bus,
    );
}

pub(crate) fn attach_to_runner(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    clock: crate::runner::Clock,
    mc: &Arc<Mc>,
    bus: &Arc<Bus>,
) {
    let compaction = Compaction::open(
        store.clone(),
        crate::high_water::test_handle(store),
        Arc::new(McRoutes(mc.clone())),
        bus.clone(),
        clock,
    )
    .unwrap();
    runner.set_compaction(compaction);
}

pub(super) fn hosted() -> Hosted {
    let f = fixture();
    let mc = Arc::new(Mc::default());
    let bus = Arc::new(Bus::default());
    attach(&f, &mc, &bus);
    Hosted { f, mc, bus }
}

impl Hosted {
    pub fn restart(&mut self) {
        self.f.restart();
        attach(&self.f, &self.mc, &self.bus);
    }
    pub fn session_ref(&self) -> String {
        owner().session_ref().unwrap()
    }
    pub fn compaction(&self) -> Arc<Compaction> {
        self.f.runner.compaction().unwrap()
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
    pub async fn read(&self) -> Value {
        self.f
            .call(&owner(), "session.read", json!({}))
            .await
            .unwrap()
    }
    pub async fn deliver(&self, view: &CompactionView) -> usize {
        deliver_to(&self.f.runner, &self.mc, view).await
    }
}

pub(crate) async fn deliver_to(runner: &Runner, mc: &Mc, view: &CompactionView) -> usize {
    mc.views
        .lock()
        .unwrap()
        .insert(view.view_version, view.clone());
    let ready = Ready {
        ready: ViewReady::for_view(view),
        provider: "magic-context".into(),
        acks: AtomicUsize::new(0),
    };
    runner.compaction_deliver(&ready).await;
    ready.acks.load(Ordering::SeqCst)
}

impl Hosted {
    /// A view replacing ordinals `[0, through]` with one short summary message.
    pub async fn summary_view(&self, version: u64, through: u64, cut: bool) -> CompactionView {
        let page = self.read().await;
        let mid = page["messages"][through as usize]["mid"].as_str().unwrap();
        let view = CompactionView::new(
            self.session_ref(),
            version,
            page["lineage_id"].as_str().unwrap(),
            MessageRef {
                ordinal: through,
                mid: mid.into(),
            },
            vec![ViewRange::replace(
                0,
                through + 1,
                json!([{"info":{"role":"user"},"parts":[{"type":"text","text":format!("summary v{version}")}]}]).to_string(),
            )],
        );
        if cut {
            view.with_cut(ViewCut::new(format!("cut{version}"), through))
        } else {
            view
        }
    }
    pub async fn step(&self) -> StepOutcome {
        self.f.confirm_step().await;
        use crate::bridge::shim_v4::WindowIngest;
        let key = self.session_ref();
        let reply = match self.f.runner.hold(&key, 0).await {
            Ok(reply) => reply,
            Err(reason) => return StepOutcome::Unavailable(reason),
        };
        if reply.get("ceiling").is_some() {
            return StepOutcome::Ceiling(serde_json::from_value(reply["ceiling"].clone()).unwrap());
        }
        let rendered = crate::compaction::service::Rendered {
            version: reply["view"]["view_version"].as_u64().unwrap(),
            edits: serde_json::from_value(reply["view"]["edits"].clone()).unwrap(),
        };
        let session = self.f.runner.session(&key).unwrap().unwrap();
        if let Err(reason) = self.f.runner.prepare_cut(&key, &session, &rendered).await {
            return StepOutcome::Unavailable(reason);
        }
        if self
            .f
            .runner
            .store
            .snapshot(&key, |tx| tx.prepared_cut::<Value>())
            .unwrap()
            .is_some_and(|pending| pending["ready"] == true)
        {
            self.f.runner.cut(&key).await.unwrap();
            self.f.observe(&key).await;
            return match self.f.runner.hold(&key, 0).await {
                Ok(reply) => StepOutcome::Send(crate::compaction::service::Rendered {
                    version: reply["view"]["view_version"].as_u64().unwrap(),
                    edits: serde_json::from_value(reply["view"]["edits"].clone()).unwrap(),
                }),
                Err(reason) => StepOutcome::Unavailable(reason),
            };
        }
        StepOutcome::Send(rendered)
    }
}

pub(super) fn plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] =
        json!({"provider":"magic-context","preset":"long-session","params":{"budget":3}});
    plan["render_tags"] = json!(true);
    plan
}

fn replaced_text(outcome: &StepOutcome) -> Option<String> {
    let StepOutcome::Send(rendered) = outcome else {
        return None;
    };
    rendered.edits.iter().find_map(|edit| match edit {
        ShimEdit::Replace { messages, .. } | ShimEdit::Insert { messages, .. } => {
            messages[0]["parts"][0]["text"].as_str().map(str::to_owned)
        }
        _ => None,
    })
}

async fn assert_session_project(binding: &Binding, expected: &str, expected_id: Option<&str>) {
    let h = hosted();
    let expected_ref = contract_session_ref("s1");
    assert_eq!(binding.session_ref().unwrap(), expected_ref);
    let mut params = send("hello", "first");
    if binding.stamp.is_some() {
        params["plan"] = plan();
    }
    h.f.call(binding, "session.send", params).await.unwrap();
    assert_eq!(h.f.host.launches.lock().unwrap()[0].project_root, expected);
    let record =
        h.f.runner
            .store
            .read(&expected_ref, |tx| tx.session::<SessionRecord>())
            .unwrap()
            .unwrap();
    assert_eq!(record.project_root, expected);
    assert_eq!(record.project_id(), expected_id);
    let persisted: SessionRecord =
        serde_json::from_value(serde_json::to_value(&record).unwrap()).unwrap();
    assert_eq!(persisted.project_id(), expected_id);
    let mut provider = binding.clone();
    provider.identity.harness = crate::compaction::RUNNER_BIND_HARNESS.into();
    assert_eq!(provider.session_ref().unwrap(), expected_ref);
    if let Some(stamp) = &binding.stamp {
        assert_eq!(
            h.mc.roots.lock().unwrap().as_slice(),
            [canonical_root(std::path::Path::new(expected)).unwrap()]
        );
        assert_eq!(
            h.mc.project_ids.lock().unwrap().as_slice(),
            [expected_id.map(str::to_owned)]
        );
        // Setup opens its route under the session's own scope, so the provider gets the
        // project from that scope.
        assert_eq!(
            h.mc.scopes.lock().unwrap().as_slice(),
            [Some((
                format!("{:?}", stamp.owner),
                stamp.scope_ref.clone(),
                stamp.scope_epoch
            ))]
        );
        let route = crate::native_tools::route_open_body(
            "tools",
            Some("ses_host"),
            record.launch.scope.as_ref(),
            subc_client_rs::ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: "test".into(),
            },
        )
        .unwrap();
        // The tool route's binding names no project: the provider learns the session's
        // folder and project from the scope the route opens under.
        assert!(route["identity"].get("project_root").is_none(), "{route}");
        assert!(route["identity"].get("project_id").is_none(), "{route}");
        let setups = setup_calls(&h);
        assert_eq!(setups.len(), 1);
        assert_eq!(setups[0]["params"]["session"], "s1");
        assert_eq!(setups[0]["params"]["harness"], "opencode");
    }
}

#[tokio::test]
async fn scope_workdir_wins_for_runner_routes_launch_and_setup() {
    let mut binding = owner();
    binding.stamp.as_mut().unwrap().workdir = Some("/tmp/session-workdir".into());
    binding.stamp.as_mut().unwrap().project_id = Some("project-from-scope".into());
    assert_session_project(&binding, "/tmp/session-workdir", Some("project-from-scope")).await;
}

/// An owner that publishes its scope again at a newer epoch carries it on its next send,
/// and the session follows it: every route the runner opens for the session uses the
/// recorded scope. Another scope, or an older epoch, never changes it.
#[tokio::test]
async fn a_session_follows_its_owners_newer_scope_epoch() {
    let h = hosted();
    h.admit().await;
    let epoch = |h: &Hosted| {
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        let scope = session.launch.scope.unwrap();
        (scope.epoch, scope.project_id)
    };
    assert_eq!(epoch(&h), (1, None));

    let mut newer = owner();
    newer.stamp.as_mut().unwrap().scope_epoch = 2;
    newer.stamp.as_mut().unwrap().project_id = Some("pj-new".into());
    h.f.call(&newer, "session.send", send("again", "second"))
        .await
        .unwrap();
    assert_eq!(epoch(&h), (2, Some("pj-new".into())));

    // An older epoch, or another scope's stamp, leaves the recorded scope alone.
    h.f.call(&owner(), "session.send", send("older", "third"))
        .await
        .unwrap();
    assert_eq!(epoch(&h), (2, Some("pj-new".into())));
    let mut other = newer.clone();
    other.stamp.as_mut().unwrap().scope_ref = "another-scope".into();
    other.stamp.as_mut().unwrap().scope_epoch = 3;
    let _ =
        h.f.call(&other, "session.send", send("other", "fourth"))
            .await;
    assert_eq!(epoch(&h), (2, Some("pj-new".into())));
}

/// A route's binding names no project, so a new session whose scope gives no folder,
/// or which has no scope at all, has nowhere to run: the send is refused by name and no
/// host launches.
#[tokio::test]
async fn a_new_session_without_a_scope_folder_is_refused_by_name() {
    // The old wire shape, without the folder, decoded rather than built, so no
    // constructor default fills it in.
    let stamp: ScopeStamp = serde_json::from_value(json!({
        "owner": principal("prefrontal-core"), "ref": "agent-scope",
        "scope_epoch": 1, "kind": "worker", "owner_authorized": false
    }))
    .unwrap();
    for (stamp, problem) in [(Some(stamp), "workdir_required"), (None, "scope_required")] {
        let h = hosted();
        let mut binding = owner();
        binding.stamp = stamp;
        let mut params = send("hello", "first");
        if binding.stamp.is_some() {
            params["plan"] = plan();
        }
        let refused =
            h.f.call(&binding, "session.send", params)
                .await
                .unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
        let detail = refused.detail.unwrap();
        assert_eq!(detail["field"], "scope");
        assert_eq!(detail["problem"], problem);
        assert!(h.f.host.launches.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn setup_passes_plan_members_verbatim_once_and_is_recorded() {
    let h = hosted();
    h.admit().await;
    h.f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let calls = h.mc.calls.lock().unwrap().clone();
    let setups: Vec<_> = calls
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .collect();
    assert_eq!(setups.len(), 1, "Setup runs once per session: {calls:?}");
    let params = &setups[0]["params"];
    assert_eq!(params["harness"], "opencode");
    assert_eq!(params["session"], "s1");
    assert_eq!(params["preset"], "long-session");
    // The plan's params pass through, with the runner's own serializer declaration.
    assert_eq!(
        params["params"],
        json!({"budget":3,"serializer_profile":"opencode-aisdk"})
    );
    assert_eq!(params["composition"], plan()["composition"]);
    assert_eq!(params["model"], "anthropic/claude-opus-5");
    // role.describe is checked by name before any Setup.
    assert_eq!(calls[0]["method"], "role.describe");
}

/// A Pi session's Setup names `pi` as its harness and serializer profile, so the provider
/// binds it as a Pi session and decodes Pi entries; an OpenCode session on the same runner
/// keeps `opencode` and `opencode-aisdk`.
#[tokio::test]
async fn pi_setup_names_pi_profile_and_harness() {
    let f = fixture();
    // The Pi host registers the plan's tools from the same provider, as the shared
    // fixture's host does, so admission's tool check passes.
    let pi = FakeHost::new(f.ledger.clone(), Some(f.provider.clone()));
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([
            ("opencode".to_owned(), f.host.clone() as Arc<dyn host::Host>),
            ("pi".to_owned(), pi.clone() as Arc<dyn host::Host>),
        ]),
        // The plan's tool providers, so plan admission works as in the shared fixture.
        Some(Arc::new(ProviderHandle(f.provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    let mc = Arc::new(Mc::default());
    let bus = Arc::new(Bus::default());
    let tick = f.clock.clone();
    attach_to_runner(
        &runner,
        &f.store,
        Arc::new(move || tick.load(Ordering::SeqCst)),
        &mc,
        &bus,
    );
    let mut pi_binding = owner();
    pi_binding.identity.harness = "pi".to_owned();
    for binding in [&owner(), &pi_binding] {
        let mut params = send("hello", "first");
        params["plan"] = plan();
        let body = json!({"method": "session.send", "params": params}).to_string();
        if let Err(refusal) = runner.dispatch(binding, body.as_bytes()).await {
            panic!("{} send refused: {refusal:?}", binding.identity.harness);
        }
    }
    let setups: Vec<Value> = mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .map(|c| c["params"].clone())
        .collect();
    assert_eq!(setups.len(), 2, "{setups:?}");
    assert_eq!(setups[0]["harness"], "opencode");
    assert_eq!(setups[0]["params"]["serializer_profile"], "opencode-aisdk");
    assert_eq!(setups[1]["harness"], "pi");
    assert_eq!(setups[1]["params"]["serializer_profile"], "pi");
    // A plan asking a Pi session's entries in OpenCode's profile is refused before Setup.
    let mut params = send("hello", "first");
    params["plan"] = plan();
    params["plan"]["compaction_item"]["params"]["serializer_profile"] = json!("opencode-aisdk");
    let mut other = pi_binding.clone();
    other.identity.session = "s2".to_owned();
    let body = json!({"method": "session.send", "params": params}).to_string();
    runner.dispatch(&other, body.as_bytes()).await.unwrap();
    let count = mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .count();
    assert_eq!(
        count, 2,
        "a Pi session must not set up in OpenCode's profile"
    );
}

/// The run a send started, read back.
async fn run_of(h: &Hosted, reply: &Value) -> Value {
    h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
        .await
        .unwrap()
}

fn setup_calls(h: &Hosted) -> Vec<Value> {
    h.mc.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .cloned()
        .collect()
}

#[tokio::test]
async fn setup_names_the_hosts_own_model_and_refuses_when_no_model_is_known() {
    // The send names no model and the host has no default: no placeholder model is
    // ever sent; the run ends by name and the host gets no prompt.
    let h = hosted();
    let mut params = send("hello", "first");
    params.as_object_mut().unwrap().remove("model");
    params["plan"] = plan();
    let reply =
        h.f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap();
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    assert!(
        setup_calls(&h).is_empty(),
        "Setup must not be sent without a model"
    );
    assert!(h.f.host.session(|s| s.rows.is_empty()));

    // The host's configured default is the model OpenCode runs, so Setup names it.
    let h = hosted();
    *h.f.host.default_model.lock().unwrap() = Some(crate::management::OpenModel {
        provider: "probe".into(),
        id: "probe-model".into(),
    });
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    assert_ne!(run_of(&h, &reply).await["state"], "error");
    assert_eq!(setup_calls(&h)[0]["params"]["model"], "probe/probe-model");
}

#[tokio::test]
async fn a_first_send_setup_names_the_minted_lineage_its_notices_carry() {
    let h = hosted();
    h.admit().await;
    let page = h.read().await;
    let lineage = page["lineage_id"].as_str().unwrap();
    // Setup ran before anything was written, yet names the lineage the runner minted.
    assert_eq!(setup_calls(&h)[0]["params"]["lineage_id"], lineage);
    let notices = h.bus.notices.lock().unwrap().clone();
    assert_eq!(notices.first().unwrap().lineage_id, lineage);
}

#[tokio::test]
async fn setup_reports_the_window_the_host_resolved_for_the_model() {
    // A host that knows no window: Setup carries none rather than a guessed one.
    let h = hosted();
    h.admit().await;
    let params = &setup_calls(&h)[0]["params"];
    assert!(params.get("context_window").is_none(), "{params}");
    // The host's own limits for the session's model reach Setup.
    let h = hosted();
    *h.f.host.limits.lock().unwrap() = Some((12_000, Some(1_000)));
    h.admit().await;
    let params = &setup_calls(&h)[0]["params"];
    assert_eq!(params["context_window"], 12_000);
    assert_eq!(params["output_limit"], 1_000);
}

#[tokio::test]
async fn setup_checks_the_serializer_profile_echo_and_the_plans_profile() {
    // An echo naming another profile fails Setup; the matching echo is accepted.
    for (echo, fails) in [("anthropic-messages", true), ("opencode-aisdk", false)] {
        let h = hosted();
        *h.mc.setup.lock().unwrap() = Some(
            json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"serializer_profile":echo}),
        );
        let mut params = send("hello", "first");
        params["plan"] = plan();
        let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
        let status = run_of(&h, &reply).await;
        assert_eq!(status["state"] == "error", fails, "{echo}: {status}");
        if fails {
            assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
        }
    }
    // A plan asking for entries in another profile is refused before any Setup.
    let h = hosted();
    let mut params = send("hello", "first");
    params["plan"] = plan();
    params["plan"]["compaction_item"]["params"]["serializer_profile"] = json!("anthropic-messages");
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(run_of(&h, &reply).await["state"], "error");
    assert!(setup_calls(&h).is_empty());
}

#[tokio::test]
async fn an_unreadable_stored_entry_refuses_reads_and_steps_instead_of_standing_in() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    // A run is waiting for its model step when the bad entry arrives.
    let reply =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    // A stored entry with no message id: tags, notices and views are keyed on it. It is
    // a finished assistant row, so it is taken at once; a user row the runner did not
    // deliver waits until it is answered or the host is idle.
    h.f.host.push_raw(
        r#"{"info":{"role":"assistant","time":{"created":99,"completed":99}},"parts":[{"type":"text","text":"no id"}]}"#,
    );
    let error =
        h.f.call(&owner(), "session.read", json!({}))
            .await
            .unwrap_err();
    assert_eq!(error.code, errors::TRANSIENT, "{error:?}");
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable("transcript_unreadable")
    ));
    // The refusal is recorded with the run it stopped, so that run can end.
    assert_eq!(
        h.compaction().step_refusal(&h.session_ref()),
        Some(StepRefusal {
            run_id: reply["run_id"].as_str().unwrap().into(),
            reason: "transcript_unreadable".into(),
        })
    );
}

#[tokio::test]
async fn a_refused_model_step_ends_its_run_once_the_host_goes_idle() {
    let h = hosted();
    h.admit().await;
    let reply =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    h.f.runner
        .refuse_compaction_step(&h.session_ref(), "host_compaction_enabled")
        .await
        .unwrap();
    assert_eq!(
        h.compaction()
            .step_refusal(&h.session_ref())
            .unwrap()
            .reason,
        "host_compaction_enabled"
    );
    // The shim refused the step: OpenCode records no answer and goes idle.
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    assert!(status["error"]["message"]
        .as_str()
        .unwrap()
        .contains("host_compaction_enabled"));
    // The refusal is consumed: a later run does not end from it.
    assert!(h.compaction().step_refusal(&h.session_ref()).is_none());
}

#[tokio::test(start_paused = true)]
async fn a_refusal_left_from_one_run_never_ends_the_next_one() {
    let mut h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let first =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    // The module stops while run A's step holds: its `step_abandoned` record survives.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), h.step())
            .await
            .is_err()
    );
    let recorded = h.compaction().step_refusal(&h.session_ref()).unwrap();
    assert_eq!(recorded.run_id, first["run_id"].as_str().unwrap());
    h.restart();
    // Run A then finishes with an answer after all; run B starts and its host goes
    // idle before answering.
    h.f.host.answer(&h.f.host.only(), "late answer", None);
    assert_eq!(run_of(&h, &first).await["state"], "completed");
    let second =
        h.f.call(&owner(), "session.send", send("third", "third"))
            .await
            .unwrap();
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &second).await;
    assert_ne!(
        status["state"], "error",
        "run B ended from run A's refusal: {status}"
    );
    // The record belonged to a run that is no longer waiting; it is dropped.
    assert!(h.compaction().step_refusal(&h.session_ref()).is_none());
}

#[tokio::test]
async fn setup_refusal_and_outage_end_the_run_by_code_and_the_next_send_retries() {
    for (answer, code, detail) in [
        (
            Some(
                json!({"answer":"refuse","code":"provider_busy","reason":"busy","provider_code":"queue_full"}),
            ),
            "provider_busy",
            Some("queue_full"),
        ),
        (
            Some(json!({"answer":"refuse","code":"future_code","reason":"new"})),
            "future_code",
            None,
        ),
        (None, "compaction_unavailable", None),
    ] {
        let h = hosted();
        match &answer {
            Some(answer) => *h.mc.setup.lock().unwrap() = Some(answer.clone()),
            None => h.mc.down.store(true, Ordering::SeqCst),
        }
        let mut params = send("hello", "first");
        params["plan"] = plan();
        let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
        let status =
            h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
                .await
                .unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(status["error"]["provider_code"], code);
        assert_eq!(
            status["error"]["provider_detail_code"].as_str(),
            detail,
            "{status}"
        );
        // The failing provider and its reason ride beside the role code.
        assert_eq!(status["error"]["provider"], "magic-context", "{status}");
        if let Some(answer) = &answer {
            assert_eq!(status["error"]["reason"], answer["reason"]);
        }
        // No prompt reached the host.
        assert!(h.f.host.session(|s| s.rows.is_empty()));
        *h.mc.setup.lock().unwrap() = None;
        h.mc.down.store(false, Ordering::SeqCst);
        let retry =
            h.f.call(&owner(), "session.send", send("hello", "second"))
                .await
                .unwrap();
        assert_ne!(retry["state"], "error");
        assert_eq!(h.f.host.session(|s| s.rows.len()), 1);
    }
}

#[tokio::test]
async fn setup_identity_mismatch_ends_run_error_without_automatic_retry() {
    let h = hosted();
    *h.mc.setup.lock().unwrap() = Some(
        json!({"answer":"refuse","code":"setup_identity_mismatch","reason":"session route does not match Setup"}),
    );
    let mut params = send("never sent", "identity-mismatch");
    params["plan"] = plan();
    let reply = h.f.call(&owner(), ops::SESSION_SEND, params).await.unwrap();
    for _ in 0..3 {
        h.f.runner.sweep().await;
        let status =
            h.f.call(&owner(), ops::RUN_STATUS, json!({"run_id":reply["run_id"]}))
                .await
                .unwrap();
        assert_eq!(status["state"], "error");
        let code: crate::compaction::contract::errors::RefuseCode =
            serde_json::from_value(status["error"]["provider_code"].clone()).unwrap();
        assert!(code.is_setup_identity_mismatch());
        assert!(!code.retryable());
        assert_eq!(
            setup_calls(&h).len(),
            1,
            "a structural Setup refusal was retried"
        );
    }
    assert!(h.f.host.session(|session| session.rows.is_empty()));
}

#[tokio::test]
async fn notice_digest_is_the_served_message_and_reads_carry_every_part_tag() {
    let h = hosted();
    h.admit().await;
    let page = h.read().await;
    let notices = h.bus.notices.lock().unwrap().clone();
    let last = notices.last().expect("a notice follows the write");
    let ordinal = last.through_ordinal as usize;
    assert_eq!(
        last.through_digest,
        message_digest(&page["messages"][ordinal]["message"]),
        "through_digest is the served message's digest"
    );
    assert_eq!(last.lineage_id, page["lineage_id"].as_str().unwrap());
    assert_eq!(
        last.message_id(),
        format!("{}:advanced:{}", h.session_ref(), last.seq)
    );
    assert!(notices.windows(2).all(|w| w[1].seq == w[0].seq + 1));
    // Every part has a row; text and finished tool output carry tags.
    let reply = &page["messages"][1];
    assert_eq!(reply["tags"][0]["part"], "0");
    assert!(reply["tags"][0]["tag"].as_str().unwrap().starts_with('§'));
    assert!(reply["tags"][1]["tag"].is_string());
    let resolved =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag": reply["tags"][0]["tag"]}),
        )
        .await
        .unwrap();
    assert_eq!(resolved["content"], "general kenobi");
    assert_eq!(resolved["ordinal"], 1);
    // Re-reads serve the same bytes and tags.
    assert_eq!(h.read().await["messages"], page["messages"]);
}

#[tokio::test]
async fn reads_keep_first_seen_message_bytes_after_host_metadata_writes() {
    let h = hosted();
    h.admit().await;
    let first = h.read().await;
    {
        // OpenCode writes summaries and usage into finished messages later.
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        for row in &mut s.rows {
            let mut value: Value = serde_json::from_str(row).unwrap();
            value["info"]["summary"] = json!({"diffs": []});
            value["info"]["tokens"] = json!({"input": 5});
            *row = value.to_string();
        }
    }
    let again = h.read().await;
    assert_eq!(again["lineage_id"], first["lineage_id"]);
    assert_eq!(again["messages"], first["messages"]);
    // A later turn writes the transcript again; the earlier entries keep their bytes.
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "ok", None);
    let later = h.read().await;
    assert_eq!(later["lineage_id"], first["lineage_id"]);
    assert_eq!(later["messages"].as_array().unwrap().len(), 4);
    assert_eq!(
        later["messages"].as_array().unwrap()[..2],
        first["messages"].as_array().unwrap()[..]
    );
}

#[tokio::test]
async fn notice_recorded_while_the_bus_is_down_is_republished_with_its_sequence() {
    let mut h = hosted();
    h.bus.down.store(true, Ordering::SeqCst);
    h.admit().await;
    h.read().await;
    assert!(h.bus.notices.lock().unwrap().is_empty());
    h.restart();
    h.bus.down.store(false, Ordering::SeqCst);
    h.f.runner.compaction_republish().await;
    let notices = h.bus.notices.lock().unwrap().clone();
    assert_eq!(notices.first().map(|n| n.seq), Some(1));
    assert_eq!(
        notices[0].message_id(),
        format!("{}:advanced:1", h.session_ref())
    );
}

#[tokio::test]
async fn fetched_view_applies_at_the_next_step_and_a_stale_one_never_replaces_it() {
    let h = hosted();
    h.admit().await;
    // Before any view the step renders Setup's initial message.
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("memory head")
    );
    let newer = h.summary_view(2, 1, false).await;
    let older = h.summary_view(1, 1, false).await;
    assert_eq!(h.deliver(&newer).await, 1);
    assert_eq!(h.deliver(&older).await, 1);
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
    // The next write's notice acknowledges the applied view.
    h.f.call(&owner(), "session.send", send("more", "second"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "ok", None);
    h.read().await;
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last.applied_view_version, Some(2));
}

/// Records a due view on the session's stored Setup, as a Setup answer naming one does.
fn mark_view_due(h: &Hosted, view: &CompactionView) {
    let key = h.session_ref();
    let mut session = h.f.runner.session(&key).unwrap().unwrap();
    session
        .compaction
        .as_mut()
        .unwrap()
        .setup
        .as_mut()
        .unwrap()
        .view_due = Some(crate::compaction::service::ViewDue::new(
        view.view_version,
        view.digest.clone(),
    ));
    h.f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 0))
        .unwrap();
}

/// A Setup that named a due view never renders `initial`: the step fetches the view by
/// version, applies it, and sends it, with no notice needed.
#[tokio::test]
async fn a_due_view_is_fetched_and_applied_before_the_step_renders() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(2, 1, false).await;
    h.mc.views
        .lock()
        .unwrap()
        .insert(view.view_version, view.clone());
    mark_view_due(&h, &view);
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
    let fetched: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c["method"] == "view.get")
            .map(|c| c["params"]["view_version"].clone())
            .collect();
    assert_eq!(fetched, [json!(2)]);
    // Once applied, later steps render it without fetching again.
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
    assert_eq!(
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c["method"] == "view.get")
            .count(),
        1
    );
}

/// A plan change that only lists different tools keeps the compaction item's provider,
/// preset, params and tag rendering, so it is accepted, and it carries the new
/// composition for later Setups. A different preset is still refused by name.
#[tokio::test]
async fn a_tool_change_is_not_a_compaction_change() {
    let h = hosted();
    h.admit().await;
    let mut tools = plan();
    tools["composition"]["providers"][0]["tools"][0]["capabilities"]
        .as_array_mut()
        .unwrap()
        // Capabilities are listed in bytewise order, and this one sorts first.
        .insert(0, json!("aft:extra/v1"));
    // The plan states its composition's digest, so the changed list states a new one.
    tools["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &tools["composition"]
    )
    .unwrap());
    h.f.call(
        &owner(),
        "session.refresh",
        json!({"plan": tools, "policy": "on_prefix_rebuild", "generation": 1}),
    )
    .await
    .expect("a change of tools alone is accepted");
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert_eq!(
        session
            .change
            .pending
            .unwrap()
            .compaction_composition
            .as_ref(),
        tools["composition"].as_object()
    );
    let mut preset = plan();
    preset["compaction_item"]["preset"] = json!("another");
    let error =
        h.f.call(
            &owner(),
            "session.refresh",
            json!({"plan": preset, "policy": "on_prefix_rebuild", "generation": 2}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["problem"], "fixed_member_changed");
}

/// Setup asks for due views with the runner's wait bound, and a ready answer that names
/// one is recorded with the session's Setup, so its steps hold for that view.
#[tokio::test]
async fn setup_asks_for_due_views_and_records_the_one_named() {
    let h = hosted();
    let digest = "a".repeat(64);
    *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
        "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},
            "replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]},
        "view_due":{"version":2,"digest":digest}}));
    h.admit().await;
    let setups: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c["method"] == "compaction.setup")
            .map(|c| c["params"]["view_due_max_ms"].clone())
            .collect();
    assert_eq!(setups, [json!(crate::compaction::service::VIEW_DUE_MAX_MS)]);
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let setup = session.compaction.unwrap().setup.unwrap();
    assert_eq!(
        setup.view_due,
        Some(crate::compaction::service::ViewDue::new(2, digest))
    );
}

/// Setup declares `view_pending` beside its due-view bound, and a ready answer promising
/// a view by version is recorded with the session's Setup.
#[tokio::test]
async fn setup_declares_view_pending_and_records_a_promise() {
    let h = hosted();
    *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
        "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},
            "replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]},
        "view_pending":{"version":2}}));
    h.admit().await;
    let setup_params: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c["method"] == "compaction.setup")
            .map(|c| c["params"].clone())
            .collect();
    assert_eq!(setup_params.len(), 1);
    assert_eq!(setup_params[0]["view_features"], json!(["view_pending"]));
    assert_eq!(
        setup_params[0]["view_due_max_ms"],
        json!(crate::compaction::service::VIEW_DUE_MAX_MS)
    );
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let setup = session.compaction.unwrap().setup.unwrap();
    assert_eq!(
        setup.view_pending,
        Some(crate::compaction::service::ViewPending::new(2))
    );
}

/// A ready answer naming both a due and a pending view, or a pending version 0, fails
/// Setup by the contract's check, so nothing is recorded.
#[tokio::test]
async fn a_malformed_view_promise_fails_setup() {
    for answer in [
        json!({"view_pending":{"version":0}}),
        json!({"view_pending":{"version":2},"view_due":{"version":2,"digest":"a".repeat(64)}}),
    ] {
        let h = hosted();
        let mut ready = json!({"answer":"ready",
            "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},
                "replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]}});
        for (key, value) in answer.as_object().unwrap() {
            ready[key] = value.clone();
        }
        *h.mc.setup.lock().unwrap() = Some(ready);
        let mut params = send("hello there", "first");
        params["plan"] = plan();
        let _ = h.f.call(&owner(), "session.send", params).await;
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert!(
            session.compaction.unwrap().setup.is_none(),
            "a malformed promise was recorded: {answer}"
        );
        let failure = session.setup_failure.expect("Setup failed");
        assert!(failure.reason.contains("view_pending"), "{failure:?}");
    }
}

/// A promised view is held like a due view: the step is refused until exactly that
/// version is published for this session, never rendering `initial`, and a view of
/// another session under that version is refused even though no digest was announced.
#[tokio::test]
async fn a_pending_view_is_held_until_this_sessions_version_is_published() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(2, 1, false).await;
    let key = h.session_ref();
    let mut session = h.f.runner.session(&key).unwrap().unwrap();
    session
        .compaction
        .as_mut()
        .unwrap()
        .setup
        .as_mut()
        .unwrap()
        .view_pending = Some(crate::compaction::service::ViewPending::new(
        view.view_version,
    ));
    h.f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 0))
        .unwrap();
    // Not published yet: refused, never rendered on `initial`.
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable(reason) if reason == crate::compaction::service::VIEW_DUE_UNAPPLIED
    ));
    // Another session's view under the promised version: refused.
    // Its own digest is recomputed, so only the session check can refuse it.
    let mut other = view.clone();
    other.session_ref = "another-session".into();
    other.digest = other.compute_digest();
    h.mc.views.lock().unwrap().insert(2, other);
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable(reason) if reason == crate::compaction::service::VIEW_DUE_UNAPPLIED
    ));
    // This session's view: applied and sent.
    h.mc.views.lock().unwrap().insert(2, view);
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
}

/// A due view that cannot be fetched, or is not the one named, refuses the step by
/// name and never falls back to `initial`; it stays due, so the next step retries.
#[tokio::test]
async fn a_due_view_that_is_not_applied_refuses_the_step_and_stays_due() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(2, 1, false).await;
    mark_view_due(&h, &view);
    // Not published yet: refused, never rendered on `initial`.
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable(reason) if reason == crate::compaction::service::VIEW_DUE_UNAPPLIED
    ));
    // Published under another digest: still refused.
    let mut forged = view.clone();
    forged.digest = "0".repeat(64);
    h.mc.views.lock().unwrap().insert(2, forged);
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable(reason) if reason == crate::compaction::service::VIEW_DUE_UNAPPLIED
    ));
    // Published as named: the next step applies and sends it.
    h.mc.views.lock().unwrap().insert(2, view);
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
}

#[tokio::test]
async fn view_ready_from_another_provider_is_acknowledged_without_a_fetch() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(1, 1, false).await;
    let ready = Ready {
        ready: ViewReady::for_view(&view),
        provider: "someone-else".into(),
        acks: AtomicUsize::new(0),
    };
    h.f.runner.compaction_deliver(&ready).await;
    assert_eq!(ready.acks.load(Ordering::SeqCst), 1);
    assert!(!h
        .mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|c| c["method"] == "view.get"));
}

#[tokio::test(start_paused = true)]
async fn the_ceiling_counts_what_the_provider_measured_beyond_message_text() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(1_000), None);
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    // The step's message text is far below the ceiling (half the window), so it goes out.
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    // The provider measured that request at 900 input tokens: the system prompt and
    // tool definitions the message text leaves out.
    let native = h.f.host.session(|s| s.native.clone());
    h.f.host.push_raw(
        &json!({"info": {"id": "msg_9001", "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9001, "completed": 9001},
            "tokens": {"input": 900, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}}},
            "parts": [{"id": "prt_9001", "type": "text", "text": "ok"}]})
        .to_string(),
    );
    // The next request carries the same overhead: it reaches the ceiling.
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
}

#[tokio::test(start_paused = true)]
async fn a_cache_heavy_reading_counts_cached_tokens_and_a_later_empty_row_changes_nothing() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(1_000), None);
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    let native = h.f.host.session(|s| s.native.clone());
    let assistant = |id: &str, input: u64, read: u64, error: bool| {
        let mut row = json!({"info": {"id": id, "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9001, "completed": 9001},
            "tokens": {"input": input, "output": 2, "reasoning": 0, "cache": {"read": read, "write": 0}}},
            "parts": [{"id": format!("prt_{id}"), "type": "text", "text": "ok"}]});
        if error {
            row["info"]["error"] =
                json!({"name": "MessageAbortedError", "data": {"message": "aborted"}});
        }
        row.to_string()
    };
    // A prompt-cached request: OpenCode stores only the uncached tail as `input`; the
    // cache read is most of what the provider measured.
    h.f.host.push_raw(&assistant("msg_9001", 20, 880, false));
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
    // An aborted step with no input-side reading leaves the learned overhead alone.
    let learned = h.compaction().state_for_test(&h.session_ref())["overhead"]
        .as_u64()
        .expect("the cache-heavy reading taught an overhead");
    h.f.host.push_raw(&assistant("msg_9002", 0, 0, true));
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
    assert_eq!(
        h.compaction().state_for_test(&h.session_ref())["overhead"].as_u64(),
        Some(learned)
    );
}

/// A finished answer whose provider measured its request at `input + read` tokens.
fn measured_answer(h: &Hosted, id: &str, input: u64, read: u64) -> String {
    let native = h.f.host.session(|s| s.native.clone());
    json!({"info": {"id": id, "sessionID": native, "role": "assistant", "finish": "stop",
        "time": {"created": 9001, "completed": 9001},
        "tokens": {"input": input, "output": 2, "reasoning": 0, "cache": {"read": read, "write": 0}}},
        "parts": [{"id": format!("prt_{id}"), "type": "text", "text": "ok"}]})
    .to_string()
}

#[tokio::test(start_paused = true)]
async fn ordinary_step_notices_estimate_the_whole_request_the_provider_measured() {
    // No step here is held: the shim asks for a hold only near a ceiling, so on ordinary
    // steps the module learns of each request only from the answer's measured usage.
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.observe(&key).await;
    let latest = |h: &Hosted| {
        let notices = h.bus.notices.lock().unwrap();
        let notice = notices.last().expect("a notice for the stored prefix");
        (notice.through_ordinal, notice.est_tokens)
    };
    let (first, unmeasured) = latest(&h);
    assert!(
        unmeasured < 100,
        "before any measured response the estimate is message text only: {unmeasured}"
    );
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    // The provider measured that request at 5,025 tokens, a few of them messages and
    // the rest a large system text and tool definitions (mostly read from its cache).
    h.f.host
        .push_raw(&measured_answer(&h, "msg_9001", 25, 5_000));
    h.f.observe(&key).await;
    let (through, est) = latest(&h);
    assert!(
        through > first,
        "the notice covers the measured answer: {through}"
    );
    assert!(
        (5_025..5_045).contains(&est),
        "the next request is the measured one plus the answer: {est}"
    );
    // The system text grows; the first response after it re-learns the overhead.
    h.f.call(&owner(), "session.send", send("again", "third"))
        .await
        .unwrap();
    h.f.host
        .push_raw(&measured_answer(&h, "msg_9002", 25, 9_000));
    h.f.observe(&key).await;
    let (_, est) = latest(&h);
    assert!((9_025..9_045).contains(&est), "{est}");
}

async fn notice_usage_fixture() -> Hosted {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(1_000), None);
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    let _ = h.step().await;
    h
}

async fn record_notice_usage(h: &Hosted, id: &str, tokens: Value) -> Option<String> {
    let native = h.f.host.session(|s| s.native.clone());
    let row = json!({
        "info": {
            "id": id,
            "sessionID": native,
            "role": "assistant",
            "finish": "stop",
            "time": {"created": 9_001, "completed": 9_001},
            "tokens": tokens
        },
        "parts": [{"id": format!("prt_{id}"), "type": "text", "text": "ok"}]
    });
    h.f.host.push_raw(&row.to_string());
    let _ = h.step().await;
    let notices = h.bus.notices.lock().unwrap();
    let latest = notices.last().expect("the stored prefix has a notice");
    latest.to_headers().get("last_usage").cloned()
}

#[tokio::test(start_paused = true)]
async fn notice_usage_reports_all_four_stored_counts() {
    let h = notice_usage_fixture().await;
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9101",
            json!({"input": 10, "cache": {"read": 20, "write": 30}, "output": 40})
        )
        .await
        .as_deref(),
        Some("10:20:30:40")
    );
}

#[tokio::test(start_paused = true)]
async fn usage_with_a_missing_count_is_unreported() {
    let h = notice_usage_fixture().await;
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9102",
            json!({"input": 10, "cache": {"read": 20, "write": 30}, "output": 40})
        )
        .await
        .as_deref(),
        Some("10:20:30:40")
    );
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9103",
            json!({"cache": {"read": 21, "write": 31}, "output": 41})
        )
        .await,
        None
    );
}

#[tokio::test(start_paused = true)]
async fn notice_usage_with_all_zero_counts_is_unreported() {
    let h = notice_usage_fixture().await;
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9104",
            json!({"input": 10, "cache": {"read": 20, "write": 30}, "output": 40})
        )
        .await
        .as_deref(),
        Some("10:20:30:40")
    );
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9105",
            json!({"input": 0, "cache": {"read": 0, "write": 0}, "output": 0})
        )
        .await,
        None
    );
}

#[tokio::test(start_paused = true)]
async fn notice_usage_with_only_output_nonzero_is_reported() {
    let h = notice_usage_fixture().await;
    assert_eq!(
        record_notice_usage(
            &h,
            "msg_9106",
            json!({"input": 0, "cache": {"read": 0, "write": 0}, "output": 7})
        )
        .await
        .as_deref(),
        Some("0:0:0:7")
    );
}

#[tokio::test(start_paused = true)]
async fn a_model_step_dropped_mid_hold_ends_its_run_once_the_host_goes_idle() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let reply =
        h.f.call(&owner(), "session.send", send("next", "second"))
            .await
            .unwrap();
    // The plugin's connection closes while the step holds at the ceiling: the step
    // is dropped and never returns.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), h.step())
            .await
            .is_err()
    );
    // OpenCode gives up on the step and goes idle without an answer.
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    assert!(status["error"]["message"]
        .as_str()
        .is_some_and(|m| m.contains("step_abandoned")));
}

#[tokio::test(start_paused = true)]
async fn ceiling_hold_waits_for_a_view_and_never_outlasts_wait_ms() {
    let h = hosted();
    h.admit().await;
    let session_ref = h.session_ref();
    h.f.runner.compaction_limits(&session_ref, Some(30), None);
    // A turn is running when its model step reaches the ceiling.
    let run =
        h.f.call(&owner(), "session.send", send("next", "second"))
            .await
            .unwrap();
    let start = tokio::time::Instant::now();
    let outcome = h.step().await;
    let held = start.elapsed();
    let StepOutcome::Ceiling(detail) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(detail.cause, "view_timeout");
    assert!(
        held <= std::time::Duration::from_millis(2000 + 250),
        "held {held:?} past wait_ms"
    );
    assert!(held >= std::time::Duration::from_millis(2000));
    let ride =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|c| c["method"] == "compaction.ride")
            .cloned()
            .unwrap();
    assert_eq!(ride["params"]["cause"], "ceiling");
    // The run ends context_ceiling, and a newer view clears the refusal.
    let status =
        h.f.call(&owner(), "run.status", json!({"run_id": run["run_id"]}))
            .await
            .unwrap();
    assert_eq!(status["state"], "context_ceiling", "{status}");
    assert_eq!(status["context_ceiling"]["cause"], "view_timeout");
    let refused =
        h.f.call(&owner(), "session.send", send("again", "third"))
            .await
            .unwrap_err();
    assert_eq!(refused.code, errors::CONTEXT_CEILING);
    let view = h.summary_view(1, 1, false).await;
    h.deliver(&view).await;
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
}

#[tokio::test(start_paused = true)]
async fn ceiling_hold_reports_waiting_and_sends_once_a_smaller_view_arrives() {
    let h = Arc::new(hosted());
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let view = h.summary_view(1, 1, false).await;
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    let later = h.clone();
    let delivered = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let waiting = later
            .compaction()
            .waiting(&later.session_ref())
            .expect("the hold is visible while it lasts");
        assert_eq!(waiting.reason, "context_ceiling_wait");
        later.deliver(&view).await;
    });
    let outcome = h.step().await;
    delivered.await.unwrap();
    assert_eq!(replaced_text(&outcome).as_deref(), Some("summary v1"));
    assert!(h.compaction().waiting(&h.session_ref()).is_none());
}

#[tokio::test(start_paused = true)]
async fn provider_overflow_error_fills_the_ceiling_ride_with_its_stated_limit() {
    let h = hosted();
    h.admit().await;
    h.f.host.push_raw(&json!({"info":{"id":"msg_9001","role":"assistant","time":{"created":9,"completed":9},"finish":"error","error":{"name":"ContextOverflowError","data":{"message":"prompt is too long: 300 tokens > 200 maximum"}}},"parts":[]}).to_string());
    h.read().await;
    let _ = h.step().await;
    let ride =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .find(|c| c["method"] == "compaction.ride")
            .cloned()
            .expect("an overflow pauses for a ride");
    assert_eq!(ride["params"]["cause"], "ceiling");
    assert_eq!(
        ride["params"]["overflow"],
        json!({"reported_limit_tokens": 200})
    );
}

#[tokio::test]
async fn native_marker_is_written_only_after_its_covering_view_applies() {
    let h = hosted();
    h.admit().await;
    let original = h.read().await;
    let removed = &original["messages"][0];
    let retained_mid = original["messages"][1]["mid"].clone();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    // Stored but not applied: no marker yet.
    h.read().await;
    assert!(h.f.host.session(|s| s.markers.is_empty()));
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    h.read().await;
    let markers = h.f.host.session(|s| s.markers.clone());
    assert_eq!(markers.len(), 1);
    let pair = &markers[0];
    assert_eq!(pair[0]["parts"][0]["type"], "compaction");
    // A logical pair precedes the retained tail; a forward tail_start_id would
    // make stock reverse filtering scan past the cut instead of stopping there.
    assert!(pair[0]["parts"][0].get("tail_start_id").is_none());
    let position = |message: &Value| {
        (
            message["info"]["time"]["created"].as_u64().unwrap(),
            message["info"]["id"].as_str().unwrap().to_owned(),
        )
    };
    assert!(position(&removed["message"]) < position(&pair[0]));
    assert!(position(&pair[0]) < position(&pair[1]));
    assert!(position(&pair[1]) < position(&original["messages"][1]["message"]));
    assert_eq!(pair[1]["info"]["summary"], true);
    assert_eq!(pair[1]["info"]["parentID"], pair[0]["info"]["id"]);
    // The marker rows never become transcript entries, and the outcome is announced.
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&h.session_ref(), |tx| tx
                .window_cut(head["lineage_id"].as_str().unwrap()))
            .unwrap()
            .unwrap()
            .first_mid,
        retained_mid.as_str().unwrap()
    );
    assert_eq!(head["first_ordinal"], 1);
    assert_eq!(head["cut"]["mid"], removed["mid"]);
    assert_eq!(head["cut"]["written_at"], removed["written_at"]);
    assert!(head["cut"]["digest"]
        .as_str()
        .is_some_and(|digest| !digest.is_empty()));
    let below =
        h.f.call(&owner(), "session.read", json!({"from_ordinal":0}))
            .await
            .unwrap_err();
    assert_eq!(below.code, "before_lineage_start");
    assert_eq!(below.detail.unwrap()["first_ordinal"], 1);
    let below_mid =
        h.f.call(
            &owner(),
            "session.read",
            json!({"after_mid":removed["mid"],"lineage_id":head["lineage_id"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(below_mid.code, "before_lineage_start");
    assert_eq!(below_mid.detail.unwrap()["first_ordinal"], 1);
    let surviving =
        h.f.call(&owner(), "session.read", json!({"from_ordinal":1}))
            .await
            .unwrap();
    assert_eq!(surviving["messages"].as_array().unwrap().len(), 1);
    assert_eq!(surviving["messages"][0]["mid"], retained_mid);
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert!(last
        .events
        .iter()
        .any(|e| e.token() == "marker_outcome:applied:cut1"));
    // The shim removes the native marker pair and resolves this history-head range.
    let StepOutcome::Send(rendered) = h.step().await else {
        panic!()
    };
    assert!(rendered
        .edits
        .iter()
        .any(|e| matches!(e, ShimEdit::Replace { from: 1, to: 1, .. })));
}

#[tokio::test]
async fn simulated_rollback_continues_above_every_published_floor() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    let published = h.bus.notices.lock().unwrap().clone();
    let seq_floor = published.iter().map(|n| n.seq).max().unwrap();
    let tag_floor = h.compaction().tags().exposed(&h.session_ref()).unwrap();
    let session: SessionRecord =
        h.f.runner
            .store
            .read(&h.session_ref(), |tx| tx.session())
            .unwrap()
            .unwrap();
    // Roll the runner's compaction and tag records back to an empty store, as a
    // restore from an older backup would.
    h.f.store
        .with_conn_fenced(|conn| {
            for table in [
                "runner_compaction_state",
                "runner_compaction_notice",
                "runner_compaction_lineage",
                "runner_tag_part",
                "runner_tag_message",
                "runner_tag_session",
                "runner_tag_anchor",
                "harness_compaction_state",
            ] {
                conn.execute(&format!("DELETE FROM {table}"), [])?;
            }
            Ok(())
        })
        .unwrap();
    h.f.runner
        .continue_after_loss(
            &h.session_ref(),
            LostFloors {
                tag: tag_floor,
                notice_seq: seq_floor,
                lineage_generation: session.lineage_generation + 5,
            },
        )
        .await
        .unwrap();
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    assert!(published
        .iter()
        .all(|n| n.lineage_id != after["lineage_id"].as_str().unwrap()));
    assert!(after["lineage_id"]
        .as_str()
        .unwrap()
        .starts_with(&format!("lin_g{}_", session.lineage_generation + 6)));
    // The same message bytes, under new tag numbers above the floor.
    assert_eq!(
        after["messages"][1]["message"],
        before["messages"][1]["message"]
    );
    let tag = after["messages"][1]["tags"][0]["tag"].as_str().unwrap();
    let number: u64 = tag.trim_matches('§').parse().unwrap();
    assert!(
        number > tag_floor,
        "{tag} reuses a number at or below {tag_floor}"
    );
    let notices = h.bus.notices.lock().unwrap().clone();
    let next = &notices[published.len()];
    assert_eq!(next.seq, seq_floor + 1, "the next notice id is new");
    assert_eq!(next.lineage_id, after["lineage_id"].as_str().unwrap());
    assert!(next.descends_from.is_none());
    assert!(next.applied_view_version.is_none());
    assert!(!next
        .events
        .iter()
        .any(|e| e.token().starts_with("revert_below")));
    // Setup's initial message renders again.
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("memory head")
    );
}

#[tokio::test]
async fn runner_detects_its_own_lost_tags_and_moves_lineage() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    let floor = h.compaction().tags().exposed(&h.session_ref()).unwrap();
    h.f.store
        .with_conn_fenced(|conn| {
            conn.execute("DELETE FROM runner_tag_anchor", [])?;
            conn.execute("DELETE FROM runner_tag_session", [])?;
            Ok(())
        })
        .unwrap();
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    let tag = after["messages"][0]["tags"][0]["tag"].as_str().unwrap();
    assert!(tag.trim_matches('§').parse::<u64>().unwrap() > floor);
}

#[tokio::test]
async fn history_version_rises_on_resync_not_appends() {
    let mut h = hosted();
    h.admit().await;
    let before = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    h.f.call(&owner(), "session.send", send("append", "second"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "appended reply", None);
    let appended = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(appended["history_version"], before["history_version"]);
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("rewritten reply");
        s.rows[1] = row.to_string();
    }
    let rewritten = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(
        rewritten["history_version"].as_u64().unwrap()
            > appended["history_version"].as_u64().unwrap()
    );
    let checked: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(rewritten.clone()).unwrap();
    assert!(checked.lineage_consistent());
    h.restart();
    assert_eq!(
        h.f.call(&owner(), "session.head", json!({})).await.unwrap()["history_version"],
        rewritten["history_version"]
    );
}

#[tokio::test]
async fn host_edit_recomputes_numbers_on_a_new_lineage_and_announces_descent() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("edited reply");
        s.rows[1] = row.to_string();
    }
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    // Numbers are computed from the new lineage's own transcript: the unchanged
    // prefix shows the same numbers, and the edited message takes the number of the
    // part it replaced. Reuse across lineages is allowed; the lineage change tells
    // readers that the earlier number may now name other content.
    assert_eq!(after["messages"][0]["tags"], before["messages"][0]["tags"]);
    assert_eq!(
        after["messages"][1]["tags"][0]["tag"],
        before["messages"][1]["tags"][0]["tag"]
    );
    assert_ne!(
        after["messages"][1]["message"],
        before["messages"][1]["message"]
    );
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    let descent = last.descends_from.expect("a fork names its shared prefix");
    assert_eq!(descent.lineage_id, before["lineage_id"].as_str().unwrap());
    assert_eq!(descent.through_ordinal, 0);
}

fn provider_route(module: &str, versions: Option<&[(&str, &str)]>) -> Binding {
    let mut binding = binding_as(module);
    binding.identity = BindIdentity::new("runner", "s1");
    binding.set_folder("/tmp/project");
    binding.stamp = None;
    binding.role_versions = versions.map(|v| {
        v.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    });
    binding
}

#[tokio::test]
async fn only_the_sessions_declared_provider_reads_on_a_runner_route() {
    let h = hosted();
    h.admit().await;
    let owner_page = h.read().await;
    let declared = provider_route("magic-context", Some(&[("llm-runner", "v1")]));
    let page =
        h.f.call(&declared, "session.read", json!({"from_ordinal": 0}))
            .await
            .unwrap();
    assert_eq!(page["lineage_id"], owner_page["lineage_id"]);
    assert_eq!(
        page["messages"][1]["message"],
        owner_page["messages"][1]["message"]
    );
    // Every provider declares the role it speaks, the session's own included.
    for refused in [
        provider_route("magic-context", None),
        provider_route("other-provider", Some(&[("llm-runner", "v1")])),
        provider_route("other-provider", None),
        provider_route("magic-context", Some(&[("tool-provider", "v1")])),
    ] {
        let error =
            h.f.call(&refused, "session.read", json!({}))
                .await
                .unwrap_err();
        assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
    }
    let error =
        h.f.call(&declared, "session.send", send("x", "y"))
            .await
            .unwrap_err();
    assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
}

#[tokio::test]
async fn deleting_the_session_erases_its_tags_views_and_notices() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    h.f.runner.erase(&owner()).await.unwrap();
    let count = |table: &str| -> i64 {
        h.f.store
            .with_read(|c| c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)))
            .unwrap()
    };
    assert_eq!(count("runner_tag_part"), 0);
    assert_eq!(count("runner_compaction_notice"), 0);
    assert_eq!(count("harness_compaction_state"), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_root_shares_the_daemons_canonical_session_identity() {
    let h = hosted();
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let mut admitted = owner();
    admitted.identity = BindIdentity::new("opencode", "s1");
    admitted.set_folder(&link);
    let mut params = send("hello there", "first");
    params["plan"] = plan();
    h.f.call(&admitted, "session.send", params).await.unwrap();
    h.f.host.answer(&h.f.host.only(), "reply", None);
    let page =
        h.f.call(&admitted, "session.read", json!({}))
            .await
            .unwrap();
    // The host keeps the admitted spelling; the session reference doesn't depend on the
    // folder, so any spelling names the same session.
    assert_eq!(
        h.f.host.launches.lock().unwrap()[0].project_root,
        link.to_string_lossy()
    );
    let canonical = cortexkit_paths::ProjectRootId::from_path_allowing_missing(&real)
        .unwrap()
        .as_path()
        .to_path_buf();
    let expected = contract_session_ref("s1");
    let notices = h.bus.notices.lock().unwrap().clone();
    assert!(!notices.is_empty());
    assert!(notices.iter().all(|n| n.session_ref == expected));
    // A provider's read bind is found whether it carries the daemon's canonical
    // spelling or the original symlinked one.
    for root in [&canonical, &link] {
        let mut route = provider_route("magic-context", Some(&[("llm-runner", "v1")]));
        route.identity = BindIdentity::new("runner", "s1");
        route.set_folder(root);
        assert_eq!(route.session_ref().unwrap(), expected);
        let read = h.f.call(&route, "session.read", json!({})).await.unwrap();
        assert_eq!(read["lineage_id"], page["lineage_id"]);
        assert_eq!(read["messages"], page["messages"]);
    }
}

/// Send `prompt` on a session with no compaction provider, with or without a plan,
/// and answer its turn.
async fn plain_turn(h: &Hosted, prompt: &str, send_id: &str, plan: Option<Value>) -> Value {
    let mut params = send(prompt, send_id);
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    h.f.host
        .answer(&h.f.host.only(), &format!("answer to {prompt}"), None);
    reply
}

pub(super) fn rendering_plan() -> Value {
    let mut plan = worker_plan();
    plan["render_tags"] = json!(true);
    plan
}

/// A session whose plan renders tags numbers its entries without a compaction
/// provider; one whose plan does not keeps a row per part but numbers none, and
/// resolves nothing.
#[tokio::test]
async fn tags_only_on_tag_rendering_sessions_without_a_compaction_provider() {
    let plain = hosted();
    plain_turn(&plain, "no tags here", "first", None).await;
    let page = plain.read().await;
    for message in page["messages"].as_array().unwrap() {
        let rows = message["tags"].as_array().unwrap();
        assert!(!rows.is_empty(), "every part still has a row: {message}");
        assert!(rows.iter().all(|row| row.get("tag").is_none()), "{message}");
    }
    let error = plain
        .f
        .call(&owner(), "session.resolve", json!({"tag": "§1§"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, errors::UNKNOWN_TAG);

    let h = hosted();
    plain_turn(&h, "untagged plan héllo", "first", Some(rendering_plan())).await;
    let page = h.read().await;
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2, "{page}");
    for message in messages {
        assert!(
            message["tags"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row.get("tag").is_some()),
            "an entry without a tagged part: {message}"
        );
    }
    let tag = messages[0]["tags"][0]["tag"].as_str().unwrap().to_owned();
    let resolved =
        h.f.call(&owner(), "session.resolve", json!({"tag": tag}))
            .await
            .unwrap();
    assert_eq!(resolved["content"], "untagged plan héllo");
    assert_eq!(resolved["ordinal"], 0);
    assert_eq!(resolved["part"], messages[0]["tags"][0]["part"]);
    // The next run's numbers continue above the first run's.
    plain_turn(&h, "second", "second", Some(rendering_plan())).await;
    let later = h.read().await;
    assert_eq!(later["messages"][0]["tags"], messages[0]["tags"]);
    let number = |row: &Value| -> u64 {
        row["tag"]
            .as_str()
            .unwrap()
            .trim_matches('§')
            .parse()
            .unwrap()
    };
    assert!(number(&later["messages"][2]["tags"][0]) > number(&messages[1]["tags"][0]));
}

#[tokio::test]
async fn resolve_refuses_unknown_and_malformed_tags_and_bad_ranges_by_name() {
    let h = hosted();
    plain_turn(&h, "range héllo", "first", Some(rendering_plan())).await;
    let page = h.read().await;
    let tag = page["messages"][0]["tags"][0]["tag"]
        .as_str()
        .unwrap()
        .to_owned();
    let owner = owner();
    let call = |params: Value| h.f.call(&owner, "session.resolve", params);
    let error = call(json!({"tag": "§9999§"})).await.unwrap_err();
    assert_eq!(error.code, errors::UNKNOWN_TAG, "{error:?}");
    for malformed in ["§0§", "12", "§012§"] {
        let error = call(json!({"tag": malformed})).await.unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail.unwrap()["field"], "tag", "{malformed}");
    }
    for (start, end) in [(0, 12), (3, 2)] {
        let error = call(json!({"tag": tag, "range": {"start": start, "end": end}}))
            .await
            .unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], "range");
    }
    let ranged = call(json!({"tag": tag, "range": {"start": 6, "end": 11}}))
        .await
        .unwrap();
    assert_eq!(ranged["content"], "héllo");
    let empty = call(json!({"tag": tag, "range": {"start": 11, "end": 11}}))
        .await
        .unwrap();
    assert_eq!(empty["content"], "");
}

#[tokio::test]
async fn render_tags_without_a_provider_numbers_model_text_on_every_provider() {
    let h = hosted();
    let mut plan = worker_plan();
    plan["render_tags"] = json!(true);
    let reply = plain_turn(&h, "rendered prompt", "first", Some(plan)).await;
    assert_ne!(reply["state"], "error", "{reply}");
    // A model text part that carries provider metadata counts like any other.
    let native = h.f.host.session(|s| s.native.clone());
    h.f.host.push_raw(
        &json!({"info": {"id": "msg_9100", "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9100, "completed": 9100}},
            "parts": [{"id": "prt_9100", "type": "text", "text": "stateful", "metadata": {"openai": {"itemId": "msg_x"}}}]})
        .to_string(),
    );
    let page = h.read().await;
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step")
    };
    let numbered =
        h.f.call(
            &owner(),
            "session.read",
            json!({"lineage_id":page["lineage_id"]}),
        )
        .await
        .unwrap();
    let mid = |i: usize| page["messages"][i]["mid"].as_str().unwrap().to_owned();
    let tag = |i: usize| {
        page["messages"][i]["tags"][0]["tag"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // The shim renders these same stored numbers on plain and provider-state text.
    for i in 0..3 {
        assert_eq!(numbered["messages"][i]["mid"], mid(i));
        assert_eq!(numbered["messages"][i]["tags"][0]["tag"], tag(i));
    }
}

#[tokio::test]
async fn sidecar_restore_renumbers_above_the_bound_and_advances_every_counter_and_epoch() {
    use thalamus_harness::ledger::{HoldLimit, Ledger};
    use thalamus_harness::SessionId;
    let mut h = hosted();
    let handle = crate::high_water::test_handle(&h.f.store);
    assert!(!handle.report().scrubbed, "fresh installs are not restores");
    h.admit().await;
    let before = h.read().await;
    let reference = h.session_ref();
    let mut checkpoints = Ledger::open(h.f.store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(handle.clone());
    let adapter_session = SessionId("adapter-session".into());
    checkpoints
        .save_adapter_checkpoint("opencode", &adapter_session, &json!({"sequence":10}))
        .unwrap();
    let path = h.f._dir.path().join("store.db");
    let backup = h.f._dir.path().join("older.db");
    h.f.store
        .with_read(|c| c.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    let old_cursor = h.f.runner.store.last_cursor(&reference).unwrap().unwrap();
    let lineage = before["lineage_id"].as_str().unwrap();
    let compaction = h.compaction();
    // After the backup the session exposed higher numbers, which the restored copy
    // does not remember.
    let lost_tag = compaction.tags().exposed(&reference).unwrap() + 5;
    compaction.tags().expose(&reference, lost_tag).unwrap();
    let engine = compaction.engine(&reference).unwrap();
    let lost_notice = engine
        .record_notice(thalamus_runner_core::compaction::NoticeInput {
            lineage,
            descent: None,
            through_ordinal: 0,
            message: &json!({"mid":"lost"}),
            est_tokens: 1,
            model: "model",
            window: None,
            last_usage: None,
        })
        .unwrap()
        .seq;
    let lost_generation =
        h.f.runner
            .store
            .write(&reference, |tx| {
                let mut s = tx.session::<SessionRecord>()?.unwrap();
                s.lineage_generation += 1;
                tx.put_session(&s, 1)?;
                Ok(s.lineage_generation)
            })
            .unwrap();
    let mut rewritten = h.f.runner.session(&reference).unwrap().unwrap();
    h.f.runner
        .renumber_lineage(&reference, &mut rewritten)
        .unwrap();
    let lost_head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    let lost_history_version = lost_head["history_version"].as_u64().unwrap();
    assert!(lost_history_version > 0);
    checkpoints
        .save_adapter_checkpoint("opencode", &adapter_session, &json!({"sequence":11}))
        .unwrap();
    handle.close().unwrap();
    let source = rusqlite::Connection::open(&backup).unwrap();
    let mut destination = rusqlite::Connection::open(&path).unwrap();
    rusqlite::backup::Backup::new(&source, &mut destination)
        .unwrap()
        .run_to_completion(256, std::time::Duration::ZERO, None)
        .unwrap();
    drop(destination);
    let repaired = crate::high_water::open(h.f.store.clone(), &path).unwrap();
    assert!(repaired.report().scrubbed);
    let runner = Runner::with_clock(
        h.f.store.clone(),
        repaired.clone(),
        h.f.ledger.clone(),
        h.f.host.clone(),
        Some(Arc::new(ProviderHandle(h.f.provider.clone()))),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    let compaction = Compaction::open(
        h.f.store.clone(),
        repaired.clone(),
        Arc::new(McRoutes(h.mc.clone())),
        h.bus.clone(),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    runner.set_compaction(compaction.clone());
    thalamus_runner_core::high_water::settle_lost_sessions(
        &h.f.store,
        &repaired,
        &mut crate::high_water::Transition(&runner),
    )
    .unwrap();
    let notice_count = h.bus.notices.lock().unwrap().len();
    h.f.runner = runner;
    let after = h.read().await;
    let restored_head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(
        restored_head["history_version"].as_u64().unwrap() > lost_history_version,
        "restored head reused a history version already served"
    );
    assert!(
        h.bus
            .notices
            .lock()
            .unwrap()
            .iter()
            .skip(notice_count)
            .all(|notice| notice.seq > lost_notice),
        "even the first recovery notice must not reuse an id"
    );
    // The surviving entries replay byte for byte, on a new lineage numbered from a
    // checkpoint above every number the session may have shown before the restore.
    let bodies = |page: &Value| -> Vec<Value> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["message"].clone())
            .collect()
    };
    assert_eq!(bodies(&after), bodies(&before));
    let session = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(session.lineage_generation > lost_generation);
    assert_ne!(session.lineage, lineage);
    assert_eq!(after["lineage_id"], session.lineage.as_str());
    let numbers: Vec<u64> = after["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|m| m["tags"].as_array().unwrap().clone())
        .filter_map(|row| {
            row["tag"]
                .as_str()
                .map(|t| t.trim_matches('§').parse().unwrap())
        })
        .collect();
    assert!(!numbers.is_empty());
    assert!(
        numbers.iter().all(|n| *n > lost_tag),
        "restored numbers {numbers:?} reuse one at or below {lost_tag}"
    );
    let next_notice = compaction
        .engine(&reference)
        .unwrap()
        .record_notice(thalamus_runner_core::compaction::NoticeInput {
            lineage: &session.lineage,
            descent: None,
            through_ordinal: 0,
            message: &json!({"mid":"after"}),
            est_tokens: 1,
            model: "model",
            window: None,
            last_usage: None,
        })
        .unwrap();
    assert!(
        next_notice.seq > lost_notice,
        "restored notice id was reused"
    );
    assert!(next_notice.descends_from.is_none());
    let mut checkpoints = Ledger::open(h.f.store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(repaired.clone());
    let saved: Value = checkpoints
        .adapter_checkpoint("opencode", &adapter_session)
        .unwrap()
        .unwrap();
    assert!(saved["sequence"].as_u64().unwrap() >= 11);
    checkpoints
        .save_adapter_checkpoint(
            "opencode",
            &adapter_session,
            &json!({"sequence":saved["sequence"].as_u64().unwrap()+1}),
        )
        .unwrap();
    let stale =
        h.f.runner
            .subscribe(&owner(), &json!({"from":old_cursor.to_head()}))
            .await
            .err()
            .unwrap();
    assert_eq!(stale.code, errors::INVALID_PARAMS);
    assert_eq!(stale.detail.unwrap()["field"], "from");
    let mut forged = h.f.runner.store.last_cursor(&reference).unwrap().unwrap();
    forged.epoch = Some("forged-epoch".into());
    assert_eq!(
        h.f.runner
            .subscribe(&owner(), &json!({"from":forged.to_head()}))
            .await
            .err()
            .unwrap()
            .code,
        errors::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_clean_sidecar_reopen_replays_harness_entries_without_scrubbing() {
    let mut h = hosted();
    h.admit().await;
    let before = h.read().await;
    let handle = crate::high_water::test_handle(&h.f.store);
    handle.close().unwrap();
    let reopened =
        crate::high_water::open(h.f.store.clone(), &h.f._dir.path().join("store.db")).unwrap();
    assert!(!reopened.report().scrubbed);
    let runner = Runner::with_clock(
        h.f.store.clone(),
        reopened.clone(),
        h.f.ledger.clone(),
        h.f.host.clone(),
        Some(Arc::new(ProviderHandle(h.f.provider.clone()))),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    let compaction = Compaction::open(
        h.f.store.clone(),
        reopened.clone(),
        Arc::new(McRoutes(h.mc.clone())),
        h.bus.clone(),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    runner.set_compaction(compaction);
    thalamus_runner_core::high_water::settle_lost_sessions(
        &h.f.store,
        &reopened,
        &mut crate::high_water::Transition(&runner),
    )
    .unwrap();
    h.f.runner = runner;
    assert_eq!(h.read().await, before);
}

/// A restore scrub can list a session that has since expired. Continuing it after the
/// restore must leave it retired and succeed, since the module stops starting if it fails.
#[tokio::test]
async fn an_expired_session_listed_after_a_restore_is_left_retired() {
    let h = hosted();
    h.admit().await;
    let reference = h.session_ref();
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            super::retention::retire_lifetime(tx, &mut session, 1, "expired", 1)
        })
        .unwrap();
    let retired = h.f.runner.session(&reference).unwrap().unwrap();
    h.f.runner
        .continue_after_restore(&thalamus_runner_core::high_water::LostSession {
            session: reference.clone(),
            generation: 2,
            tag_floor: 0,
            notice_seq_floor: 0,
        })
        .expect("continuing an expired session after a restore failed");
    let after = h.f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.lineage, retired.lineage);
    assert_eq!(after.expired_at, Some(1));
}

/// A restore check can repair a store holding a retired session whose tag row isn't
/// erased yet: its compaction cleanup runs after retirement. The retirement fence
/// refuses every write to that row, so the repair must leave it, or the store would
/// never open again after a crash.
#[tokio::test]
async fn a_restore_repairs_a_store_holding_a_retired_session_with_its_tag_row() {
    use thalamus_harness::ledger::{HoldLimit, Ledger};
    use thalamus_harness::SessionId;
    let h = hosted();
    let handle = crate::high_water::test_handle(&h.f.store);
    h.admit().await;
    let reference = h.session_ref();
    let compaction = h.compaction();
    let exposed = compaction.tags().exposed(&reference).unwrap() + 5;
    compaction.tags().expose(&reference, exposed).unwrap();
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            super::retention::retire_lifetime(tx, &mut session, 1, "expired", 1)
        })
        .unwrap();
    let held: i64 =
        h.f.store
            .with_read(|c| {
                c.query_row(
                    "SELECT count(*) FROM runner_tag_session WHERE session_id=?1",
                    [&reference],
                    |r| r.get(0),
                )
            })
            .unwrap();
    assert_eq!(
        held, 1,
        "the retired session keeps its tag row until its cleanup"
    );
    let mut checkpoints = Ledger::open(h.f.store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(handle.clone());
    let adapter_session = SessionId("adapter-session".into());
    checkpoints
        .save_adapter_checkpoint("opencode", &adapter_session, &json!({"sequence":10}))
        .unwrap();
    let path = h.f._dir.path().join("store.db");
    let backup = h.f._dir.path().join("older.db");
    h.f.store
        .with_read(|c| c.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    // Numbers handed out after the backup leave the restored copy behind its sidecar,
    // tag numbers included, so the repair raises every session's tag counter.
    checkpoints
        .save_adapter_checkpoint("opencode", &adapter_session, &json!({"sequence":11}))
        .unwrap();
    compaction
        .tags()
        .expose("another-session", exposed + 10)
        .unwrap();
    handle.close().unwrap();
    let source = rusqlite::Connection::open(&backup).unwrap();
    let mut destination = rusqlite::Connection::open(&path).unwrap();
    rusqlite::backup::Backup::new(&source, &mut destination)
        .unwrap()
        .run_to_completion(256, std::time::Duration::ZERO, None)
        .unwrap();
    drop(destination);
    let repaired = crate::high_water::open(h.f.store.clone(), &path)
        .expect("the store didn't open after the restore");
    assert!(repaired.report().scrubbed);
}

/// A moved head keeps naming its adoption cut after a restore moves it to a fresh
/// lineage: its window still starts at the same message, and Magic Context checks
/// `session.head.cut` against the move it made.
#[tokio::test]
async fn a_restore_keeps_a_moved_heads_adoption_cut() {
    let h = hosted();
    h.admit().await;
    let reference = h.session_ref();
    let adoption = crate::compaction::service::Adoption {
        message_count: 0,
        head_cut: cortexkit_role_llm_runner::read::HeadCut::new("msg_cut", "d".repeat(64), 1),
    };
    let lineage = h.f.runner.session(&reference).unwrap().unwrap().lineage;
    h.f.runner
        .store
        .write(&reference, |tx| tx.set_adoption(&lineage, &adoption))
        .unwrap();
    h.f.runner
        .continue_after_restore(&thalamus_runner_core::high_water::LostSession {
            session: reference.clone(),
            generation: 2,
            tag_floor: 0,
            notice_seq_floor: 0,
        })
        .unwrap();
    let moved = h.f.runner.session(&reference).unwrap().unwrap().lineage;
    assert_ne!(moved, lineage);
    let kept =
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.adoption(&moved))
            .unwrap();
    assert_eq!(
        kept,
        Some(adoption),
        "the restored lineage lost its adoption cut"
    );
}

#[tokio::test]
async fn a_moved_v1_session_never_renders_destination_tags() {
    let mut h = hosted();
    let mut plan = worker_plan();
    plan["render_tags"] = json!(true);
    plain_turn(&h, "rendered prompt", "first", Some(plan)).await;
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step")
    };
    let tags = |page: &Value| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|m| m["tags"].as_array().unwrap())
            .filter_map(|tag| tag["tag"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let before = tags(&h.read().await);
    assert!(
        !before.is_empty(),
        "the positive control must have tag addresses"
    );
    let record = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let host = record.host.unwrap();
    // An agent-data import marks a moved session by its frozen agent-data reference.
    let reference = thalamus_harness::frozen_ref::frozen_ref(
        &record.harness,
        &record.project_root,
        &host.native_id.0,
    );
    let other_root = thalamus_harness::frozen_ref::frozen_ref(
        &record.harness,
        "/other/project",
        &host.native_id.0,
    );
    h.f.store
        .with_conn_fenced(|tx| {
            thalamus_harness::high_water::mark_moved(tx, &host.id.0)?;
            thalamus_harness::high_water::mark_moved_reference(tx, &other_root)
        })
        .unwrap();
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step for the unmoved root")
    };
    assert_eq!(
        tags(&h.read().await),
        before,
        "event-number aliases must not broaden the tag restriction to another bind root"
    );
    h.f.store
        .with_conn_fenced(|tx| thalamus_harness::high_water::mark_moved_reference(tx, &reference))
        .unwrap();
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step after move")
    };
    assert!(
        tags(&h.read().await).is_empty(),
        "v1 snapshots did not carry these tag addresses"
    );
    h.restart();
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step after restart")
    };
    assert!(
        tags(&h.read().await).is_empty(),
        "restart must not clear the moved-session restriction"
    );
    let refused =
        h.f.call(&owner(), "session.resolve", json!({"tag":before[0]}))
            .await
            .unwrap_err();
    assert_eq!(refused.code, "unknown_tag");
}

#[tokio::test]
async fn repeated_sidecar_loss_restores_never_validate_an_earlier_scrub_head() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    let reference = h.session_ref();
    let initial = h.f.runner.store.last_cursor(&reference).unwrap().unwrap();
    assert!(initial.epoch.is_none());
    assert!(h
        .f
        .runner
        .subscribe(&owner(), &json!({"from":initial.to_head()}))
        .await
        .is_ok());
    let path = h.f._dir.path().join("store.db");
    let backup = h.f._dir.path().join("marked-before-scrub.db");
    h.f.store
        .with_read(|c| c.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    let mut handle = crate::high_water::test_handle(&h.f.store);
    let mut previous: Option<(Cursor, u64)> = None;
    for restore in 0..2 {
        handle.close().unwrap();
        std::fs::remove_file(h.f._dir.path().join("store.high-water")).unwrap();
        let source = rusqlite::Connection::open(&backup).unwrap();
        let mut destination = rusqlite::Connection::open(&path).unwrap();
        rusqlite::backup::Backup::new(&source, &mut destination)
            .unwrap()
            .run_to_completion(256, std::time::Duration::ZERO, None)
            .unwrap();
        drop(destination);
        handle = crate::high_water::open(h.f.store.clone(), &path).unwrap();
        assert!(handle.report().scrubbed);
        let runner = Runner::with_clock(
            h.f.store.clone(),
            handle.clone(),
            h.f.ledger.clone(),
            h.f.host.clone(),
            Some(Arc::new(ProviderHandle(h.f.provider.clone()))),
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        for event in 0..8 {
            runner
                .store
                .write(&reference, |tx| {
                    tx.event(json!({"event":"restored-content","restore":restore,"value":event}));
                    Ok(())
                })
                .unwrap();
        }
        let head = runner.store.last_cursor(&reference).unwrap().unwrap();
        assert_eq!(head.epoch, handle.report().last_scrub_epoch);
        assert_eq!(head.epoch.as_ref().unwrap().len(), 32);
        if let Some((old, generation)) = &previous {
            assert_eq!(
                handle.report().generation,
                *generation,
                "the same backup rewinds diagnostic generation too"
            );
            assert_eq!(
                head.wal_seq, old.wal_seq,
                "the old position is reachable again with different event bytes"
            );
            assert_ne!(head.epoch, old.epoch);
            let refusal = runner
                .subscribe(&owner(), &json!({"from":old.to_head()}))
                .await
                .err()
                .unwrap();
            assert_eq!(refusal.code, errors::INVALID_PARAMS);
            assert_eq!(refusal.detail.unwrap()["field"], "from");
        }
        let absent = runner
            .subscribe(&owner(), &json!({"from":initial.to_head()}))
            .await
            .err()
            .unwrap();
        assert_eq!(absent.detail.unwrap()["field"], "from");
        assert!(runner
            .subscribe(&owner(), &json!({"from":head.to_head()}))
            .await
            .is_ok());
        previous = Some((head, handle.report().generation));
    }
    let (head, generation) = previous.unwrap();
    handle.close().unwrap();
    let reopened = crate::high_water::open(h.f.store.clone(), &path).unwrap();
    assert!(!reopened.report().scrubbed);
    assert!(reopened.report().generation > generation);
    assert_eq!(
        reopened.report().last_scrub_epoch,
        head.epoch,
        "normal restart must reuse the durable token"
    );
    let runner = Runner::with_clock(
        h.f.store.clone(),
        reopened,
        h.f.ledger.clone(),
        h.f.host.clone(),
        Some(Arc::new(ProviderHandle(h.f.provider.clone()))),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    assert!(runner
        .subscribe(&owner(), &json!({"from":head.to_head()}))
        .await
        .is_ok());
}

async fn check_runner_event_only_replacement(older: bool) {
    use thalamus_high_water::Deficit;
    fn clocks(store: &cortexkit_store::SqliteStore) -> BTreeMap<String, u64> {
        store
            .with_read(|conn| {
                let mut q = conn.prepare("SELECT family,value FROM high_water_clock")?;
                let rows = q.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
                })?;
                rows.collect()
            })
            .unwrap()
    }
    let template = {
        let h = hosted();
        h.admit().await;
        h.read().await;
        h.f.runner.session(&h.session_ref()).unwrap().unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let backup = dir.path().join("copy.db");
    let reference = owner().session_ref().unwrap();
    let old_head = {
        let (store, ledger) = crate::tests::open(&path);
        let handle = ledger.lock().unwrap().high_water().unwrap();
        assert!(Arc::ptr_eq(
            &handle,
            &crate::high_water::test_handle(&store)
        ));
        let host = FakeHost::new(ledger.clone(), None);
        let runner = Runner::with_clock(
            store.clone(),
            handle.clone(),
            ledger,
            host,
            None,
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&template, 1)?;
                tx.event(json!({"event":"seed"}));
                Ok(())
            })
            .unwrap();
        let before = clocks(&store);
        if older {
            store
                .with_read(|conn| conn.backup(rusqlite::DatabaseName::Main, &backup, None))
                .unwrap();
        }
        for event in 0..8 {
            runner
                .store
                .write(&reference, |tx| {
                    tx.event(json!({"event":"missing-after-restore","value":event}));
                    Ok(())
                })
                .unwrap();
        }
        let after = clocks(&store);
        for (family, value) in &before {
            if family != crate::high_water::EVENT_LOG.name {
                assert_eq!(after[family], *value, "only event history changed");
            }
        }
        let head = runner.store.last_cursor(&reference).unwrap().unwrap();
        handle.close().unwrap();
        head
    };
    if !older {
        std::fs::copy(&path, &backup).unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            std::fs::read(&backup).unwrap(),
            "the latest copy must be byte-identical before reopening"
        );
    }
    std::fs::rename(&backup, &path).unwrap();
    let (store, ledger) = crate::tests::open(&path);
    let handle = ledger.lock().unwrap().high_water().unwrap();
    assert_eq!(
        handle.report().scrubbed,
        older,
        "a changed event stream must trigger detection even with all other clocks equal"
    );
    for family in &handle.report().families {
        assert_eq!(
            family.deficit,
            Deficit::Exact(
                if older && family.family == crate::high_water::EVENT_LOG.name {
                    8
                } else {
                    0
                }
            )
        );
    }
    let host = FakeHost::new(ledger.clone(), None);
    let runner = Runner::with_clock(
        store,
        handle.clone(),
        ledger,
        host,
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    if older {
        while runner
            .store
            .last_cursor(&reference)
            .unwrap()
            .unwrap()
            .wal_seq
            < old_head.wal_seq
        {
            runner
                .store
                .write(&reference, |tx| {
                    tx.event(json!({"event":"different-restored-history"}));
                    Ok(())
                })
                .unwrap();
        }
        assert!(handle.report().last_scrub_epoch.is_some());
        let refusal = runner
            .subscribe(&owner(), &json!({"from":old_head.to_head()}))
            .await
            .err()
            .unwrap();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(refusal.detail.unwrap()["field"], "from");
    } else {
        assert!(handle.report().last_scrub_epoch.is_none());
        assert!(runner
            .subscribe(&owner(), &json!({"from":old_head.to_head()}))
            .await
            .is_ok());
    }
}

#[tokio::test]
async fn an_event_only_older_copy_replacement_invalidates_saved_heads() {
    check_runner_event_only_replacement(true).await;
}

#[tokio::test]
async fn a_byte_identical_latest_copy_replacement_keeps_saved_heads_valid() {
    check_runner_event_only_replacement(false).await;
}

#[tokio::test(start_paused = true)]
async fn restored_sessions_scrub_and_change_lineage_before_startup_relaunch() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    let reference = h.session_ref();
    let original = h.f.runner.session(&reference).unwrap().unwrap();
    let path = h.f._dir.path().join("store.db");
    let backup = h.f._dir.path().join("older-recoverable.db");
    h.f.store
        .with_read(|conn| conn.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    let (lost_tag, lost_notice) = {
        let compaction = h.compaction();
        let tag = compaction.tags().exposed(&reference).unwrap() + 1;
        compaction.tags().expose(&reference, tag).unwrap();
        let notice = compaction
            .engine(&reference)
            .unwrap()
            .record_notice(thalamus_runner_core::compaction::NoticeInput {
                lineage: &original.lineage,
                descent: None,
                through_ordinal: 0,
                message: &json!({"mid":"future-only"}),
                est_tokens: 1,
                model: "model",
                window: None,
                last_usage: None,
            })
            .unwrap()
            .seq;
        (tag, notice)
    };
    h.f.runner
        .store
        .write(&reference, |tx| {
            tx.event(json!({"event":"future-only"}));
            Ok(())
        })
        .unwrap();
    let old_handle = h.f.ledger.lock().unwrap().high_water().unwrap();
    old_handle.close().unwrap();
    let native_sessions = std::mem::take(&mut *h.f.host.sessions.lock().unwrap());
    let next = *h.f.host.next.lock().unwrap();
    let Hosted {
        f:
            Fixture {
                _dir: dir,
                runner: old_runner,
                host: old_host,
                provider,
                clock,
                store: old_store,
                ledger: old_ledger,
                ..
            },
        mc,
        bus: _,
    } = h;
    drop(old_runner);
    drop(old_store);
    drop(old_ledger);
    drop(old_host);
    drop(old_handle);
    std::fs::rename(&backup, &path).unwrap();
    let (store, ledger) = crate::tests::open(&path);
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    assert!(high_water.report().scrubbed);
    assert!(high_water.report().last_scrub_epoch.is_some());
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    *host.sessions.lock().unwrap() = native_sessions;
    *host.next.lock().unwrap() = next;
    *host.relaunch_delay.lock().unwrap() = std::time::Duration::from_secs(10);
    let tick = clock.clone();
    let runner = Runner::with_clock(
        store.clone(),
        high_water.clone(),
        ledger.clone(),
        host.clone(),
        Some(Arc::new(ProviderHandle(provider))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    let bus = Arc::new(Bus::default());
    mc.calls.lock().unwrap().clear();
    let tick = clock.clone();
    let compaction = Compaction::open(
        store.clone(),
        high_water.clone(),
        Arc::new(McRoutes(mc.clone())),
        bus.clone(),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    crate::wire::restore_runner_sessions(&runner, &store, &high_water, compaction.clone()).unwrap();
    let restored = runner.session(&reference).unwrap().unwrap();
    assert_ne!(
        restored.lineage, original.lineage,
        "restore settlement must precede host recovery"
    );
    assert!(restored.lineage_generation > original.lineage_generation);
    assert!(compaction.tags().exposed(&reference).unwrap() >= lost_tag);
    assert!(compaction.engine(&reference).unwrap().seq() >= lost_notice);
    assert!(high_water
        .affected(thalamus_runner_core::high_water::OWNER)
        .unwrap()
        .is_empty());
    assert!(host.launches.lock().unwrap().is_empty());
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let serving_runner = runner.clone();
    let serving_ledger = ledger.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Some(serving_ledger),
            Arc::new(crate::health::Health::default()),
            None,
            Some(serving_runner),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while host.relaunching.load(Ordering::SeqCst) == 0 {
            host.relaunch_started.notified().await;
        }
    })
    .await
    .expect("startup did not begin recovery");
    let launching = runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        launching.lineage, restored.lineage,
        "the first host I/O must already use the repaired history line"
    );
    assert!(compaction.tags().exposed(&reference).unwrap() >= lost_tag);
    assert!(compaction.engine(&reference).unwrap().seq() >= lost_notice);
    use subc_protocol::FrameType;
    let health_request = subc_protocol::Frame::build_with_version(
        2,
        FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
        0,
        0,
        7,
        serde_json::to_vec(&json!({"op":"health.check"})).unwrap(),
    )
    .unwrap();
    subc_transport::write_frame(&mut daemon, &health_request)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .header
            .corr,
        7
    );
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let changed = runner.recovery_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let status = runner.recovery_status();
            if status["running"] == false && status["pending"].as_array().unwrap().is_empty() {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("restored session recovery did not finish");
    let recovered = runner.session(&reference).unwrap().unwrap();
    assert_eq!(recovered.lineage, restored.lineage);
    assert_eq!(
        host.launches.lock().unwrap()[0].native_id.as_ref(),
        Some(&original.host.as_ref().unwrap().native_id)
    );
    assert_eq!(recovered.launches, original.launches + 1);
    {
        let notices = bus.notices.lock().unwrap();
        assert!(
            !notices.is_empty(),
            "recovery must publish the new history line"
        );
        assert!(notices
            .iter()
            .all(|notice| notice.lineage_id == recovered.lineage
                && notice.seq > lost_notice
                && !notice.to_headers().contains_key("descends_from")));
    }
    assert!(mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "compaction.setup")
        .all(|call| call["params"]["lineage_id"] == recovered.lineage));
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
    drop(dir);
}

#[tokio::test]
async fn committed_view_wakes_window_watch_without_a_model_step() {
    use crate::bridge::shim_v4::WindowIngest;
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(1, 0, false).await;
    let session_ref = h.session_ref();
    let opened = h.f.runner.open(&session_ref).await.unwrap();
    assert!(opened.fields["first_ordinal"].is_u64());
    assert!(opened.fields["pending_landings"].is_array());
    let before = h.f.runner.watch(&session_ref, 0).await.unwrap();
    let (pushed, acked) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(h.f.runner.watch(&session_ref, before.seq), h.deliver(&view))
    })
    .await
    .expect("committed view must wake the long poll");
    assert_eq!(acked, 1);
    let pushed = pushed.unwrap();
    assert!(pushed.seq > before.seq);
    assert_ne!(pushed.fields["view"], opened.fields["view"]);
    assert!(pushed.fields["view"]["edits"]
        .to_string()
        .contains("summary v1"));
}

/// A window session renders its steps in the plugin from the view its open delivers, and
/// no step reaches the compaction step path. So the open fetches and applies a view
/// Setup named as due before it renders; one it can't apply leaves the view pending
/// rather than rendering `initial` in front of the whole history.
#[tokio::test]
async fn the_window_open_applies_a_due_view_or_leaves_it_pending() {
    use crate::bridge::shim_v4::WindowIngest;
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(2, 1, false).await;
    mark_view_due(&h, &view);
    let key = h.session_ref();
    let pending = h.f.runner.open(&key).await.expect("the open was refused");
    assert_eq!(pending.fields["view_pending"], true, "{:?}", pending.fields);
    assert!(!json!(pending.fields).to_string().contains("summary v2"));
    h.mc.views.lock().unwrap().insert(2, view);
    let opened = h.f.runner.open(&key).await.expect("the open was refused");
    assert_eq!(opened.fields["view_pending"], false, "{:?}", opened.fields);
    assert!(
        json!(opened.fields["view"])
            .to_string()
            .contains("summary v2"),
        "the open's view lacks the due view: {}",
        opened.fields["view"]
    );
}

/// The provider may read the session while it builds a due view, so the window open
/// fetches it without the session's lock: a `session.read` made while `view.get` is
/// outstanding answers at once, and the open then applies the view.
#[tokio::test]
async fn a_read_during_the_due_view_fetch_is_not_held_by_the_open() {
    use crate::bridge::shim_v4::WindowIngest;
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(2, 1, false).await;
    mark_view_due(&h, &view);
    h.mc.views.lock().unwrap().insert(2, view);
    h.mc.hold_view.store(true, Ordering::SeqCst);
    let key = h.session_ref();
    let runner = h.f.runner.clone();
    let open = tokio::spawn(async move { runner.open(&key).await });
    h.mc.view_started.notified().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), h.read())
        .await
        .expect("session.read waited on the open's view fetch");
    h.mc.view_release.notify_one();
    let opened = open.await.unwrap().expect("the open was refused");
    assert_eq!(opened.fields["view_pending"], false, "{:?}", opened.fields);
    assert!(json!(opened.fields["view"])
        .to_string()
        .contains("summary v2"));
}
