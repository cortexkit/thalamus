use super::*;
use std::sync::atomic::{AtomicU8, Ordering};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

type OpenErrors = std::collections::HashMap<String, std::collections::VecDeque<Option<Outcome>>>;

// Loopback tests synchronize on request frames and explicit terminal frames.
// The watchdog detects hangs; the longer request budget must not win those races.
const IO_WATCHDOG: Duration = Duration::from_secs(30);
const PENDING_REQUEST_BUDGET: Duration = Duration::from_secs(60);

async fn io_watchdog(work: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(IO_WATCHDOG, work)
        .await
        .expect("native transport test stalled waiting for an explicit frame");
}

pub(crate) struct FakeAft {
    pub mode: Arc<AtomicU8>,
    pub requests: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    pub budget_ms: u64,
    /// Each route opened: the module, the identity it was bound with, and the scope.
    pub opens: std::sync::Mutex<
        Vec<(
            String,
            Option<subc_protocol::BindIdentity>,
            crate::management::SessionScope,
        )>,
    >,
    pub modules: std::sync::Mutex<Vec<String>>,
    pub catalogs: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    pub preset_catalogs: std::sync::Mutex<std::collections::HashMap<(String, String), Value>>,
    pub targets: std::sync::Mutex<Vec<String>>,
    pub open_errors: std::sync::Mutex<OpenErrors>,
    pub catalog_errors: std::sync::Mutex<std::collections::HashMap<String, Value>>,
}
impl FakeAft {
    pub fn new(budget_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            mode: Arc::new(AtomicU8::new(0)),
            requests: Arc::new(std::sync::Mutex::new(vec![])),
            budget_ms,
            opens: std::sync::Mutex::new(vec![]),
            modules: std::sync::Mutex::new(vec!["aft".into()]),
            catalogs: std::sync::Mutex::new(std::collections::HashMap::new()),
            preset_catalogs: std::sync::Mutex::new(std::collections::HashMap::new()),
            targets: std::sync::Mutex::new(vec![]),
            open_errors: std::sync::Mutex::new(Default::default()),
            catalog_errors: std::sync::Mutex::new(Default::default()),
        })
    }
}
#[async_trait]
impl Provider for FakeAft {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.modules.lock().unwrap().clone())
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        self.targets.lock().unwrap().push(module_id.into());
        self.opens
            .lock()
            .unwrap()
            .push((module_id.into(), bind.cloned(), scope.clone()));
        if let Some(Some(error)) = self
            .open_errors
            .lock()
            .unwrap()
            .get_mut(module_id)
            .and_then(|errors| errors.pop_front())
        {
            return Err(error);
        }
        if self.mode.load(Ordering::SeqCst) == 1 {
            return Err(Outcome::unavailable_for(module_id));
        }
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut owner, _) = listener.accept().await.unwrap();
        let requests = self.requests.clone();
        let mode = self.mode.clone();
        let session = bind.map(|bind| bind.session.clone()).unwrap_or_default();
        let budget = self.budget_ms;
        let catalogs = self.catalogs.lock().unwrap().clone();
        let preset_catalogs = self.preset_catalogs.lock().unwrap().clone();
        let module_id = module_id.to_owned();
        let catalog_error = self.catalog_errors.lock().unwrap().get(&module_id).cloned();
        tokio::spawn(async move {
            while let Ok(Some(request)) = read_frame(&mut owner).await {
                if request.header.ty == FrameType::Goodbye {
                    break;
                }
                if request.header.ty != FrameType::Request {
                    continue;
                }
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                requests
                    .lock()
                    .unwrap()
                    .push((session.clone(), body.clone()));
                let state = mode.load(Ordering::SeqCst);
                let (ty, answer) = if body["name"] == "tool.catalog" {
                    if let Some(error) = &catalog_error {
                        (FrameType::Error, error.clone())
                    } else if body["arguments"]["preset"]
                        .as_str()
                        .is_some_and(|p| !["head", "worker", "reader"].contains(&p))
                    {
                        (
                            FrameType::Error,
                            json!({"code":"invalid_request","message":"unknown preset","detail":{"field":"preset"}}),
                        )
                    } else {
                        let preset = body["arguments"]["preset"].as_str();
                        let catalog = preset
                            .and_then(|preset| {
                                preset_catalogs.get(&(module_id.clone(), preset.to_owned()))
                            })
                            .or_else(|| catalogs.get(&module_id))
                            .cloned()
                            .unwrap_or_else(|| catalog(budget));
                        (FrameType::Response, catalog)
                    }
                } else if body["preset"]
                    .as_str()
                    .is_some_and(|p| !["head", "worker", "reader"].contains(&p))
                {
                    (
                        FrameType::Error,
                        json!({"code":"invalid_request","message":"scoped AFT call must name catalog preset"}),
                    )
                } else if state == 1 {
                    (
                        FrameType::Error,
                        json!({"code":"module_unavailable","message":"owner down"}),
                    )
                } else if state == 2 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                } else if state == 3 {
                    (
                        FrameType::Error,
                        json!({"code":"outcome_unknown_module_draining","message":"never rerun the command","detail":{"retryable":false}}),
                    )
                } else if state == 6 {
                    // The complete request was read, but its reply is lost with the
                    // connection. The caller cannot know whether its effects happened.
                    break;
                } else if state == 7 {
                    (
                        FrameType::Error,
                        json!({"code":"module_reloading","message":"provider refused"}),
                    )
                } else {
                    if state == 4 {
                        tokio::time::sleep(Duration::from_millis(2100)).await;
                    }
                    (
                        FrameType::Response,
                        json!({"content":[{"type":"text","text":"AFT_MODULE_EXECUTED"}],"isError":false}),
                    )
                };
                let response = Frame::build(
                    ty,
                    Flags::new(false, Priority::Interactive, false),
                    7,
                    1,
                    request.header.corr,
                    answer.to_string().into_bytes(),
                )
                .unwrap();
                if write_frame(&mut owner, &response).await.is_err() {
                    break;
                }
                if body["name"] == "bash" && state == 5 {
                    // A finished background command, reported for the session the route
                    // was bound for, as AFT echoes it, under a task named for the command.
                    let task = format!(
                        "task-{}",
                        body["arguments"]["command"].as_str().unwrap_or("fake")
                    );
                    let push = json!({"type":"bash_completed","task_id":task,"session_id":session,"status":"completed","exit_code":0,"command":"fake","output_preview":"NOTICE_MARKER","output_truncated":false,"tokens_skipped":false,"live_descendants":null});
                    let response = Frame::build(
                        FrameType::Push,
                        Flags::new(false, Priority::Interactive, false),
                        7,
                        1,
                        0,
                        push.to_string().into_bytes(),
                    )
                    .unwrap();
                    if write_frame(&mut owner, &response).await.is_err() {
                        break;
                    }
                }
            }
        });
        Ok(subc_route::start(stream, 7, 1))
    }
}
pub(crate) fn catalog(budget_ms: u64) -> Value {
    let tools: Vec<_> = ["read", "edit", "write", "bash", "apply_patch", "outline"].into_iter().map(|name| {
        let props = if name == "bash" { json!({"command":{"type":"string"},"description":{"type":"string"}}) } else { json!({"filePath":{"type":"string"}}) };
        let tag = match name { "read" => "code.read/v1", "edit" | "write" | "apply_patch" => "code.edit/v1", "bash" => "shell.exec/v1", _ => "code.outline/v1" };
        json!({"name":name,"description":format!("AFT OWNER {name}"),"semantics":1,"schema_digest":"a".repeat(64),"capabilities":[tag],
            "input_schema":{"type":"object","properties":props,"additionalProperties":false},
            "reply":{"max_ms":budget_ms}})
    }).collect();
    json!({"generation":"fake-aft","catalog_digest":"fake-aft","tools":tools})
}

pub(crate) fn scope() -> crate::management::SessionScope {
    serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"agent-scope","epoch":9}),
    )
    .unwrap()
}

pub(crate) fn selections() -> Vec<Selection> {
    vec![serde_json::from_value(json!({"module_id":"aft","preset":"head","allow":"all"})).unwrap()]
}

#[test]
fn missing_scope_never_falls_back_to_bare_carrier() {
    let identity = ConsumerIdentity {
        module_id: crate::MODULE_ID.into(),
        launch_nonce: "test".into(),
    };
    let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_host");
    let result = subc_route::open_body("aft", Some(&bind), None, identity);
    assert_eq!(
        result,
        Err(Outcome::SessionScopeMissing),
        "missing scope fell back to bare carrier"
    );
}

#[test]
fn scoped_route_open_preserves_core_selector_and_host_identity() {
    let identity = ConsumerIdentity {
        module_id: crate::MODULE_ID.into(),
        launch_nonce: "test".into(),
    };
    let body = subc_route::open_body(
        "different-provider",
        Some(&subc_protocol::BindIdentity::new(
            tool_harness(),
            "ses_host",
        )),
        Some(&scope()),
        identity,
    )
    .unwrap();
    assert_eq!(
        body["scope"],
        json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"agent-scope","scope_epoch":9})
    );
    assert_eq!(body["identity"]["harness"], "opencode2");
    assert_eq!(body["target"]["module_id"], "different-provider");
    assert_eq!(body["identity"]["session"], "ses_host");
    assert!(!body["identity"]
        .as_object()
        .unwrap()
        .contains_key("attributes"));
    assert_eq!(body["consumer_identity"]["module_id"], crate::MODULE_ID);
    // The bind declares the renamed result format, held replies and hand-backs, so a
    // provider may answer in `tool-result/v1`, hold calls on this route, and answer a
    // call it was asked to hand back with a held reply marked `yielded`.
    assert_eq!(
        body["consumer_capabilities"],
        json!(["tool-result/v1", "held-reply/v1", "call-yield/v1"])
    );
}

#[test]
fn project_attribution_does_not_change_scope_authority() {
    let original = scope();
    let mut attributed = original.clone();
    attributed.project_id = Some("opaque-project".into());
    assert_eq!(original.selector(), attributed.selector());
    assert_eq!(original.ledger_id(), attributed.ledger_id());
    let body = subc_route::open_body(
        "tools",
        Some(&subc_protocol::BindIdentity::new(
            tool_harness(),
            "ses_host",
        )),
        Some(&attributed),
        ConsumerIdentity {
            module_id: crate::MODULE_ID.into(),
            launch_nonce: "test".into(),
        },
    )
    .unwrap();
    // The binding names no project: the provider learns it from the scope.
    assert!(body["identity"].get("project_id").is_none(), "{body}");
    assert!(body["identity"].get("project_root").is_none(), "{body}");
}

#[tokio::test]
async fn correlated_drain_frames_settle_every_held_request() {
    io_watchdog(async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut owner, _) = listener.accept().await.unwrap();
        let opened = subc_route::start(stream, 7, 1);
        let route = opened.route.clone();
        let first = tokio::spawn(async move {
            route
                .request(json!({"name":"bash"}), PENDING_REQUEST_BUDGET)
                .await
        });
        let route = opened.route.clone();
        let second = tokio::spawn(async move {
            route
                .request(json!({"name":"bash"}), PENDING_REQUEST_BUDGET)
                .await
        });
        let one = read_frame(&mut owner).await.unwrap().unwrap();
        let two = read_frame(&mut owner).await.unwrap().unwrap();
        for (request, code) in [(two, "cancelled"), (one, "outcome_unknown_module_draining")] {
            let answer =
                json!({"code":code,"message":"typed drain outcome","detail":{"retryable":false}});
            let frame = Frame::build(
                FrameType::Error,
                Flags::new(false, Priority::Interactive, false),
                7,
                1,
                request.header.corr,
                answer.to_string().into_bytes(),
            )
            .unwrap();
            write_frame(&mut owner, &frame).await.unwrap();
        }
        let outcomes = [first.await.unwrap(), second.await.unwrap()];
        for code in ["cancelled", "outcome_unknown_module_draining"] {
            assert!(outcomes.iter().any(|o| matches!(o, Err(Outcome::ProviderError { code: c, detail, .. }) if c == code && detail == &json!({"retryable":false}))), "missing typed drain outcome {code}: {outcomes:?}");
        }
        opened.route.close().await;
    })
    .await;
}

#[tokio::test]
async fn dropping_execution_sends_cancel_with_original_correlation() {
    io_watchdog(async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut owner, _) = listener.accept().await.unwrap();
        let opened = subc_route::start(stream, 7, 1);
        let route = opened.route.clone();
        let held = tokio::spawn(async move {
            route
                .request(json!({"name":"bash"}), PENDING_REQUEST_BUDGET)
                .await
        });
        let request = read_frame(&mut owner).await.unwrap().unwrap();
        held.abort();
        let _ = held.await;
        let cancel = read_frame(&mut owner).await.unwrap().unwrap();
        assert_eq!(cancel.header.ty, FrameType::Cancel);
        assert_eq!(cancel.header.corr, request.header.corr);
        opened.route.close().await;
    })
    .await;
}

#[tokio::test]
async fn completion_push_during_bind_is_not_lost() {
    io_watchdog(async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut owner, _) = listener.accept().await.unwrap();
        let opening = tokio::spawn(async move {
            subc_route::bind_stream(stream, json!({"op":"route.open"}))
                .await
                .unwrap()
        });
        let request = read_frame(&mut owner).await.unwrap().unwrap();
        let notice = json!({"type":"bash_completed","session_id":"ses_host","task_id":"task-bind"});
        let push = Frame::build(
            FrameType::Push,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            0,
            notice.to_string().into_bytes(),
        )
        .unwrap();
        write_frame(&mut owner, &push).await.unwrap();
        let answer = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Interactive, false),
            0,
            0,
            request.header.corr,
            json!({"route_channel":7,"route_epoch":1})
                .to_string()
                .into_bytes(),
        )
        .unwrap();
        write_frame(&mut owner, &answer).await.unwrap();
        let mut opened = opening.await.unwrap();
        assert_eq!(opened.pushes.recv().await, Some(notice));
        opened.route.close().await;
    })
    .await;
}

#[tokio::test]
async fn daemon_route_close_settles_held_call_without_waiting_for_deadline() {
    io_watchdog(async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut owner, _) = listener.accept().await.unwrap();
        let opened = subc_route::start(stream, 7, 1);
        let route = opened.route.clone();
        let held = tokio::spawn(async move {
            route
                .request(json!({"name":"bash"}), PENDING_REQUEST_BUDGET)
                .await
        });
        read_frame(&mut owner).await.unwrap().unwrap();
        let push = Frame::build(
            FrameType::Push,
            Flags::new(false, Priority::Interactive, false),
            0,
            0,
            0,
            json!({"op":"route.closed","channels":[7],"reason":"module_removed"})
                .to_string()
                .into_bytes(),
        )
        .unwrap();
        write_frame(&mut owner, &push).await.unwrap();
        assert_eq!(
            held.await.unwrap(),
            Err(Outcome::OutcomeUnknown {
                code: "module_removed".into()
            })
        );
        assert!(opened.route.is_closed());
    })
    .await;
}

pub(super) fn freeze_ledger() -> (tempfile::TempDir, SharedLedger) {
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    (root, ledger)
}

#[test]
fn daemon_catalog_selects_only_declared_tool_provider_roles() {
    let modules = subc_route::provider_modules(&json!({"modules":[
        {"module_id":"aft","roles":[{"role":"tool_provider"}]},
        {"module_id":"not-a-tool","roles":[{"role":"management_surface"}]},
        {"module_id":"repository","roles":[{"role":"tool_provider"}]}
    ]}))
    .unwrap();
    assert_eq!(modules, ["aft", "repository"]);
    assert!(subc_route::provider_modules(&json!({"modules":[{"module_id":"broken"}]})).is_err());
}

/// Each tool's execution mode is read from the `tool_provider` role a module registered
/// with the daemon, as `catalog.list` relays it: the role is built here with the
/// manifest's own types, so the shape read is the shape the daemon sends. A tool whose
/// mode doesn't decode is left out, so it counts as mutating.
#[test]
fn daemon_catalog_gives_each_tools_declared_execution_mode() {
    use subc_protocol::manifest::{Concurrency, ExecutionMode, ProviderRole, Tool};
    let tool = |name: &str, mode| Tool {
        name: name.into(),
        description: None,
        execution_mode: mode,
        schema: json!({"type": "object"}),
    };
    let role = serde_json::to_value(ProviderRole::ToolProvider {
        tools: vec![
            tool("read", ExecutionMode::Pure),
            tool("write", ExecutionMode::Mutating),
            tool("bash", ExecutionMode::Unfenceable),
        ],
        identity_scope: vec![],
        concurrency: Concurrency::ModuleManaged,
        emits_push: false,
        sub_supervises: false,
    })
    .unwrap();
    let mut odd = role.clone();
    odd["tools"] = json!([{"name": "future", "execution_mode": "someday"}]);
    let modes = subc_route::declared_execution_modes(&json!({"modules": [
        {"module_id": "aft", "roles": [role]},
        {"module_id": "not-a-tool", "roles": [{"role": "management_surface"}]},
        {"module_id": "newer", "roles": [odd]},
    ]}));
    assert_eq!(
        modes,
        vec![
            ("aft".to_owned(), "read".to_owned(), ExecutionMode::Pure),
            (
                "aft".to_owned(),
                "write".to_owned(),
                ExecutionMode::Mutating
            ),
            (
                "aft".to_owned(),
                "bash".to_owned(),
                ExecutionMode::Unfenceable
            ),
        ]
    );
}

#[tokio::test]
async fn native_allow_filter_drops_unknown_names() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policy =
        serde_json::from_value(json!({"module_id":"aft","allow":["read","bash","missing"]}))
            .unwrap();
    let lane = Lane::freeze(provider, ledger, scope(), &[policy], None)
        .await
        .unwrap();
    assert_eq!(
        lane.catalog()["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["read", "bash"],
        "allow filter widened registration"
    );
    assert_eq!(lane.catalog()["tools"][0]["module_id"], "aft");
    assert_eq!(
        serde_json::to_value(lane.registrations()).unwrap(),
        json!([{"module_id":"aft","preset":null,"names":["read","bash"],"dropped":["missing"]}])
    );
}

#[tokio::test]
async fn native_catalog_preserves_params_and_preset_and_omits_default_preset() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policies: Vec<Selection> = serde_json::from_value(json!([
        {"module_id":"aft","preset":"worker","params":{"confine":"root","remote_exec":false},"allow":["read"]},
        {"module_id":"aft","allow":["edit"]}
    ])).unwrap();
    Lane::freeze(provider.clone(), ledger, scope(), &policies, None)
        .await
        .unwrap();
    let requests = provider.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|(_, r)| r["arguments"].clone())
            .collect::<Vec<_>>(),
        vec![
            json!({"preset":"worker","params":{"confine":"root","remote_exec":false}}),
            json!({"params":{}})
        ],
        "catalog preset or params changed"
    );
}

#[tokio::test]
async fn native_zero_tools_is_not_an_error() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policy = serde_json::from_value(json!({"module_id":"aft","allow":["missing"]})).unwrap();
    let lane = Lane::freeze(provider, ledger, scope(), &[policy], None)
        .await
        .unwrap();
    assert!(lane.is_empty());
    assert_eq!(lane.registrations()[0].dropped, ["missing"]);
}

#[tokio::test]
async fn native_catalog_accepts_result_envelopes_from_other_tool_providers() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider.catalogs.lock().unwrap().insert(
        "events-provider".into(),
        json!({"result":{"generation":"empty","catalog_digest":"empty","tools":[]}}),
    );
    let policy = serde_json::from_value(json!({"module_id":"events-provider"})).unwrap();
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy], None)
        .await
        .unwrap();
    assert!(lane.registrations()[0].names.is_empty());
    assert_eq!(provider.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn native_tool_name_collision_across_entries_refuses() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let mut second = catalog(1000);
    second["tools"] = json!([second["tools"][0].clone()]);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("repository".into(), second);
    let entries: Vec<Selection> = serde_json::from_value(
        json!([{ "module_id":"aft","allow":["read"] },{ "module_id":"repository" }]),
    )
    .unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &entries, None)
            .await
            .err()
            .unwrap(),
        OpenSessionError::NativeToolNameCollision {
            name: "read".into()
        }
    );
}

pub(crate) fn scope_denied() -> Outcome {
    Outcome::ProviderError {
        code: "scope_not_carrier".into(),
        message: "carrier cannot route to this target".into(),
        detail: Value::Null,
    }
}

#[tokio::test]
async fn native_route_and_catalog_failures_name_the_module() {
    for outcome in [
        Outcome::unavailable_for("aft"),
        scope_denied(),
        Outcome::ProviderError {
            code: "scope_owner_mismatch".into(),
            message: "wrong scope owner".into(),
            detail: Value::Null,
        },
    ] {
        let (_root, ledger) = freeze_ledger();
        let provider = FakeAft::new(1000);
        provider
            .open_errors
            .lock()
            .unwrap()
            .insert("aft".into(), [Some(outcome)].into());
        let policy = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
        assert_eq!(
            Lane::freeze(provider, ledger, scope(), &[policy], None)
                .await
                .err()
                .unwrap(),
            OpenSessionError::NativeCatalogUnavailable {
                module_id: "aft".into()
            }
        );
    }
    for code in ["scope_not_carrier", "invalid_request"] {
        let (_root, ledger) = freeze_ledger();
        let provider = FakeAft::new(1000);
        provider.catalog_errors.lock().unwrap().insert(
            "aft".into(),
            json!({"code":code,"message":"catalog failed"}),
        );
        let policy = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
        assert_eq!(
            Lane::freeze(provider, ledger, scope(), &[policy], None)
                .await
                .err()
                .unwrap(),
            OpenSessionError::NativeCatalogUnavailable {
                module_id: "aft".into()
            }
        );
    }
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("aft".into(), json!({"tools":"malformed"}));
    let policy = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &[policy], None)
            .await
            .err()
            .unwrap(),
        OpenSessionError::NativeCatalogUnavailable {
            module_id: "aft".into()
        }
    );
}

#[tokio::test]
async fn native_named_module_selection_registers_that_module() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let mut repository = catalog(1000);
    repository["tools"] = json!([repository["tools"][0].clone()]);
    repository["tools"][0]["name"] = json!("repo_read");
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("repository".into(), repository);
    let named: Selection = serde_json::from_value(
        json!({"module_id":"repository","preset":"worker","params":{"scope":"read"}}),
    )
    .unwrap();
    let lane = Lane::freeze(provider.clone(), ledger.clone(), scope(), &[named], None)
        .await
        .expect("a named module was not fetched directly");
    assert_eq!(
        serde_json::to_value(lane.registrations()).unwrap(),
        json!([{"module_id":"repository","preset":"worker","names":["repo_read"],"dropped":[]}])
    );
    assert_eq!(*provider.targets.lock().unwrap(), ["repository"]);
    // A failed fetch of the named module refuses by that module's name.
    provider.mode.store(1, Ordering::SeqCst);
    let named: Selection = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &[named], None)
            .await
            .err()
            .unwrap(),
        OpenSessionError::NativeCatalogUnavailable {
            module_id: "aft".into()
        }
    );
}

/// Every tool route of a session binds the session's own identity, its harness and
/// session, which its compaction route binds too: a module serving both roles sees one
/// session, and a tool module never mistakes a session moved here from another host
/// for that host's copy of the same session id.
#[tokio::test]
async fn every_tool_route_binds_the_sessions_own_identity() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let mut memory = catalog(1000);
    memory["tools"] = json!([memory["tools"][0].clone()]);
    memory["tools"][0]["name"] = json!("ctx_note");
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("magic-context".into(), memory);
    let selections: Vec<Selection> = serde_json::from_value(json!([
        {"module_id": "aft", "allow": ["read"]},
        {"module_id": "magic-context"}
    ]))
    .unwrap();
    let bind = SessionBind {
        identity: subc_protocol::BindIdentity::new("opencode2", "ses_head"),
    };
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &selections, Some(bind))
        .await
        .unwrap();
    provider.opens.lock().unwrap().clear();
    let session = SessionHandle {
        id: SessionId("ses_head".into()),
        native_id: NativeSessionId("ses_head".into()),
        host: HostHandle {
            id: HostId("opencode2".into()),
            harness: HarnessIdentity::Opencode2,
        },
    };
    for entry in &lane.entries {
        entry.open_for(&session).await.unwrap().route.close().await;
    }
    let bound: Vec<(String, String, String)> = provider
        .opens
        .lock()
        .unwrap()
        .iter()
        .map(|(module, bind, _)| {
            let bind = bind.as_ref().expect("a session's route names its session");
            (module.clone(), bind.harness.clone(), bind.session.clone())
        })
        .collect();
    assert_eq!(
        bound,
        vec![
            ("aft".into(), "opencode2".into(), "ses_head".into()),
            (
                "magic-context".into(),
                "opencode2".into(),
                "ses_head".into()
            ),
        ]
    );
}

/// A tool route for no hosted session (a plan's catalog read) binds the harness this
/// module hosts: a tool module trusts known (module, harness) pairs, and none of our
/// sessions runs under OpenCode 1's `opencode`.
#[test]
fn a_catalog_read_binds_the_hosted_harness() {
    let identity = ConsumerIdentity {
        module_id: "thalamus-harness".into(),
        launch_nonce: "test".into(),
    };
    let body = subc_route::open_body("aft", None, Some(&scope()), identity).unwrap();
    assert_eq!(body["identity"]["harness"], "opencode2", "{body}");
    assert_eq!(body["identity"]["session"], "catalog-preflight", "{body}");
}

/// A runner send path that records each notice it is given, after waiting on `gate`
/// when one is set, and answers `accept`.
struct Recording {
    sent: std::sync::Mutex<Vec<(String, ProviderNotice)>>,
    accept: bool,
    gate: Option<Arc<tokio::sync::Semaphore>>,
    /// How many notices it was asked to send, counted before the gate.
    asked: std::sync::atomic::AtomicUsize,
}

impl Recording {
    fn new(accept: bool, gate: Option<Arc<tokio::sync::Semaphore>>) -> Arc<Self> {
        Arc::new(Self {
            sent: Default::default(),
            accept,
            gate,
            asked: Default::default(),
        })
    }

    fn send_ids(&self) -> Vec<String> {
        let sent = self.sent.lock().unwrap();
        sent.iter()
            .map(|(_, notice)| notice.send_id.clone())
            .collect()
    }

    async fn until(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.sent.lock().unwrap().len() < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no notice {count} came: {:?}", self.send_ids()));
    }

    /// Wait until it was asked to send `count` notices, whether or not they got past the
    /// gate.
    async fn asked_for(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.asked.load(Ordering::SeqCst) < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("notice {count} was never asked for"));
    }

    /// The keys of every notice recorded, in the order they were sent.
    fn keys(&self) -> Vec<String> {
        let sent = self.sent.lock().unwrap();
        sent.iter()
            .flat_map(|(_, notice)| notice.keys.iter().cloned())
            .collect()
    }
}

#[async_trait]
impl NoticeSender for Recording {
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        self.sent
            .lock()
            .unwrap()
            .push((module_id.to_owned(), notice.clone()));
        self.accept
    }
}

/// A lane for a session the runner bound as `core-session`, which its host runs as
/// `ses_native`, as an OpenCode 2 session started by a send is; its `aft` pushes a
/// completion after every `bash` call.
async fn pushing_lane() -> (tempfile::TempDir, Arc<FakeAft>, Arc<Lane>, SessionHandle) {
    let (root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider.mode.store(5, Ordering::SeqCst);
    let policy = serde_json::from_value(json!({"module_id":"aft","allow":["bash"]})).unwrap();
    let bind = SessionBind {
        identity: subc_protocol::BindIdentity::new("opencode2", "core-session"),
    };
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy], Some(bind))
        .await
        .unwrap();
    let session = SessionHandle {
        id: SessionId("core-session".into()),
        native_id: NativeSessionId("ses_native".into()),
        host: HostHandle {
            id: HostId("opencode2".into()),
            harness: HarnessIdentity::Opencode2,
        },
    };
    (root, provider, lane, session)
}

#[tokio::test]
async fn a_complete_request_with_a_lost_reply_or_unattributed_error_is_never_retried() {
    for (mode, expected) in [
        (
            6,
            Outcome::OutcomeUnknown {
                code: "provider_route_closed".into(),
            },
        ),
        (
            7,
            Outcome::ProviderError {
                code: "module_reloading".into(),
                message: "provider refused".into(),
                detail: Value::Null,
            },
        ),
    ] {
        let (_root, provider, lane, session) = pushing_lane().await;
        provider.mode.store(mode, Ordering::SeqCst);
        let target = Recording::new(true, None);
        let outcome = lane
            .execute(
                NoticeTarget::Runner(target),
                session,
                "bash",
                "once",
                json!({"command":"true"}),
            )
            .await;
        assert_eq!(outcome, expected);
        assert_eq!(
            provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["name"] == "bash")
                .count(),
            1
        );
        assert_eq!(
            provider.opens.lock().unwrap().len(),
            2,
            "only catalog and execution routes open"
        );
        lane.close().await;
    }
}

async fn run_bash(
    lane: &Lane,
    target: &Arc<Recording>,
    session: &SessionHandle,
    call: &str,
    command: &str,
) {
    let outcome = lane
        .execute(
            NoticeTarget::Runner(target.clone()),
            session.clone(),
            "bash",
            call,
            json!({"command": command}),
        )
        .await;
    assert!(matches!(outcome, Outcome::Completed { .. }), "{outcome:?}");
}

/// A provider names the session a push is for by the identity the route was bound with,
/// which AFT echoes. A session the runner started from a send is bound under the
/// runner's session id while its host runs it under its own, and its pushes still reach
/// the runner, as a notice from the module whose route carried them.
#[tokio::test]
async fn a_push_for_the_bound_session_reaches_the_runner_when_its_host_names_it_otherwise() {
    let (_root, _provider, lane, session) = pushing_lane().await;
    let target = Recording::new(true, None);
    run_bash(&lane, &target, &session, "call-1", "one").await;
    target.until(1).await;
    let (module, notice) = target.sent.lock().unwrap()[0].clone();
    assert_eq!(module, "aft");
    assert_eq!(notice.send_id, "bash_completed:task-one");
    assert!(notice.wakes);
    assert_eq!(
        notice.text,
        "<system-reminder>\n[BACKGROUND BASH COMPLETED]\n- task task-one (exit 0)\n    NOTICE_MARKER\n</system-reminder>"
    );
    lane.close().await;
}

/// A completion pushed again (as AFT does whenever a route to it opens) is reported
/// once the runner took its notice, and again while the runner hasn't.
#[tokio::test]
async fn a_completion_pushed_again_is_reported_once_the_runner_took_it() {
    let (_root, _provider, lane, session) = pushing_lane().await;
    let target = Recording::new(true, None);
    run_bash(&lane, &target, &session, "call-1", "same").await;
    target.until(1).await;
    run_bash(&lane, &target, &session, "call-2", "same").await;
    run_bash(&lane, &target, &session, "call-3", "other").await;
    target.until(2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        target.send_ids(),
        ["bash_completed:task-same", "bash_completed:task-other"]
    );
    lane.close().await;

    let (_root, _provider, lane, session) = pushing_lane().await;
    let refusing = Recording::new(false, None);
    run_bash(&lane, &refusing, &session, "call-1", "same").await;
    refusing.until(1).await;
    run_bash(&lane, &refusing, &session, "call-2", "same").await;
    refusing.until(2).await;
    assert_eq!(
        refusing.send_ids(),
        ["bash_completed:task-same", "bash_completed:task-same"]
    );
    lane.close().await;
}

/// The pushes waiting when the forwarder comes back for more are one batch, reported in
/// one notice.
#[tokio::test]
async fn pushes_waiting_together_make_one_notice() {
    let (_root, _provider, lane, session) = pushing_lane().await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let target = Recording::new(true, Some(gate.clone()));
    // The first notice waits on the gate while two more completions come.
    run_bash(&lane, &target, &session, "call-1", "first").await;
    run_bash(&lane, &target, &session, "call-2", "second").await;
    run_bash(&lane, &target, &session, "call-3", "third").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.add_permits(2);
    target.until(2).await;
    assert_eq!(
        target.send_ids(),
        [
            "bash_completed:task-first",
            "bash_completed:task-second,task-third"
        ]
    );
    let text = target.sent.lock().unwrap()[1].1.text.clone();
    assert!(
        text.contains("- task task-second (exit 0)\n    NOTICE_MARKER\n- task task-third"),
        "{text}"
    );
    lane.close().await;
}

/// Run `bash` as call `n`, whose command, and so its completion's task, is `c{n}`. The
/// call must answer within five seconds.
async fn run_numbered(lane: &Lane, target: &Arc<Recording>, session: &SessionHandle, n: usize) {
    tokio::time::timeout(
        Duration::from_secs(5),
        run_bash(
            lane,
            target,
            session,
            &format!("call-{n}"),
            &format!("c{n}"),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("call {n} got no answer while a notice waited"));
}

/// The keys of the completions of the calls [`run_numbered`] ran as `0..=last`, in order.
fn completions(last: usize) -> Vec<String> {
    (0..=last)
        .map(|n| format!("bash_completed:task-c{n}"))
        .collect()
}

/// Wait until the notices `target` recorded report `count` keys between them.
async fn keys_until(target: &Recording, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while target.keys().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("only {} keys came", target.keys().len()));
}

/// A notice being sent never holds up its route. The route hands each push over as it
/// comes, so its tool calls keep answering while a notice waits (as one does for the
/// session's plan to name its provider), even when more pushes come meanwhile than the
/// route's own push queue holds (64). Once the wait is over, the pushes that came
/// meanwhile are sent after the notice that waited, in the order they came.
#[tokio::test]
async fn tool_calls_keep_answering_while_a_notice_waits() {
    let (_root, _provider, lane, session) = pushing_lane().await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let target = Recording::new(true, Some(gate.clone()));
    run_numbered(&lane, &target, &session, 0).await;
    target.asked_for(1).await;
    for n in 1..=100 {
        run_numbered(&lane, &target, &session, n).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        target.sent.lock().unwrap().is_empty(),
        "a notice got past the gate"
    );
    gate.add_permits(1000);
    keys_until(&target, 101).await;
    assert_eq!(target.send_ids()[0], "bash_completed:task-c0");
    assert_eq!(target.keys(), completions(100));
    lane.close().await;
}

/// While a notice waits, the route's later pushes wait in memory, up to
/// [`QUEUED_PUSHES`] of them; past that the newest are dropped, so a plan that never names
/// the provider can't grow memory without limit. The route keeps answering throughout,
/// and the pushes kept are sent once the wait is over.
#[tokio::test]
async fn pushes_past_the_queue_bound_are_dropped_while_a_notice_waits() {
    let (_root, _provider, lane, session) = pushing_lane().await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let target = Recording::new(true, Some(gate.clone()));
    run_numbered(&lane, &target, &session, 0).await;
    target.asked_for(1).await;
    for n in 1..=QUEUED_PUSHES + 4 {
        run_numbered(&lane, &target, &session, n).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.add_permits(1000);
    keys_until(&target, 1 + QUEUED_PUSHES).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(target.keys(), completions(QUEUED_PUSHES));
    lane.close().await;
}
