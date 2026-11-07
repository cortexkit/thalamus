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
                    let push = json!({"type":"bash_completed","task_id":"task-fake","session_id":session,"status":"completed","output_preview":"NOTICE_MARKER"});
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
    // The bind declares the renamed result format and held replies, so a
    // provider may answer in `tool-result/v1` and hold calls on this route.
    assert_eq!(
        body["consumer_capabilities"],
        json!(["tool-result/v1", "held-reply/v1"])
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

#[tokio::test(start_paused = true)]
async fn native_execution_uses_the_exact_owner_deadline() {
    use std::task::Poll;
    use thalamus_harness_opencode::runner as host_runner;

    struct PendingOwner(Arc<tokio::sync::Notify>);
    #[async_trait]
    impl Route for PendingOwner {
        async fn request(&self, body: Value, budget: Duration) -> Result<Value, Outcome> {
            if body["name"] == "tool.catalog" {
                return Ok(catalog(25));
            }
            assert_eq!(body["name"], "bash");
            assert_eq!(body["call_key"], "prt_deadline");
            assert_eq!(body["tool_call_id"], "call_deadline");
            assert_eq!(body["schema_pin"], format!("tp1:bash:{}:1", "a".repeat(64)));
            assert_eq!(budget, Duration::from_millis(25));
            self.0.notify_one();
            std::future::pending().await
        }
        async fn close(&self) {}
    }
    #[async_trait]
    impl Provider for PendingOwner {
        async fn modules(&self) -> Result<Vec<String>, Outcome> {
            Ok(vec!["aft".into()])
        }
        async fn open(
            &self,
            _: &str,
            _: Option<&subc_protocol::BindIdentity>,
            _: Option<&crate::management::SessionScope>,
        ) -> Result<OpenedRoute, Outcome> {
            Ok(OpenedRoute {
                route: Arc::new(Self(self.0.clone())),
                pushes: mpsc::channel(1).1,
            })
        }
    }

    // No host is contacted: this owner never pushes a notice to the runner.
    struct UnusedHost;
    #[async_trait]
    impl host_runner::Currentness for UnusedHost {
        async fn still_current(
            &self,
            _: &DeliveryId,
            _: &SessionId,
            _: DeliveryClass,
        ) -> Result<bool, host_runner::CurrentnessError> {
            panic!("a pending owner call must not consult host currentness")
        }
    }
    impl host_runner::Clock for UnusedHost {
        fn now(&self) -> Timestamp {
            Timestamp(0)
        }
    }
    fn host<T>(value: T) -> Capability<T> {
        Capability::Host { value }
    }
    let facts = HostFacts {
        scope: ScopeFacts {
            scope: ScopeId("scope".into()),
            authority_owner: "reserved:prefrontal-core".into(),
            owner_authorized: true,
            kind: ScopeKind::Head {
                agent_id: "agent".into(),
            },
        },
        capabilities: Capabilities {
            runner: host(true),
            bridge: host(true),
            steer: host(None),
            steer_interrupts_tools: host(false),
            queue: host(None),
            start_turn_idle: host(true),
            interrupt: host(true),
            transcript_pages: host(false),
            turn_end_quality: host(Quality::Weak),
            hooks: host(vec![]),
            tools: host(ToolEntry::Native),
            replaces_builtins: host(Default::default()),
            tool_loading: host(ToolLoading {
                can_defer_definitions: false,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: false,
            }),
            system_notice: host(SystemNoticeMode::Unsupported),
            ui_notice: host(false),
            wire_only: host(vec![]),
            emulated_history: host(EmulatedHistory::NoPersistence),
        },
    };
    let (_root, ledger) = freeze_ledger();
    let entered = Arc::new(tokio::sync::Notify::new());
    let lane = Lane::freeze(
        Arc::new(PendingOwner(entered.clone())),
        ledger.clone(),
        scope(),
        &selections(),
        None,
    )
    .await
    .unwrap();
    let runner = host_runner::Runner::new(
        host_runner::ServerEndpoint {
            base_url: "http://127.0.0.1:1/".into(),
            password: "unused".into(),
        },
        ledger,
        Arc::new(UnusedHost),
        Arc::new(UnusedHost),
        facts,
        host_runner::RunnerOptions {
            maintenance_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let session = SessionHandle {
        id: SessionId("deadline".into()),
        native_id: NativeSessionId("native".into()),
        host: HostHandle {
            id: HostId("host".into()),
            harness: HarnessIdentity::Opencode,
        },
    };
    let recorded = std::sync::Mutex::new(None);
    let record = |module: &str, pin: &str| {
        *recorded.lock().unwrap() = Some((module.to_owned(), pin.to_owned()));
        Ok(())
    };
    let execution = lane.execute_identified(
        runner,
        session,
        "bash",
        CallIdentity {
            tool_call_id: "call_deadline",
            call_key: "prt_deadline",
            record: Some(&record),
            log: None,
        },
        json!({"command":"hold","wait":true}),
    );
    tokio::pin!(execution);
    assert!(futures_util::poll!(&mut execution).is_pending());
    let notified = entered.notified();
    tokio::pin!(notified);
    assert_eq!(futures_util::poll!(&mut notified), Poll::Ready(()));
    assert_eq!(
        *recorded.lock().unwrap(),
        Some(("aft".into(), format!("tp1:bash:{}:1", "a".repeat(64))))
    );
    tokio::time::advance(Duration::from_millis(24)).await;
    assert!(futures_util::poll!(&mut execution).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        futures_util::poll!(&mut execution),
        Poll::Ready(Outcome::DeadlineExceeded)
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
