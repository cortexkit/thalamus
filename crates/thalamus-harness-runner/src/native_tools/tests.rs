use super::*;
use std::sync::atomic::{AtomicU8, Ordering};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

mod keepalive;
#[cfg(test)]
mod personal;
pub mod sdk;

impl Lane {
    pub(super) fn held_calls(&self) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.entries
            .iter()
            .chain(self.routed.lock().unwrap().values())
            .flat_map(|entry| {
                entry
                    .held
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub async fn execute(
        &self,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Outcome {
        self.execute_identified(
            runner,
            session,
            name,
            CallIdentity {
                step: None,
                image_types: None,
                tool_call_id: call_id,
                call_key: call_id,
                record: None,
                log: None,
                cancelled: None,
                upgrade: None,
                late_ready: None,
                kept_restart: None,
                dispatch: None,
                cut: crate::native_tools::result_intake::CutSettings::shared(),
                hooks: Default::default(),
            },
            args,
        )
        .await
        .outcome
    }
}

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
    wire_opens: std::sync::Mutex<Vec<Value>>,
    pub modules: std::sync::Mutex<Vec<String>>,
    pub catalogs: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    pub preset_catalogs: std::sync::Mutex<std::collections::HashMap<(String, String), Value>>,
    pub targets: std::sync::Mutex<Vec<String>>,
    pub open_errors: std::sync::Mutex<OpenErrors>,
    pub catalog_errors: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    push_kind: std::sync::Mutex<&'static str>,
    push_count: std::sync::atomic::AtomicUsize,
}
impl FakeAft {
    pub fn new(budget_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            mode: Arc::new(AtomicU8::new(0)),
            requests: Arc::new(std::sync::Mutex::new(vec![])),
            budget_ms,
            opens: std::sync::Mutex::new(vec![]),
            wire_opens: std::sync::Mutex::new(vec![]),
            modules: std::sync::Mutex::new(vec!["aft".into()]),
            catalogs: std::sync::Mutex::new(std::collections::HashMap::new()),
            preset_catalogs: std::sync::Mutex::new(std::collections::HashMap::new()),
            targets: std::sync::Mutex::new(vec![]),
            open_errors: std::sync::Mutex::new(Default::default()),
            catalog_errors: std::sync::Mutex::new(Default::default()),
            push_kind: std::sync::Mutex::new("bash_completed"),
            push_count: std::sync::atomic::AtomicUsize::new(1),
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
        let (opened, mut owner, body, _connection) = sdk::opened(module_id, bind, scope).await;
        self.wire_opens.lock().unwrap().push(body);
        let requests = self.requests.clone();
        let mode = self.mode.clone();
        let session = bind.map(|bind| bind.session.clone()).unwrap_or_default();
        let push_kind = *self.push_kind.lock().unwrap();
        let push_count = self.push_count.load(Ordering::SeqCst);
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
                        json!({"code":"invalid_request","message":"scoped tool call must name catalog preset"}),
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
                    if body["name"] == "bash" && state == 8 {
                        b"not a JSON reply".to_vec()
                    } else {
                        answer.to_string().into_bytes()
                    },
                )
                .unwrap();
                if write_frame(&mut owner, &response).await.is_err() {
                    break;
                }
                if body["name"] == "bash" && state == 5 {
                    // A finished background command, reported for the session the route
                    // was bound for, as the provider echoes it, under a task named for the command.
                    let task = format!(
                        "task-{}",
                        body["arguments"]["command"].as_str().unwrap_or("fake")
                    );
                    let push = json!({"type":push_kind,"task_id":task,"session_id":session,"status":"completed","exit_code":0,"command":"fake","output_preview":"NOTICE_MARKER","output_truncated":false,"tokens_skipped":false,"live_descendants":null,
                        "elapsed_ms":300000,"pattern":"ready","matched_line":"ready","offset":7});
                    let response = Frame::build(
                        FrameType::Push,
                        Flags::new(false, Priority::Interactive, false),
                        7,
                        1,
                        0,
                        push.to_string().into_bytes(),
                    )
                    .unwrap();
                    for _ in 0..push_count {
                        if write_frame(&mut owner, &response).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        Ok(opened)
    }
}
pub(crate) fn catalog(budget_ms: u64) -> Value {
    let tools: Vec<_> = ["read", "edit", "write", "bash", "apply_patch", "outline"].into_iter().map(|name| {
        let props = if name == "bash" { json!({"command":{"type":"string"},"description":{"type":"string"}}) } else { json!({"filePath":{"type":"string"}}) };
        let tag = match name { "read" => "code.read/v1", "edit" | "write" | "apply_patch" => "code.edit/v1", "bash" => "shell.exec/v1", _ => "code.outline/v1" };
        json!({"name":name,"description":format!("Owner tool {name}"),"semantics":1,"schema_digest":"a".repeat(64),"capabilities":[tag],
            "input_schema":{"type":"object","properties":props,"additionalProperties":false},
            "reply":{"max_ms":budget_ms}})
    }).collect();
    json!({"generation":"fake-aft","catalog_digest":"fake-aft","tools":tools})
}

pub fn scope() -> crate::management::SessionScope {
    serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"agent-scope","epoch":9}),
    )
    .unwrap()
}

pub(crate) fn selections() -> Vec<Selection> {
    vec![serde_json::from_value(json!({"module_id":"aft","preset":"head","allow":"all"})).unwrap()]
}

fn test_bind() -> SessionBind {
    SessionBind::new(tool_harness(), "ses_host")
}

#[tokio::test]
async fn missing_scope_never_falls_back_to_bare_carrier() {
    let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_host");
    let result = SubcProvider::with_upgrade("missing-connection".into(), Default::default())
        .open_detailed("aft", Some(&bind), None)
        .await;
    assert!(
        matches!(
            result,
            Err(RouteOpenError {
                outcome: Outcome::SessionScopeMissing,
                ..
            })
        ),
        "missing scope fell back to bare carrier"
    );
}

#[tokio::test]
async fn scoped_route_open_preserves_core_selector_and_host_identity() {
    let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_host");
    let (opened, _peer, body, _connection) =
        sdk::opened("different-provider", Some(&bind), &scope()).await;
    assert_eq!(
        body["scope"],
        json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"agent-scope","scope_epoch":9})
    );
    assert_eq!(body["identity"]["harness"], "opencode2");
    assert_eq!(body["identity"]["session"], "ses_host");
    assert_eq!(body["target"]["module_id"], "different-provider");
    assert!(body["identity"].get("attributes").is_none());
    assert!(body["consumer_identity"].is_null());
    assert_eq!(
        body["consumer_capabilities"],
        json!(["call-yield/v1", "held-reply/v1", "tool-result/v1"]),
    );
    opened.route.close().await;
}

#[tokio::test]
async fn project_attribution_does_not_change_scope_authority() {
    let original = scope();
    let mut attributed = original.clone();
    attributed.project_id = Some("opaque-project".into());
    assert_eq!(original.selector(), attributed.selector());
    assert_eq!(original.ledger_id(), attributed.ledger_id());
    let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_host");
    let (opened, _peer, body, _connection) = sdk::opened("tools", Some(&bind), &attributed).await;
    // The binding names no project: the provider learns it from the scope.
    assert!(body["identity"].get("project_id").is_none(), "{body}");
    assert!(body["identity"].get("project_root").is_none(), "{body}");
    opened.route.close().await;
}

#[tokio::test]
async fn correlated_drain_frames_settle_every_held_request() {
    io_watchdog(async {
        let bind = test_bind();
        let (opened, mut owner, _, _connection) =
            sdk::opened("aft", Some(&bind.identity), &scope()).await;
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
        let bind = test_bind();
        let (opened, mut owner, _, _connection) =
            sdk::opened("aft", Some(&bind.identity), &scope()).await;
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
async fn daemon_route_close_settles_held_call_without_waiting_for_deadline() {
    io_watchdog(async {
        let bind = test_bind();
        let (opened, mut owner, _, _connection) =
            sdk::opened("aft", Some(&bind.identity), &scope()).await;
        let route = opened.route.clone();
        let held = tokio::spawn(async move {
            route
                .request(json!({"name":"bash"}), PENDING_REQUEST_BUDGET)
                .await
        });
        read_frame(&mut owner).await.unwrap().unwrap();
        let push = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            0,
            vec![],
        )
        .unwrap();
        write_frame(&mut owner, &push).await.unwrap();
        assert_eq!(
            held.await.unwrap(),
            Err(Outcome::unknown_with_route_end(
                "provider_route_closed",
                json!({"cause": "route_closed"}),
                Some(subc_client_rs::consumer::RouteEndReason::Unknown),
            ))
        );
        assert!(opened.route.is_closed());
    })
    .await;
}

/// A lane keeps a route in its slot until the session's next call, which may never come
/// once the daemon has ended the route (its scope ended). The route's own consumer
/// connection must close then: the daemon caps a module's open connections, and
/// connections left open with no route had filled the cap, so every new route failed.
#[tokio::test]
async fn a_route_the_daemon_ends_closes_its_connection_while_still_held() {
    io_watchdog(async {
        let bind = test_bind();
        let (opened, mut owner, _, _connection) =
            sdk::opened("aft", Some(&bind.identity), &scope()).await;
        let goodbye = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            0,
            vec![],
        )
        .unwrap();
        write_frame(&mut owner, &goodbye).await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(Some(_)) = read_frame(&mut owner).await {}
        })
        .await;
        assert!(
            closed.is_ok(),
            "the connection stayed open after its route ended"
        );
        assert!(opened.route.is_closed());
        drop(opened);
    })
    .await;
}

/// A catalog failure's log line names the outcome's kind, code and route cause but not
/// the provider's message or detail, and a decode error keeps the member's name but no
/// string value from the answer.
#[test]
fn catalog_failure_log_lines_carry_no_provider_text() {
    let error = Outcome::ProviderError {
        code: "refused".into(),
        message: "private message".into(),
        detail: json!({"path": "/private/path"}),
    };
    assert_eq!(logged_outcome(&error), "provider_error code=refused");
    let refused = |field: &str| Outcome::ProviderError {
        code: "invalid_request".into(),
        message: "free text".into(),
        detail: json!({"field": field, "value": "anything"}),
    };
    assert_eq!(
        logged_outcome(&refused("project_root")),
        "provider_error code=invalid_request field=project_root"
    );
    assert_eq!(
        logged_outcome(&refused("/Users/ada: not a name")),
        "provider_error code=invalid_request"
    );
    let unknown = Outcome::unknown(
        "provider_route_closed",
        json!({"cause": "route_closed", "extra": "private"}),
    );
    assert_eq!(
        logged_outcome(&unknown),
        "outcome_unknown code=provider_route_closed cause=route_closed"
    );
    let free_text = Outcome::unknown("provider_route_closed", json!({"cause": "private text"}));
    assert_eq!(
        logged_outcome(&free_text),
        "outcome_unknown code=provider_route_closed"
    );
    let wrong_type = serde_json::from_value::<CatalogAnswer>(json!({
        "tools": "private \"quoted\" text"
    }))
    .unwrap_err();
    let logged = logged_decode_error(&wrong_type);
    assert!(!logged.contains("private"), "{logged}");
    assert!(logged.contains("\"…\""), "{logged}");
    let missing = serde_json::from_value::<CatalogAnswer>(json!({})).unwrap_err();
    let logged = logged_decode_error(&missing);
    assert!(logged.contains("missing field `"), "{logged}");
}

#[test]
fn late_ack_warning_carries_no_provider_message_or_detail() {
    use crate::logging::tests::{fields, Lines};

    let (lines, _guard) = Lines::of(&["a provider's late-results acknowledgement failed"]);
    let error = Outcome::ProviderError {
        code: "ack_rejected".into(),
        message: "private provider message".into(),
        detail: json!({"path": "/private/provider/path"}),
    };
    StreamHealth::default().ack_failed("aft", &error.into());

    let logged = lines.taken();
    assert_eq!(logged.len(), 1);
    assert_eq!(
        logged[0].fields,
        fields(&[
            ("provider", "aft"),
            ("code", "ack_rejected"),
            ("outcome", "provider_error"),
        ])
    );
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

/// The cached catalog keeps only what the module reads, so a provider's tool schemas never
/// sit in memory, and every reader answers the same on it as on the whole catalog.
#[test]
fn cached_catalog_drops_schemas_and_reads_the_same() {
    let whole = json!([
        {
            "module_id": "aft",
            "nonce_verified": true,
            "capabilities": {"provides": ["tool-result/v1", "system-text-default/v1"], "requires": []},
            "roles": [{
                "role": "tool_provider",
                "tools": [
                    {"name": "read", "description": "Read a file", "execution_mode": "pure",
                     "schema": {"type": "object", "properties": {"path": {"type": "string"}}}},
                    {"name": "bash", "execution_mode": "unfenceable", "schema": {"type": "object"}},
                ],
                "identity_scope": [],
            }],
        },
        {"module_id": "prefrontal", "roles": [{"role": "management_surface"}]},
        {"module_id": "broken"},
    ]);
    let kept = subc_route::project_catalog(whole.as_array().unwrap());
    let whole = json!({"modules": whole});
    let text = kept.to_string();
    assert!(
        !text.contains("schema") && !text.contains("description"),
        "{text}"
    );
    assert!(
        !text.contains("nonce_verified") && !text.contains("requires"),
        "{text}"
    );
    assert_eq!(
        subc_route::declared_execution_modes(&kept),
        subc_route::declared_execution_modes(&whole)
    );
    assert_eq!(
        subc_route::providers_of(&kept, "tool-result/v1").ok(),
        subc_route::providers_of(&whole, "tool-result/v1").ok()
    );
    assert_eq!(
        subc_route::system_text_default_providers(&kept).ok(),
        subc_route::system_text_default_providers(&whole).ok()
    );
    // `broken` has no roles list, so both refuse the catalog alike.
    assert!(subc_route::provider_modules(&kept).is_err());
    assert!(subc_route::provider_modules(&whole).is_err());
    let roles = json!({"modules": kept["modules"].as_array().unwrap()[..2]});
    let whole_roles = json!({"modules": whole["modules"].as_array().unwrap()[..2]});
    assert_eq!(
        subc_route::provider_modules(&roles).unwrap(),
        subc_route::provider_modules(&whole_roles).unwrap()
    );
}

#[test]
fn cached_catalog_keeps_draining_providers_and_excludes_gone_ones() {
    let entry = |module_id: &str| {
        json!({
            "module_id": module_id,
            "control_ops": [],
            "capabilities": {"provides": ["tool-result/v1", "system-text-default/v1"], "requires": []},
            "roles": [{
                "role": "tool_provider",
                "identity_scope": [],
                "concurrency": "module_managed",
                "emits_push": false,
                "sub_supervises": false,
                "tools": [{"name": "read", "execution_mode": "pure", "schema": {"type": "object"}}],
            }],
        })
    };
    let mut running = entry("running-provider");
    running["state"] = json!("running");
    let legacy = entry("legacy-provider");
    // A restart drain or a replacement lists the module as restarting or starting; it is
    // still there, and its tools must not look gone.
    let mut restarting = entry("restarting-provider");
    restarting["state"] = json!("restarting");
    let mut starting = entry("starting-provider");
    starting["state"] = json!("starting");
    let mut stopped = entry("stopped-provider");
    stopped["state"] = json!("stopped");
    let mut failed = entry("failed-provider");
    failed["state"] = json!("failed");
    let mut unknown = entry("paused-provider");
    unknown["state"] = json!("paused");
    let catalog: subc_client_rs::CatalogList = serde_json::from_value(json!({
        "generation": 1,
        "modules": [running, legacy, restarting, starting, stopped, failed, unknown],
    }))
    .unwrap();
    let kept = subc_route::kept_catalog(catalog.modules);
    let expected = [
        "running-provider",
        "legacy-provider",
        "restarting-provider",
        "starting-provider",
    ];

    assert_eq!(subc_route::provider_modules(&kept).unwrap(), expected);
    assert_eq!(
        subc_route::system_text_default_providers(&kept).unwrap(),
        expected
    );
    assert_eq!(
        subc_route::providers_of(&kept, "tool-result/v1").unwrap(),
        expected
    );
    assert_eq!(
        subc_route::declared_execution_modes(&kept)
            .into_iter()
            .map(|(module, _, _)| module)
            .collect::<Vec<_>>(),
        expected
    );
}

// Project the test selection and the frozen entry into the summary asserted below.
fn lane_registration(lane: &Lane, selection: &Selection) -> Registration {
    let [entry] = lane.entries.as_slice() else {
        panic!("expected one owner lane");
    };
    let names: Vec<_> = entry.tools.iter().map(|tool| tool.name.clone()).collect();
    let dropped = match &selection.allow {
        Allow::Names(allow) => allow
            .iter()
            .filter(|name| !names.contains(name))
            .cloned()
            .collect(),
        Allow::All(_) => Vec::new(),
    };
    Registration {
        module_id: entry.module_id.clone(),
        preset: selection.preset.clone(),
        names,
        dropped,
    }
}

#[tokio::test]
async fn native_allow_filter_drops_unknown_names() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policy =
        serde_json::from_value(json!({"module_id":"aft","allow":["read","bash","missing"]}))
            .unwrap();
    let lane = Lane::freeze(
        provider,
        ledger,
        scope(),
        std::slice::from_ref(&policy),
        test_bind(),
    )
    .await
    .unwrap();
    assert_eq!(
        lane.entries
            .iter()
            .flat_map(|entry| entry.tools.iter().map(|tool| tool.name.as_str()))
            .collect::<Vec<_>>(),
        ["read", "bash"],
        "allow filter widened registration"
    );
    assert_eq!(lane.entries[0].module_id, "aft");
    assert_eq!(
        serde_json::to_value(lane_registration(&lane, &policy)).unwrap(),
        json!({"module_id":"aft","preset":null,"names":["read","bash"],"dropped":["missing"]})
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
    Lane::freeze(provider.clone(), ledger, scope(), &policies, test_bind())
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
    let lane = Lane::freeze(
        provider,
        ledger,
        scope(),
        std::slice::from_ref(&policy),
        test_bind(),
    )
    .await
    .unwrap();
    assert!(lane.entries.iter().all(|entry| entry.tools.is_empty()));
    assert_eq!(lane_registration(&lane, &policy).dropped, ["missing"]);
}

#[tokio::test]
async fn native_catalog_accepts_object_schemas_without_properties() {
    if let Some(path) = std::env::var_os("THALAMUS_TEST_PLEXUS_CATALOG") {
        let body = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_catalog_frozen(body).await;
    }

    let mut body = catalog(1000);
    body["tools"][0]["input_schema"] = json!({"type":"object"});
    body["tools"][1]["input_schema"] = json!({"type":"object","additionalProperties":false});
    assert_catalog_frozen(body).await;
}

async fn assert_catalog_frozen(body: Value) {
    let expected: CatalogAnswer = serde_json::from_value(body.clone()).unwrap();
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("plexus".into(), body);
    let policy = serde_json::from_value(json!({"module_id":"plexus"})).unwrap();
    let lane = Lane::freeze(provider, ledger, scope(), &[policy], test_bind())
        .await
        .expect("an object schema without properties must not sink the provider catalog");
    let frozen = &lane.entries[0].tools;
    assert_eq!(frozen.len(), expected.tools.len());
    for (frozen, served) in frozen.iter().zip(expected.tools) {
        assert_eq!(frozen.name, served.name);
        assert_eq!(frozen.input_schema, served.input_schema);
        assert_eq!(
            frozen.schema_pin().encode().unwrap(),
            served.schema_pin().encode().unwrap()
        );
    }
}

#[tokio::test]
async fn native_catalog_refuses_invalid_object_schemas_and_undeclared_hold_arguments() {
    let policy = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
    for (schema, reply) in [
        (json!({"type":"array"}), Value::Null),
        (json!({"type":"object","properties":null}), Value::Null),
        (json!({"type":"object","properties":[]}), Value::Null),
        (
            json!({"type":"object"}),
            json!({"max_ms":3000,"hold_argument":{"name":"wait_ms","default_ms":1000,"grace_ms":100}}),
        ),
    ] {
        let (_root, ledger) = freeze_ledger();
        let provider = FakeAft::new(1000);
        let mut body = catalog(1000);
        body["tools"][0]["input_schema"] = schema;
        body["tools"][0]["reply"] = reply;
        provider.catalogs.lock().unwrap().insert("aft".into(), body);
        assert_eq!(
            Lane::freeze(
                provider,
                ledger,
                scope(),
                std::slice::from_ref(&policy),
                test_bind()
            )
            .await
            .err()
            .unwrap(),
            OpenSessionError::NativeCatalogUnavailable {
                module_id: "aft".into()
            }
        );
    }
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
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy], test_bind())
        .await
        .unwrap();
    assert!(lane.entries[0].tools.is_empty());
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
        Lane::freeze(provider, ledger, scope(), &entries, test_bind())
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
            Lane::freeze(provider, ledger, scope(), &[policy], test_bind())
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
            Lane::freeze(provider, ledger, scope(), &[policy], test_bind())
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
        Lane::freeze(provider, ledger, scope(), &[policy], test_bind())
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
    let lane = Lane::freeze(
        provider.clone(),
        ledger.clone(),
        scope(),
        std::slice::from_ref(&named),
        test_bind(),
    )
    .await
    .expect("a named module was not fetched directly");
    assert_eq!(
        serde_json::to_value(lane_registration(&lane, &named)).unwrap(),
        json!({"module_id":"repository","preset":"worker","names":["repo_read"],"dropped":[]})
    );
    assert_eq!(*provider.targets.lock().unwrap(), ["repository"]);
    // A failed fetch of the named module refuses by that module's name.
    provider.mode.store(1, Ordering::SeqCst);
    let named: Selection = serde_json::from_value(json!({"module_id":"aft"})).unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &[named], test_bind())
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
    let bind = SessionBind::new("opencode2", "ses_head");
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &selections, bind)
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

#[tokio::test]
async fn personal_provider_names_survive_first_call_late_result_cancel_and_restart() {
    let mut fixture = crate::runner::stand_in::fixture();
    let owner = crate::runner::stand_in::owner();
    fixture
        .call(
            &owner,
            "session.send",
            json!({"prompt":"seed","send_id":"personal-bind"}),
        )
        .await
        .unwrap();
    let mut record = fixture
        .runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let harness = "opencode2";
    let opaque = "own-store-actual-chat";
    let reference = crate::runner::route_session_ref(harness, opaque);
    record.harness = harness.into();
    record.session = opaque.into();
    record.launch.session_ref.clone_from(&reference);
    record.frozen.make_mut().insert(
        "provider_binds".into(),
        json!({"aft":{"harness":"opencode", "session":"actual-chat"}}),
    );
    fixture
        .runner
        .store
        .write(&reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1_000);
    let mut memory = catalog(1_000);
    memory["tools"] = json!([memory["tools"][0].clone()]);
    memory["tools"][0]["name"] = json!("ctx_note");
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("magic-context".into(), memory);
    let selections: Vec<Selection> = serde_json::from_value(json!([
        {"module_id": "aft", "allow": ["read"]}, {"module_id": "magic-context"}
    ]))
    .unwrap();
    let session = SessionHandle {
        id: SessionId(opaque.into()),
        native_id: NativeSessionId(opaque.into()),
        host: HostHandle {
            id: HostId("personal-app".into()),
            harness: HarnessIdentity::Opencode2,
        },
    };

    for restarted in [false, true] {
        if restarted {
            fixture.restart();
        }
        let persisted = fixture.runner.session(&reference).unwrap().unwrap();
        let bind = persisted.session_bind();
        let lane = Lane::freeze(
            provider.clone(),
            ledger.clone(),
            scope(),
            &selections,
            bind.clone(),
        )
        .await
        .unwrap();
        provider.opens.lock().unwrap().clear();
        for entry in &lane.entries {
            // These are the route used to dispatch, a fresh late-feed route, and the
            // fresh route used to withdraw when the dispatch route is no longer live.
            entry.open_route(session.clone()).await.unwrap();
            let late = Arc::new(RouteSource::opening(
                provider.clone(),
                &entry.module_id,
                opaque,
                Some(&bind),
                scope(),
            ));
            assert!(late.open(false).await.unwrap().is_some());
            entry.open_for(&session).await.unwrap().route.close().await;
        }
        let actual: Vec<_> = provider
            .opens
            .lock()
            .unwrap()
            .iter()
            .map(|(module, bind, _)| {
                let bind = bind.as_ref().unwrap();
                (module.clone(), bind.harness.clone(), bind.session.clone())
            })
            .collect();
        let expected = [
            (
                "aft".to_owned(),
                "opencode".to_owned(),
                "actual-chat".to_owned(),
            ),
            (
                "magic-context".to_owned(),
                "opencode2".to_owned(),
                opaque.to_owned(),
            ),
        ]
        .into_iter()
        .flat_map(|bind| std::iter::repeat_n(bind, 3))
        .collect::<Vec<_>>();
        assert_eq!(actual, expected, "restarted: {restarted}");
    }
}

/// A catalog read declares the hosted session's identity even before a tool runs.
#[tokio::test]
async fn a_catalog_read_binds_the_hosted_session() {
    let bind = SessionBind::new("pi", "ses_head");
    let (opened, _peer, body, _connection) = sdk::opened_with(|provider| async move {
        provider
            .open_catalog("aft", &bind.identity, &scope())
            .await
            .unwrap()
    })
    .await;
    assert_eq!(body["identity"]["harness"], "pi", "{body}");
    assert_eq!(body["identity"]["session"], "ses_head", "{body}");
    opened.route.close().await;
}

#[tokio::test]
async fn catalog_text_override_metadata_does_not_change_the_frozen_plan() {
    use crate::runner::plan::{self, PlanSpec};
    use cortexkit_role_tool_provider::catalog::{composition_digest, SystemTextAnswer};

    let fake = FakeAft::new(1000);
    let provider: Arc<dyn Provider> = fake.clone();
    let bind = SessionBind::new("pi", "ses_head");
    let scope = scope();
    let composition = json!({"providers":[{
        "provider":"aft", "tools":[{"name":"read", "capabilities":["code.read/v1"]}]
    }]});
    let request = json!({
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
        "tool_items":[{"provider":"aft","preset":"head","params":{}}],
        "system_text_items":[{"provider":"aft","preset":"head","params":{}}],
        "step_transform_items":[],
    });
    let spec = PlanSpec::decode(request.as_object().unwrap(), false, &[]).unwrap();
    let mut answer = catalog(1000);
    answer["tools"] = json!([answer["tools"][0].clone()]);
    answer["system_text"] = json!(SystemTextAnswer::new("item-digest", "preflight-digest")
        .with_text("Read before editing.")
        .with_tool_names(["read"]));
    fake.catalogs
        .lock()
        .unwrap()
        .insert("aft".into(), answer.clone());
    let baseline = plan::fetch(&spec, &provider, &bind.identity, &scope)
        .await
        .unwrap();

    answer["text_override"] = json!({"name":"shorter-text", "digest":"b".repeat(64)});
    fake.catalogs.lock().unwrap().insert("aft".into(), answer);
    let decoded = fetch_plan_catalog(
        &provider,
        "aft",
        &bind.identity,
        &scope,
        CatalogRequest::new(Default::default()),
    )
    .await
    .unwrap();
    assert_eq!(decoded.catalog.text_override.unwrap().name, "shorter-text");
    let admitted = plan::fetch(&spec, &provider, &bind.identity, &scope)
        .await
        .unwrap();

    assert_eq!(admitted.tools, baseline.tools);
    assert_eq!(admitted.tool_definitions, baseline.tool_definitions);
    assert_eq!(
        admitted.tool_definitions[0]["description"],
        "Owner tool read"
    );
    assert_eq!(admitted.system, baseline.system);
    assert_eq!(admitted.system.as_deref(), Some("Read before editing."));
    assert_eq!(admitted.tools_digest, baseline.tools_digest);
    assert_eq!(admitted.tool_catalogs[0].digest, "fake-aft");
    assert_eq!(json!(admitted.baseline), json!(baseline.baseline));
    assert!(fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|(_, body)| body["arguments"]["params"].get("text_override").is_none()));
}

#[tokio::test]
async fn plan_admission_catalog_binds_like_the_working_tool_route() {
    use crate::runner::plan::{self, PlanSpec};
    use cortexkit_role_tool_provider::catalog::composition_digest;

    let (_root, ledger) = freeze_ledger();
    let fake = FakeAft::new(1000);
    let mut answer = catalog(1000);
    answer["tools"] = json!([answer["tools"][0].clone()]);
    fake.catalogs.lock().unwrap().insert("aft".into(), answer);
    let composition = json!({"providers": [{
        "provider": "aft", "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]
    }]});
    let request = json!({
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
        "tool_items": [{"provider": "aft", "preset": "head", "params": {}}],
        "system_text_items": [],
        "step_transform_items": [],
    });
    let spec = PlanSpec::decode(request.as_object().unwrap(), false, &[]).unwrap();
    let bind = SessionBind::new("pi", "ses_head");
    let mut scope = scope();
    scope.project_id = Some("test-project".into());
    let provider: Arc<dyn Provider> = fake.clone();
    let admitted = plan::fetch(&spec, &provider, &bind.identity, &scope)
        .await
        .unwrap();
    let lane = Lane::freeze(provider, ledger, scope, &admitted.selections, bind)
        .await
        .unwrap();
    let session = SessionHandle {
        id: SessionId("ses_head".into()),
        native_id: NativeSessionId("ses_head".into()),
        host: HostHandle {
            id: HostId("pi".into()),
            harness: HarnessIdentity::Pi,
        },
    };
    let outcome = lane
        .execute(
            NoticeTarget::Runner(Arc::new(Recording::default())),
            session,
            "read",
            "call-1",
            json!({"filePath": "README.md"}),
        )
        .await;
    assert!(matches!(outcome, Outcome::Completed { .. }), "{outcome:?}");
    lane.close().await;

    let opens = fake.wire_opens.lock().unwrap();
    let [admission, freeze, working] = opens.as_slice() else {
        panic!("expected admission, lane freeze and tool dispatch routes: {opens:?}");
    };
    assert_eq!(working["identity"]["session"], "ses_head");
    assert_eq!(working["identity"]["harness"], "pi");
    for catalog in [admission, freeze] {
        for field in ["session", "harness", "project_root"] {
            assert_eq!(
                catalog["identity"].get(field),
                working["identity"].get(field),
                "catalog route bind identity differs in {field}"
            );
        }
        assert_eq!(catalog["identity"], working["identity"]);
        assert_eq!(catalog["scope"], working["scope"]);
        assert_eq!(
            catalog["consumer_capabilities"],
            working["consumer_capabilities"]
        );
    }
}

/// A sender that records any unexpected notice delivery.
#[derive(Default)]
struct Recording {
    sent: std::sync::Mutex<Vec<(String, ProviderNotice)>>,
}

#[async_trait]
impl NoticeSender for Recording {
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        self.sent
            .lock()
            .unwrap()
            .push((module_id.to_owned(), notice.clone()));
        true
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
    let bind = SessionBind::new("opencode2", "core-session");
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy], bind)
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

/// A request whose reply is lost may have run, so it is never sent again. Neither is one
/// refused `module_reloading` with no mark that the refusal is the daemon's: the provider
/// may have received it. A refusal the daemon marked as its own is sent once more, which
/// `tool_result_dispatch_uses_the_frozen_catalog_and_the_bind_that_received_the_call`
/// checks.
#[tokio::test]
async fn a_lost_reply_and_an_unproven_reloading_refusal_are_never_retried() {
    for (mode, expected) in [
        (
            6,
            Outcome::unknown_with_route_end(
                "provider_route_closed",
                json!({"cause": "transport"}),
                Some(subc_client_rs::consumer::RouteEndReason::ConnectionLost),
            ),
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
        let target = Arc::new(Recording::default());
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
            "the catalog route and the execution route"
        );
        lane.close().await;
    }
}

#[tokio::test]
async fn an_undecodable_reply_to_a_sent_tool_is_unknown() {
    io_watchdog(async {
        let (_root, provider, lane, session) = pushing_lane().await;
        provider.mode.store(8, Ordering::SeqCst);
        let answer = json!(
            lane.execute(
                NoticeTarget::Runner(Arc::new(Recording::default())),
                session,
                "bash",
                "bad-reply",
                json!({})
            )
            .await
        );
        assert_eq!(answer["outcome"], "outcome_unknown", "{answer}");
        assert_eq!(answer["detail"]["cause"], "undecodable_reply");
        assert_eq!(
            answer["message"],
            "this call may have run; check its effects before repeating it"
        );
    })
    .await;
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

/// Every notice kind is drained, even beyond the route's channel capacity. The next
/// call still uses that route, and none of its pushes reaches the session's sender.
#[tokio::test]
async fn pushed_notice_kinds_are_dropped_warn_once_and_leave_the_tool_route_answering() {
    const WARNING: &str =
        "a provider push was dropped: this build takes such notices only as session.send";
    for kind in ["bash_completed", "bash_long_running", "bash_pattern_match"] {
        let log = test_log::Log::default();
        let _capture = log.enter();
        let (_root, provider, lane, session) = pushing_lane().await;
        *provider.push_kind.lock().unwrap() = kind;
        provider.push_count.store(512, Ordering::SeqCst);
        let target = Arc::new(Recording::default());
        tokio::time::timeout(Duration::from_secs(5), async {
            run_bash(&lane, &target, &session, "before-push", "one").await;
            while log.events(WARNING).is_empty() {
                tokio::task::yield_now().await;
            }
            run_bash(&lane, &target, &session, "after-push", "two").await;
            lane.close().await;
        })
        .await
        .unwrap_or_else(|_| panic!("{kind} blocked its tool route"));
        assert!(
            target.sent.lock().unwrap().is_empty(),
            "{kind} became a notice"
        );
        let warnings = log.events(WARNING);
        assert_eq!(warnings.len(), 1, "{kind}: {warnings:?}");
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["provider"], "aft");
        assert_eq!(warnings[0]["frame_kind"], kind);
        let opens = provider.opens.lock().unwrap();
        let [_catalog, working] = opens.as_slice() else {
            panic!("{kind} replaced the tool route: {opens:?}");
        };
        assert_eq!(working.1.as_ref().unwrap().session, "core-session");
        assert!(!provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash_ack_completions"));
    }
}

/// Repeated pushes do not become repeated notices or warnings within a lane.
#[tokio::test]
async fn repeated_pushes_are_dropped_without_repeating_the_route_warning() {
    let log = test_log::Log::default();
    let _capture = log.enter();
    let (_root, _provider, lane, session) = pushing_lane().await;
    let target = Arc::new(Recording::default());
    for call in ["call-1", "call-2", "call-3"] {
        run_bash(&lane, &target, &session, call, "same").await;
    }
    lane.close().await;
    assert!(target.sent.lock().unwrap().is_empty());
    assert_eq!(
        log.events(
            "a provider push was dropped: this build takes such notices only as session.send"
        )
        .len(),
        1
    );
}
