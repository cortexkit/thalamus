use super::*;
use std::sync::atomic::{AtomicU8, Ordering};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

type OpenErrors = std::collections::HashMap<String, std::collections::VecDeque<Option<Outcome>>>;

pub(crate) struct FakeAft {
    pub mode: Arc<AtomicU8>,
    pub requests: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    pub budget_ms: u64,
    pub opens: std::sync::Mutex<Vec<(Option<String>, crate::management::SessionScope)>>,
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
        session: Option<&str>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        self.targets.lock().unwrap().push(module_id.into());
        self.opens
            .lock()
            .unwrap()
            .push((session.map(str::to_owned), scope.clone()));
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
        let session = session.unwrap_or("").to_owned();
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
    vec![serde_json::from_value(json!({"capabilities":["code.read/v1","code.edit/v1","shell.exec/v1","code.outline/v1"],"preset":"head","allow":"all"})).unwrap()]
}

#[test]
fn missing_scope_never_falls_back_to_bare_carrier() {
    let identity = ConsumerIdentity {
        module_id: crate::MODULE_ID.into(),
        launch_nonce: "test".into(),
    };
    let result = subc_route::open_body(
        std::path::Path::new("/project"),
        "aft",
        Some("ses_host"),
        None,
        identity,
    );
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
        std::path::Path::new("/project"),
        "different-provider",
        Some("ses_host"),
        Some(&scope()),
        identity,
    )
    .unwrap();
    assert_eq!(
        body["scope"],
        json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"agent-scope","scope_epoch":9})
    );
    assert_eq!(body["identity"]["harness"], "opencode");
    assert_eq!(body["target"]["module_id"], "different-provider");
    assert_eq!(body["identity"]["session"], "ses_host");
    assert!(!body["identity"]
        .as_object()
        .unwrap()
        .contains_key("attributes"));
    assert_eq!(body["consumer_identity"]["module_id"], crate::MODULE_ID);
}

#[tokio::test]
async fn correlated_drain_frames_settle_every_held_request() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut owner, _) = listener.accept().await.unwrap();
    let opened = subc_route::start(stream, 7, 1);
    let route = opened.route.clone();
    let first = tokio::spawn(async move {
        route
            .request(json!({"name":"bash"}), Duration::from_secs(2))
            .await
    });
    let route = opened.route.clone();
    let second = tokio::spawn(async move {
        route
            .request(json!({"name":"bash"}), Duration::from_secs(2))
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
    let outcomes = tokio::time::timeout(Duration::from_millis(500), async {
        vec![first.await.unwrap(), second.await.unwrap()]
    })
    .await
    .expect("drain dropped a held terminal outcome");
    for code in ["cancelled", "outcome_unknown_module_draining"] {
        assert!(outcomes.iter().any(|o| matches!(o, Err(Outcome::ProviderError { code: c, detail, .. }) if c == code && detail == &json!({"retryable":false}))), "missing typed drain outcome {code}: {outcomes:?}");
    }
    opened.route.close().await;
}

#[tokio::test]
async fn dropping_execution_sends_cancel_with_original_correlation() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut owner, _) = listener.accept().await.unwrap();
    let opened = subc_route::start(stream, 7, 1);
    let route = opened.route.clone();
    let held = tokio::spawn(async move {
        route
            .request(json!({"name":"bash"}), Duration::from_secs(10))
            .await
    });
    let request = read_frame(&mut owner).await.unwrap().unwrap();
    held.abort();
    let _ = held.await;
    let cancel = tokio::time::timeout(Duration::from_millis(500), read_frame(&mut owner))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(cancel.header.ty, FrameType::Cancel);
    assert_eq!(cancel.header.corr, request.header.corr);
    opened.route.close().await;
}

#[tokio::test]
async fn completion_push_during_bind_is_not_lost() {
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
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(500), opened.pushes.recv())
            .await
            .unwrap(),
        Some(notice)
    );
    opened.route.close().await;
}

#[tokio::test]
async fn daemon_route_close_settles_held_call_without_waiting_for_deadline() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut owner, _) = listener.accept().await.unwrap();
    let opened = subc_route::start(stream, 7, 1);
    let route = opened.route.clone();
    let held = tokio::spawn(async move {
        route
            .request(json!({"name":"bash"}), Duration::from_secs(10))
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
        tokio::time::timeout(Duration::from_millis(500), held)
            .await
            .unwrap()
            .unwrap(),
        Err(Outcome::OutcomeUnknown {
            code: "module_removed".into()
        })
    );
    assert!(opened.route.is_closed());
}

fn freeze_ledger() -> (tempfile::TempDir, SharedLedger) {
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

#[tokio::test]
async fn native_allow_filter_drops_unknown_and_out_of_capability_names() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policy = serde_json::from_value(
        json!({"capabilities":["code.read/v1","code.edit/v1"],"allow":["read","bash","missing"]}),
    )
    .unwrap();
    let lane = Lane::freeze(provider, ledger, scope(), &[policy])
        .await
        .unwrap();
    assert_eq!(
        lane.catalog()["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["read"],
        "allow/capability filter widened registration"
    );
    assert_eq!(lane.catalog()["tools"][0]["module_id"], "aft");
    assert_eq!(
        serde_json::to_value(lane.registrations()).unwrap(),
        json!([{"module_id":"aft","preset":null,"names":["read"],"dropped":["bash","missing"]}])
    );
}

#[tokio::test]
async fn native_catalog_preserves_params_and_preset_and_omits_default_preset() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policies: Vec<Selection> = serde_json::from_value(json!([
        {"capabilities":["code.read/v1"],"preset":"worker","params":{"confine":"root","remote_exec":false},"allow":"all"},
        {"capabilities":["code.edit/v1"]}
    ])).unwrap();
    Lane::freeze(provider.clone(), ledger, scope(), &policies)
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
async fn native_discovery_resolves_tags_from_each_entry_preset_and_caches_equal_requests() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let mut default = catalog(1000);
    default["tools"] = json!([]);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("aft".into(), default);
    let mut worker = catalog(1000);
    worker["tools"] = json!([worker["tools"][0].clone()]);
    worker["tools"][0]["name"] = json!("ask");
    worker["tools"][0]["capabilities"] = json!(["helper.ask/v1"]);
    provider
        .preset_catalogs
        .lock()
        .unwrap()
        .insert(("aft".into(), "worker".into()), worker);
    let policies: Vec<Selection> = serde_json::from_value(json!([
        {"capabilities":["helper.ask/v1"],"preset":"worker","params":{"scope":"project"},"allow":["ask"]},
        {"capabilities":["helper.ask/v1"],"preset":"worker","params":{"scope":"project"},"allow":["missing"]}
    ])).unwrap();
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &policies)
        .await
        .expect("worker-only capability was not discovered");
    assert_eq!(lane.registrations()[0].names, ["ask"]);
    assert!(lane.registrations()[1].names.is_empty());
    assert_eq!(lane.registrations()[1].dropped, ["missing"]);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        1,
        "equal catalog selections were fetched twice"
    );
    assert_eq!(
        requests[0].1["arguments"],
        json!({"preset":"worker","params":{"scope":"project"}})
    );
}

#[tokio::test]
async fn native_unserved_capability_refuses_without_fetching_selected_catalog() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let policy = serde_json::from_value(json!({"capabilities":["unknown/v1"]})).unwrap();
    let error = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .err()
        .expect("unserved capability accepted");
    assert_eq!(
        error.refusal,
        OpenSessionError::CapabilityUnserved {
            capability: "unknown/v1".into()
        }
    );
    assert_eq!(provider.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn native_all_excludes_untagged_tools_and_zero_tools_is_not_an_error() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    let mut catalog = catalog(1000);
    catalog["tools"][0]["capabilities"] = json!([]);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("aft".into(), catalog);
    let policy = serde_json::from_value(
        json!({"capabilities":["code.edit/v1","shell.exec/v1","code.outline/v1"]}),
    )
    .unwrap();
    let lane = Lane::freeze(provider.clone(), ledger.clone(), scope(), &[policy])
        .await
        .unwrap();
    assert_eq!(lane.catalog()["tools"].as_array().unwrap().len(), 5);
    let policy =
        serde_json::from_value(json!({"capabilities":["code.edit/v1"],"allow":["missing"]}))
            .unwrap();
    let lane = Lane::freeze(provider, ledger, scope(), &[policy])
        .await
        .unwrap();
    assert!(lane.is_empty());
    assert_eq!(lane.registrations()[0].dropped, ["missing"]);
}

#[tokio::test]
async fn native_discovery_accepts_result_envelopes_from_other_tool_providers() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .modules
        .lock()
        .unwrap()
        .push("events-provider".into());
    provider.catalogs.lock().unwrap().insert(
        "events-provider".into(),
        json!({"result":{"generation":"empty","catalog_digest":"empty","tools":[]}}),
    );
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .unwrap();
    assert_eq!(lane.registrations()[0].names, ["read"]);
    assert_eq!(provider.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn native_ambiguity_spanning_entries_and_collisions_refuse() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider.modules.lock().unwrap().push("repository".into());
    let read = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    let error = Lane::freeze(provider.clone(), ledger.clone(), scope(), &[read])
        .await
        .err()
        .unwrap();
    assert_eq!(
        error.refusal,
        OpenSessionError::CapabilityAmbiguous {
            capability: "code.read/v1".into(),
            module_ids: vec!["aft".into(), "repository".into()]
        }
    );
    let mut second = catalog(1000);
    second["tools"] = json!([second["tools"][0].clone()]);
    second["tools"][0]["capabilities"] = json!(["repository.read/v1"]);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("repository".into(), second);
    let spans =
        serde_json::from_value(json!({"capabilities":["code.read/v1","repository.read/v1"]}))
            .unwrap();
    assert_eq!(
        Lane::freeze(provider.clone(), ledger.clone(), scope(), &[spans])
            .await
            .err()
            .unwrap()
            .refusal,
        OpenSessionError::EntrySpansProviders {
            module_ids: vec!["aft".into(), "repository".into()]
        }
    );
    let entries: Vec<Selection> = serde_json::from_value(
        json!([{ "capabilities":["code.read/v1"] },{ "capabilities":["repository.read/v1"] }]),
    )
    .unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &entries)
            .await
            .err()
            .unwrap()
            .refusal,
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
async fn native_discovery_skips_scope_denied_provider_without_ambiguity() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    for module_id in ["restricted-z", "restricted-a", "restricted-z"] {
        provider.modules.lock().unwrap().push(module_id.into());
        provider
            .open_errors
            .lock()
            .unwrap()
            .insert(module_id.into(), [Some(scope_denied())].into());
    }
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .expect("scope-denied discovery became fatal");
    assert_eq!(lane.unreachable(), ["restricted-a", "restricted-z"]);
    assert_eq!(lane.registrations()[0].module_id, "aft");
    assert_eq!(lane.registrations()[0].names, ["read"]);
    assert_eq!(provider.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn native_discovery_never_opens_its_own_tool_provider() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .modules
        .lock()
        .unwrap()
        .push(crate::MODULE_ID.into());
    provider
        .open_errors
        .lock()
        .unwrap()
        .insert(crate::MODULE_ID.into(), [Some(scope_denied())].into());
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .unwrap();
    assert!(
        lane.unreachable().is_empty(),
        "self was attempted as a discovery target"
    );
    assert_eq!(*provider.targets.lock().unwrap(), ["aft"]);
}

#[tokio::test]
async fn native_discovery_with_only_scope_denied_provider_is_unserved() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .open_errors
        .lock()
        .unwrap()
        .insert("aft".into(), [Some(scope_denied())].into());
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    let error = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .err()
        .unwrap();
    assert_eq!(
        error.reply(),
        json!({"ok":false,"error":"capability_unserved","capability":"code.read/v1","unreachable":["aft"]})
    );
    assert!(provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn native_discovery_other_route_and_catalog_failures_remain_fatal() {
    for outcome in [
        Outcome::unavailable_for("restricted"),
        Outcome::ProviderError {
            code: "scope_owner_mismatch".into(),
            message: "wrong scope owner".into(),
            detail: Value::Null,
        },
    ] {
        let (_root, ledger) = freeze_ledger();
        let provider = FakeAft::new(1000);
        provider.modules.lock().unwrap().push("restricted".into());
        provider
            .open_errors
            .lock()
            .unwrap()
            .insert("restricted".into(), [Some(outcome)].into());
        let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
        let error = Lane::freeze(provider, ledger, scope(), &[policy])
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.refusal,
            OpenSessionError::NativeCatalogUnavailable {
                module_id: "restricted".into()
            }
        );
        assert!(error.unreachable.is_empty());
    }
    for code in ["scope_not_carrier", "invalid_request"] {
        let (_root, ledger) = freeze_ledger();
        let provider = FakeAft::new(1000);
        provider.catalog_errors.lock().unwrap().insert(
            "aft".into(),
            json!({"code":code,"message":"catalog failed"}),
        );
        let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
        let error = Lane::freeze(provider, ledger, scope(), &[policy])
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.refusal,
            OpenSessionError::NativeCatalogUnavailable {
                module_id: "aft".into()
            }
        );
        assert!(error.unreachable.is_empty());
    }
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("aft".into(), json!({"tools":"malformed"}));
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &[policy])
            .await
            .err()
            .unwrap()
            .refusal,
        OpenSessionError::NativeCatalogUnavailable {
            module_id: "aft".into()
        }
    );
}

#[tokio::test]
async fn native_selected_catalog_reuses_successful_discovery_catalog() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    provider
        .open_errors
        .lock()
        .unwrap()
        .insert("aft".into(), [None, Some(scope_denied())].into());
    let policy = serde_json::from_value(json!({"capabilities":["code.read/v1"]})).unwrap();
    // Discovery and selection use the same request, so selection must consume the cached
    // catalog rather than opening a second route that could disagree about reachability.
    let lane = Lane::freeze(provider.clone(), ledger, scope(), &[policy])
        .await
        .expect("the selected catalog was fetched twice");
    assert_eq!(lane.registrations()[0].names, ["read"]);
    assert_eq!(provider.opens.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn native_named_module_selection_registers_that_module_even_when_a_tag_is_shared() {
    let (_root, ledger) = freeze_ledger();
    let provider = FakeAft::new(1000);
    // `repository` serves the same `code.read/v1` tag as `aft`, which makes capability
    // discovery ambiguous. Naming the module must bypass discovery entirely.
    provider.modules.lock().unwrap().push("repository".into());
    let mut repository = catalog(1000);
    repository["tools"] = json!([repository["tools"][0].clone()]);
    repository["tools"][0]["name"] = json!("repo_read");
    provider
        .catalogs
        .lock()
        .unwrap()
        .insert("repository".into(), repository);
    let named: Selection = serde_json::from_value(
        json!({"capabilities":[],"module_id":"repository","preset":"worker","params":{"scope":"read"}}),
    )
    .unwrap();
    let lane = Lane::freeze(provider.clone(), ledger.clone(), scope(), &[named])
        .await
        .expect("a named module was resolved through discovery");
    assert_eq!(
        serde_json::to_value(lane.registrations()).unwrap(),
        json!([{"module_id":"repository","preset":"worker","names":["repo_read"],"dropped":[]}])
    );
    assert_eq!(*provider.targets.lock().unwrap(), ["repository"]);
    // A failed fetch of the named module never falls back to discovery.
    provider.mode.store(1, Ordering::SeqCst);
    let named: Selection =
        serde_json::from_value(json!({"capabilities":[],"module_id":"aft"})).unwrap();
    assert_eq!(
        Lane::freeze(provider, ledger, scope(), &[named])
            .await
            .err()
            .unwrap()
            .refusal,
        OpenSessionError::NativeCatalogUnavailable {
            module_id: "aft".into()
        }
    );
}
