use super::*;
use std::sync::atomic::{AtomicU8, Ordering};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

pub(crate) struct FakeAft {
    pub mode: Arc<AtomicU8>,
    pub requests: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    pub budget_ms: u64,
    pub opens: std::sync::Mutex<Vec<(Option<String>, crate::management::SessionScope)>>,
}
impl FakeAft {
    pub fn new(budget_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            mode: Arc::new(AtomicU8::new(0)),
            requests: Arc::new(std::sync::Mutex::new(vec![])),
            budget_ms,
            opens: std::sync::Mutex::new(vec![]),
        })
    }
}
pub(crate) fn catalog(budget_ms: u64) -> Value {
    let tools: Vec<_> = ["read", "edit", "write", "bash", "apply_patch", "outline"].into_iter().map(|name| {
        let props = if name == "bash" { json!({"command":{"type":"string"},"description":{"type":"string"}}) } else { json!({"filePath":{"type":"string"}}) };
        json!({"name":name,"description":format!("AFT OWNER {name}"),"semantics":1,"schema_digest":"a".repeat(64),"capabilities":[],
            "input_schema":{"type":"object","properties":props,"additionalProperties":false},
            "reply":{"max_ms":budget_ms}})
    }).collect();
    json!({"generation":"fake-aft","catalog_digest":"fake-aft","tools":tools})
}
#[async_trait]
impl Provider for FakeAft {
    async fn open(
        &self,
        session: Option<&str>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        self.opens
            .lock()
            .unwrap()
            .push((session.map(str::to_owned), scope.clone()));
        if self.mode.load(Ordering::SeqCst) == 1 {
            return Err(Outcome::unavailable());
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
                    (FrameType::Response, catalog(budget))
                } else if body["preset"] != "head" {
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

#[test]
fn missing_scope_never_falls_back_to_bare_carrier() {
    let identity = ConsumerIdentity {
        module_id: crate::MODULE_ID.into(),
        launch_nonce: "test".into(),
    };
    let result = subc_route::open_body(
        std::path::Path::new("/project"),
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
    assert_eq!(body["identity"]["session"], "ses_host");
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
