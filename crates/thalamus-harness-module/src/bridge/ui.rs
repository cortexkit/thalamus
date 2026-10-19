//! Launch-authenticated NDJSON push. Receipts use a separate HTTP request so a
//! slow or disconnected reader cannot hold the hook handler or step capacity.
use super::*;
use crate::mc_ui::{self, Ack, Binding, Call, Push};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use thalamus_harness::mc_ui::{RelayCode, Target, UiError};

fn full(status: StatusCode, value: Value) -> Response<ResponseBody> {
    response(status, value).map(BodyExt::boxed)
}
fn error(error: UiError) -> Response<ResponseBody> {
    crate::logging::ui_failure(&error);
    full(StatusCode::BAD_REQUEST, json!({"error":error}))
}

fn admitted(launch: &Mutex<LaunchState>) -> Result<Arc<mc_ui::Session>, UiError> {
    let mut launch = launch
        .lock()
        .map_err(|_| UiError::relay(RelayCode::ProviderUnavailable, "launch unavailable"))?;
    let workers = launch
        .ui_workers
        .clone()
        .ok_or_else(|| UiError::relay(RelayCode::UnsupportedUiCapability, "MC UI disabled"))?;
    if !launch.active || !launch.recorded {
        return Err(UiError::relay(
            RelayCode::NotAdmitted,
            "UI session not admitted",
        ));
    }
    if let Some(session) = &launch.ui {
        return Ok(session.clone());
    }
    let (scope, root, harness) = launch
        .ui_binding
        .clone()
        .ok_or_else(|| UiError::relay(RelayCode::ScopeMissing, "UI scope missing"))?;
    let native = launch
        .session
        .clone()
        .ok_or_else(|| UiError::relay(RelayCode::SessionGone, "native session missing"))?;
    let route = launch
        .ui_route
        .clone()
        .ok_or_else(|| UiError::relay(RelayCode::ProviderUnavailable, "scoped relay missing"))?;
    let binding = Binding {
        target: Target {
            session: native,
            scope_epoch: scope.epoch,
            project_generation: 1,
            lineage_generation: 1,
        },
        scope,
        root,
        harness,
    };
    let session = mc_ui::Session::new(binding, route, workers);
    launch.ui = Some(session.clone());
    Ok(session)
}

pub(super) async fn exchange(
    launch: &Arc<Mutex<LaunchState>>,
    request: Request<&mut upload::Upload>,
) -> Response<ResponseBody> {
    if !launch.lock().ok().is_some_and(|l| l.ui_workers.is_some()) {
        return full(StatusCode::NOT_FOUND, json!({"error":"unknown_route"}));
    }
    if request.uri().query().is_some() {
        return error(UiError::relay(
            RelayCode::InvalidArguments,
            "UI credentials and cursors never belong in URLs",
        ));
    }
    let session = match admitted(launch) {
        Ok(s) => s,
        Err(e) => return error(e),
    };
    let header = request
        .headers()
        .get("X-Thalamus-Session")
        .and_then(|h| h.to_str().ok());
    if header != Some(&session.binding.target.session) {
        return error(UiError::relay(
            RelayCode::NotAdmitted,
            "UI session not admitted",
        ));
    }
    if request.uri().path() == "/bridge/v2/ui/binding" && request.method() == "GET" {
        return full(
            StatusCode::OK,
            json!({
                "harness": session.binding.harness,
                "project_root": session.binding.root,
                "target": session.binding.target,
            }),
        );
    }
    if request.uri().path() == "/bridge/v2/ui/events" && request.method() == "GET" {
        let cursor = request
            .headers()
            .get("X-UI-After-Sequence")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.parse::<u64>().ok());
        let Some(cursor) = cursor else {
            return error(UiError::relay(
                RelayCode::InvalidArguments,
                "resume cursor required",
            ));
        };
        if !session
            .workers
            .outbox
            .cursor(&session.binding.key())
            .is_ok_and(|durable| cursor <= durable)
        {
            return error(UiError::relay(
                RelayCode::InvalidArguments,
                "resume cursor ahead of module",
            ));
        }
        // Event streams have no collected request body on their success path.
        drop(request.into_body().take());
        return open_stream(session);
    }
    if request.method() != "POST"
        || request
            .headers()
            .get("Content-Type")
            .and_then(|s| s.to_str().ok())
            != Some("application/json")
    {
        return error(UiError::relay(
            RelayCode::InvalidArguments,
            "JSON POST required",
        ));
    }
    let path = request.uri().path().to_owned();
    let started = crate::now().0;
    let body = match tokio::time::timeout(
        Duration::from_secs(1),
        Limited::new(request.into_body().take(), mc_ui::MAX_BYTES).collect(),
    )
    .await
    {
        Ok(Ok(b)) => b.to_bytes(),
        _ => return error(UiError::relay(RelayCode::InvalidArguments, "UI body limit")),
    };
    match path.as_str() {
        "/bridge/v2/ui/request" => {
            let mut call: Call = match serde_json::from_slice(&body) {
                Ok(c) => c,
                Err(_) => {
                    return error(UiError::relay(
                        RelayCode::InvalidArguments,
                        "invalid UI call",
                    ))
                }
            };
            let budget = if call.request.operation == thalamus_harness::mc_ui::Operation::JobCancel
            {
                2000
            } else {
                5000
            };
            call.request.deadline_ms = call.request.deadline_ms.min(started.saturating_add(budget));
            match session.request(call, crate::now().0).await {
                Ok(reply) => full(StatusCode::OK, json!(reply)),
                Err(e) => error(e),
            }
        }
        "/bridge/v2/ui/ack" => {
            let ack: Ack = match serde_json::from_slice(&body) {
                Ok(a) => a,
                Err(_) => {
                    return error(UiError::relay(
                        RelayCode::InvalidArguments,
                        "native receipt required",
                    ))
                }
            };
            match session.acknowledge(&ack) {
                Ok(()) => full(StatusCode::OK, json!({"acknowledged":ack.event_id})),
                Err(e) => error(e),
            }
        }
        _ => full(StatusCode::NOT_FOUND, json!({"error":"unknown_route"})),
    }
}

struct StreamBody {
    rx: mpsc::Receiver<Bytes>,
    session: Arc<mc_ui::Session>,
    generation: u64,
}
impl hyper::body::Body for StreamBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        if *self.session.connection.borrow() != self.generation || *self.session.closed.borrow() {
            return Poll::Ready(None);
        }
        self.rx
            .poll_recv(cx)
            .map(|data| data.map(|bytes| Ok(hyper::body::Frame::data(bytes))))
    }
}

fn line(push: &Push) -> Result<Bytes, UiError> {
    if let Push::Error(error) = push {
        crate::logging::ui_failure(error);
    }
    let mut bytes = serde_json::to_vec(push)
        .map_err(|_| UiError::relay(RelayCode::MalformedReply, "invalid event"))?;
    bytes.push(b'\n');
    if bytes.len() > mc_ui::MAX_BYTES {
        return Err(UiError::relay(
            RelayCode::MalformedReply,
            "UI event line exceeds 1 MiB",
        ));
    }
    Ok(Bytes::from(bytes))
}

fn open_stream(session: Arc<mc_ui::Session>) -> Response<ResponseBody> {
    let Ok(permit) = session.workers.streams.clone().try_acquire_owned() else {
        return error(UiError::relay(
            RelayCode::CapacityExceeded,
            "UI stream capacity exhausted",
        ));
    };
    session
        .connection
        .send_modify(|generation| *generation += 1);
    let generation = *session.connection.borrow();
    let (tx, rx) = mpsc::channel(16);
    // The initial heartbeat starts the HTTP stream without waiting for Magic
    // Context or a model job.
    tx.try_send(line(&Push::Heartbeat).expect("small heartbeat"))
        .expect("empty stream");
    tokio::spawn(pump(session.clone(), generation, tx, permit));
    Response::builder()
        .header("Content-Type", "application/x-ndjson")
        .header("Cache-Control", "no-store")
        .body(
            StreamBody {
                rx,
                session,
                generation,
            }
            .boxed(),
        )
        .expect("fixed streaming headers")
}

async fn pump(
    session: Arc<mc_ui::Session>,
    generation: u64,
    tx: mpsc::Sender<Bytes>,
    _permit: tokio::sync::OwnedSemaphorePermit,
) {
    let mut replaced = session.connection.subscribe();
    let mut closed = session.closed.subscribe();
    let mut heartbeat = tokio::time::interval(mc_ui::push::HEARTBEAT);
    heartbeat.tick().await;
    let mut offered_sequence = 0;
    let mut next: Pin<
        Box<dyn std::future::Future<Output = Result<Vec<Push>, UiError>> + Send + '_>,
    > = Box::pin(session.restore());
    loop {
        if *replaced.borrow() != generation || *closed.borrow() {
            return;
        }
        let batch = tokio::select! {
            biased;
            _ = tx.closed() => return,
            _ = replaced.changed() => return,
            _ = closed.changed() => return,
            _ = heartbeat.tick() => vec![Push::Heartbeat],
            batch = &mut next => {
                match batch {
                    Ok(batch) => { next = Box::pin(session.subscribe()); batch },
                    Err(error) => { let _ = tx.try_send(line(&Push::Error(error)).unwrap_or_default()); return; }
                }
            }
        };
        for push in batch {
            if let Push::Event(event) = &push {
                if event.sequence <= offered_sequence {
                    continue;
                }
                offered_sequence = event.sequence;
            }
            let bytes = match line(&push) {
                Ok(bytes) => bytes,
                Err(error) => {
                    let _ = tx.try_send(line(&Push::Error(error)).expect("small error"));
                    return;
                }
            };
            tokio::select! {
                biased;
                _ = replaced.changed() => return,
                _ = closed.changed() => return,
                result = tokio::time::timeout(mc_ui::push::SETUP, tx.send(bytes)) => if !matches!(result, Ok(Ok(()))) { return; },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mc_ui::tests::{call, event, fixture};

    #[tokio::test]
    async fn binding_bootstrap_is_authenticated_and_tracks_the_admitted_target() {
        let f = fixture();
        let bridge = Bridge::with_ui_workers_for_tests(
            Arc::new(Health::default()),
            f.routes.clone(),
            Some(f.session.workers.clone()),
        )
        .unwrap();
        let launch = bridge.launch().unwrap();
        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build_http::<Full<Bytes>>();
        let get = |token: &str| {
            Request::builder()
                .uri(format!("{}/bridge/v2/ui/binding", bridge.url))
                .header("Authorization", format!("Bearer {token}"))
                .header("X-Thalamus-Session", "session-1")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        assert_eq!(
            client.request(get("wrong")).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        let response = client.request(get(&launch.token)).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "not_admitted"
        );
        {
            let mut state = launch.state.lock().unwrap();
            state.recorded = true;
            state.session = Some("session-1".into());
            state.ui = Some(f.session.clone());
            state.ui_binding = Some((
                f.session.binding.scope.clone(),
                f.session.binding.root.clone(),
                f.session.binding.harness.clone(),
            ));
        }
        launch.ui_route(f.route.clone());
        let body = client
            .request(get(&launch.token))
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let binding: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            binding,
            json!({"harness":"opencode", "project_root":"/admitted/project", "target": f.session.binding.target})
        );
        let mut read = call(
            &f.session,
            thalamus_harness::mc_ui::Operation::ReadStatus,
            "bootstrap",
        );
        read.request.target = serde_json::from_value(binding["target"].clone()).unwrap();
        read.request.deadline_ms = crate::now().0 + 5000;
        let request = Request::builder()
            .method("POST")
            .uri(format!("{}/bridge/v2/ui/request", bridge.url))
            .header("Authorization", format!("Bearer {}", launch.token))
            .header("X-Thalamus-Session", "session-1")
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(&read).unwrap())))
            .unwrap();
        assert_eq!(
            client.request(request).await.unwrap().status(),
            StatusCode::OK
        );
        let mut scope = f.session.binding.scope.clone();
        scope.epoch += 1;
        launch.ui_scope(
            Some(scope.clone()),
            f.session.binding.root.clone(),
            "opencode".into(),
        );
        launch.ui_route(bridge.ui_route_session(
            Some(scope.clone()),
            f.session.binding.root.clone(),
            "opencode".into(),
        ));
        let body = client
            .request(get(&launch.token))
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let rebound: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(rebound["target"]["scope_epoch"], 8);
        assert_ne!(rebound["target"], binding["target"]);
        let mut refreshed = call(
            &f.session,
            thalamus_harness::mc_ui::Operation::ReadStatus,
            "rebound",
        );
        refreshed.request.target = serde_json::from_value(rebound["target"].clone()).unwrap();
        refreshed.request.deadline_ms = crate::now().0 + 5000;
        let response = Request::builder()
            .method("POST")
            .uri(format!("{}/bridge/v2/ui/request", bridge.url))
            .header("Authorization", format!("Bearer {}", launch.token))
            .header("X-Thalamus-Session", "session-1")
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(
                serde_json::to_vec(&refreshed).unwrap(),
            )))
            .unwrap();
        assert_eq!(
            client.request(response).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(*f.fake.scopes.lock().unwrap(), [7, 8]);
        bridge.revoke(&launch);
    }

    #[tokio::test]
    async fn oversized_event_line_is_refused_not_truncated_or_presented() {
        let f = fixture();
        let mut event = event(&f.session, 1);
        event.text = "x".repeat(mc_ui::MAX_BYTES);
        assert!(
            line(&Push::Event(event)).is_err(),
            "oversized UI line accepted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn new_stream_replaces_old_and_heartbeats_without_acknowledging_receipt() {
        let f = fixture();
        let event = event(&f.session, 1);
        f.session
            .workers
            .outbox
            .spool(&f.session.binding.key(), &[event], false)
            .unwrap();
        let mut first = open_stream(f.session.clone()).into_body();
        assert!(first
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .ends_with(b"\n"));
        let mut second = open_stream(f.session.clone()).into_body();
        assert!(
            first.frame().await.is_none(),
            "replaced UI stream still delivers"
        );
        second.frame().await.unwrap().unwrap();
        let shown = second.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(matches!(
            serde_json::from_slice::<Push>(&shown).unwrap(),
            Push::Event(_)
        ));
        assert_eq!(
            f.session
                .workers
                .outbox
                .pending(&f.session.binding.key())
                .unwrap()
                .len(),
            1,
            "socket receipt acknowledged presentation"
        );
        tokio::time::advance(mc_ui::push::HEARTBEAT).await;
        let heartbeat = second.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            serde_json::from_slice::<Push>(&heartbeat).unwrap(),
            Push::Heartbeat
        );
        drop(second);
        assert_eq!(
            f.fake.mc.job_count(),
            0,
            "disconnect created a terminal job outcome"
        );
    }

    #[tokio::test]
    async fn authenticated_http_ui_requires_admitted_launch_and_never_acks_on_read() {
        let f = fixture();
        let bridge = Bridge::with_ui_workers_for_tests(
            Arc::new(Health::default()),
            f.routes.clone(),
            Some(f.session.workers.clone()),
        )
        .unwrap();
        let launch = bridge.launch().unwrap();
        {
            let mut l = launch.state.lock().unwrap();
            l.recorded = true;
            l.session = Some("session-1".into());
            l.ui = Some(f.session.clone());
        }
        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build_http::<Full<Bytes>>();
        let get = |token: &str, session: &str| {
            Request::builder()
                .uri(format!("{}/bridge/v2/ui/events", bridge.url))
                .header("Authorization", format!("Bearer {token}"))
                .header("X-Thalamus-Session", session)
                .header("X-UI-After-Sequence", "0")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        assert_eq!(
            client
                .request(get("wrong", "session-1"))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .request(get(&launch.token, "other"))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert!(
            f.fake.requests.lock().unwrap().is_empty(),
            "invalid stream opened MC subscription"
        );
        f.session
            .workers
            .outbox
            .spool(&f.session.binding.key(), &[event(&f.session, 1)], false)
            .unwrap();
        let mut response = client
            .request(get(&launch.token, "session-1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.body_mut().frame().await.unwrap().unwrap();
        assert_eq!(
            f.session
                .workers
                .outbox
                .pending(&f.session.binding.key())
                .unwrap()
                .len(),
            1,
            "socket receipt acknowledged presentation"
        );
        let ack = Ack {
            event_id: "event-1".into(),
            sequence: 1,
            disposition: mc_ui::Disposition::Persisted,
        };
        let request = Request::builder()
            .method("POST")
            .uri(format!("{}/bridge/v2/ui/ack", bridge.url))
            .header("Authorization", format!("Bearer {}", launch.token))
            .header("X-Thalamus-Session", "session-1")
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(&ack).unwrap())))
            .unwrap();
        assert_eq!(
            client.request(request).await.unwrap().status(),
            StatusCode::OK
        );
        assert!(f
            .session
            .workers
            .outbox
            .pending(&f.session.binding.key())
            .unwrap()
            .is_empty());
        drop(response);
        bridge.revoke(&launch);
    }

    #[tokio::test]
    async fn disabled_ui_has_no_endpoints_or_subscriptions() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build_http::<Full<Bytes>>();
        for path in ["binding", "request", "events", "ack"] {
            let request = Request::builder()
                .uri(format!("{}/bridge/v2/ui/{path}", bridge.url))
                .header("Authorization", format!("Bearer {}", launch.token))
                .body(Full::new(Bytes::new()))
                .unwrap();
            assert_eq!(
                client.request(request).await.unwrap().status(),
                StatusCode::NOT_FOUND,
                "disabled UI endpoint answered"
            );
        }
        assert!(launch.state.lock().unwrap().ui.is_none());
    }

    #[tokio::test]
    async fn scope_rebind_closes_old_stream_before_any_old_epoch_display() {
        let f = fixture();
        let bridge = Bridge::with_ui_workers_for_tests(
            Arc::new(Health::default()),
            f.routes.clone(),
            Some(f.session.workers.clone()),
        )
        .unwrap();
        let launch = bridge.launch().unwrap();
        {
            let mut state = launch.state.lock().unwrap();
            state.ui = Some(f.session.clone());
            state.ui_binding = Some((
                f.session.binding.scope.clone(),
                f.session.binding.root.clone(),
                f.session.binding.harness.clone(),
            ));
        }
        let mut body = open_stream(f.session.clone()).into_body();
        let mut scope = f.session.binding.scope.clone();
        scope.epoch += 1;
        launch.ui_scope(
            Some(scope),
            f.session.binding.root.clone(),
            f.session.binding.harness.clone(),
        );
        assert!(
            body.frame().await.is_none(),
            "old epoch stream displayed after rebind"
        );
        assert!(*f.session.closed.borrow());
        assert_eq!(f.fake.mc.job_count(), 0, "rebind invented a job outcome");
    }
}
