use super::*;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

struct Request {
    target: RouteTarget,
    binding: BindIdentity,
    body: Value,
    options: CallOptions,
}

enum Reply {
    Fail(Failure),
    Wait(Arc<tokio::sync::Notify>, Failure),
    Hang,
    /// These bytes come back as the reply.
    Bytes(Vec<u8>),
}

struct Fake {
    module: Mutex<String>,
    discoveries: AtomicUsize,
    discovery_errors: Mutex<VecDeque<Failure>>,
    discovery_hangs: AtomicBool,
    discovery_delay: Duration,
    requests: Mutex<Vec<Request>>,
    replies: Mutex<VecDeque<Reply>>,
    changed: tokio::sync::Notify,
}
impl Fake {
    fn new(module: &str) -> Arc<Self> {
        Arc::new(Self {
            module: Mutex::new(module.into()),
            discoveries: AtomicUsize::new(0),
            discovery_errors: Mutex::new(VecDeque::new()),
            discovery_hangs: AtomicBool::new(false),
            discovery_delay: Duration::ZERO,
            requests: Mutex::new(vec![]),
            replies: Mutex::new(VecDeque::new()),
            changed: tokio::sync::Notify::new(),
        })
    }
    async fn requested(&self, count: usize) {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let changed = self.changed.notified();
                if self.requests.lock().unwrap().len() >= count {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("consumer request arrived");
    }
}
#[async_trait]
impl Connection for Fake {
    async fn resolve_provider(&self) -> Result<String, Failure> {
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        if self.discovery_hangs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(self.discovery_delay).await;
        if let Some(error) = self.discovery_errors.lock().unwrap().pop_front() {
            return Err(error);
        }
        Ok(self.module.lock().unwrap().clone())
    }
    async fn call(
        &self,
        target: RouteTarget,
        binding: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, Failure> {
        self.requests.lock().unwrap().push(Request {
            target,
            binding,
            body: serde_json::from_slice(&body).unwrap(),
            options,
        });
        self.changed.notify_one();
        let reply = self.replies.lock().unwrap().pop_front();
        match reply {
            Some(Reply::Fail(error)) => Err(error),
            Some(Reply::Wait(release, error)) => {
                release.notified().await;
                Err(error)
            }
            Some(Reply::Hang) => std::future::pending().await,
            Some(Reply::Bytes(bytes)) => Ok(bytes),
            None => Ok(
                json!({"result":{"account":{"account_id":"a","credential_id":"c"}}})
                    .to_string()
                    .into_bytes(),
            ),
        }
    }
}

struct Connector {
    calls: Arc<AtomicUsize>,
    connections: Mutex<VecDeque<Result<Arc<dyn Connection>, Failure>>>,
}
#[async_trait]
impl Connect for Connector {
    async fn connect(&self) -> Result<Arc<dyn Connection>, Failure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.connections
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected reconnect")
    }
}
fn live(connections: Vec<Result<Arc<dyn Connection>, Failure>>) -> (Arc<Live>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    (
        Arc::new(Live {
            module_id: crate::MODULE_ID,
            identity: Some(ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: "launch-proof".into(),
            }),
            connector: Box::new(Connector {
                calls: calls.clone(),
                connections: Mutex::new(connections.into()),
            }),
            cached: Mutex::new(Cached::default()),
            connecting: tokio::sync::Mutex::new(()),
            discovering: tokio::sync::Mutex::new(()),
        }),
        calls,
    )
}
fn refused(code: &str) -> Failure {
    Failure::Refusal(json!({"code":code,"detail":{"until_ms":5000}}))
}
/// The daemon's refusal `code`, before routing's handler saw the call.
fn daemon(code: &str) -> Failure {
    Failure::Daemon(json!({"code":code,"detail":null}))
}

#[test]
fn consumer_errors_preserve_refusals_and_distinguish_transport_failures() {
    let error = CallError::Module(subc_protocol::ErrorBody {
        code: "account_hold".into(),
        message: "wait".into(),
        detail: Some(json!({"until_ms":5000})),
    });
    assert!(
        matches!(failure(error), Failure::Refusal(body) if body == json!({"code":"account_hold","detail":{"until_ms":5000}}))
    );
    // An error on the route carrying a code only the daemon answers with is the
    // daemon's, even when it arrives the way the module's own errors do.
    for code in DAEMON_ROUTE_CODES {
        let error = CallError::Module(subc_protocol::ErrorBody {
            code: (*code).into(),
            message: "daemon".into(),
            detail: None,
        });
        assert!(
            matches!(failure(error), Failure::Daemon(body) if body["code"] == *code),
            "{code}"
        );
    }
    let error = CallError::OutcomeUnknown(Box::new(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "disconnected",
    )));
    assert!(matches!(failure(error), Failure::Transport));
}

#[tokio::test]
async fn provider_receives_attested_runner_route_without_scope_or_caller() {
    let fake = Fake::new("router");
    let (live, connections) = live(vec![Ok(fake.clone())]);
    let params =
        json!({"provider":"anthropic","model":"opus","conversation_key":"s","admission_id":"id"});
    assert_eq!(live.discover().await.as_deref(), Ok("router"));
    fake.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(refused("account_hold")));
    let crate::routing::CallFailure::Refused(body) = live
        .call("router", "route.account_for", params.clone())
        .await
        .unwrap_err()
    else {
        panic!("routing's own refusal is handed on as routing's");
    };
    assert_eq!(body["detail"]["until_ms"], 5000);
    let requests = fake.requests.lock().unwrap();
    let request = &requests[0];
    assert_eq!(
        serde_json::to_value(&request.target).unwrap(),
        json!({"kind":"management_surface","module_id":"router"})
    );
    assert_eq!(
        serde_json::to_value(&request.binding).unwrap(),
        serde_json::to_value(BindIdentity::new("thalamus-harness", "account-routing")).unwrap()
    );
    assert_eq!(
        request.options,
        CallOptions {
            consumer_identity: Some(ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: "launch-proof".into()
            }),
            timeout: TIMEOUT,
            ..CallOptions::default()
        }
    );
    assert_eq!(
        request.body,
        json!({"method":"route.account_for","params":params})
    );
    assert!(request.body.get("scope").is_none());
    assert!(request.body["params"].get("caller").is_none());
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn consumer_and_provider_are_reused_across_choices_and_observations() {
    let fake = Fake::new("router");
    let (live, connections) = live(vec![Ok(fake.clone())]);
    for method in [
        "route.account_for",
        "route.account_observe",
        "route.account_for",
    ] {
        assert_eq!(live.discover().await.as_deref(), Ok("router"));
        live.call("router", method, json!({})).await.unwrap();
        *fake.module.lock().unwrap() = "changed-catalog".into();
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(fake.discoveries.load(Ordering::SeqCst), 1);
    assert_eq!(fake.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn transport_failure_reconnects_and_rediscovers_without_retrying_the_call() {
    let first = Fake::new("old-router");
    first
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(Failure::Transport));
    let second = Fake::new("new-router");
    let (live, connections) = live(vec![Ok(first.clone()), Ok(second.clone())]);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    assert_eq!(
        live.call("old-router", "route.account_for", json!({}))
            .await,
        Err(CallFailure::Unreachable)
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
    live.call("new-router", "route.account_for", json!({}))
        .await
        .unwrap();
    assert_eq!(connections.load(Ordering::SeqCst), 2);
    assert_eq!(first.discoveries.load(Ordering::SeqCst), 1);
    assert_eq!(second.discoveries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn application_refusals_keep_the_consumer_and_discovered_provider() {
    let fake = Fake::new("router");
    let (live, connections) = live(vec![Ok(fake.clone())]);
    for code in [
        "account_hold",
        "account_not_authorized",
        "account_selection_disabled",
        "new_code",
    ] {
        fake.replies
            .lock()
            .unwrap()
            .push_back(Reply::Fail(refused(code)));
        assert_eq!(live.discover().await.as_deref(), Ok("router"));
        let crate::routing::CallFailure::Refused(body) = live
            .call("router", "route.account_for", json!({}))
            .await
            .unwrap_err()
        else {
            panic!("routing's own refusal {code} is handed on as routing's");
        };
        assert_eq!(body["code"], code);
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(fake.discoveries.load(Ordering::SeqCst), 1);
}

/// A reply that came back but can't be read as a result is unreadable, never a
/// refusal or a call nothing answered, and it keeps the consumer. A call no module could
/// take is one nothing answered.
#[tokio::test]
async fn an_unreadable_reply_is_told_apart_from_one_that_never_came() {
    let fake = Fake::new("router");
    let (live, connections) = live(vec![Ok(fake.clone())]);
    for reply in [
        b"not json".to_vec(),
        json!([1]).to_string().into_bytes(),
        json!({"result":{},"extra":1}).to_string().into_bytes(),
        json!({"error":{}}).to_string().into_bytes(),
    ] {
        fake.replies.lock().unwrap().push_back(Reply::Bytes(reply));
        assert_eq!(
            live.call("router", "route.account_observe", json!({}))
                .await,
            Err(CallFailure::Unreadable)
        );
    }
    for failure in [
        Failure::Unprovided,
        Failure::Refusal(Value::Null),
        Failure::Transport,
    ] {
        fake.replies.lock().unwrap().push_back(Reply::Fail(failure));
        assert_eq!(
            live.call("router", "route.account_observe", json!({}))
                .await,
            Err(CallFailure::Unreachable)
        );
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unknown_module_rediscovers_without_reconnecting_or_clearing_a_newer_provider() {
    let fake = Fake::new("old-router");
    let (live, connections) = live(vec![Ok(fake.clone())]);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    for _ in 0..2 {
        fake.replies
            .lock()
            .unwrap()
            .push_back(Reply::Fail(daemon("unknown_module")));
        assert_eq!(
            live.call("old-router", "route.account_for", json!({}))
                .await,
            Err(CallFailure::Daemon(
                json!({"code":"unknown_module","detail":null})
            ))
        );
        *fake.module.lock().unwrap() = "new-router".into();
        assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(fake.discoveries.load(Ordering::SeqCst), 2);
}

/// A removed routing module is discovered again too: routing may be back under another
/// id.
#[tokio::test]
async fn a_removed_module_is_discovered_again() {
    let fake = Fake::new("old-router");
    let (live, _) = live(vec![Ok(fake.clone())]);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    fake.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("module_removed")));
    live.call("old-router", "route.account_observe", json!({}))
        .await
        .unwrap_err();
    *fake.module.lock().unwrap() = "new-router".into();
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
}

/// A routing module that isn't running is discovered again too: after a rename the old
/// entry can stay configured but stopped while routing runs under its new id.
#[tokio::test]
async fn an_unavailable_module_is_discovered_again() {
    let fake = Fake::new("old-router");
    let (live, _) = live(vec![Ok(fake.clone())]);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    fake.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("target_unavailable")));
    live.call("old-router", "route.account_for", json!({}))
        .await
        .unwrap_err();
    *fake.module.lock().unwrap() = "new-router".into();
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
}

#[tokio::test]
async fn late_failure_on_old_consumer_does_not_evict_its_replacement() {
    let old = Fake::new("old-router");
    let release = Arc::new(tokio::sync::Notify::new());
    old.replies.lock().unwrap().extend([
        Reply::Wait(release.clone(), Failure::Transport),
        Reply::Fail(Failure::Transport),
    ]);
    let new = Fake::new("new-router");
    let (live, connections) = live(vec![Ok(old.clone()), Ok(new.clone())]);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    let caller = live.clone();
    let late = tokio::spawn(async move {
        caller
            .call("old-router", "route.account_for", json!({}))
            .await
    });
    old.requested(1).await;
    live.call("old-router", "route.account_for", json!({}))
        .await
        .unwrap_err();
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
    live.call("new-router", "route.account_for", json!({}))
        .await
        .unwrap();
    release.notify_one();
    late.await.unwrap().unwrap_err();
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
    live.call("new-router", "route.account_for", json!({}))
        .await
        .unwrap();
    assert_eq!(connections.load(Ordering::SeqCst), 2);
    assert_eq!(new.discoveries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_connect_and_discovery_are_retried_only_on_the_next_request() {
    let broken = Fake::new("router");
    broken
        .discovery_errors
        .lock()
        .unwrap()
        .push_back(Failure::Transport);
    let ready = Fake::new("router");
    let (live, connections) = live(vec![Err(Failure::Transport), Ok(broken), Ok(ready.clone())]);
    assert_eq!(live.discover().await, Err(Undiscovered::Unavailable));
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(live.discover().await, Err(Undiscovered::Unavailable));
    assert_eq!(connections.load(Ordering::SeqCst), 2);
    assert_eq!(live.discover().await.as_deref(), Ok("router"));
    assert_eq!(connections.load(Ordering::SeqCst), 3);
    assert_eq!(ready.discoveries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_missing_provider_is_no_router_and_an_ambiguous_one_unavailable_keeping_the_consumer() {
    let fake = Fake::new("router");
    for error in [
        CallError::CapabilityUnprovided {
            capability: "routing/v1".into(),
        },
        CallError::CapabilityAmbiguous {
            capability: "routing/v1".into(),
            claimants: vec!["a".into(), "b".into()],
        },
    ] {
        fake.discovery_errors
            .lock()
            .unwrap()
            .push_back(failure(error));
    }
    let (live, connections) = live(vec![Ok(fake.clone())]);
    // Only a daemon saying no module provides routing means there is no router.
    assert_eq!(live.discover().await, Err(Undiscovered::NoRouter));
    assert_eq!(live.discover().await, Err(Undiscovered::Unavailable));
    assert_eq!(live.discover().await.as_deref(), Ok("router"));
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(fake.discoveries.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn whole_call_timeout_evicts_the_consumer_during_discovery_or_the_rpc() {
    for hangs_in_discovery in [true, false] {
        let mut hung = Fake::new("router");
        if hangs_in_discovery {
            hung.discovery_hangs.store(true, Ordering::SeqCst);
        } else {
            Arc::get_mut(&mut hung).unwrap().discovery_delay = Duration::from_secs(1);
            hung.replies.lock().unwrap().push_back(Reply::Hang);
        }
        let (live, connections) = live(vec![Ok(hung), Ok(Fake::new("router"))]);
        let relay = Relay::new(live);
        let start = tokio::time::Instant::now();
        assert_eq!(
            relay
                .account_for("s", "r", "anthropic", "opus", None, || 100)
                .await,
            Value::Null
        );
        assert_eq!(start.elapsed(), TIMEOUT);
        assert_eq!(
            relay
                .account_for("s", "r", "anthropic", "opus", None, || 100)
                .await,
            json!({"account_id":"a","credential_id":"c"})
        );
        assert_eq!(connections.load(Ordering::SeqCst), 2);
    }
}
