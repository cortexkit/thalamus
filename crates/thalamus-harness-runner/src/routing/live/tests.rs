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
    describes: AtomicUsize,
    describe_changed: tokio::sync::Notify,
    describe_release: Mutex<Option<Arc<tokio::sync::Notify>>>,
    describe_answer: Mutex<Option<Value>>,
    record_describe: AtomicBool,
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
            describes: AtomicUsize::new(0),
            describe_changed: tokio::sync::Notify::new(),
            describe_release: Mutex::new(None),
            describe_answer: Mutex::new(Some(
                json!({"role":"routing","version":1,"ops":[],"consumers":[],"requirement_fields":[],"detail_supported":false,"capabilities":["account_warm_credential","future_group"]}),
            )),
            record_describe: AtomicBool::new(false),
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
    async fn resolve_provider(&self, role: &str) -> Result<String, Failure> {
        assert_eq!(role, "routing/v1");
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
        let decoded: Value = serde_json::from_slice(&body).unwrap();
        if decoded["method"] == "role.describe" {
            if self.record_describe.load(Ordering::SeqCst) {
                super::super::tests::warm_vector("role-describe-request.json", &body);
            }
            assert_eq!(decoded, json!({"method":"role.describe","params":{}}));
            assert_eq!(
                binding,
                BindIdentity::new(crate::MODULE_ID, "account-routing")
            );
            assert!(options.consumer_identity.is_none());
            self.describes.fetch_add(1, Ordering::SeqCst);
            self.describe_changed.notify_one();
            let release = self.describe_release.lock().unwrap().clone();
            if let Some(release) = release {
                release.notified().await;
            }
            return self
                .describe_answer
                .lock()
                .unwrap()
                .clone()
                .map(|answer| json!({"result":answer}).to_string().into_bytes())
                .ok_or(Failure::Transport);
        }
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
                json!({"result": crate::routing::tests::account_answer_with_echoes(
                    json!({"account":{"account_id":"a","credential_id":"c"}}), &decoded["params"]
                )})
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
            attested: true,
            names_final_refusals: false,
            spend_check_waits: Default::default(),
            spending_unsettled: Default::default(),
            other_key_at_limit: Default::default(),
            connector: Box::new(Connector {
                calls: calls.clone(),
                connections: Mutex::new(connections.into()),
            }),
            cached: Arc::new(Mutex::new(Cached::default())),
            connecting: tokio::sync::Mutex::new(()),
            discovering: tokio::sync::Mutex::new(()),
            scoped: pool::Pool::default(),
            scopes: Default::default(),
        }),
        calls,
    )
}
/// A relay that found a router whose `role.describe` lists `groups`.
async fn found_router(names_final_refusals: bool, groups: &[&str]) -> (Arc<Fake>, Arc<Live>) {
    let fake = Fake::new("router");
    fake.describe_answer.lock().unwrap().as_mut().unwrap()["capabilities"] = json!(groups);
    let (mut live, _) = live(vec![Ok(fake.clone())]);
    Arc::get_mut(&mut live).unwrap().names_final_refusals = names_final_refusals;
    assert_eq!(live.discover().await.as_deref(), Ok("router"));
    (fake, live)
}

fn refused(code: &str) -> Failure {
    Failure::Refusal(json!({"code":code,"detail":{"until_ms":5000}}))
}

#[tokio::test]
async fn spending_unsettled_capabilities_distinguish_covered_and_legacy_routes() {
    let (fake, live) = found_router(true, &[PRICES_FROM_THE_START]).await;
    let params = json!({"provider":"anthropic","model":"opus","admission_id":"first"});
    live.set_spending_unsettled(true);
    live.call_account(None, "router", params.clone(), true)
        .await
        .unwrap();
    live.set_spend_check_waits(true);
    live.call_account(None, "router", params.clone(), true)
        .await
        .unwrap();
    live.call_account(None, "router", params, false)
        .await
        .unwrap();
    live.call("budget", cortexkit_role_budget::VERDICT, json!({}))
        .await
        .unwrap();
    let calls = fake.requests.lock().unwrap();
    let caps = |index: usize| calls[index].options.consumer_capabilities();
    let unsettled = cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER.to_owned();
    let outage = crate::runner::spend_wait::ROUTING_CAPABILITY.to_owned();
    let limits = cortexkit_role_budget::LIMITS_KNOWN_CONSUMER.to_owned();
    assert!(!caps(0).contains(&unsettled));
    assert!(caps(1).contains(&unsettled));
    assert!(caps(1).contains(&outage));
    assert!(!caps(2).contains(&unsettled));
    assert!(caps(2).contains(&outage));
    assert!(caps(3).contains(&unsettled));
    assert!(caps(3).contains(&limits));
    // The managed client includes these declarations in its route key. The only
    // difference between the two account calls must be their consumer capabilities.
    assert_eq!(calls[1].target, calls[2].target);
    assert_eq!(calls[1].binding, calls[2].binding);
    assert_eq!(calls[1].body, calls[2].body);
    assert_ne!(calls[1].options, calls[2].options);
}
/// The daemon's refusal `code`, before routing's handler saw the call.
fn daemon(code: &str) -> Failure {
    Failure::Daemon(json!({"code":code,"detail":null}))
}

fn scope(owner: &str, reference: &str, epoch: u64) -> SessionScope {
    SessionScope {
        owner: subc_protocol::Principal::Reserved {
            module_id: owner.into(),
        },
        scope_ref: reference.into(),
        epoch,
        project_id: Some("first-project".into()),
    }
}

#[tokio::test(start_paused = true)]
async fn routing_scope_pool_keys_owner_and_epoch_but_not_project_and_closes_at_idle() {
    let head = Fake::new("router");
    let worker = Fake::new("router");
    let later = Fake::new("router");
    let operator = Fake::new("router");
    let reopened = Fake::new("router");
    let (live, connects) = live(vec![
        Ok(head.clone()),
        Ok(worker.clone()),
        Ok(operator.clone()),
        Ok(later.clone()),
        Ok(reopened.clone()),
    ]);
    let initial = scope("head-owner", "ref", 3);
    let worker_scope = scope("worker-owner", "ref", 3);
    let new_epoch = scope("head-owner", "ref", 4);
    let new_project = SessionScope {
        project_id: Some("second-project".into()),
        ..initial.clone()
    };
    let params = json!({"conversation_key": "unchanged", "admission_id": "same-question"});
    live.call_scoped(&initial, "router", "route.account_for", params.clone())
        .await
        .unwrap();
    live.call_scoped(&worker_scope, "router", "route.account_for", params.clone())
        .await
        .unwrap();
    live.call("router", "route.account_for", params.clone())
        .await
        .unwrap();
    live.call_scoped(&new_project, "router", "route.account_for", params.clone())
        .await
        .unwrap();
    live.call_scoped(&new_epoch, "router", "route.account_for", params.clone())
        .await
        .unwrap();
    assert_eq!(connects.load(Ordering::SeqCst), 4);
    for (peer, owners, epoch) in [
        (&head, Some("head-owner"), 3),
        (&worker, Some("worker-owner"), 3),
        (&later, Some("head-owner"), 4),
        (&operator, None, 0),
    ] {
        let requests = peer.requests.lock().unwrap();
        assert_eq!(requests.len(), if Arc::ptr_eq(peer, &head) { 2 } else { 1 });
        for request in requests.iter() {
            match owners {
                Some(owner) => {
                    let selector = request
                        .options
                        .scope
                        .as_ref()
                        .expect("scope on managed call");
                    assert_eq!(
                        selector.owner,
                        subc_protocol::Principal::Reserved {
                            module_id: owner.into()
                        }
                    );
                    assert_eq!(selector.scope_ref, "ref");
                    assert_eq!(selector.scope_epoch, Some(epoch));
                }
                None => assert!(request.options.scope.is_none()),
            }
            assert_eq!(
                request.binding,
                BindIdentity::new(crate::MODULE_ID, "account-routing")
            );
            assert_eq!(
                request.target,
                RouteTarget::ManagementSurface {
                    module_id: "router".into()
                }
            );
            assert!(request.options.consumer_identity.is_none());
            assert_eq!(
                request.body,
                json!({"method":"route.account_for", "params":params})
            );
        }
    }
    let closed = Arc::downgrade(&head);
    drop(head);
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(closed.upgrade().is_some());
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(
        closed.upgrade().is_none(),
        "idle consumer must close without another call"
    );
    live.call_scoped(
        &initial,
        "router",
        "route.account_observe",
        json!({"kind":"run_finished"}),
    )
    .await
    .unwrap();
    assert_eq!(connects.load(Ordering::SeqCst), 5);
    assert_eq!(
        reopened.requests.lock().unwrap()[0].options.scope,
        Some(initial.selector())
    );
}

#[tokio::test(start_paused = true)]
async fn routing_scope_pool_waits_at_cap_and_only_reclaims_lru_idle() {
    let peers: Vec<_> = (0..65).map(|_| Fake::new("router")).collect();
    let first = Arc::downgrade(&peers[0]);
    let second = Arc::downgrade(&peers[1]);
    let (live, connects) = live(
        peers
            .into_iter()
            .map(|peer| Ok(peer as Arc<dyn Connection>))
            .collect(),
    );
    let scope_at = |n: usize| scope("owner", &format!("session-{n}"), 1);
    let mut leases = Vec::new();
    for n in 0..64 {
        leases.push(
            live.scoped
                .acquire(live.connector.as_ref(), &scope_at(n))
                .await
                .unwrap(),
        );
    }
    live.call_scoped(&scope_at(63), "router", "route.account_for", json!({}))
        .await
        .unwrap();
    assert_eq!(
        connects.load(Ordering::SeqCst),
        64,
        "a concurrent call shares its scope connection"
    );
    let started = tokio::time::Instant::now();
    assert_eq!(
        live.call_scoped(&scope_at(64), "router", "route.account_for", json!({}))
            .await,
        Err(CallFailure::Unreachable)
    );
    assert_eq!(started.elapsed(), TIMEOUT);
    assert_eq!(
        connects.load(Ordering::SeqCst),
        64,
        "no active connection was closed"
    );
    let waiting_scope = scope_at(64);
    let mut waiting =
        std::pin::pin!(live.call_scoped(&waiting_scope, "router", "route.account_for", json!({})));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    let released_at = tokio::time::Instant::now();
    for index in [1, 0] {
        let mut idle = leases.remove(index);
        idle.keep();
    }
    waiting.await.unwrap();
    assert_eq!(
        released_at.elapsed(),
        Duration::ZERO,
        "a waiting call wakes when capacity opens"
    );
    assert_eq!(connects.load(Ordering::SeqCst), 65);
    assert!(
        second.upgrade().is_none(),
        "least recently used idle connection closed"
    );
    assert!(
        first.upgrade().is_some(),
        "more recently used idle connection survived"
    );
}

/// The refused call and its second try go out on the connections of their own epochs, and the
/// request is routed once.
#[tokio::test(start_paused = true)]
async fn a_call_refused_for_its_scopes_epoch_is_made_again_under_the_live_one() {
    let (ended, renewed) = (Fake::new("router"), Fake::new("router"));
    let refusal = Reply::Fail(daemon("scope_not_live"));
    ended.replies.lock().unwrap().push_back(refusal);
    let (mut live, _) = live(vec![Ok(ended.clone()), Ok(renewed.clone())]);
    let epochs = crate::scope_epochs::tests::rig(2);
    Arc::get_mut(&mut live).unwrap().scopes = epochs.epochs.clone();
    let scope = scope("prefrontal-core", "agent-scope", 1);
    let answer = super::super::call(
        live.as_ref(),
        Some(&scope),
        "router",
        "route.account_for",
        json!({}),
    );
    assert!(answer.await.is_ok());
    let asked = |fake: &Fake| {
        let requests = fake.requests.lock().unwrap();
        let scopes = requests.iter().map(|request| request.options.scope.clone());
        scopes
            .map(|scope| scope.unwrap().scope_epoch)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        (asked(&ended), asked(&renewed)),
        (vec![Some(1)], vec![Some(2)])
    );
}

#[tokio::test(start_paused = true)]
async fn routing_scope_pool_failures_keep_provider_and_consumer_invalidation_separate() {
    let discovery = Fake::new("old-router");
    let head = Fake::new("old-router");
    let worker = Fake::new("old-router");
    let renewed = Fake::new("new-router");
    let (live, connects) = live(vec![
        Ok(discovery.clone()),
        Ok(head.clone()),
        Ok(worker.clone()),
        Ok(renewed.clone()),
    ]);
    let a = scope("head", "a", 1);
    let b = scope("worker", "b", 1);
    assert_eq!(live.discover().await.as_deref(), Ok("old-router"));
    head.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("scope_ended")));
    assert_eq!(
        live.call_scoped(&a, "old-router", "route.account_for", json!({}))
            .await,
        Err(CallFailure::ScopeEnded)
    );
    assert!(
        discovery.requests.lock().unwrap().is_empty(),
        "no unscoped fallback"
    );

    worker
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("module_removed")));
    assert!(matches!(
        live.call_scoped(&b, "old-router", "route.account_observe", json!({}))
            .await,
        Err(CallFailure::Daemon(_))
    ));
    *discovery.module.lock().unwrap() = "new-router".into();
    assert_eq!(live.discover().await.as_deref(), Ok("new-router"));
    assert_eq!(discovery.discoveries.load(Ordering::SeqCst), 2);

    head.replies.lock().unwrap().push_back(Reply::Hang);
    assert_eq!(
        live.call_scoped(&a, "new-router", "route.account_for", json!({}))
            .await,
        Err(CallFailure::Unreachable)
    );
    live.call_scoped(&b, "new-router", "route.account_for", json!({}))
        .await
        .unwrap();
    assert_eq!(
        connects.load(Ordering::SeqCst),
        3,
        "worker survived the head's timeout"
    );
    live.call_scoped(&a, "new-router", "route.account_for", json!({}))
        .await
        .unwrap();
    assert_eq!(connects.load(Ordering::SeqCst), 4);
    assert_eq!(
        renewed.requests.lock().unwrap()[0].options.scope,
        Some(a.selector())
    );
    assert_eq!(
        worker.requests.lock().unwrap()[1].options.scope,
        Some(b.selector())
    );
}

#[tokio::test]
async fn routing_scope_pool_needs_launch_attestation_even_for_a_known_provider() {
    let (mut live, connects) = live(vec![]);
    Arc::get_mut(&mut live).unwrap().attested = false;
    assert_eq!(
        live.call_scoped(
            &scope("owner", "ref", 1),
            "router",
            "route.account_for",
            json!({})
        )
        .await,
        Err(CallFailure::Unreachable)
    );
    assert_eq!(connects.load(Ordering::SeqCst), 0);
}

async fn describe_finished(live: &Live) {
    tokio::time::timeout(TIMEOUT, async {
        while live.cached.lock().unwrap().advertisement.fetching.is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("describe finished");
}

#[tokio::test(start_paused = true)]
async fn warm_unhinted_question_never_waits_and_records_the_describe_request() {
    let fake = Fake::new("warm-router");
    fake.record_describe.store(true, Ordering::SeqCst);
    let release = Arc::new(tokio::sync::Notify::new());
    *fake.describe_release.lock().unwrap() = Some(release.clone());
    let (live, _) = live(vec![Ok(fake.clone())]);
    let relay = Relay::new(live.clone());
    live.discover().await.unwrap();
    tokio::time::timeout(TIMEOUT, fake.describe_changed.notified())
        .await
        .expect("describe started");
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    let started = tokio::time::Instant::now();
    assert_eq!(relay.warm_hint(None).await, None);
    let answer = relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    assert_eq!(answer, json!({"account_id":"a","credential_id":"c"}));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(
        live.cached.lock().unwrap().advertisement.fetching.is_some(),
        "account answer waited for describe"
    );
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    release.notify_one();
    describe_finished(&live).await;
    assert_eq!(relay.warm_hint(Some("x")).await.as_deref(), Some("x"));
    assert!(live
        .capabilities("warm-router")
        .unwrap()
        .contains("future_group"));
}

#[tokio::test(start_paused = true)]
async fn warm_first_hinted_question_keeps_the_hint_when_describe_answers_within_the_bound() {
    let fake = Fake::new("warm-first-read");
    let release = Arc::new(tokio::sync::Notify::new());
    *fake.describe_release.lock().unwrap() = Some(release.clone());
    let (live, _) = live(vec![Ok(fake.clone())]);
    live.discover().await.unwrap();
    fake.describe_changed.notified().await;
    let relay = Relay::new(live.clone());
    let question = async move {
        let hint = relay.warm_hint(Some("private-first-hint")).await;
        relay
            .select_with_hint(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                hint.as_deref(),
                None,
                None,
                || 100,
            )
            .await
    };
    tokio::pin!(question);
    // Poll before answering describe so the question cannot accidentally start
    // after the capabilities have already become known.
    std::future::poll_fn(|cx| {
        assert!(
            std::future::Future::poll(question.as_mut(), cx).is_pending(),
            "the hinted question did not wait for the in-flight read"
        );
        std::task::Poll::Ready(())
    })
    .await;
    tokio::time::advance(Duration::from_millis(100)).await;
    release.notify_one();
    describe_finished(&live).await;
    assert!(matches!(question.await.admission, Admission::Chosen(_)));
    let requests = fake.requests.lock().unwrap();
    assert_eq!(
        requests[0].body["params"]["warm_credential"],
        "private-first-hint"
    );
}

#[tokio::test(start_paused = true)]
async fn warm_hinted_question_stops_waiting_at_three_hundred_ms_and_warns_once() {
    let log = super::super::tests::RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new("warm-bounded-read");
    *fake.describe_release.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    let (live, _) = live(vec![Ok(fake.clone())]);
    live.discover().await.unwrap();
    fake.describe_changed.notified().await;
    let relay = Relay::new(live);
    for _ in 0..2 {
        let started = tokio::time::Instant::now();
        let hint = relay.warm_hint(Some("private-bounded-hint")).await;
        assert_eq!(hint, None);
        let answer = relay
            .select_with_hint(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                hint.as_deref(),
                None,
                None,
                || 100,
            )
            .await;
        assert!(matches!(answer.admission, Admission::Chosen(_)));
        assert_eq!(started.elapsed(), Duration::from_millis(300));
    }
    assert!(fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|request| request.body["params"].get("warm_credential").is_none()));
    let warnings: Vec<_> = log
        .at(tracing::Level::WARN)
        .into_iter()
        .filter(|line| line.get("module").map(String::as_str) == Some("warm-bounded-read"))
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(
        warnings[0]["message"],
        "a warm-account hint was left out: routing's capabilities were not known in time"
    );
    assert!(!format!("{warnings:?}").contains("private-bounded-hint"));
}

#[tokio::test(start_paused = true)]
async fn warm_start_prefetches_capabilities_without_an_account_question() {
    let fake = Fake::new("warm-start-read");
    let (live, _) = live(vec![Ok(fake.clone())]);
    let relay = Relay::new(live.clone());
    tokio::time::timeout(Duration::from_millis(1), fake.describe_changed.notified())
        .await
        .expect("startup initiated describe without an account question");
    describe_finished(&live).await;
    assert!(fake.requests.lock().unwrap().is_empty());
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    assert_eq!(relay.warm_hint(Some("x")).await.as_deref(), Some("x"));
}

#[tokio::test(start_paused = true)]
async fn warm_describe_failure_retries_only_on_work_after_sixty_seconds_and_warns_once() {
    let log = super::super::tests::RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new("warm-router-failure");
    *fake.describe_answer.lock().unwrap() = None;
    let (live, _) = live(vec![Ok(fake.clone())]);
    assert!(live.target().await.unwrap().1.is_none());
    describe_finished(&live).await;
    let first = live.cached.lock().unwrap().advertisement.attempted.unwrap();
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    let relay = Relay::new(live.clone());
    let started = tokio::time::Instant::now();
    assert_eq!(relay.warm_hint(Some("x")).await, None);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "failed-read retry spacing waited"
    );
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    assert!(live.target().await.unwrap().1.is_none());
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    assert!(advertisement::read(
        &live,
        "warm-router-failure",
        first + Duration::from_secs(61)
    )
    .is_none());
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 2);
    live.cached.lock().unwrap().advertisement.attempted =
        Some(std::time::Instant::now() - Duration::from_secs(61));
    live.discover().await.unwrap();
    assert_eq!(
        fake.describes.load(Ordering::SeqCst),
        2,
        "observation discovery retried describe"
    );
    live.target().await.unwrap();
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 3);
    let warnings: Vec<_> = log
        .at(tracing::Level::WARN)
        .into_iter()
        .filter(|line| line.get("module").map(String::as_str) == Some("warm-router-failure"))
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    fake.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("target_unavailable")));
    assert!(live
        .call("warm-router-failure", "route.account_for", json!({}))
        .await
        .is_err());
    live.discover().await.unwrap();
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 3);
    assert_eq!(
        log.at(tracing::Level::WARN)
            .into_iter()
            .filter(|line| line.get("module").map(String::as_str) == Some("warm-router-failure"))
            .count(),
        1
    );
}

#[tokio::test]
async fn warm_describe_identity_change_resets_known_groups_and_fetches_again() {
    let fake = Fake::new("warm-router-old");
    let (live, _) = live(vec![Ok(fake.clone())]);
    assert!(live.target().await.unwrap().1.is_none());
    describe_finished(&live).await;
    assert!(live
        .capabilities("warm-router-old")
        .unwrap()
        .contains("account_warm_credential"));
    *fake.module.lock().unwrap() = "warm-router-new".into();
    fake.replies
        .lock()
        .unwrap()
        .push_back(Reply::Fail(daemon("target_unavailable")));
    assert!(live
        .call("warm-router-old", "route.account_for", json!({}))
        .await
        .is_err());
    let (module, names) = live.target().await.unwrap();
    assert_eq!(module, "warm-router-new");
    assert!(names.is_none());
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn card_policy_requires_a_declaration_on_the_current_connection() {
    let first = Fake::new("router");
    let next = Fake::new("router");
    first.describe_answer.lock().unwrap().as_mut().unwrap()["capabilities"] = json!([]);
    next.describe_answer.lock().unwrap().as_mut().unwrap()["capabilities"] =
        json!(["account_for_card"]);
    let (live, _) = live(vec![Ok(first), Ok(next.clone())]);
    live.discover().await.unwrap();
    assert!(live.card_capabilities("router").await.unwrap().is_empty());
    let connection = live.cached.lock().unwrap().connection.clone().unwrap();
    live.evict(&connection);
    assert!(live.card_capabilities("router").await.is_none());
    live.discover().await.unwrap();
    assert!(live
        .card_capabilities("router")
        .await
        .unwrap()
        .contains("account_for_card"));
    assert_eq!(next.describes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn route_fact_stream_refreshes_at_sixty_seconds_and_retains_the_last_answer_on_failure() {
    let fake = Fake::new("stream-router");
    fake.describe_answer.lock().unwrap().as_mut().unwrap()["capabilities"] =
        json!(["route_fact_stream"]);
    let (live, _) = live(vec![Ok(fake.clone()), Ok(fake.clone())]);
    live.discover().await.unwrap();
    describe_finished(&live).await;
    let first = live.cached.lock().unwrap().advertisement.attempted.unwrap();
    *fake.describe_answer.lock().unwrap() = None;
    for seconds in [1, 30, 59] {
        assert!(
            advertisement::read(&live, "stream-router", first + Duration::from_secs(seconds))
                .unwrap()
                .contains("route_fact_stream")
        );
    }
    assert_eq!(fake.describes.load(Ordering::SeqCst), 1);
    assert!(
        advertisement::read(&live, "stream-router", first + Duration::from_secs(60))
            .unwrap()
            .contains("route_fact_stream")
    );
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 2);
    assert!(live
        .capabilities("stream-router")
        .unwrap()
        .contains("route_fact_stream"));
    let connection = live.cached.lock().unwrap().connection.clone().unwrap();
    live.evict(&connection);
    assert!(live
        .capabilities("stream-router")
        .unwrap()
        .contains("route_fact_stream"));
    assert!(live
        .target()
        .await
        .unwrap()
        .1
        .unwrap()
        .contains("route_fact_stream"));
    *fake.describe_answer.lock().unwrap() = Some(json!({
        "role":"routing", "version":1, "ops":[], "consumers":[],
        "requirement_fields":[], "detail_supported":false
    }));
    assert!(
        advertisement::read(&live, "stream-router", first + Duration::from_secs(120))
            .unwrap()
            .contains("route_fact_stream")
    );
    describe_finished(&live).await;
    assert_eq!(fake.describes.load(Ordering::SeqCst), 3);
    assert!(live.capabilities("stream-router").unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn warm_describe_timeout_and_unreadable_answers_leave_capabilities_unknown() {
    let fake = Fake::new("warm-router-timeout");
    *fake.describe_release.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    let (live, _) = live(vec![Ok(fake.clone())]);
    live.discover().await.unwrap();
    tokio::time::timeout(TIMEOUT, fake.describe_changed.notified())
        .await
        .expect("describe started");
    tokio::time::advance(Duration::from_secs(5)).await;
    describe_finished(&live).await;
    assert!(live.cached.lock().unwrap().advertisement.known.is_none());
    assert!(advertisement::decode(
        br#"{"result":{"role":"routing","version":1,"capabilities":[7]}}"#
    )
    .is_none());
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
            timeout: TIMEOUT,
            ..CallOptions::default()
        }
        .with_consumer_capability("causes/v1")
        .unwrap()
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

/// The daemon's catalog: which one running module lists each capability.
#[derive(Default)]
struct Listed {
    capabilities: Mutex<BTreeMap<&'static str, Result<&'static str, CallError>>>,
    budget: Option<BudgetCatalog>,
}

#[async_trait]
impl Connection for Listed {
    async fn budget_catalog(&self) -> BudgetCatalog {
        self.budget.unwrap_or(BudgetCatalog::Unknown)
    }

    async fn resolve_provider(&self, capability: &str) -> Result<String, Failure> {
        match self.capabilities.lock().unwrap().remove(capability) {
            Some(Ok(module)) => Ok(module.into()),
            Some(Err(error)) => Err(failure(error)),
            None => Err(failure(CallError::CapabilityUnprovided {
                capability: capability.into(),
            })),
        }
    }
    async fn call(
        &self,
        _: RouteTarget,
        _: BindIdentity,
        _: Vec<u8>,
        _: CallOptions,
    ) -> Result<Vec<u8>, Failure> {
        panic!("a capability is read from the daemon's catalog, not from the module")
    }
}

#[tokio::test]
async fn unheld_paid_step_waits_only_when_the_route_can_name_the_wait() {
    use crate::runner::spend_check::Question;
    use cortexkit_role_budget::{Kind, VerdictRequest};

    const NEW: &[&str] = &[PRICES_FROM_THE_START];
    for (spend_wait, final_refusal, router, waits) in [
        (false, false, Some(NEW), false),
        (true, false, Some(NEW), false),
        (false, true, Some(NEW), false),
        (true, true, Some(NEW), true),
        (true, true, Some(&[] as &[&str]), false),
        (true, true, None, false),
    ] {
        let catalog = Arc::new(Listed {
            budget: Some(BudgetCatalog::Away),
            ..Listed::default()
        });
        let (mut live, _) = live(vec![Ok(catalog)]);
        Arc::get_mut(&mut live).unwrap().names_final_refusals = final_refusal;
        if let Some(listed) = router {
            let mut cached = live.cached.lock().unwrap();
            cached.provider = Some("router".into());
            cached.advertisement.learn("router", listed);
        }
        let relay = Relay::new(live);
        relay.set_spend_check_waits(spend_wait);
        relay
            .limits_word
            .heard(relay.limits_word.ask(), Some("set"));
        let question = Question::Priced(
            VerdictRequest::new("admission", Kind::Model, 0).with_credential_id("key"),
        );
        let answer = relay
            .budget_verdict(
                None,
                ("session", "new-run"),
                &question,
                None,
                false,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await;
        assert!(
            matches!(
                (waits, answer),
                (true, BudgetAnswer::Wait) | (false, BudgetAnswer::GoOn)
            ),
            "wrong unheld verdict with wait={spend_wait}, final refusal={final_refusal} and a \
             router that lists {router:?}"
        );
    }
}

#[tokio::test]
async fn a_budget_owner_capability_is_read_anew_from_the_catalog_and_must_be_the_owners() {
    const CAPABILITY: &str = cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY;
    let catalog = Arc::new(Listed::default());
    let list = |capability, answer| {
        catalog
            .capabilities
            .lock()
            .unwrap()
            .insert(capability, answer);
    };
    let (live, connections) = live(vec![Ok(catalog.clone()), Ok(catalog.clone())]);
    list("budget/v1", Ok("tracker"));
    assert_eq!(live.discover_budget().await.as_deref(), Ok("tracker"));

    list(CAPABILITY, Ok("tracker"));
    assert_eq!(live.lists_capability("tracker", CAPABILITY).await, Ok(true));
    // The next version of the owner doesn't list it: nothing is remembered.
    assert_eq!(
        live.lists_capability("tracker", CAPABILITY).await,
        Ok(false)
    );
    list(CAPABILITY, Ok("another-module"));
    assert_eq!(
        live.lists_capability("tracker", CAPABILITY).await,
        Ok(false)
    );
    list(
        CAPABILITY,
        Err(CallError::CapabilityAmbiguous {
            capability: CAPABILITY.into(),
            claimants: vec!["another-module".into(), "tracker".into()],
        }),
    );
    assert_eq!(
        live.lists_capability("tracker", CAPABILITY).await,
        Ok(false)
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

/// A chat goes out on a sign-in of the host's own choice when there is no router, so a router
/// that only restarts must not count as none.
#[test]
fn a_router_that_restarts_or_has_stopped_is_away_and_not_absent() {
    let listed = |modules: Value| -> Vec<CatalogEntry> { serde_json::from_value(modules).unwrap() };
    let entry = |id: &str, state: &str, role: &str| {
        json!({"module_id": id, "state": state, "roles": [], "control_ops": [],
            "capabilities": {"provides": [role]}})
    };
    let router = "routing/v1";
    for state in [
        "starting",
        "restarting",
        "stopped",
        "failed",
        "something-new",
    ] {
        let modules = listed(json!([entry("striatum", state, router)]));
        assert!(
            matches!(offering(&modules, true, router), Err(Failure::Daemon(_))),
            "{state}"
        );
    }
    let off = listed(json!([
        entry("striatum", "disabled", router),
        entry("other", "running", "budget/v1")
    ]));
    assert!(matches!(
        offering(&off, true, router),
        Err(Failure::Unprovided)
    ));
    assert!(matches!(
        offering(&[], true, router),
        Err(Failure::Unprovided)
    ));
    // The daemon reads its settings again, and the router is missing for a moment.
    assert!(matches!(
        offering(&[], false, router),
        Err(Failure::Daemon(_))
    ));

    let renamed = listed(json!([
        entry("old", "stopped", router),
        entry("new", "running", router)
    ]));
    assert_eq!(offering(&renamed, true, router).unwrap(), "new");
    let two = listed(json!([
        entry("a", "running", router),
        entry("b", "running", router)
    ]));
    assert!(matches!(
        offering(&two, true, router),
        Err(Failure::Refusal(_))
    ));
}

/// Routing is told that a run waits for the check of its spending only together with the word for
/// its final refusals. A wait can outlive the key that was checked, and only that word lets
/// routing end the run then. A router that doesn't list the group is told neither: as it starts,
/// AI Model Routing 0.1.2 can refuse an unchanged question for good.
#[tokio::test]
async fn a_route_names_the_wait_and_final_refusals_only_together_and_to_a_newer_router() {
    for (on, groups, named) in [
        (true, &[PRICES_FROM_THE_START] as &[&str], true),
        (true, &["account_continue"], false),
        (false, &[PRICES_FROM_THE_START], false),
    ] {
        let (fake, live) = found_router(on, groups).await;
        live.set_spend_check_waits(true);
        live.set_spending_unsettled(true);
        live.call_account(None, "router", json!({}), true)
            .await
            .unwrap();
        // A report about an account is no question that a run waits for.
        live.call("router", "route.report", json!({}))
            .await
            .unwrap();
        let requests = fake.requests.lock().unwrap();
        for word in [
            crate::runner::spend_wait::ROUTING_CAPABILITY,
            cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER,
            ENDS_ON_FINAL_REFUSAL,
        ] {
            let has = |index: usize| {
                let words = requests[index].options.consumer_capabilities();
                words.iter().any(|name| name == word)
            };
            assert_eq!(
                has(0),
                named,
                "{word}, switched on: {on}, router: {groups:?}"
            );
            assert!(!has(1), "{word}");
        }
    }
}

#[tokio::test]
async fn spending_key_exhaustion_word_is_sent_only_on_switched_on_account_questions() {
    let (fake, live) = found_router(true, &["account_for_card", "account_for_other_key"]).await;
    let word = cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER;
    for on in [false, true] {
        live.set_other_key_at_limit(on);
        live.call_account(None, "router", json!({}), true)
            .await
            .unwrap();
        live.call("router", "route.report", json!({}))
            .await
            .unwrap();
    }
    let requests = fake.requests.lock().unwrap();
    let named: Vec<_> = requests
        .iter()
        .map(|request| {
            request
                .options
                .consumer_capabilities()
                .iter()
                .any(|name| name == word)
        })
        .collect();
    assert_eq!(named, [false, false, true, false]);
}

/// A router that never says what it lists gets the question all the same, as an older one.
#[tokio::test(start_paused = true)]
async fn a_router_that_doesnt_say_what_it_lists_delays_a_question_only_briefly() {
    let (fake, live) = found_router(true, &[PRICES_FROM_THE_START]).await;
    describe_finished(&live).await;
    live.cached.lock().unwrap().advertisement.disconnect();
    *fake.describe_release.lock().unwrap() = Some(Arc::default());
    let start = tokio::time::Instant::now();
    live.call_account(None, "router", json!({}), true)
        .await
        .unwrap();
    let waited = start.elapsed();
    assert!(
        waited <= LISTING_WAIT && waited > LISTING_WAIT / 2,
        "{waited:?}"
    );
    let requests = fake.requests.lock().unwrap();
    let words = requests[0].options.consumer_capabilities();
    assert!(!words.iter().any(|name| name == ENDS_ON_FINAL_REFUSAL));
}

/// The released module has the switch on.
#[test]
fn the_module_names_final_refusals_to_a_newer_router() {
    let upgrade = Arc::new(Upgrade::default());
    let live = Live::new(PathBuf::new(), None, "thalamus-harness", upgrade);
    let listed = |name: &str| [name.to_owned()].into();
    assert!(live.names_final_refusals(Some(&listed(PRICES_FROM_THE_START))));
    assert!(!live.names_final_refusals(Some(&listed("account_continue"))));
    assert!(!live.names_final_refusals(None));
}
