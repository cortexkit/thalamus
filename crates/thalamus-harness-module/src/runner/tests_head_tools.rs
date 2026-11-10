//! A live session's routes to the providers that push it notices, kept open by the
//! session's keeper (`head_tools::keeper`) while no tool call opens them: from the module's
//! start, across a route closing, until the session ends. A provider's pushes on a kept
//! route reach the session as its notices, and a completion pushed again on a later route
//! reaches it once.
use super::stand_in::{owner, FakeProvider, Fixture, ProviderHandle, StandInHost};
use super::*;
use crate::head_tools::{HeadTools, ToolOp};
use crate::native_tools::{OpenedRoute, Outcome, Provider, Route};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// One session route the stand-in provider opened.
struct Opened {
    module: String,
    bind: subc_protocol::BindIdentity,
    scope: crate::management::SessionScope,
    /// The route's push side, until the test closes the route.
    pushes: Option<tokio::sync::mpsc::Sender<Value>>,
    closed: Arc<AtomicBool>,
}

/// The fake tool provider, whose `aft` declares that it pushes session notices, as AFT's
/// manifest does. It keeps each session route's push side, so a test can push frames on
/// the route as AFT pushes a background command's completion, or close the route as an
/// AFT or module restart does.
struct Notifying {
    inner: ProviderHandle,
    opened: Mutex<Vec<Opened>>,
    /// When each session route to `aft` was asked for, whether it opened or not.
    attempts: Mutex<Vec<Instant>>,
    /// How many of the next session routes to `aft` fail to open.
    failing: Mutex<usize>,
}

/// A route that closes when the test closes it, or its lane does.
struct Closable {
    inner: Arc<dyn Route>,
    closed: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Route for Closable {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome> {
        if self.is_closed() {
            return Err(Outcome::ProviderUnavailable {
                provider: "aft".into(),
                message: "the route closed".into(),
            });
        }
        self.inner.request(body, timeout).await
    }
    async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl Provider for Notifying {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.inner.modules().await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        self.inner.system_text_default_modules().await
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        if capability == "session-notices/v1" {
            return Ok(vec!["aft".into()]);
        }
        self.inner.modules_providing(capability).await
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        self.inner.execution_modes().await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        // A catalog read binds no session.
        let (Some(bind), Some(scope)) = (bind, scope) else {
            return self.inner.open(module_id, bind, scope).await;
        };
        if module_id == "aft" {
            self.attempts.lock().unwrap().push(Instant::now());
            let mut failing = self.failing.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return Err(Outcome::ProviderUnavailable {
                    provider: "aft".into(),
                    message: "down".into(),
                });
            }
        }
        let mut opened = self.inner.open(module_id, Some(bind), Some(scope)).await?;
        let (pushes, received) = tokio::sync::mpsc::channel(64);
        let closed = Arc::new(AtomicBool::new(false));
        opened.pushes = received;
        opened.route = Arc::new(Closable {
            inner: opened.route,
            closed: closed.clone(),
        });
        self.opened.lock().unwrap().push(Opened {
            module: module_id.into(),
            bind: bind.clone(),
            scope: scope.clone(),
            pushes: Some(pushes),
            closed,
        });
        Ok(opened)
    }
}

impl Notifying {
    /// How many routes to `module` were opened for bound session `session`.
    fn routes(&self, module: &str, session: &str) -> usize {
        let opened = self.opened.lock().unwrap();
        opened
            .iter()
            .filter(|route| route.module == module && route.bind.session == session)
            .count()
    }

    /// Push `frame` on the newest route to `module` for bound session `session`.
    async fn push(&self, module: &str, session: &str, frame: Value) {
        let pushes = {
            let opened = self.opened.lock().unwrap();
            opened
                .iter()
                .rev()
                .find(|route| route.module == module && route.bind.session == session)
                .and_then(|route| route.pushes.clone())
                .unwrap_or_else(|| panic!("no open route to {module} for {session}"))
        };
        pushes.send(frame).await.unwrap();
    }

    /// Close every route to `module` for bound session `session`: it says it closed and
    /// hands over no more pushes, as a route does when its provider or the module stops.
    fn close(&self, module: &str, session: &str) {
        let mut opened = self.opened.lock().unwrap();
        for route in opened
            .iter_mut()
            .filter(|route| route.module == module && route.bind.session == session)
        {
            route.closed.store(true, Ordering::SeqCst);
            route.pushes = None;
        }
    }

    /// When each session route to `aft` asked for since `since` was asked for.
    fn attempts_since(&self, since: Instant) -> Vec<Instant> {
        let attempts = self.attempts.lock().unwrap();
        attempts.iter().copied().filter(|at| *at >= since).collect()
    }
}

/// A runner whose tool provider is [`Notifying`], over one stand-in OpenCode 2 host.
fn notifying_fixture() -> (Fixture, Arc<Notifying>) {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = StandInHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let notifying = Arc::new(Notifying {
        inner: ProviderHandle(provider.clone()),
        opened: Mutex::default(),
        attempts: Mutex::default(),
        failing: Mutex::new(0),
    });
    let tick = clock.clone();
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            host.clone() as Arc<dyn host::Host>,
        )]),
        Some(notifying.clone() as Arc<dyn Provider>),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    super::test_providers::attach_to_runner(
        &runner,
        &store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    host.serve(&runner);
    let f = Fixture {
        _dir: dir,
        runner,
        host,
        provider,
        clock,
        store,
        ledger,
    };
    (f, notifying)
}

/// The fixture's session once its first turn ended, under the worker plan fixture
/// (`broca-worker.json`, whose `bash` tool `aft` serves) naming `aft` as a sender that may
/// start a run. Answers the session's reference and the session id its routes bind, which
/// AFT echoes in a push.
async fn idle_session(f: &Fixture) -> (String, String) {
    let mut plan = super::tests::worker_plan();
    plan["senders"] = json!([{"module": "aft", "idle_start": true}]);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first", "send_id": "a", "plan": plan}),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    assert!(!f.host.session(|s| s.busy), "the first turn still runs");
    let bound = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .session_bind()
        .identity
        .session;
    (reference, bound)
}

/// The module's plan tool calls for the fixture's host, as the module starts them.
fn module_tools(f: &Fixture) -> Arc<HeadTools> {
    HeadTools::new(
        f.runner.clone(),
        Arc::new(crate::bridge::shim_v4::Transport::default()),
        f.ledger.clone(),
        Some(f.host.clone() as Arc<dyn host::Host>),
    )
}

/// A finished background command's push, as AFT words it, for bound session `bound`.
fn completion(bound: &str, task: &str, output: &str) -> Value {
    json!({"type": "bash_completed", "task_id": task, "session_id": bound,
        "status": "completed", "exit_code": 0, "command": "make", "output_preview": output,
        "output_truncated": false, "tokens_skipped": false, "live_descendants": null})
}

/// The session's sends from `aft`.
fn aft_sends(f: &Fixture, reference: &str) -> Vec<Value> {
    let sends: Vec<Value> = f.runner.store.read(reference, |tx| tx.sends()).unwrap();
    sends
        .into_iter()
        .filter(|send| send["sender"] == "aft")
        .collect()
}

/// The session's send id for `aft`'s notice of `send_id`.
fn aft_send_id(send_id: &str) -> Value {
    json!(json!(["aft", send_id]).to_string())
}

/// Wait up to `seconds` for `found` to answer something.
async fn until<T>(what: &str, seconds: u64, found: impl Fn() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        if let Some(found) = found() {
            return found;
        }
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Mark the session ended, as the runner does when it closes it.
fn end(f: &Fixture, reference: &str) {
    f.runner
        .store
        .write(reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.ended_reason = Some("closed".into());
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
}

/// At the module's start, an idle session whose plan names `aft` as a sender gets its
/// route to `aft` opened with no tool call, and a completion `aft` pushes on it wakes the
/// session as `aft`'s notice. Before keepers, nothing opened the route until the session's
/// next tool call, so a completion pushed after a restart never reached it.
#[tokio::test]
async fn an_idle_sessions_notice_route_opens_at_start_and_a_completion_on_it_wakes_it() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    assert_eq!(provider.routes("aft", &bound), 0, "a route opened early");
    let _tools = module_tools(&f);
    until("the session's route to aft never opened", 10, || {
        (provider.routes("aft", &bound) > 0).then_some(())
    })
    .await;
    let calls = f.provider.requests.lock().unwrap().clone();
    assert!(
        calls.iter().all(|(_, body)| body["name"] != "bash"),
        "a tool call ran: {calls:?}"
    );
    provider
        .push("aft", &bound, completion(&bound, "bgb-1", "BUILD_DONE"))
        .await;
    let sent = until("aft's completion never became a send", 10, || {
        Some(aft_sends(&f, &reference)).filter(|sent| !sent.is_empty())
    })
    .await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["send_id"], aft_send_id("bash_completed:bgb-1"));
    assert_eq!(sent[0]["marks"], json!({"notice": true}));
    until("the notice started no run", 10, || {
        f.host.session(|s| s.busy).then_some(())
    })
    .await;
}

/// A kept route carries the same bind identity and scope as the route a tool call of the
/// session opens: AFT hands over the completions it held for a session only on a route
/// whose root, principal, harness and session match the route the command ran on.
#[tokio::test]
async fn a_kept_route_binds_as_the_sessions_tool_calls_do() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let native = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    // Tools with no host of their own keep no routes: only the call opens one.
    let transport = Arc::new(crate::bridge::shim_v4::Transport::default());
    transport.set_ingest(f.runner.clone());
    let calling = HeadTools::new(f.runner.clone(), transport, f.ledger.clone(), None);
    let answer = calling
        .call(
            calling.notice_target(&reference),
            &reference,
            &native,
            ToolOp::Execute,
            &json!({"call_id": "call-1", "tool": "bash", "args": {"command": "true"}}),
        )
        .await
        .unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(provider.routes("aft", &bound), 1);
    provider.close("aft", &bound);
    drop(calling);
    let _tools = module_tools(&f);
    until("the keeper never opened the session's route", 10, || {
        (provider.routes("aft", &bound) == 2).then_some(())
    })
    .await;
    let opened = provider.opened.lock().unwrap();
    let routes: Vec<&Opened> = opened
        .iter()
        .filter(|route| route.module == "aft" && route.bind.session == bound)
        .collect();
    let bound_as = |route: &Opened| {
        (
            serde_json::to_value(&route.bind).unwrap(),
            route.scope.clone(),
        )
    };
    assert_eq!(bound_as(routes[1]), bound_as(routes[0]));
}

/// A kept route that closes is opened again after a wait that starts at a second and
/// doubles while opening fails, and a completion pushed on the new route reaches the
/// session.
#[tokio::test]
async fn a_closed_route_is_opened_again_with_backoff_and_carries_the_next_completion() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let _tools = module_tools(&f);
    until("the session's route to aft never opened", 10, || {
        (provider.routes("aft", &bound) == 1).then_some(())
    })
    .await;
    // The next two opens fail, as while AFT restarts.
    *provider.failing.lock().unwrap() = 2;
    let closed_at = Instant::now();
    provider.close("aft", &bound);
    until("the route was never opened again", 20, || {
        (provider.routes("aft", &bound) == 2).then_some(())
    })
    .await;
    let attempts = provider.attempts_since(closed_at);
    assert_eq!(attempts.len(), 3, "{attempts:?}");
    let waits: Vec<Duration> = std::iter::once(closed_at)
        .chain(attempts.iter().copied())
        .zip(attempts.iter().copied())
        .map(|(before, at)| at - before)
        .collect();
    for (wait, least) in waits.iter().zip([1, 2, 4]) {
        let least = Duration::from_secs(least);
        assert!(
            *wait >= least - Duration::from_millis(50) && *wait < least * 2,
            "waits {waits:?}: expected about {least:?}"
        );
    }
    provider
        .push("aft", &bound, completion(&bound, "bgb-2", "AFTER_REOPEN"))
        .await;
    let sent = until(
        "the completion on the reopened route never arrived",
        10,
        || Some(aft_sends(&f, &reference)).filter(|sent| !sent.is_empty()),
    )
    .await;
    assert_eq!(sent[0]["send_id"], aft_send_id("bash_completed:bgb-2"));
}

/// A session that ended before the module started gets no keeper and no route. A kept
/// session that ends is let go: its keeper stops, its route closes, and nothing opens it
/// again.
#[tokio::test]
async fn an_ended_sessions_keeper_stops_and_opens_nothing() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    end(&f, &reference);
    let tools = module_tools(&f);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        provider.routes("aft", &bound),
        0,
        "an ended session's route opened"
    );
    assert!(tools.kept_sessions().is_empty(), "an ended session is kept");

    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    until("the session's route to aft never opened", 10, || {
        (provider.routes("aft", &bound) == 1).then_some(())
    })
    .await;
    assert_eq!(tools.kept_sessions(), vec![reference.clone()]);
    end(&f, &reference);
    tools.let_go().await;
    until("the ended session's keeper never stopped", 10, || {
        tools.kept_sessions().is_empty().then_some(())
    })
    .await;
    assert!(
        provider.opened.lock().unwrap()[0]
            .closed
            .load(Ordering::SeqCst),
        "the ended session's route stayed open"
    );
    let after = Instant::now();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(provider.routes("aft", &bound), 1, "the route opened again");
    assert!(provider.attempts_since(after).is_empty());
}

/// A completion pushed again on a later route, as AFT hands over again what it held, is
/// delivered once: on a route the keeper opened again in the same lane, and on the route
/// a restarted module opens, whose new lane knows nothing of what the last one reported,
/// so the runner's durable per-push receipts still recognize it.
#[tokio::test]
async fn a_completion_pushed_again_after_a_reopen_is_delivered_once() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    until("the session's route to aft never opened", 10, || {
        (provider.routes("aft", &bound) == 1).then_some(())
    })
    .await;
    let pushed = completion(&bound, "bgb-1", "ONCE_ONLY");
    provider.push("aft", &bound, pushed.clone()).await;
    until("the completion never became a send", 10, || {
        (aft_sends(&f, &reference).len() == 1).then_some(())
    })
    .await;
    until("the notice started no run", 10, || {
        f.host.session(|s| s.busy).then_some(())
    })
    .await;
    f.host.answer(&f.host.only(), "seen");
    f.observe(&reference).await;

    // The route closes, the keeper opens it again, and the completion comes again.
    provider.close("aft", &bound);
    until("the route was never opened again", 10, || {
        (provider.routes("aft", &bound) == 2).then_some(())
    })
    .await;
    provider.push("aft", &bound, pushed.clone()).await;

    // The module restarts, and the completion comes again on its new route.
    drop(tools);
    provider.close("aft", &bound);
    let _tools = module_tools(&f);
    until("the restarted module never opened the route", 10, || {
        (provider.routes("aft", &bound) == 3).then_some(())
    })
    .await;
    provider.push("aft", &bound, pushed).await;
    // A route's notices go one at a time, in order: once a later completion's notice is
    // sent, the repeated one before it was dealt with.
    tokio::time::sleep(Duration::from_millis(300)).await;
    provider
        .push("aft", &bound, completion(&bound, "bgb-2", "AFTER"))
        .await;
    let sent = until("the later completion never became a send", 10, || {
        Some(aft_sends(&f, &reference)).filter(|sent| sent.len() >= 2)
    })
    .await;
    let ids: Vec<&Value> = sent.iter().map(|send| &send["send_id"]).collect();
    assert_eq!(
        ids,
        [
            &aft_send_id("bash_completed:bgb-1"),
            &aft_send_id("bash_completed:bgb-2")
        ]
    );
    let delivered = f.host.session(|s| {
        s.rows
            .iter()
            .filter(|row| row.to_string().contains("ONCE_ONLY"))
            .count()
    });
    assert_eq!(delivered, 1, "the completion reached the host twice");
}

/// Records acknowledgements on the same session-bound route that offered the pushes.
struct AckRoute {
    runner: Arc<Runner>,
    reference: String,
    calls: Mutex<Vec<Value>>,
    unsupported: bool,
    /// The catalog preset the lane calls under, which each acknowledgement must name.
    preset: Option<String>,
}

#[async_trait::async_trait]
impl Route for AckRoute {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        assert_eq!(body["name"], "bash_ack_completions");
        match &self.preset {
            Some(preset) => assert_eq!(body["preset"], json!(preset), "{body}"),
            None => assert!(body.get("preset").is_none(), "{body}"),
        }
        assert_eq!(
            body.as_object().unwrap().len(),
            2 + usize::from(self.preset.is_some()),
            "session must come from the route bind"
        );
        assert_eq!(body["arguments"].as_object().unwrap().len(), 1);
        let guard = tokio::time::timeout(Duration::from_secs(1), self.runner.lock(&self.reference))
            .await
            .expect("ack called while holding the session lock");
        drop(guard);
        let taken = self
            .runner
            .store
            .snapshot(&self.reference, |tx| tx.provider_notice_keys("aft"))
            .unwrap();
        for id in body["arguments"]["task_ids"].as_array().unwrap() {
            assert!(
                taken.contains(&format!("bash_completed:{}", id.as_str().unwrap())),
                "ack preceded commit: {body}"
            );
        }
        self.calls.lock().unwrap().push(body.clone());
        if self.unsupported {
            return Err(Outcome::ProviderError {
                code: "unknown_tool".into(),
                message: "not admitted yet".into(),
                detail: Value::Null,
            });
        }
        Ok(json!({"acked_task_ids": body["arguments"]["task_ids"], "acked_matches": []}))
    }
    async fn close(&self) {}
}

fn ack_route(f: &Fixture, reference: &str, unsupported: bool) -> Arc<AckRoute> {
    Arc::new(AckRoute {
        runner: f.runner.clone(),
        reference: reference.into(),
        calls: Mutex::default(),
        unsupported,
        preset: None,
    })
}

async fn intake(tools: &HeadTools, route: &AckRoute, bound: &str, batch: &[Value]) {
    // A fresh cache forces the durable filter to decide, as a replacement lane does.
    crate::native_tools::send_notice_batch(
        &tools.notice_target(&route.reference),
        route,
        bound,
        "aft",
        route.preset.as_deref(),
        batch,
        &Mutex::default(),
    )
    .await;
}

/// A lane bound under a scope calls its tools under a catalog preset, and the provider
/// refuses a call on that route that names none (`invalid_request`). The acknowledgement
/// is such a call, so it names the lane's preset.
#[tokio::test]
async fn a_completion_acknowledgement_names_the_lanes_catalog_preset() {
    let (f, _) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    let route = Arc::new(AckRoute {
        preset: Some("runner_head".into()),
        ..Arc::into_inner(ack_route(&f, &reference, false)).unwrap()
    });
    intake(
        &tools,
        &route,
        &bound,
        &[completion(&bound, "bgb-preset", "PRESET_ONLY")],
    )
    .await;
    let calls = route.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["preset"], "runner_head", "{}", calls[0]);
}

async fn finish_notice_turn(f: &Fixture, reference: &str) {
    f.host.answer(&f.host.only(), "seen");
    f.observe(reference).await;
}

#[tokio::test]
async fn provider_notice_keys_dedupe_across_different_batches() {
    let (f, _) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, false);
    let first = completion(&bound, "bgb-one", "ONE_ONLY");
    let repeated = completion(&bound, "bgb-two", "TWO_ONLY");
    intake(&tools, &route, &bound, &[first, repeated.clone()]).await;
    finish_notice_turn(&f, &reference).await;
    let running = json!({"type":"bash_long_running", "session_id":bound, "task_id":"running", "command":"sleep", "elapsed_ms":300000});
    let watched = json!({"type":"bash_pattern_match", "session_id":bound, "task_id":"watch", "watch_id":"w", "match_text":"ready", "context":"ready", "once":true, "match_offset":0});
    let other_session = completion("elsewhere", "foreign", "FOREIGN");
    let mut malformed = completion(&bound, "malformed", "MALFORMED");
    malformed.as_object_mut().unwrap().remove("exit_code");
    intake(
        &tools,
        &route,
        &bound,
        &[
            repeated,
            completion(&bound, "bgb-three", "THREE_ONLY"),
            running,
            watched,
            other_session,
            malformed,
        ],
    )
    .await;
    finish_notice_turn(&f, &reference).await;
    let calls = route.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call["arguments"]["task_ids"].clone())
            .collect::<Vec<_>>(),
        [
            json!(["bgb-one", "bgb-two"]),
            json!(["bgb-two", "bgb-three"])
        ]
    );
    let sent = aft_sends(&f, &reference);
    assert_eq!(
        sent.len(),
        4,
        "two completion sends and two status sends: {sent:?}"
    );
    assert!(sent
        .iter()
        .any(|send| send["send_id"] == aft_send_id("bash_completed:bgb-three")));
    let delivered = f.host.session(|s| {
        s.rows
            .iter()
            .filter(|row| row.to_string().contains("TWO_ONLY"))
            .count()
    });
    assert_eq!(
        delivered, 1,
        "the repeated completion reached the host twice"
    );
}

#[tokio::test]
async fn provider_notice_keys_survive_a_dropped_lane() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    until("the original lane never opened", 10, || {
        (provider.routes("aft", &bound) == 1).then_some(())
    })
    .await;
    let route = ack_route(&f, &reference, false);
    intake(
        &tools,
        &route,
        &bound,
        &[completion(&bound, "old", "OLD_ONCE")],
    )
    .await;
    finish_notice_turn(&f, &reference).await;
    tools.forget(&reference);
    provider.close("aft", &bound);
    let replacement = module_tools(&f);
    intake(
        &replacement,
        &route,
        &bound,
        &[
            completion(&bound, "old", "OLD_ONCE"),
            completion(&bound, "new", "NEW"),
        ],
    )
    .await;
    assert_eq!(aft_sends(&f, &reference).len(), 2);
    assert_eq!(
        route.calls.lock().unwrap()[1]["arguments"]["task_ids"],
        json!(["old", "new"])
    );
    assert_eq!(
        f.host.session(|s| s
            .rows
            .iter()
            .filter(|row| row.to_string().contains("OLD_ONCE"))
            .count()),
        1
    );
}

#[tokio::test]
async fn provider_notice_keys_survive_a_module_restart_on_the_same_store() {
    let (mut f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, false);
    intake(
        &tools,
        &route,
        &bound,
        &[completion(&bound, "old", "RESTART_ONCE")],
    )
    .await;
    finish_notice_turn(&f, &reference).await;
    drop(route);
    drop(tools);
    provider.close("aft", &bound);
    let clock = f.clock.clone();
    f.runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            f.host.clone() as Arc<dyn host::Host>,
        )]),
        Some(provider as Arc<dyn Provider>),
        Arc::new(move || clock.load(Ordering::SeqCst)),
    )
    .unwrap();
    super::test_providers::attach_to_runner(
        &f.runner,
        &f.store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    f.host.serve(&f.runner);
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, false);
    intake(
        &tools,
        &route,
        &bound,
        &[
            completion(&bound, "old", "RESTART_ONCE"),
            completion(&bound, "new", "AFTER_RESTART"),
        ],
    )
    .await;
    assert_eq!(aft_sends(&f, &reference).len(), 2);
    assert_eq!(
        f.host.session(|s| s
            .rows
            .iter()
            .filter(|row| row.to_string().contains("RESTART_ONCE"))
            .count()),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_notice_ack_waits_for_the_send_transaction_to_commit() {
    let (f, _) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, false);
    let (entered, release) =
        store::provider_notice_keys::hold_next_commit(&f._dir.path().join("store.db"));
    let mut task = {
        let route = route.clone();
        let bound = bound.clone();
        tokio::spawn(async move {
            intake(
                &tools,
                &route,
                &bound,
                &[completion(&bound, "held", "COMMIT_FIRST")],
            )
            .await
        })
    };
    tokio::select! {
        entered = entered => entered.unwrap(),
        result = &mut task => panic!("notice ended before reaching the held commit: {result:?}"),
    }
    assert!(
        route.calls.lock().unwrap().is_empty(),
        "ack escaped before commit"
    );
    let connection = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let visible: u64 = connection
        .query_row(
            "SELECT count(*) FROM harness_runner_provider_notice_key",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(visible, 0, "receipt already committed during hold");
    release.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(route.calls.lock().unwrap().len(), 1);
    assert_eq!(aft_sends(&f, &reference).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn provider_notice_held_then_dropped_for_an_unnamed_provider_is_not_acked() {
    let (f, _) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders = Vec::new().into();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, false);
    intake(
        &tools,
        &route,
        &bound,
        &[completion(&bound, "ungranted", "NEVER_STORED")],
    )
    .await;
    assert!(route.calls.lock().unwrap().is_empty());
    assert!(aft_sends(&f, &reference).is_empty());
    assert!(f
        .runner
        .store
        .snapshot(&reference, |tx| tx.provider_notice_keys("aft"))
        .unwrap()
        .is_empty());
}

#[derive(Clone, Default)]
struct AckLog(Arc<Mutex<Vec<(tracing::Level, String)>>>);
impl crate::test_tracing::Capture for AckLog {
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != "native_tools" {
            return;
        }
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message.0));
    }
}

#[tokio::test]
async fn provider_notice_unknown_ack_tool_is_quiet_and_leaves_the_send_delivered() {
    let (f, _) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    let tools = module_tools(&f);
    let route = ack_route(&f, &reference, true);
    let log = AckLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let pushed = completion(&bound, "unknown-ack", "DELIVERED_ANYWAY");
    intake(&tools, &route, &bound, std::slice::from_ref(&pushed)).await;
    finish_notice_turn(&f, &reference).await;
    intake(&tools, &route, &bound, &[pushed]).await;
    assert_eq!(
        route.calls.lock().unwrap().len(),
        2,
        "each new offer gets one ack attempt, with no retry loop"
    );
    assert_eq!(aft_sends(&f, &reference).len(), 1);
    assert_eq!(
        f.host.session(|s| s
            .rows
            .iter()
            .filter(|row| row.to_string().contains("DELIVERED_ANYWAY"))
            .count()),
        1
    );
    let logs = log.0.lock().unwrap();
    assert!(
        !logs.iter().any(|(level, _)| *level == tracing::Level::WARN),
        "unknown_tool must not warn: {logs:?}"
    );
    assert!(
        logs.iter()
            .filter(|(level, message)| *level == tracing::Level::INFO
                && message.contains("does not support completion acknowledgements"))
            .count()
            <= 1,
        "unsupported ack logged per call: {logs:?}"
    );
}

#[tokio::test]
async fn provider_notice_keys_are_scoped_and_erased_with_runner_content_at_retention() {
    let (f, _) = notifying_fixture();
    let (reference, _) = idle_session(&f).await;
    for session in [&reference, "another-session"] {
        f.runner
            .store
            .write(session, |tx| {
                tx.take_provider_notice_keys("aft", &["bash_completed:shared-task".into()])?;
                tx.take_provider_notice_keys(
                    "other-provider",
                    &["bash_completed:shared-task".into()],
                )
            })
            .unwrap();
    }
    f.runner
        .store
        .write(&reference, |tx| tx.erase_content())
        .unwrap();
    for provider in ["aft", "other-provider"] {
        assert!(f
            .runner
            .store
            .snapshot(&reference, |tx| tx.provider_notice_keys(provider))
            .unwrap()
            .is_empty());
        assert_eq!(
            f.runner
                .store
                .snapshot("another-session", |tx| tx.provider_notice_keys(provider))
                .unwrap()
                .len(),
            1
        );
    }
}
