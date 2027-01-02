//! Reply custody (tool-provider §3, §7.1) as the lane uses it: a session's call route
//! opts in only when the frozen catalog declares `reply_custody` with `late_results` and
//! `call_key`, and a keyed call whose opted-in route closes for any reason but scope end
//! waits on the provider's late-results feed for its own entry, until its reply deadline.
use super::*;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};
use subc_client_rs::{consumer::RouteEndReason, RouteCloseReason};

/// How the stand-in provider answers a `bash` call.
#[derive(Clone)]
enum Reply {
    /// The route closes under the call with this unknown outcome. On an opted-in route
    /// the call keeps running; the test writes its entry when it "finishes".
    Close(Outcome),
    /// A direct reply. On an opted-in route the provider also writes the same outcome
    /// to its feed, as every keyed outcome there is.
    Direct(Value),
    Reload {
        then: Value,
        bind_v1: bool,
        catalog_format: Option<&'static str>,
    },
}

/// One module's catalog as the stand-in serves it.
#[derive(Clone)]
struct Module {
    capabilities: Value,
    tool: &'static str,
    execution_mode: Option<&'static str>,
    result_format: Option<&'static str>,
}

/// A tool provider that serves reply custody the way the contract describes it, for the
/// routes that opt in, and records how each route was opened.
#[derive(Default)]
struct Custodial {
    modules: std::sync::Mutex<HashMap<String, Module>>,
    reply: std::sync::Mutex<Option<Reply>>,
    /// Each route open: the module and how it was opened (`catalog`, `plain`, `custody`).
    opens: std::sync::Mutex<Vec<(String, &'static str)>>,
    /// Every request that reached the provider, with whether its route opted in.
    requests: std::sync::Mutex<Vec<(bool, Value)>>,
    entries: std::sync::Mutex<Vec<LateEntry>>,
    acks: std::sync::Mutex<Vec<u64>>,
    check_ack_ledger: std::sync::Mutex<Option<SharedLedger>>,
    bind_v1: std::sync::atomic::AtomicBool,
}

impl Custodial {
    fn new(modules: &[(&str, Module)]) -> Arc<Self> {
        let provider = Self::default();
        *provider.modules.lock().unwrap() = modules
            .iter()
            .map(|(id, module)| ((*id).to_owned(), module.clone()))
            .collect();
        Arc::new(provider)
    }

    fn reply(&self, reply: Reply) {
        *self.reply.lock().unwrap() = Some(reply);
    }

    /// The call `key` finished at the provider: its entry joins the feed.
    fn finish(&self, key: &str, text: &str) {
        let mut entries = self.entries.lock().unwrap();
        let event = format!("event-{}", entries.len());
        entries.push(
            LateEntry::new(
                "result",
                "reserved:prefrontal-core",
                "agent-scope",
                9,
                format!("reserved:{}", crate::MODULE_ID),
                key,
                event,
                100,
            )
            .with_result(json!({"content":[{"type":"text","text":text}]})),
        );
    }

    fn opened(&self, module: &str) -> Vec<&'static str> {
        self.opens
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| id == module)
            .map(|(_, kind)| *kind)
            .collect()
    }

    fn named(&self, name: &str) -> Vec<(bool, Value)> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == name)
            .cloned()
            .collect()
    }

    fn route(self: &Arc<Self>, module: &str, kind: &'static str) -> OpenedRoute {
        self.opens.lock().unwrap().push((module.to_owned(), kind));
        OpenedRoute {
            route: Arc::new(CustodialRoute {
                provider: self.clone(),
                module: module.to_owned(),
                custody: kind == "custody",
                bind_v1: self.bind_v1.load(std::sync::atomic::Ordering::SeqCst),
                closed: Default::default(),
            }),
            pushes: mpsc::channel(1).1,
        }
    }
}

struct CustodialRoute {
    provider: Arc<Custodial>,
    module: String,
    custody: bool,
    bind_v1: bool,
    closed: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl Route for CustodialRoute {
    fn declares_tool_result_v1(&self) -> bool {
        self.bind_v1
    }

    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        let provider = &self.provider;
        provider
            .requests
            .lock()
            .unwrap()
            .push((self.custody, body.clone()));
        let module = provider.modules.lock().unwrap()[&self.module].clone();
        match body["name"].as_str().unwrap_or_default() {
            "tool.catalog" => {
                let mut tool = json!({"name": module.tool, "description": "work",
                    "semantics": 1, "schema_digest": "a".repeat(64), "capabilities": [],
                    "input_schema": {"type": "object"}, "reply": {"max_ms": 60_000}});
                if let Some(mode) = module.execution_mode {
                    tool["execution_mode"] = json!(mode);
                }
                if let Some(format) = module.result_format {
                    tool["result_format"] = json!(format);
                }
                Ok(json!({"generation": "custody", "catalog_digest": "custody",
                    "capabilities": module.capabilities, "tools": [tool]}))
            }
            "late_results" => {
                let since = body["arguments"]["since"]["seq"].as_u64().unwrap_or(0) as usize;
                let entries = provider.entries.lock().unwrap();
                Ok(json!(LateResultsReply {
                    entries: entries[since..].to_vec(),
                    cursor: Cursor {
                        provider_incarnation: "first".into(),
                        seq: entries.len() as u64,
                    },
                    more: false,
                }))
            }
            "late_results.ack" => {
                let seq = body["arguments"]["through"]["seq"].as_u64().unwrap();
                if let Some(ledger) = provider.check_ack_ledger.lock().unwrap().as_ref() {
                    let ledger = ledger.lock().unwrap();
                    let cursor = ledger.late_cursor(&self.module).unwrap().unwrap();
                    let cursor: Cursor = serde_json::from_str(&cursor).unwrap();
                    assert_eq!(cursor.seq, seq, "persist the cursor before ACK");
                    for entry in &*provider.entries.lock().unwrap() {
                        let rows = ledger.late_entries(&self.module, &entry.call_key).unwrap();
                        assert_eq!(rows.len(), 1, "persist the raw entry before ACK");
                        let stored: Value = serde_json::from_str(&rows[0]).unwrap();
                        assert_eq!(stored, json!(entry));
                    }
                }
                provider.acks.lock().unwrap().push(seq);
                Ok(json!({}))
            }
            "tool.withdraw" => Ok(json!({"answer": "withdrawn"})),
            name if name == module.tool => {
                let key = body["call_key"].as_str().unwrap().to_owned();
                let reply = provider
                    .reply
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("a scripted reply");
                match reply {
                    Reply::Close(outcome) => {
                        self.closed
                            .store(true, std::sync::atomic::Ordering::Release);
                        Err(outcome)
                    }
                    Reply::Direct(reply) => {
                        if self.custody {
                            provider.finish(&key, reply["content"][0]["text"].as_str().unwrap());
                        }
                        Ok(reply)
                    }
                    Reply::Reload {
                        then,
                        bind_v1,
                        catalog_format,
                    } => {
                        provider.reply(Reply::Direct(then));
                        provider
                            .bind_v1
                            .store(bind_v1, std::sync::atomic::Ordering::SeqCst);
                        provider
                            .modules
                            .lock()
                            .unwrap()
                            .get_mut(&self.module)
                            .unwrap()
                            .result_format = catalog_format;
                        Err(Outcome::ProviderError {
                            code: "module_reloading".into(),
                            message: "the request was not forwarded".into(),
                            detail: Value::Null,
                        })
                    }
                }
            }
            _ => Err(Outcome::Cancelled),
        }
    }
    async fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
    }
    fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }
}

#[async_trait]
impl Provider for Arc<Custodial> {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.modules.lock().unwrap().keys().cloned().collect())
    }
    async fn open(
        &self,
        module_id: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        Ok(self.route(module_id, "plain"))
    }
    async fn open_catalog(
        &self,
        module_id: &str,
        _: &subc_protocol::BindIdentity,
        _: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, RouteOpenError> {
        Ok(self.route(module_id, "catalog"))
    }
    async fn open_custody(
        &self,
        module_id: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        Ok(self.route(module_id, "custody"))
    }
}

#[derive(Default)]
struct Notices(std::sync::Mutex<Vec<ProviderNotice>>);

#[async_trait]
impl NoticeSender for Notices {
    async fn send(&self, _: &str, notice: &ProviderNotice) -> bool {
        self.0.lock().unwrap().push(notice.clone());
        true
    }
}

fn declaring(capabilities: Value) -> Module {
    Module {
        capabilities,
        tool: "bash",
        execution_mode: None,
        result_format: None,
    }
}

fn custody() -> Module {
    declaring(json!({"late_results": true, "call_key": true, "reply_custody": true}))
}

fn session() -> SessionHandle {
    SessionHandle {
        id: SessionId("s".into()),
        native_id: NativeSessionId("native".into()),
        host: HostHandle {
            id: HostId("h".into()),
            harness: HarnessIdentity::Opencode2,
        },
    }
}

fn closed_by(reason: RouteEndReason) -> Outcome {
    Outcome::unknown_with_route_end(
        "provider_route_closed",
        json!({"cause": "route_closed"}),
        Some(reason),
    )
}

struct Rig {
    _root: tempfile::TempDir,
    provider: Arc<Custodial>,
    lane: Arc<Lane>,
    notices: Arc<Notices>,
}

async fn rig(modules: &[(&str, Module)]) -> Rig {
    let (root, ledger) = tests::freeze_ledger();
    let provider = Custodial::new(modules);
    let selections: Vec<Selection> = modules
        .iter()
        .map(|(id, _)| serde_json::from_value(json!({"module_id": id, "allow": "all"})).unwrap())
        .collect();
    let lane = Lane::freeze(
        Arc::new(provider.clone()),
        ledger,
        tests::scope(),
        &selections,
        SessionBind::new(tool_harness(), "native"),
    )
    .await
    .unwrap();
    Rig {
        _root: root,
        provider,
        lane,
        notices: Default::default(),
    }
}

impl Rig {
    /// Start call `key` of `tool`, as a recorded call whose host the restart in progress
    /// keeps when `kept_restart` says so.
    fn start(
        &self,
        tool: &'static str,
        key: &'static str,
        kept_restart: bool,
    ) -> tokio::task::JoinHandle<Outcome> {
        let lane = self.lane.clone();
        let target = NoticeTarget::Runner(self.notices.clone());
        tokio::spawn(async move {
            let kept = move || kept_restart;
            lane.execute_identified(
                target,
                session(),
                tool,
                CallIdentity {
                    tool_call_id: key,
                    call_key: key,
                    record: None,
                    step: None,
                    image_types: None,
                    log: None,
                    cancelled: None,
                    upgrade: None,
                    late_ready: None,
                    kept_restart: Some(&kept),
                    dispatch: None,
                    cut: crate::native_tools::result_intake::CutSettings::shared(),
                    hooks: Default::default(),
                },
                json!({}),
            )
            .await
            .outcome
        })
    }

    async fn sent(&self, tool: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.provider.named(tool).is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the call never reached its provider");
    }
}

fn text(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Completed { result } => result["content"][0]["text"].as_str().unwrap(),
        other => panic!("the call didn't complete: {other:?}"),
    }
}

#[tokio::test]
async fn tool_result_dispatch_uses_the_frozen_catalog_and_the_bind_that_received_the_call() {
    // Only a legacy reading takes `output` before `content`, so what is kept shows which
    // format was used.
    let payload = json!({"content":[{"type":"text","text":"short"}],
        "output":"y".repeat(51_201),
        "structuredContent":{"blob":"x".repeat(60_000)}});
    for (declared, bind) in [None, Some("future/v2"), Some("tool-result/v1")]
        .into_iter()
        .flat_map(|declared| [false, true].map(|bind| (declared, bind)))
    {
        let rig = rig(&[(
            "aft",
            Module {
                result_format: declared,
                ..custody()
            },
        )])
        .await;
        rig.provider
            .bind_v1
            .store(bind, std::sync::atomic::Ordering::SeqCst);
        let records = std::sync::Mutex::new(Vec::new());
        let record = |provider: &str, pin: &str, format: Format, _epoch| {
            assert_eq!(provider, "aft");
            records.lock().unwrap().push((
                pin.to_owned(),
                format,
                rig.provider.named("bash").len(),
            ));
            Ok(())
        };
        let run = |key| {
            rig.lane.execute_identified(
                NoticeTarget::Runner(rig.notices.clone()),
                session(),
                "bash",
                CallIdentity {
                    tool_call_id: key,
                    call_key: key,
                    record: Some(&record),
                    step: None,
                    image_types: None,
                    log: None,
                    cancelled: None,
                    upgrade: None,
                    late_ready: None,
                    kept_restart: None,
                    dispatch: None,
                    cut: crate::native_tools::result_intake::CutSettings::shared(),
                    hooks: Default::default(),
                },
                json!({}),
            )
        };
        let expected = |actual_bind| {
            if actual_bind && declared == Some("tool-result/v1") {
                Format::V1
            } else {
                Format::Legacy
            }
        };
        let check = |intake: Intake, format| {
            let Outcome::Completed { result } = intake.outcome else {
                panic!("the call did not complete: {:?}", intake.outcome);
            };
            assert_eq!(result["structuredContent"], payload["structuredContent"]);
            if format == Format::V1 {
                assert_eq!(intake.cut, None);
                assert_eq!(result["content"], payload["content"]);
            } else {
                assert_eq!(intake.cut, Some(ResultCut::new(0, 1)));
                assert_eq!(
                    result["content"],
                    json!([{"type":"text","text":"y".repeat(51_200)}, {"type":"text",
                        "text":"\n[The runner cut this result: 0 more lines (1 byte) were left out.]"}])
                );
            }
        };
        rig.provider.reply(Reply::Direct(payload.clone()));
        check(run("first/call").await, expected(bind));

        // The rejected send changes the bind and the live catalog, with no change to the
        // schema pin. The retried send must still use the offered tool's declaration.
        rig.provider.reply(Reply::Reload {
            then: payload.clone(),
            bind_v1: !bind,
            catalog_format: if declared == Some("tool-result/v1") {
                None
            } else {
                Some("tool-result/v1")
            },
        });
        check(run("reloaded/call").await, expected(!bind));
        let requests = rig.provider.named("bash");
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[1].1, requests[2].1,
            "same dispatch after a not-forwarded refusal"
        );
        let records = records.into_inner().unwrap();
        let mut expected_records = vec![(expected(bind), 0), (expected(bind), 1)];
        if expected(bind) != expected(!bind) {
            expected_records.push((expected(!bind), 2));
        }
        assert_eq!(
            records
                .iter()
                .map(|(_, format, count)| (*format, *count))
                .collect::<Vec<_>>(),
            expected_records
        );
        for (pin, _, _) in records {
            assert_eq!(requests[0].1["schema_pin"], pin);
            assert_eq!(requests[2].1["schema_pin"], pin);
        }
        assert_eq!(
            rig.provider.entries.lock().unwrap().len(),
            2,
            "only the forwarded calls executed"
        );
        assert_eq!(
            rig.provider.named("tool.catalog").len(),
            1,
            "do not re-read the changed catalog"
        );
    }
}

/// A keyed call on an opted-in route outlives the route closing under it: the lane
/// waits on the provider's feed for the call's own entry and answers with it, instead
/// of calling the call unknown, and acknowledges the entry once it is stored.
#[tokio::test(start_paused = true)]
async fn a_custody_call_whose_route_closes_takes_its_result_from_the_feed() {
    for reason in [
        RouteEndReason::ConnectionLost,
        RouteEndReason::Unknown,
        RouteEndReason::Daemon(RouteCloseReason::Restart),
        RouteEndReason::Daemon(RouteCloseReason::Disable),
    ] {
        let rig = rig(&[("aft", custody())]).await;
        rig.provider.reply(Reply::Close(closed_by(reason.clone())));
        let call = rig.start("bash", "msg/call-1", false);
        rig.sent("bash").await;
        assert!(
            rig.provider.named("bash")[0].0,
            "the call route didn't opt in"
        );
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(
            !call.is_finished(),
            "{reason:?}: a custody call ended while its entry could still arrive"
        );
        rig.provider
            .finish("msg/call-1", "FINISHED AFTER THE CLOSE");
        let outcome = tokio::time::timeout(Duration::from_secs(20), call)
            .await
            .expect("the call never took its custody entry")
            .unwrap();
        assert_eq!(text(&outcome), "FINISHED AFTER THE CLOSE", "{reason:?}");
        assert!(
            !rig.provider.acks.lock().unwrap().is_empty(),
            "the stored entry was never acknowledged"
        );
        assert!(rig.notices.0.lock().unwrap().is_empty());
    }
}

/// A stop of a call waiting on its custody entry can't reach the request, which ended
/// with its route, so the call is withdrawn from its provider as a held call is.
#[tokio::test(start_paused = true)]
async fn a_stop_while_waiting_on_custody_withdraws_the_call() {
    let rig = rig(&[("aft", custody())]).await;
    rig.provider
        .reply(Reply::Close(closed_by(RouteEndReason::ConnectionLost)));
    let call = rig.start("bash", "msg/call-1", false);
    rig.sent("bash").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    rig.lane.cancel("msg/call-1", Stop::Other).await;
    let outcome = tokio::time::timeout(Duration::from_secs(20), call)
        .await
        .expect("the stopped call never ended")
        .unwrap();
    assert!(matches!(outcome, Outcome::Cancelled), "{outcome:?}");
    let withdrawals = rig.provider.named("tool.withdraw");
    assert_eq!(withdrawals.len(), 1, "{withdrawals:?}");
    assert_eq!(withdrawals[0].1["arguments"]["call_key"], "msg/call-1");
}

/// The wait ends at the call's reply deadline: the call is then unknown, exactly as
/// without custody, and the entry that comes later reaches the session as a notice.
#[tokio::test(start_paused = true)]
async fn a_custody_wait_ends_unknown_at_the_deadline_and_the_late_entry_becomes_a_notice() {
    let rig = rig(&[("aft", custody())]).await;
    let closed = closed_by(RouteEndReason::ConnectionLost);
    rig.provider.reply(Reply::Close(closed.clone()));
    let started = tokio::time::Instant::now();
    let call = rig.start("bash", "msg/call-1", false);
    let outcome = tokio::time::timeout(Duration::from_secs(120), call)
        .await
        .expect("the wait outlived the deadline")
        .unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(60),
        "the call ended {:?} after it started, before its deadline",
        started.elapsed()
    );
    assert_eq!(json!(outcome), json!(closed));
    rig.provider
        .finish("msg/call-1", "FINISHED PAST THE DEADLINE");
    tokio::time::timeout(Duration::from_secs(60), async {
        while rig.notices.0.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the late entry never became a notice");
    let notice = rig.notices.0.lock().unwrap()[0].text.clone();
    assert!(notice.contains("FINISHED PAST THE DEADLINE"), "{notice}");
}

/// What custody leaves alone: a scope that ended, a tool the frozen catalog declares
/// `pure`, and a restart that keeps the call's host (its recovery takes the entry up)
/// all end the call unknown at once, with the outcome the route close gave.
#[tokio::test(start_paused = true)]
async fn custody_does_not_wait_for_scope_end_pure_tools_or_a_kept_host_restart() {
    let pure = Module {
        execution_mode: Some("pure"),
        ..custody()
    };
    for (module, reason, kept) in [
        (
            custody(),
            RouteEndReason::Daemon(RouteCloseReason::ScopeEnded),
            false,
        ),
        (pure, RouteEndReason::ConnectionLost, false),
        (
            custody(),
            RouteEndReason::Daemon(RouteCloseReason::Restart),
            true,
        ),
    ] {
        let rig = rig(&[("aft", module)]).await;
        let closed = closed_by(reason.clone());
        rig.provider.reply(Reply::Close(closed.clone()));
        let started = tokio::time::Instant::now();
        let outcome = rig.start("bash", "msg/call-1", kept).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO, "{reason:?}");
        assert_eq!(json!(outcome), json!(closed), "{reason:?}");
        assert_eq!(rig.provider.opened("aft")[1], "custody", "{reason:?}");
    }
}

/// The direct reply was lost. A pure call cannot expect a second copy, but an
/// unclassified call still needs the notice even without reply custody.
#[tokio::test(start_paused = true)]
async fn a_lost_direct_pure_reply_leaves_no_late_notice_waiter() {
    for (mode, watches) in [(None, true), (Some("pure"), false)] {
        let rig = rig(&[(
            "aft",
            Module {
                execution_mode: mode,
                ..declaring(json!({"late_results":true,"call_key":true}))
            },
        )])
        .await;
        let lost = closed_by(RouteEndReason::ConnectionLost);
        rig.provider.reply(Reply::Close(lost.clone()));
        let outcome = rig.start("bash", "msg/lost", false).await.unwrap();
        assert_eq!(json!(outcome), json!(lost));
        // The notice task takes ownership of a target before it can poll the feed.
        assert_eq!(
            Arc::strong_count(&rig.notices),
            1 + usize::from(watches),
            "{mode:?}"
        );
        rig.provider.finish("msg/lost", "a later copy");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(
            rig.notices.0.lock().unwrap().len(),
            usize::from(watches),
            "{mode:?}"
        );
    }
}

/// A provider that doesn't declare `reply_custody` keeps today's behaviour exactly: its
/// call route opens without the opt-in, and a route close ends the call at once with the
/// unchanged outcome, even when its feed holds an entry for the call.
#[tokio::test(start_paused = true)]
async fn without_a_custody_declaration_a_route_close_ends_the_call_as_before() {
    let rig = rig(&[(
        "aft",
        declaring(json!({"late_results": true, "call_key": true})),
    )])
    .await;
    let closed = closed_by(RouteEndReason::ConnectionLost);
    rig.provider.reply(Reply::Close(closed.clone()));
    rig.provider.finish("msg/call-1", "NOT THIS CALL'S ANSWER");
    let started = tokio::time::Instant::now();
    let outcome = rig.start("bash", "msg/call-1", false).await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        serde_json::to_string(&outcome).unwrap(),
        serde_json::to_string(&closed).unwrap()
    );
    assert_eq!(rig.provider.opened("aft")[..2], ["catalog", "plain"]);
    assert!(rig
        .provider
        .named("bash")
        .iter()
        .all(|(custody, _)| !custody));
}

/// A catalog that declares `reply_custody` without one of the capabilities it rests on
/// is refused only that declaration: that provider's tools keep working without the
/// opt-in, the session's other providers are untouched, and one warning names the
/// provider and the missing capability.
#[tokio::test(start_paused = true)]
async fn a_custody_declaration_missing_a_dependency_is_refused_for_that_provider_only() {
    for (declared, missing) in [
        (
            json!({"call_key": true, "reply_custody": true}),
            "late_results",
        ),
        (
            json!({"late_results": true, "reply_custody": true}),
            "call_key",
        ),
    ] {
        let log = test_log::Log::default();
        let _logging = log.enter();
        let broken = declaring(declared);
        let other = Module {
            tool: "read",
            ..custody()
        };
        let rig = rig(&[("aft", broken), ("tools", other)]).await;
        rig.provider.reply(Reply::Direct(
            json!({"content":[{"type":"text","text":"ran"}]}),
        ));
        for (tool, key) in [("bash", "msg/call-1"), ("read", "msg/call-2")] {
            let outcome = rig.start(tool, key, false).await.unwrap();
            assert_eq!(text(&outcome), "ran");
        }
        assert_eq!(rig.provider.opened("aft")[1], "plain", "{missing}");
        assert_eq!(rig.provider.opened("tools")[1], "custody", "{missing}");
        let refusals = log.events(
            "a tool catalog's reply_custody declaration was refused, so its calls don't opt in",
        );
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(refusals[0]["level"], "WARN");
        assert_eq!(refusals[0]["provider"], "aft");
        assert_eq!(
            refusals[0]["refusal"],
            format!("reply_custody requires {missing}")
        );
    }
}

/// When the direct reply arrives, the provider still writes the same outcome to its
/// feed. The lane answers with the reply alone; the entry is stored and acknowledged
/// on the next read and never applied again, so no notice follows.
#[tokio::test(start_paused = true)]
async fn a_custody_entry_for_a_directly_answered_call_is_acknowledged_without_being_applied() {
    let rig = rig(&[(
        "aft",
        Module {
            result_format: Some("tool-result/v1"),
            ..custody()
        },
    )])
    .await;
    rig.provider
        .bind_v1
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let ledger = &rig.lane.entries[0].ledger;
    *rig.provider.check_ack_ledger.lock().unwrap() = Some(ledger.clone());
    rig.provider.reply(Reply::Direct(
        json!({"content":[{"type":"text","text":"x".repeat(51_201)}]}),
    ));
    let outcome = rig.start("bash", "msg/call-1", false).await.unwrap();
    let mut expected = vec![json!({"type":"text","text":"x".repeat(51_201)})];
    if result_intake::CUT_TOOL_RESULTS {
        expected[0]["text"] = json!("x".repeat(51_200));
        expected.push(json!({"type":"text","text":"\n[The runner cut this result: 0 more lines (1 byte) were left out.]"}));
    }
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content":expected})
        }
    );
    assert_eq!(rig.provider.entries.lock().unwrap().len(), 1);
    let source = Arc::new(RouteSource::opening(
        Arc::new(rig.provider.clone()),
        "aft",
        "native",
        None,
        tests::scope(),
    ));
    read_late_once(
        &rig.lane.entries[0].ledger,
        "aft",
        source,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(*rig.provider.acks.lock().unwrap(), [1]);
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert!(rig.notices.0.lock().unwrap().is_empty());
    assert_eq!(rig.provider.named("bash").len(), 1);
}

/// On the daemon's wire, only a custody route's open carries `reply_custody` among its
/// consumer capabilities; the ordinary session route's list is unchanged.
#[tokio::test]
async fn only_a_custody_route_open_declares_reply_custody() {
    let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_native");
    let scope = tests::scope();
    let mut declared = Vec::new();
    for custody in [false, true] {
        let (opened, _peer, body, _dir) = tests::sdk::opened_with(|provider| {
            let (bind, scope) = (bind.clone(), scope.clone());
            async move {
                if custody {
                    provider
                        .open_custody("aft", Some(&bind), Some(&scope))
                        .await
                } else {
                    provider
                        .open_detailed("aft", Some(&bind), Some(&scope))
                        .await
                }
                .unwrap()
            }
        })
        .await;
        let mut capabilities: Vec<String> =
            serde_json::from_value(body["consumer_capabilities"].clone()).unwrap();
        capabilities.sort();
        declared.push(capabilities);
        opened.route.close().await;
    }
    let mut session: Vec<String> = subc_route::SESSION_CAPABILITIES
        .iter()
        .map(|capability| (*capability).to_owned())
        .collect();
    session.sort();
    assert_eq!(declared[0], session);
    session.push("reply_custody".into());
    session.sort();
    assert_eq!(declared[1], session);
}
