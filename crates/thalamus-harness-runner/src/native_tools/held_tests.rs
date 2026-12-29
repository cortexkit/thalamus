use crate::native_tools::*;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test(start_paused = true)]
async fn withdrawal_reopens_the_route_after_a_transport_failure() {
    struct WithdrawRoute(Result<Value, Outcome>);

    #[async_trait]
    impl Route for WithdrawRoute {
        async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
            assert_eq!(
                body,
                json!({"name": "tool.withdraw", "arguments": {"call_key": "held-call"}})
            );
            self.0.clone()
        }

        async fn close(&self) {}
    }

    let existing: Arc<dyn Route> = Arc::new(WithdrawRoute(Err(Outcome::DeadlineExceeded)));
    let answer = json!({"answer": "withdrawn"});
    let opens = AtomicUsize::new(0);
    let reply = request_withdraw(
        Some(&existing),
        || async {
            opens.fetch_add(1, Ordering::SeqCst);
            Ok(OpenedRoute {
                route: Arc::new(WithdrawRoute(Ok(answer.clone()))),
                pushes: mpsc::channel(1).1,
            })
        },
        WithdrawArguments::new("held-call"),
        &mut false,
        None,
    )
    .await;
    assert_eq!(reply, Ok(answer));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
}

struct Settled {
    kind: String,
}
#[async_trait]
impl Route for Settled {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        if body["name"] == "late_results.ack" {
            return Ok(json!({}));
        }
        let entry = LateEntry::new(
            &self.kind,
            "reserved:prefrontal-core",
            "agent-scope",
            9,
            "reserved:thalamus-harness",
            "held-call",
            "event-1",
            100,
        )
        .with_result(json!({"content":[{"type":"text","text":"late answer"}]}));
        Ok(json!(LateResultsReply {
            entries: vec![entry],
            cursor: Cursor {
                provider_incarnation: "first".into(),
                seq: 1
            },
            more: false
        }))
    }
    async fn close(&self) {}
}

#[tokio::test]
async fn applying_each_late_kind_drops_the_held_call() {
    for (kind, expected) in [
        ("result", "late answer"),
        ("not_started", "never ran"),
        ("expired", ANSWER_EXPIRED_MESSAGE),
    ] {
        let (_root, ledger) = tests::freeze_ledger();
        let lane = Lane::freeze(
            tests::FakeAft::new(1000),
            ledger,
            tests::scope(),
            &tests::selections(),
            SessionBind::new(tool_harness(), "s1"),
        )
        .await
        .unwrap();
        let entry = &lane.entries[0];
        entry
            .calls
            .lock()
            .unwrap()
            .insert("held-call".into(), oneshot::channel().0);
        entry.held.lock().unwrap().insert(
            "held-call".into(),
            cortexkit_role_llm_runner::run::HeldCall::new(
                "held-call",
                "read",
                "aft",
                "running",
                123,
            ),
        );
        assert_eq!(lane.held_calls()[0].held_at_ms, 123);
        let session = SessionHandle {
            id: SessionId("s".into()),
            native_id: NativeSessionId("native".into()),
            host: HostHandle {
                id: HostId("h".into()),
                harness: HarnessIdentity::Opencode,
            },
        };
        let route: Arc<dyn Route> = Arc::new(Settled { kind: kind.into() });
        let result = entry.await_held(&route, &session, "held-call").await;
        if kind == "expired" {
            assert_eq!(result["outcome"], "outcome_unknown");
            assert_eq!(result["message"], expected);
        } else {
            assert!(result["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(expected));
        }
        assert!(lane.held_calls().is_empty());
    }
}

/// A provider's late-results feed shared by two sessions' calls: the first read returns
/// one page holding both calls' results, every later read an empty page. It records the
/// cursor each acknowledgement names.
struct SharedFeed {
    reads: std::sync::Mutex<u32>,
    acks: std::sync::Mutex<Vec<u64>>,
}
#[async_trait]
impl Route for SharedFeed {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        if body["name"] == "late_results.ack" {
            self.acks
                .lock()
                .unwrap()
                .push(body["arguments"]["through"]["seq"].as_u64().unwrap());
            return Ok(json!({}));
        }
        let mut reads = self.reads.lock().unwrap();
        *reads += 1;
        let entry = |call: &str, event: &str, text: &str| {
            LateEntry::new(
                "result",
                "reserved:prefrontal-core",
                "agent-scope",
                9,
                "reserved:thalamus-harness",
                call,
                event,
                100,
            )
            .with_result(json!({"content":[{"type":"text","text":text}]}))
        };
        let entries = if *reads == 1 {
            vec![
                entry("other-call", "event-1", "the other session's answer"),
                entry("held-call", "event-2", "this session's answer"),
            ]
        } else {
            Vec::new()
        };
        Ok(json!(LateResultsReply {
            entries,
            cursor: Cursor {
                provider_incarnation: "first".into(),
                seq: 2
            },
            more: false
        }))
    }
    async fn close(&self) {}
}

/// One session's reader acknowledges a page that also holds another session's late
/// result, and that result is not lost: every entry is stored before the page is
/// acknowledged, and the other session's call takes its result from the store.
#[tokio::test]
async fn a_page_holding_another_sessions_result_is_stored_and_then_acknowledged() {
    let (_root, ledger) = tests::freeze_ledger();
    let lane = Lane::freeze(
        tests::FakeAft::new(1000),
        ledger.clone(),
        tests::scope(),
        &tests::selections(),
        SessionBind::new(tool_harness(), "s1"),
    )
    .await
    .unwrap();
    let entry = &lane.entries[0];
    let session = |id: &str| SessionHandle {
        id: SessionId(id.into()),
        native_id: NativeSessionId(id.into()),
        host: HostHandle {
            id: HostId("h".into()),
            harness: HarnessIdentity::Opencode2,
        },
    };
    let feed = Arc::new(SharedFeed {
        reads: Default::default(),
        acks: Default::default(),
    });
    let route: Arc<dyn Route> = feed.clone();
    let result = entry.await_held(&route, &session("s1"), "held-call").await;
    assert_eq!(result["content"][0]["text"], "this session's answer");
    assert_eq!(
        *feed.acks.lock().unwrap(),
        vec![2],
        "the page was acknowledged"
    );
    assert_eq!(
        ledger
            .lock()
            .unwrap()
            .late_entries("aft", "other-call")
            .unwrap()
            .len(),
        1,
        "the other session's result is kept for it"
    );
    // The other session's call finds its result without the feed sending it again.
    let other = entry.await_held(&route, &session("s2"), "other-call").await;
    assert_eq!(other["content"][0]["text"], "the other session's answer");
    assert!(ledger
        .lock()
        .unwrap()
        .late_entries("aft", "other-call")
        .unwrap()
        .is_empty());
}

fn tool_with_format(result_format: Option<&str>) -> CatalogTool {
    let mut tool = tests::catalog(1000)["tools"][0].clone();
    if let Some(format) = result_format {
        tool["result_format"] = json!(format);
    }
    serde_json::from_value(tool).unwrap()
}

#[test]
fn a_held_reply_holds_the_call_only_for_a_tool_result_v1_tool() {
    let reply = json!({"held":{"reason":"running"}});
    assert_eq!(
        held_reason(&tool_with_format(Some("tool-result/v1")), &reply),
        Some("running")
    );
    // Any other format, including the retired `content/v1` name and an
    // undeclared format, passes the reply through as the tool's own answer.
    for format in [Some("content/v1"), Some("other/v1"), None] {
        assert_eq!(
            held_reason(&tool_with_format(format), &reply),
            None,
            "{format:?}"
        );
    }
    // A tool-result/v1 reply without a held reason is an ordinary answer.
    assert_eq!(
        held_reason(
            &tool_with_format(Some("tool-result/v1")),
            &json!({"content":[]})
        ),
        None
    );
}

/// The tool-result limit is 65,536 model-visible bytes, inclusive: an oversized result is discarded
/// whole as a `tool_result_too_large` error that says the tool ran; a refusal over it
/// keeps its code and only loses its message.
#[test]
fn a_provider_answer_over_64_kib_is_discarded_whole() {
    let fits = Outcome::Completed {
        result: json!("x".repeat(65_536)),
    };
    assert_eq!(bounded(fits.clone()), fits);
    let Outcome::ProviderError {
        code,
        message,
        detail,
    } = bounded(Outcome::Completed {
        result: json!("x".repeat(65_537)),
    })
    else {
        panic!("an oversized result was kept");
    };
    assert_eq!(code, "tool_result_too_large");
    assert!(message.contains("ran") && message.contains("discarded"));
    assert_eq!(
        detail,
        json!({"reason": "tool_result_too_large", "bytes": 65_537, "limit": 65_536})
    );

    // The adapters render image parts as media, skip unknown parts, and do not
    // render structuredContent as result text.
    let with_media = Outcome::Completed {
        result: json!({"content": [
            {"type": "text", "text": "y".repeat(60_000)},
            {"type": "image", "data": "A".repeat(80_000), "mimeType": "image/png",
             "width": 1, "height": 1},
            {"type": "other", "text": "q".repeat(80_000)},
        ], "structuredContent": {"big": "z".repeat(80_000)}}),
    };
    assert_eq!(bounded(with_media.clone()), with_media);
    assert!(matches!(
        bounded(Outcome::Completed {
            result: json!({"content": [
                {"type": "text", "text": "y".repeat(40_000)},
                {"type": "text", "text": "y".repeat(40_000)},
            ]}),
        }),
        Outcome::ProviderError { code, .. } if code == "tool_result_too_large"
    ));

    let refusal = bounded(Outcome::ProviderError {
        code: "quota_exceeded".into(),
        message: "q".repeat(70_000),
        detail: json!({"kept": true}),
    });
    let Outcome::ProviderError {
        code,
        message,
        detail,
    } = refusal
    else {
        panic!("a refusal stopped being a refusal");
    };
    assert_eq!(code, "quota_exceeded");
    assert!(message.len() < 1_000 && !message.contains("ran"));
    assert_eq!(detail, json!({"kept": true}));
}

#[test]
fn result_limit_counts_output_before_content() {
    let reply = |output: &str| Outcome::Completed {
        result: json!({"content":[{"type":"text","text":"not shown"}],"output":output}),
    };
    let fits = "é".repeat(32_768);
    let control = reply(&fits);
    assert_eq!(bounded(control.clone()), control);
    assert_completed_text(&control, &fits);

    assert_size_error(bounded(reply(&format!("{fits}!"))), 65_537);
}

#[test]
fn an_unrecognized_object_is_not_a_text_channel() {
    for len in [65_510, 65_511] {
        let body = json!({"result":"ok","extra":"x".repeat(len)});
        assert_absent_content(&body);
        // The same JSON explicitly returned as text still obeys the byte limit.
        let text = body.to_string();
        let answer = bounded(Outcome::Completed {
            result: json!(text),
        });
        if len == 65_510 {
            assert_eq!(text.len(), 65_536);
            assert_completed_text(&answer, &text);
        } else {
            assert_size_error(answer, 65_537);
        }
    }
}

#[test]
fn the_spelling_of_numbers_in_an_unsupported_object_does_not_change_the_error() {
    for (number, longer) in [(1e-6, "0.000001"), (1.0, "1.0")] {
        let overhead = r#"{"extra":"","result":[0]}"#.len() - 1 + longer.len();
        for bytes in [65_536, 65_537] {
            assert_absent_content(&json!({"extra":"x".repeat(bytes-overhead),"result":[number]}));
            let text = format!(
                r#"{{"extra":"{}","result":[{longer}]}}"#,
                "x".repeat(bytes - overhead)
            );
            assert_eq!(text.len(), bytes);
            let answer = bounded(Outcome::Completed {
                result: json!(text),
            });
            if bytes == 65_536 {
                assert_completed_text(&answer, &text);
            } else {
                assert_size_error(answer, bytes);
            }
        }
    }
}

fn assert_absent_content(body: &Value) {
    use crate::runner::store::entry_codec::anthropic_formats::outcome_result;
    use cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT;
    for size in [None, Some(60_000), Some(128_000)] {
        let mut result = body.clone();
        if let Some(len) = size {
            result["structuredContent"] = json!({"only_for_programs":"p".repeat(len)});
        }
        assert_eq!(crate::tool_result::provider_bytes(&result), 0);
        let outcome = Outcome::Completed { result };
        assert_eq!(bounded(outcome.clone()), outcome);
        let error =
            json!({"isError":true,"content":[{"type":"text","text":NO_MODEL_FACING_CONTENT}]});
        assert_eq!(outcome_result(&json!(outcome), None), error);
        assert_eq!(
            crate::tool_result::for_host(json!({"result":outcome}))["result"]["result"],
            error
        );
    }
}

fn assert_completed_text(outcome: &Outcome, expected: &str) {
    use crate::runner::store::entry_codec::anthropic_formats::outcome_result;
    assert_eq!(
        outcome_result(&serde_json::to_value(outcome).unwrap(), None),
        json!({"content":[{"type":"text","text":expected}]})
    );
}

fn assert_size_error(outcome: Outcome, bytes: usize) {
    let Outcome::ProviderError { code, detail, .. } = outcome else {
        panic!("the lane admitted {bytes} bytes of rendered result text");
    };
    assert_eq!(code, "tool_result_too_large");
    assert_eq!(
        detail,
        json!({"reason":"tool_result_too_large","bytes":bytes,"limit":65_536})
    );
}

/// A provider's late-results feed that a test adds entries to while calls wait. It
/// records when each read reached it and how many entries it answered, and the cursor
/// each acknowledgement names.
#[derive(Default)]
struct Feed {
    entries: std::sync::Mutex<Vec<LateEntry>>,
    incarnation: std::sync::Mutex<Option<&'static str>>,
    reads: std::sync::Mutex<Vec<(tokio::time::Instant, usize)>>,
    acks: std::sync::Mutex<Vec<u64>>,
}
impl Feed {
    fn add(&self, call: &str, event: &str, text: &str) {
        self.entries.lock().unwrap().push(
            LateEntry::new(
                "result",
                "reserved:prefrontal-core",
                "agent-scope",
                9,
                "reserved:thalamus-harness",
                call,
                event,
                100,
            )
            .with_result(json!({"content":[{"type":"text","text":text}]})),
        );
    }
    fn reads(&self) -> Vec<(tokio::time::Instant, usize)> {
        self.reads.lock().unwrap().clone()
    }
    fn acks(&self) -> Vec<u64> {
        self.acks.lock().unwrap().clone()
    }
    fn answer(&self, body: &Value) -> Value {
        if body["name"] == "late_results.ack" {
            self.acks
                .lock()
                .unwrap()
                .push(body["arguments"]["through"]["seq"].as_u64().unwrap());
            return json!({});
        }
        assert_eq!(body["name"], "late_results");
        let since = body["arguments"]["since"]["seq"].as_u64().unwrap_or(0) as usize;
        let limit = body["arguments"]["limit"].as_u64().unwrap_or(100) as usize;
        let entries = self.entries.lock().unwrap();
        let through = (since + limit).min(entries.len());
        let page = entries[since..through].to_vec();
        self.reads
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), page.len()));
        json!(LateResultsReply {
            entries: page,
            cursor: Cursor {
                provider_incarnation: self.incarnation.lock().unwrap().unwrap_or("first").into(),
                seq: through as u64
            },
            more: through < entries.len()
        })
    }
}
#[async_trait]
impl Route for Feed {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        Ok(self.answer(&body))
    }
    async fn close(&self) {}
}
#[async_trait]
impl LateSource for Feed {
    async fn open(self: Arc<Self>, _: bool) -> Result<Option<LateRoute>, LateReadError> {
        Ok(Some(LateRoute::Borrowed(self)))
    }
}

struct RefusingSource {
    code: &'static str,
    reads: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl LateSource for RefusingSource {
    async fn open(self: Arc<Self>, _: bool) -> Result<Option<LateRoute>, LateReadError> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Outcome::ProviderError {
            code: self.code.into(),
            message: "scope refusal".into(),
            detail: Value::Null,
        }
        .into())
    }
}
fn refusing(code: &'static str) -> Arc<RefusingSource> {
    Arc::new(RefusingSource {
        code,
        reads: Default::default(),
    })
}

#[derive(Default)]
pub(super) struct ScopedProvider {
    feed: Arc<Feed>,
    catalog: subc_route::CatalogCache,
    declaration: Option<Arc<LateResultsDeclaration>>,
    refusals: std::sync::Mutex<std::collections::BTreeMap<u64, &'static str>>,
    opens: std::sync::Mutex<Vec<u64>>,
    routes: std::sync::Mutex<Vec<Arc<ScopedRoute>>>,
    ack_error: Arc<std::sync::Mutex<Option<&'static str>>>,
    page_gate: PageGate,
    legacy_scope: std::sync::Mutex<LegacyScope>,
}

type PageGate = Arc<std::sync::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>>;

struct ScopedRoute {
    feed: Arc<Feed>,
    ack_error: Arc<std::sync::Mutex<Option<&'static str>>>,
    page_gate: PageGate,
    requests: std::sync::Mutex<Vec<String>>,
    closes: AtomicUsize,
    pushes: std::sync::Mutex<Option<mpsc::Sender<Value>>>,
}

#[async_trait]
impl Route for ScopedRoute {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        let name = body["name"].as_str().unwrap();
        self.requests.lock().unwrap().push(name.into());
        if name == "tool.catalog" {
            return Ok(tests::catalog(1000));
        }
        let answer = self.feed.answer(&body);
        if name == "late_results" {
            let gate = self.page_gate.lock().unwrap().take();
            if let Some((entered, resume)) = gate {
                let _ = entered.send(());
                let _ = resume.await;
            }
        } else if let Some(code) = *self.ack_error.lock().unwrap() {
            return Err(Outcome::ProviderError {
                code: code.into(),
                message: "the provider refused the cursor".into(),
                detail: json!({"retry": false}),
            });
        }
        Ok(answer)
    }

    fn is_closed(&self) -> bool {
        self.pushes.lock().unwrap().is_none()
    }

    async fn close(&self) {
        self.closes.fetch_add(1, Ordering::SeqCst);
        self.pushes.lock().unwrap().take();
    }
}
#[async_trait]
impl Provider for ScopedProvider {
    async fn legacy_late_scope(
        &self,
        _: &subc_protocol::BindIdentity,
        _: &crate::management::SessionScope,
    ) -> LegacyScope {
        *self.legacy_scope.lock().unwrap()
    }
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["aft".into()])
    }
    fn tool_provider_listed(&self, module_id: &str) -> Option<bool> {
        self.catalog.tool_provider_listed(0, module_id)
    }

    fn late_results_declaration(&self, _: &str) -> Option<Arc<LateResultsDeclaration>> {
        self.declaration.clone()
    }

    async fn open(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.open_detailed(module, bind, scope)
            .await
            .map_err(|error| error.outcome)
    }
    async fn open_detailed(
        &self,
        module: &str,
        _: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        let epoch = scope.unwrap().epoch;
        self.opens.lock().unwrap().push(epoch);
        if let Some(code) = self.refusals.lock().unwrap().get(&epoch) {
            return Err(RouteOpenError {
                outcome: Outcome::ProviderUnavailable {
                    provider: module.into(),
                    message: "refused".into(),
                },
                refusal: Some(Box::new(RouteRefusal {
                    code: Some((*code).into()),
                    detail: Value::Null,
                })),
            });
        }
        let (tx, pushes) = mpsc::channel(1);
        let route = Arc::new(ScopedRoute {
            feed: self.feed.clone(),
            ack_error: self.ack_error.clone(),
            page_gate: self.page_gate.clone(),
            requests: Default::default(),
            closes: Default::default(),
            pushes: std::sync::Mutex::new(Some(tx)),
        });
        self.routes.lock().unwrap().push(route.clone());
        Ok(OpenedRoute { route, pushes })
    }
}
impl ScopedProvider {
    pub(super) fn set_legacy_scope(&self, proof: LegacyScope) {
        *self.legacy_scope.lock().unwrap() = proof;
    }
    pub(super) fn refuse(&self, epoch: u64, code: &'static str) {
        self.refusals.lock().unwrap().insert(epoch, code);
    }
    pub(super) fn allow(&self, epoch: u64) {
        self.refusals.lock().unwrap().remove(&epoch);
    }
    pub(super) fn source(self: &Arc<Self>, epoch: u64) -> Arc<dyn LateSource> {
        self.source_bound(epoch, &format!("head-{epoch}"))
    }
    fn source_bound(self: &Arc<Self>, epoch: u64, bind: &str) -> Arc<dyn LateSource> {
        self.source_for("aft", epoch, bind)
    }
    pub(super) fn source_for(
        self: &Arc<Self>,
        module: &str,
        epoch: u64,
        bind: &str,
    ) -> Arc<dyn LateSource> {
        let mut scope = tests::scope();
        scope.epoch = epoch;
        Arc::new(RouteSource::opening(
            self.clone(),
            module,
            bind,
            None,
            scope,
        ))
    }
    pub(super) fn opens(&self, epoch: u64) -> usize {
        self.opens
            .lock()
            .unwrap()
            .iter()
            .filter(|opened| **opened == epoch)
            .count()
    }
    fn route(&self, index: usize) -> Arc<ScopedRoute> {
        self.routes.lock().unwrap()[index].clone()
    }
}

async fn assert_route_closed(route: &ScopedRoute) {
    for _ in 0..100 {
        if route.closes.load(Ordering::SeqCst) == 1 {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(route.closes.load(Ordering::SeqCst), 1);
}

fn aft_listing(provides_tools: bool) -> Value {
    let roles = if provides_tools {
        json!([{"role":"tool_provider","tools":[]}])
    } else {
        json!([])
    };
    json!({"modules":[{"module_id":"aft","roles":roles}]})
}

#[test]
fn late_results_declaration_cache_does_not_outlive_a_provider_spawn() {
    let catalog = subc_route::CatalogCache::default();
    let watch = catalog.watch_for_test();
    let mut listing = aft_listing(true);
    listing["modules"][0]["incarnation"] = json!("daemon");
    listing["modules"][0]["spawn"] = json!(1);
    watch.send_replace(Some(Ok(listing.clone())));
    let first = catalog.late_results_declaration(0, "aft").unwrap();
    first.0.set(false).unwrap();

    watch.send_replace(Some(Ok(listing.clone())));
    assert_eq!(
        catalog.late_results_declaration(0, "aft").unwrap().serves(),
        Some(false)
    );

    listing["modules"][0]["spawn"] = json!(2);
    watch.send_replace(Some(Ok(listing)));
    assert_eq!(
        catalog.late_results_declaration(0, "aft").unwrap().serves(),
        None
    );
    assert!(catalog.late_results_declaration(1, "aft").is_none());
}

async fn wait_for_feed_pass(feed: &LateFeed, pass: u64) {
    let mut finished = feed.finished.subscribe();
    tokio::time::timeout(
        LATE_IDLE + LATE_READ_LIMIT,
        finished.wait_for(|done| *done >= pass),
    )
    .await
    .expect("the idle pass did not finish")
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn idle_feed_skips_an_unlisted_role_until_the_watched_listing_restores_it() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refuse(1, "target_unavailable");
    let watch = provider.catalog.watch_for_test();
    watch.send_replace(Some(Ok(aft_listing(false))));
    let feed = late_feed(&ledger, "aft");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));

    for pass in 1..=3 {
        wait_for_feed_pass(&feed, pass).await;
        assert_eq!(
            provider.opens(1),
            0,
            "idle pass {pass} opened an unlisted role"
        );
    }
    assert!(log
        .events("a provider's late-results feed read started failing")
        .is_empty());

    watch.send_replace(Some(Ok(aft_listing(true))));
    provider.allow(1);
    wait_for_feed_pass(&feed, 4).await;
    assert_eq!(provider.opens(1), 1, "the next idle pass did not reopen");
    assert_eq!(*feed.committed.borrow(), 4);
}

#[tokio::test(start_paused = true)]
async fn idle_feed_opens_without_a_successful_catalog_listing() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refuse(1, "target_unavailable");
    let watch = provider.catalog.watch_for_test();
    let feed = late_feed(&ledger, "aft");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));

    wait_for_feed_pass(&feed, 1).await;
    assert_eq!(
        provider.opens(1),
        1,
        "an unread catalog must allow the open"
    );

    watch.send_replace(Some(Ok(aft_listing(false))));
    wait_for_feed_pass(&feed, 2).await;
    assert_eq!(provider.opens(1), 1, "an unlisted role must skip the open");

    watch.send_replace(Some(Err(Outcome::unavailable())));
    wait_for_feed_pass(&feed, 3).await;
    assert_eq!(provider.opens(1), 2, "a failed catalog must allow the open");
}

fn provider_without_late_results() -> Arc<ScopedProvider> {
    let declaration = Arc::new(LateResultsDeclaration::default());
    declaration.0.set(false).unwrap();
    Arc::new(ScopedProvider {
        declaration: Some(declaration),
        ..ScopedProvider::default()
    })
}

#[tokio::test(start_paused = true)]
async fn late_results_held_waiter_keeps_reading_even_without_the_ops_declaration() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = provider_without_late_results();
    let feed = late_feed(&ledger, "aft");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    wait_for_feed_pass(&feed, 1).await;
    assert_eq!(provider.opens(1), 0);

    let waiter = feed.wait("held", provider.source(1), None);
    wait_for_feed_pass(&feed, 2).await;
    assert_eq!(provider.feed.reads().len(), 1);
    provider.feed.add("held", "terminal", "settled");
    tokio::time::timeout(LATE_SLOW, waiter.woken())
        .await
        .unwrap();
    assert_eq!(provider.feed.reads().len(), 2);
    assert_eq!(provider.feed.acks(), vec![1]);
    assert_eq!(
        ledger
            .lock()
            .unwrap()
            .late_entries("aft", "held")
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn retiring_a_late_session_preserves_a_waiter_on_the_same_route() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    let feed = late_feed(&ledger, "aft");
    let source = provider.source(1);
    keep_late_source(&ledger, "aft", "head", || source.clone());
    let waiter = feed.wait("held", source, None);

    retire_late_session(&ledger, "head");
    assert_eq!(feed.state().sources.len(), 1);
    provider.feed.add("held", "terminal", "settled");
    tokio::time::timeout(LATE_SLOW, waiter.woken())
        .await
        .unwrap();
    assert_eq!(provider.feed.acks(), vec![1]);
}

#[tokio::test(start_paused = true)]
async fn late_results_stored_cursor_keeps_reading_even_without_the_ops_declaration() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = provider_without_late_results();
    ledger
        .lock()
        .unwrap()
        .store_late_page(
            "aft",
            &[],
            r#"{"provider_incarnation":"first","seq":0}"#,
            crate::now().0,
        )
        .unwrap();
    provider.feed.add("unclaimed", "terminal", "settled");
    let feed = late_feed(&ledger, "aft");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    wait_for_feed_pass(&feed, 1).await;
    assert_eq!(provider.opens(1), 1);
    assert_eq!(provider.feed.reads().len(), 1);
    assert_eq!(provider.feed.acks(), vec![0, 1]);
}

#[tokio::test(start_paused = true)]
async fn idle_feed_reuses_one_route_for_pull_ack_and_the_next_wake_then_closes_it() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.feed.add("unclaimed", "event-1", "the answer");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
    let route = provider.route(0);
    assert_eq!(
        *route.requests.lock().unwrap(),
        ["late_results", "late_results.ack"]
    );

    tokio::time::sleep(Duration::from_secs(20)).await;
    // Reoffering a newly built source with the same identity keeps the lease.
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
    assert_eq!(
        *route.requests.lock().unwrap(),
        ["late_results", "late_results.ack", "late_results"]
    );
    tokio::time::sleep(LATE_ROUTE_IDLE - Duration::from_secs(1)).await;
    assert_eq!(route.closes.load(Ordering::SeqCst), 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_route_closed(&route).await;
    assert_eq!(
        provider.opens(1),
        1,
        "no backstop read was needed to close the lease"
    );
}

#[tokio::test(start_paused = true)]
async fn replaced_bind_and_epoch_close_owned_routes_without_another_wake() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    keep_late_source(&ledger, "aft", "head", || {
        provider.source_bound(1, "original")
    });
    assert!(read_late_event(&ledger, "aft").await);
    let original = provider.route(0);

    tokio::time::sleep(Duration::from_secs(20)).await;
    keep_late_source(&ledger, "aft", "head", || {
        provider.source_bound(1, "new-bind")
    });
    assert_route_closed(&original).await;
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 2);
    let replacement = provider.route(1);

    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(
        replacement.closes.load(Ordering::SeqCst),
        0,
        "the old idle timer did not close the replacement"
    );
    keep_late_source(&ledger, "aft", "head", || {
        provider.source_bound(2, "new-bind")
    });
    assert_route_closed(&replacement).await;
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(2), 1);
    assert_eq!(original.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn idle_feed_wakes_do_not_reopen_an_ended_session_scope() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refusals.lock().unwrap().insert(1, "scope_ended");
    keep_late_source(&ledger, "aft", "a-ended", || provider.source(1));
    keep_late_source(&ledger, "aft", "z-live", || provider.source(2));
    assert!(!read_late_event(&ledger, "aft").await);
    keep_late_source(&ledger, "aft", "a-ended", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
    assert_eq!(provider.opens(2), 1);
}

#[tokio::test(start_paused = true)]
async fn retiring_an_epoch_in_another_feed_closes_a_leased_route() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    let route = provider.route(0);
    let other = late_feed(&ledger, "other");
    other.retire_source("session:head", &provider.source(1));
    assert_route_closed(&route).await;
    assert!(!read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
}

#[tokio::test(start_paused = true)]
async fn a_source_expiry_closes_its_lease_before_the_route_idle_deadline() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    let feed = late_feed(&ledger, "aft");
    feed.state().sources.get_mut("session:head").unwrap().1 =
        Some(tokio::time::Instant::now() + Duration::from_secs(10));
    assert!(read_late_event(&ledger, "aft").await);
    let route = provider.route(0);
    tokio::time::sleep(Duration::from_secs(9)).await;
    assert_eq!(route.closes.load(Ordering::SeqCst), 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_route_closed(&route).await;
}

#[tokio::test(start_paused = true)]
async fn a_route_closed_by_the_provider_is_evicted_without_another_read() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    let route = provider.route(0);
    route.pushes.lock().unwrap().take();
    assert_route_closed(&route).await;
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 2);
}

#[tokio::test(start_paused = true)]
async fn replacing_the_scope_during_a_pull_does_not_ack_under_either_lease() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.feed.add("unclaimed", "event-1", "the answer");
    let (entered, pulling) = oneshot::channel();
    let (resume, paused) = oneshot::channel();
    *provider.page_gate.lock().unwrap() = Some((entered, paused));
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    let wake = tokio::spawn({
        let ledger = ledger.clone();
        async move { read_late_event(&ledger, "aft").await }
    });
    pulling.await.unwrap();
    keep_late_source(&ledger, "aft", "head", || provider.source(2));
    assert_route_closed(&provider.route(0)).await;
    resume.send(()).unwrap();
    assert!(wake.await.unwrap(), "a stored page still commits locally");
    assert!(read_late_event(&ledger, "aft").await);
    assert!(provider.feed.acks().is_empty());
    assert_eq!(provider.opens(2), 1);
}

#[tokio::test(start_paused = true)]
async fn a_borrowed_lane_route_is_never_closed_by_the_feed() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    let scope = tests::scope();
    let bind = tool_bind("head", None);
    let OpenedRoute {
        route,
        pushes: _pushes,
    } = provider
        .open("aft", Some(&bind), Some(&scope))
        .await
        .unwrap();
    let feed = late_feed(&ledger, "aft");
    let lender = feed.enlist(
        &mut feed.state(),
        Arc::new(RouteSource {
            route: Some(route),
            provider: provider.clone(),
            module_id: "aft".into(),
            bind,
            scope,
        }),
        false,
    );
    provider.feed.add("unclaimed", "event-1", "the answer");
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.feed.acks(), [1]);
    tokio::time::sleep(LATE_ROUTE_IDLE * 2).await;
    drop(lender);
    tokio::time::sleep(LATE_BACKSTOP).await;
    assert_eq!(provider.routes.lock().unwrap().len(), 1);
    assert_eq!(provider.route(0).closes.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn idle_feed_wakes_do_not_reopen_the_ack_route_after_a_lost_ack() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    *provider.ack_error.lock().unwrap() = Some("ack_rejected");
    provider.feed.add("unclaimed", "event-1", "the answer");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
    assert_eq!(provider.feed.acks(), [1]);
    assert_eq!(
        ledger
            .lock()
            .unwrap()
            .late_entries("aft", "unclaimed")
            .unwrap()
            .len(),
        1
    );

    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.opens(1), 1);
    assert_eq!(
        provider.feed.acks(),
        [1],
        "the committed cursor did not replay the first page"
    );
    provider.feed.add("unclaimed", "event-2", "another answer");
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.feed.acks(), [1, 2]);

    let failures = log.events("a provider's late-results acknowledgement failed");
    assert_eq!(failures.len(), 1, "consecutive failures are rate-limited");
    assert_eq!(failures[0]["provider"], "aft");
    assert_eq!(failures[0]["code"], "ack_rejected");
    assert_eq!(failures[0]["outcome"], "provider_error");

    tokio::time::sleep(LATE_ACK_WARN_INTERVAL).await;
    provider.feed.add("unclaimed", "event-3", "one more answer");
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(
        log.events("a provider's late-results acknowledgement failed")
            .len(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_final_page_is_acknowledged_without_new_results() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    *provider.ack_error.lock().unwrap() = Some("ack_rejected");
    provider.feed.add("unclaimed", "event-1", "the answer");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(provider.feed.acks(), [1]);
    *provider.ack_error.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(
        provider.feed.acks(),
        [1, 1],
        "an empty feed tail did not settle the pending ACK"
    );
}

#[tokio::test(start_paused = true)]
async fn a_restarted_late_feed_acknowledges_the_committed_cursor_before_pulling() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.feed.add("unclaimed", "event-1", "the answer");
    // The earlier process committed the intake and stopped before sending its ACK.
    let cursor = json!({"provider_incarnation": "first", "seq": 1});
    let entry = serde_json::to_string(&provider.feed.entries.lock().unwrap()[0]).unwrap();
    ledger
        .lock()
        .unwrap()
        .store_late_page(
            "aft",
            &[("event-1".into(), "unclaimed".into(), entry)],
            &cursor.to_string(),
            crate::now().0,
        )
        .unwrap();
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(read_late_event(&ledger, "aft").await);
    assert_eq!(
        provider
            .route(0)
            .requests
            .lock()
            .unwrap()
            .first()
            .map(String::as_str),
        Some("late_results.ack")
    );
    assert_eq!(provider.feed.acks(), [1]);
}

#[tokio::test(start_paused = true)]
async fn an_incarnation_mismatch_is_neither_stored_nor_acknowledged() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(
        read_late_event(&ledger, "aft").await,
        "a null since accepts the first incarnation"
    );
    let before = ledger.lock().unwrap().late_cursor("aft").unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Cursor>(&before)
            .unwrap()
            .provider_incarnation,
        "first"
    );

    *provider.feed.incarnation.lock().unwrap() = Some("unexpected");
    provider.feed.add("unclaimed", "event-1", "the answer");
    for _ in 0..2 {
        assert!(!read_late_event(&ledger, "aft").await);
        let ledger = ledger.lock().unwrap();
        assert_eq!(
            ledger.late_cursor("aft").unwrap().as_deref(),
            Some(before.as_str())
        );
        assert!(ledger.late_entries("aft", "unclaimed").unwrap().is_empty());
        assert!(provider.feed.acks().is_empty());
    }
    let rejected = log.events("a provider's late-results page was rejected");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0]["provider"], "aft");
    assert_eq!(rejected[0]["field"], "provider_incarnation");
    assert_eq!(rejected[0]["expected"], "first");
    assert_eq!(rejected[0]["received"], "\"unexpected\"");
}

#[tokio::test(start_paused = true)]
async fn a_page_with_a_foreign_custodian_is_neither_stored_nor_acknowledged() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.feed.add("ours", "event-ours", "the answer");
    provider
        .feed
        .add("foreign", "event-foreign", "someone else's answer");
    provider.feed.entries.lock().unwrap()[1].custodian = "reserved:prefrontal-core".into();
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    assert!(!read_late_event(&ledger, "aft").await);
    let ledger = ledger.lock().unwrap();
    assert!(ledger.late_cursor("aft").unwrap().is_none());
    assert!(ledger.late_entries("aft", "ours").unwrap().is_empty());
    assert!(ledger.late_entries("aft", "foreign").unwrap().is_empty());
    assert!(provider.feed.acks().is_empty());
    let rejected = log.events("a provider's late-results page was rejected");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0]["field"], "custodian");
    assert_eq!(rejected[0]["expected"], "reserved:thalamus-harness");
    assert_eq!(rejected[0]["received"], "\"reserved:prefrontal-core\"");
}

#[tokio::test(start_paused = true)]
async fn a_failed_waiter_source_tries_other_sources_in_the_same_read() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    for epoch in 0..=50 {
        provider
            .refusals
            .lock()
            .unwrap()
            .insert(epoch, "scope_ended");
        if epoch > 0 {
            keep_late_source(&ledger, "aft", &format!("dead-{epoch:03}"), || {
                provider.source(epoch)
            });
        }
    }
    keep_late_source(&ledger, "aft", "zz-live", || provider.source(100));
    let feed = late_feed(&ledger, "aft");
    let waiter = feed.wait("call-a", provider.source(0), None);
    tokio::time::sleep(Duration::from_secs(45)).await;
    provider.feed.add("call-a", "event-a", "from fallback");
    tokio::time::timeout(LATE_SLOW + Duration::from_millis(2), waiter.woken())
        .await
        .expect("failed routes must not consume a waiting interval apiece");
    for epoch in 0..=50 {
        assert_eq!(provider.opens(epoch), 1, "epoch {epoch}");
    }
    assert_eq!(provider.feed.acks(), [1]);
}

#[tokio::test(start_paused = true)]
async fn an_ended_scope_is_not_reoffered_when_its_feed_is_recreated() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider
        .refusals
        .lock()
        .unwrap()
        .extend([(1, "scope_ended"), (2, "scope_not_live")]);
    keep_late_source(&ledger, "aft", "old-head", || provider.source(1));
    let feed = Arc::downgrade(&late_feed(&ledger, "aft"));
    tokio::time::sleep(LATE_IDLE + Duration::from_secs(1)).await;
    assert!(
        feed.upgrade().is_none(),
        "no source keeps the retired feed alive"
    );
    keep_late_source(&ledger, "aft", "same-head", || provider.source(1));
    keep_late_source(&ledger, "other-provider", "another-head", || {
        provider.source(1)
    });
    keep_late_source(&ledger, "aft", "not-live-head", || provider.source(2));
    tokio::time::sleep(LATE_IDLE * 3).await;
    assert_eq!(
        provider.opens(1),
        1,
        "the daemon's terminal epoch must never be opened again"
    );
    assert!(provider.opens(2) >= 2, "scope_not_live is not terminal");
}

#[tokio::test(start_paused = true)]
async fn feed_read_failure_and_recovery_logs_name_open_refusals_and_retired_sources() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider
        .refusals
        .lock()
        .unwrap()
        .extend([(1, "scope_ended"), (2, "scope_not_live")]);
    keep_late_source(&ledger, "aft", "fallback", || provider.source(2));
    let feed = late_feed(&ledger, "aft");
    let _waiter = feed.wait("call-a", provider.source(1), None);
    tokio::time::sleep(Duration::from_secs(5)).await;
    provider.refusals.lock().unwrap().remove(&2);
    tokio::time::sleep(LATE_SLOW + Duration::from_millis(2)).await;
    let failures = log.events("a provider's late-results feed read started failing");
    assert_eq!(failures.len(), 1, "{:?}", log.events(""));
    assert_eq!(failures[0]["code"], "scope_ended");
    assert_eq!(failures[0]["stage"], "open");
    assert_eq!(failures[0]["waiters"], 1);
    assert_eq!(failures[0]["dropped_ended"], 1);
    let recovered = log.events("a provider's late-results feed reads recovered");
    assert_eq!(recovered.len(), 1, "{recovered:?}");
    assert!(recovered[0]["failed_reads"].as_u64().unwrap() >= 2);
    assert!(recovered[0]["failed_ms"].as_u64().unwrap() >= 5000);
    assert_eq!(recovered[0]["dropped_ended"], 1);
}

#[tokio::test(start_paused = true)]
async fn a_waiters_route_is_not_delayed_by_fifty_ended_head_sources() {
    let (_root, ledger) = tests::freeze_ledger();
    for epoch in 0..50 {
        keep_late_source(&ledger, "aft", &format!("head-{epoch:03}"), || {
            refusing("scope_ended")
        });
    }
    let feed = late_feed(&ledger, "aft");
    let source = Arc::new(Feed::default());
    let waiter = feed.wait("call-a", source.clone(), None);
    tokio::time::sleep(Duration::from_secs(45)).await;
    source.add("call-a", "event-a", "after restart");
    tokio::time::timeout(LATE_SLOW + Duration::from_millis(2), waiter.woken())
        .await
        .expect("ended head sources must not delay the waiting call's own working route");
    assert_eq!(source.acks(), [1]);
}

#[tokio::test(start_paused = true)]
async fn an_ended_feed_source_is_never_retried_but_a_not_live_source_is() {
    let (_root, ledger) = tests::freeze_ledger();
    let ended = refusing("scope_ended");
    keep_late_source(&ledger, "ended-provider", "head", || ended.clone());
    let retryable = refusing("scope_not_live");
    keep_late_source(&ledger, "retryable-provider", "head", || retryable.clone());
    let unknown = refusing("unknown_refusal");
    keep_late_source(&ledger, "unknown-provider", "head", || unknown.clone());
    tokio::time::sleep(LATE_IDLE * 3).await;
    assert_eq!(ended.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(retryable.reads.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    assert!(unknown.reads.load(std::sync::atomic::Ordering::SeqCst) >= 2);
}

#[tokio::test(start_paused = true)]
async fn a_not_live_scope_shares_backoff_until_a_head_moves() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refuse(1, "scope_not_live");
    for name in ["aft", "other-provider"] {
        keep_late_source(&ledger, name, "first", || {
            provider.source_for(name, 1, "first")
        });
        keep_late_source(&ledger, name, "second", || {
            provider.source_for(name, 1, "second")
        });
    }
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(1), 1, "one open for the same scope epoch");

    for (delay, before) in [(2, 1), (4, 2)] {
        tokio::time::advance(Duration::from_secs(delay - 1)).await;
        tokio::task::yield_now().await;
        assert_eq!(provider.opens(1), before, "the retry is still deferred");
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            provider.opens(1),
            before + 1,
            "only one retry at the deadline"
        );
    }

    keep_late_source(&ledger, "aft", "first", || {
        provider.source_bound(2, "first")
    });
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(2), 1, "a fresh epoch is usable at once");
    assert_eq!(provider.opens(1), 3, "the old epoch is still cooling down");
}

#[tokio::test(start_paused = true)]
async fn an_unavailable_scope_probes_at_most_twice_an_hour_after_backoff_caps() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refuse(1, "scope_not_live");
    let offer = || keep_late_source(&ledger, "aft", "head", || provider.source(1));
    offer();
    tokio::task::yield_now().await;

    let mut probes = 1;
    for delay in [2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 1800, 1800] {
        // Keep offering the same hosted session while the clock moves through its
        // retry window; offers that lapse would remove it from the feed.
        let mut left = delay - 1;
        while left > 0 {
            let step = left.min(120);
            tokio::time::advance(Duration::from_secs(step)).await;
            tokio::task::yield_now().await;
            offer();
            left -= step;
        }
        assert_eq!(provider.opens(1), probes, "opened before {delay}s");
        assert_eq!(
            late_stream_snapshot(&ledger)["providers"]["aft"]["reads"],
            probes
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        probes += 1;
        assert_eq!(provider.opens(1), probes, "did not open after {delay}s");
    }
}

#[tokio::test(start_paused = true)]
async fn a_transient_open_refusal_keeps_the_idle_cadence() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    provider.refuse(1, "module_reloading");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(1), 1);

    provider.allow(1);
    tokio::time::advance(LATE_IDLE - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(1), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(1), 2, "a reload is retried at the idle pace");
}

fn session(id: &str) -> SessionHandle {
    SessionHandle {
        id: SessionId(id.into()),
        native_id: NativeSessionId(id.into()),
        host: HostHandle {
            id: HostId("h".into()),
            harness: HarnessIdentity::Opencode2,
        },
    }
}

/// The pauses between consecutive reads, in microseconds, less `expected` milliseconds.
/// tokio's timer counts whole milliseconds and wakes a sleep on the tick after its
/// deadline, so a pause runs up to 1 ms over.
fn overrun(reads: &[(tokio::time::Instant, usize)], expected: &[u64]) -> Vec<u128> {
    let gaps: Vec<_> = reads
        .windows(2)
        .map(|pair| (pair[1].0 - pair[0].0).as_micros())
        .collect();
    assert_eq!(
        gaps.len(),
        expected.len(),
        "reads {gaps:?}, expected {expected:?}"
    );
    gaps.iter()
        .zip(expected)
        .map(|(gap, expected)| {
            let expected = u128::from(*expected) * 1000;
            assert!(*gap >= expected, "a pause of {gap} µs, short of {expected}");
            gap - expected
        })
        .collect()
}

/// Only the first waiter and the last departure change the feed's polling mode;
/// adding or removing another waiter must not fill the log with duplicate changes.
#[tokio::test]
async fn late_feed_logs_only_transitions_between_waiting_and_idle() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    let feed = late_feed(&ledger, "aft");
    let source = Arc::new(Feed::default());
    let first = feed.wait("call-a", source.clone(), None);
    let second = feed.wait("call-b", source.clone(), None);
    drop(first);
    drop(second);
    let third = feed.wait("call-c", source, None);
    drop(third);
    let events = log.events("a provider's late-results feed changed pace");
    let modes: Vec<_> = events
        .iter()
        .map(|event| {
            (
                event["pace"].as_str().unwrap(),
                event["waiters"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        modes,
        [("waiting", 1), ("idle", 0), ("waiting", 1), ("idle", 0)]
    );
}

/// Two calls held at once share one reader of their provider's feed: one read per
/// pause, not one per call, the pause doubling from 250 ms to 4 s while pages come back
/// empty, and an empty page is not acknowledged. Each call is woken when its own entry
/// is stored, the pace starts over after a read that found one, and once no call waits
/// and no session offers a route, the reader stops.
#[tokio::test]
async fn held_calls_share_one_paced_reader_that_wakes_each_on_its_entry() {
    let (_root, ledger) = tests::freeze_ledger();
    let lane = Lane::freeze(
        tests::FakeAft::new(1000),
        ledger.clone(),
        tests::scope(),
        &tests::selections(),
        SessionBind::new(tool_harness(), "s1"),
    )
    .await
    .unwrap();
    tokio::time::pause();
    let feed = Arc::new(Feed::default());
    let route: Arc<dyn Route> = feed.clone();
    let hold = |call: &'static str, id: &'static str| {
        let (lane, route) = (lane.clone(), route.clone());
        tokio::spawn(async move { lane.entries[0].await_held(&route, &session(id), call).await })
    };
    let first = hold("call-a", "s1");
    let second = hold("call-b", "s2");
    tokio::task::yield_now().await;
    let reader = Arc::downgrade(&late_feed(&ledger, "aft"));
    assert!(
        reader
            .upgrade()
            .is_some_and(|feed| feed.state().waiters.len() == 2),
        "both calls wait on the one feed"
    );
    tokio::time::sleep(Duration::from_millis(19_900)).await;
    let reads = feed.reads();
    // One read per pause for both calls, backing off while nothing arrives.
    let paced = [250, 500, 1000, 2000, 4000, 4000, 4000, 4000];
    let over = overrun(&reads, &paced);
    assert!(over.iter().all(|over| *over <= 1000), "{over:?}");
    assert!(feed.acks().is_empty(), "an empty page was acknowledged");

    feed.add("call-a", "event-a", "answer a");
    let answer = tokio::time::timeout(LATE_SLOW, first)
        .await
        .expect("the call wasn't woken by its entry")
        .unwrap();
    assert_eq!(answer["content"][0]["text"], "answer a");
    assert!(!second.is_finished(), "a call was woken by another's entry");
    assert_eq!(
        feed.acks(),
        [1],
        "the page holding an entry was acknowledged"
    );
    tokio::time::sleep(Duration::from_millis(800)).await;
    let reads = feed.reads();
    let found = reads.iter().position(|(_, entries)| *entries > 0).unwrap();
    // The pace starts over after a read that found an entry.
    let over = overrun(&reads[found..], &[250, 500]);
    assert!(over.iter().all(|over| *over <= 1000), "{over:?}");

    feed.add("call-b", "event-b", "answer b");
    let answer = tokio::time::timeout(LATE_SLOW, second)
        .await
        .expect("the call wasn't woken by its entry")
        .unwrap();
    assert_eq!(answer["content"][0]["text"], "answer b");
    assert_eq!(feed.acks(), [1, 2]);
    // Nothing waits and no session offers a route: no more reads, and the reader ends.
    let done = feed.reads().len();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(
        feed.reads().len(),
        done,
        "the feed was read with nobody to read for"
    );
    assert!(reader.upgrade().is_none(), "the reader didn't stop");
}

/// A provider keeps each late result until the module acknowledges it, also one for a
/// call nobody waits for any more (the module restarted, or the call gave up). A route a
/// session offers keeps the feed read, stored and acknowledged with no call waiting:
/// at once, and then every minute, until the session stops offering it.
#[tokio::test(start_paused = true)]
async fn a_feed_is_drained_and_acknowledged_while_no_call_waits() {
    let (_root, ledger) = tests::freeze_ledger();
    let feed = Arc::new(Feed::default());
    feed.add("gone-1", "event-1", "nobody waits for this");
    feed.add("gone-2", "event-2", "nor for this");
    keep_late_source(&ledger, "aft", "s1", || feed.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        feed.reads().len(),
        1,
        "the feed wasn't read with no call waiting"
    );
    assert_eq!(feed.acks(), [2], "the page wasn't acknowledged");
    for call in ["gone-1", "gone-2"] {
        assert_eq!(
            ledger
                .lock()
                .unwrap()
                .late_entries("aft", call)
                .unwrap()
                .len(),
            1,
            "an entry nobody waits for is stored until it expires"
        );
    }

    feed.add("gone-3", "event-3", "nor for this");
    tokio::time::sleep(LATE_IDLE - Duration::from_secs(2)).await;
    assert_eq!(feed.reads().len(), 1, "read before a minute passed");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(feed.reads().len(), 2);
    assert_eq!(feed.acks(), [2, 3]);

    // A session offering its route again keeps it; one that stops offering it loses it,
    // and with no route left the reading stops.
    keep_late_source(&ledger, "aft", "s1", || feed.clone());
    tokio::time::sleep(LATE_SOURCE_KEPT - Duration::from_millis(500)).await;
    assert_eq!(
        feed.reads().len(),
        7,
        "the renewed offer serves past its original expiry"
    );
    tokio::time::sleep(LATE_IDLE).await;
    let done = feed.reads().len();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(
        feed.reads().len(),
        done,
        "read through a route nobody offers"
    );
}

/// A provider whose routes open only once the test lets them, after it armed the gate,
/// and that records every tool call reaching it.
pub struct SlowOpen {
    armed: std::sync::atomic::AtomicBool,
    opening: tokio::sync::Notify,
    open: tokio::sync::Semaphore,
    calls: Arc<std::sync::Mutex<Vec<Value>>>,
}
pub struct Recorded(Arc<std::sync::Mutex<Vec<Value>>>);
#[async_trait]
impl Route for Recorded {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        if body["name"] == "tool.catalog" {
            return Ok(tests::catalog(1000));
        }
        self.0.lock().unwrap().push(body);
        Ok(json!({"content":[{"type":"text","text":"ran"}]}))
    }
    async fn close(&self) {}
}
#[async_trait]
impl Provider for SlowOpen {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["aft".into()])
    }
    async fn open(
        &self,
        _: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        if self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            self.opening.notify_one();
            let _ = self.open.acquire().await;
        }
        Ok(OpenedRoute {
            route: Arc::new(Recorded(self.calls.clone())),
            pushes: mpsc::channel(1).1,
        })
    }
}

/// Another runner module, which carries calls of its own on the same provider.
const OTHER_RUNNER: &str = "other-runner";

/// When the store already contains entries for different modules, a held call
/// takes only the result in the custody of the module that sent it.
#[tokio::test]
async fn a_held_call_takes_the_late_result_in_its_own_modules_custody() {
    for carrier in [crate::MODULE_ID, OTHER_RUNNER] {
        let (_root, ledger) = tests::freeze_ledger();
        let entries =
            [(crate::MODULE_ID, "event-1"), (OTHER_RUNNER, "event-2")].map(|(custodian, event)| {
                let entry = LateEntry::new(
                    "result",
                    "reserved:prefrontal-core",
                    "agent-scope",
                    9,
                    format!("reserved:{custodian}"),
                    "held-call",
                    event,
                    100,
                )
                .with_result(json!({"content":[{"type":"text","text":custodian}]}));
                (
                    event.to_owned(),
                    "held-call".to_owned(),
                    serde_json::to_string(&entry).unwrap(),
                )
            });
        ledger
            .lock()
            .unwrap()
            .store_late_page("aft", &entries, "null", crate::now().0)
            .unwrap();
        let lane = Lane::freeze_carried_by(
            carrier,
            tests::FakeAft::new(1000),
            ledger,
            tests::scope(),
            &tests::selections(),
            SessionBind::new(tool_harness(), "native"),
        )
        .await
        .unwrap();
        let session = SessionHandle {
            id: SessionId("s".into()),
            native_id: NativeSessionId("native".into()),
            host: HostHandle {
                id: HostId("h".into()),
                harness: HarnessIdentity::Opencode2,
            },
        };
        let route: Arc<dyn Route> = Arc::new(Feed::default());
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            lane.entries[0].await_held(&route, &session, "held-call"),
        )
        .await
        .unwrap_or_else(|_| panic!("{carrier}'s held call never took its result"));
        assert_eq!(result["content"][0]["text"], carrier);
    }
}

#[test]
fn prefrontal_stored_late_result_accepts_alias_scope_without_rewriting() {
    for (stored, caller) in [
        ("prefrontal-core", "prefrontal"),
        ("prefrontal", "prefrontal-core"),
    ] {
        let (_root, ledger) = tests::freeze_ledger();
        let entry = LateEntry::new(
            "result",
            format!("reserved:{stored}"),
            "agent-scope",
            9,
            format!("reserved:{}", crate::MODULE_ID),
            "held-call",
            "event",
            100,
        )
        .with_result(json!({"content": [{"type": "text", "text": "done"}]}));
        let original = serde_json::to_string(&entry).unwrap();
        ledger
            .lock()
            .unwrap()
            .store_late_page(
                "aft",
                &[("event".into(), "held-call".into(), original.clone())],
                "cursor",
                100,
            )
            .unwrap();
        let mut scope = tests::scope();
        scope.owner = subc_protocol::Principal::Reserved {
            module_id: caller.into(),
        };
        assert!(stored_late_result(
            &ledger,
            "aft",
            "held-call",
            &scope,
            crate::MODULE_ID,
            Some(9)
        )
        .is_some());
        assert!(
            stored_late_result(&ledger, "aft", "held-call", &scope, "other", Some(9)).is_none()
        );
        scope.owner = subc_protocol::Principal::Reserved {
            module_id: "other".into(),
        };
        assert!(matches!(
            stored_late_result(&ledger, "aft", "held-call", &scope, crate::MODULE_ID, Some(9)).unwrap().raw_for_test(),
            Outcome::OutcomeUnknown { code, .. } if code == LATE_SCOPE_MISMATCH
        ));
        assert_eq!(
            ledger
                .lock()
                .unwrap()
                .late_entries("aft", "held-call")
                .unwrap(),
            vec![original]
        );
    }
}

#[test]
fn late_result_requires_exact_or_confirmed_legacy_epoch() {
    let scope = tests::scope();
    let late = |reference: &str, epoch: u64, exact, confirmed| {
        let entry = LateEntry::new(
            "result",
            "reserved:prefrontal-core",
            reference,
            epoch,
            format!("reserved:{}", crate::MODULE_ID),
            "held-call",
            "event",
            100,
        )
        .with_result(json!({"content": [{"type": "text", "text": "done"}]}));
        let stored = [serde_json::to_string(&entry).unwrap()];
        matching_late_result(
            &stored,
            "held-call",
            &scope,
            crate::MODULE_ID,
            exact,
            confirmed,
        )
        .map(TerminalReply::raw_for_test)
    };
    let floor = scope.epoch;
    let latest = floor + 2;
    assert!(late(&scope.scope_ref, floor, None, LegacyScope::Pending).is_none());
    for epoch in floor..=latest {
        assert!(matches!(
            late(
                &scope.scope_ref,
                epoch,
                None,
                LegacyScope::Confirmed(latest)
            ),
            Some(Outcome::Completed { .. })
        ));
    }
    assert!(matches!(
        late(
            &scope.scope_ref,
            latest,
            Some(latest),
            LegacyScope::Rejected
        ),
        Some(Outcome::Completed { .. })
    ));
    for (reference, epoch, exact) in [
        (&*scope.scope_ref, floor - 1, None),
        (&*scope.scope_ref, latest + 1, None),
        (&*scope.scope_ref, floor, Some(latest)),
        ("another-scope", latest, None),
    ] {
        assert!(
            matches!(late(reference, epoch, exact, LegacyScope::Confirmed(latest)),
            Some(Outcome::OutcomeUnknown { code, detail: Value::Null, .. }) if code == LATE_SCOPE_MISMATCH)
        );
    }
}

#[test]
fn late_result_does_not_settle_on_unrelated_or_nonterminal_entries() {
    let scope = tests::scope();
    let custodian = format!("reserved:{}", crate::MODULE_ID);
    let entry = |kind, custodian, key| {
        LateEntry::new(
            kind,
            "reserved:other-owner",
            "other-chat",
            100,
            custodian,
            key,
            "event",
            100,
        )
        .with_result(json!({"content":[{"type":"text","text":"must not be shown"}]}))
    };
    let stored = [
        entry("result", custodian.as_str(), "different-key"),
        entry("result", "reserved:other-program", "held-call"),
        entry("result", custodian.as_str(), "held-call").with_invocation_id("person"),
        entry("held", custodian.as_str(), "held-call"),
    ]
    .map(|entry| serde_json::to_string(&entry).unwrap());
    assert!(matching_late_result(
        &stored,
        "held-call",
        &scope,
        crate::MODULE_ID,
        Some(scope.epoch),
        LegacyScope::Rejected,
    )
    .is_none());
}

#[tokio::test(start_paused = true)]
async fn late_result_page_ack_stops_at_unconfirmed_legacy_call() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    let mut recorded = tests::scope();
    recorded.scope_ref = "waiting-chat".into();
    let mut to_open = recorded.clone();
    to_open.epoch += 1;
    provider.refuse(to_open.epoch, "scope_not_live");
    provider.feed.add("first-page", "event-1", "first answer");
    provider.feed.add("legacy-call", "event-2", "legacy answer");
    for event in 3..=100 {
        provider
            .feed
            .add("unclaimed", &format!("event-{event}"), "unclaimed answer");
    }
    provider.feed.add("next-page", "event-101", "later answer");
    {
        let mut entries = provider.feed.entries.lock().unwrap();
        entries[1] = LateEntry::new(
            "expired",
            "reserved:prefrontal-core",
            &recorded.scope_ref,
            to_open.epoch,
            format!("reserved:{}", crate::MODULE_ID),
            "legacy-call",
            "event-2",
            100,
        );
    }
    let feed = late_feed(&ledger, "aft");
    let waiter = late_waiter(
        &ledger,
        "aft",
        "legacy-call",
        Arc::new(RouteSource::opening(
            provider.clone(),
            "aft",
            "waiting-chat",
            None,
            to_open.clone(),
        )),
        &recorded,
        None,
        crate::MODULE_ID,
    );
    keep_late_source(&ledger, "aft", "other-chat", || {
        provider.source(recorded.epoch)
    });
    wait_for_feed_pass(&feed, 2).await;
    assert!(provider.feed.acks().is_empty());
    {
        let ledger = ledger.lock().unwrap();
        assert_eq!(ledger.late_entries("aft", "first-page").unwrap().len(), 1);
        assert!(ledger
            .late_entries("aft", "legacy-call")
            .unwrap()
            .is_empty());
        assert_eq!(ledger.late_entries("aft", "next-page").unwrap().len(), 1);
    }
    let later = stored_late_result(
        &ledger,
        "aft",
        "next-page",
        &tests::scope(),
        crate::MODULE_ID,
        Some(9),
    )
    .unwrap()
    .raw_for_test();
    assert_completed_text(&later, "later answer");
    assert!(stored_late_result(
        &ledger,
        "aft",
        "legacy-call",
        &recorded,
        crate::MODULE_ID,
        None
    )
    .is_none());

    provider.allow(to_open.epoch);
    let result = tokio::time::timeout(LATE_SLOW + LATE_READ_LIMIT, async {
        loop {
            if let Some(result) = stored_late_result(
                &ledger,
                "aft",
                "legacy-call",
                &recorded,
                crate::MODULE_ID,
                None,
            ) {
                break result.raw_for_test();
            }
            waiter.woken().await;
        }
    })
    .await
    .expect("the waiting chat did not confirm its epoch after reopening");
    assert!(matches!(result, Outcome::OutcomeUnknown { code, .. } if code == "result_lost"));
    assert!(provider.feed.acks().is_empty());
    let pass = *feed.finished.borrow();
    drop(waiter);
    unstored::forget_late(&ledger, "aft", "legacy-call");
    wait_for_feed_pass(&feed, pass + 1).await;
    assert_eq!(provider.feed.acks(), vec![101]);
}
