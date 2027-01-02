//! Handing a waiting call back on the person's steer or the scope owner's urgent message,
//! and the notice its later result becomes ([`super::call_yield`]).
use super::*;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};
use std::sync::atomic::{AtomicBool, Ordering};

/// How a stand-in provider answers a `tool.yield`.
#[derive(Clone, Copy, PartialEq)]
enum Answer {
    /// `accepted`, then the call's final frame: a held reply marked `yielded`.
    Accepted,
    /// `unknown_call` once, then `accepted` on the next ask.
    UnknownThenAccepted,
    /// `not_yieldable` twice, then `accepted`.
    RefusedThenAccepted,
    /// `not_yieldable`: the call keeps waiting until the test releases it.
    NotYieldable,
}

#[path = "held_release_tests.rs"]
mod held_release_tests;
#[path = "late_bus_tests.rs"]
mod late_bus_tests;
#[path = "stop_tests.rs"]
mod stop_tests;

/// A provider serving one tool, `work`, that can hand back (`call.yield/v1`, answers in
/// `tool-result/v1`, `late_results` declared). A call of it waits until it is handed back
/// or released; `tool.yield` is answered as `answer` says; the late-results feed serves
/// `late`. Every request reaching it is kept in `requests`.
struct Yielding {
    answer: Answer,
    /// Whether its manifest declares `call-yield/v1` (it serves `tool.yield`).
    serves_yield: bool,
    /// Whether `work` carries the `call.yield/v1` tag.
    tagged: bool,
    pending_withdrawal: AtomicBool,
    /// How it takes the reason of a withdrawal.
    withdrawing: std::sync::Mutex<stop_tests::Withdrawing>,
    requests: std::sync::Mutex<Vec<Value>>,
    late: std::sync::Mutex<Vec<LateEntry>>,
    interim_text: std::sync::Mutex<Option<String>>,
    release: held_release_tests::Release,
    /// Ends a waiting call: `true` hands it back, `false` gives its ordinary result.
    end: tokio::sync::watch::Sender<Option<bool>>,
    called: tokio::sync::Notify,
}

impl Yielding {
    fn new(answer: Answer) -> Arc<Self> {
        Arc::new(Self {
            answer,
            serves_yield: true,
            tagged: true,
            pending_withdrawal: AtomicBool::new(false),
            withdrawing: Default::default(),
            requests: Default::default(),
            late: Default::default(),
            interim_text: Default::default(),
            release: Default::default(),
            end: tokio::sync::watch::channel(None).0,
            called: Default::default(),
        })
    }

    fn named(&self, name: &str) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|body| body["name"] == name)
            .cloned()
            .collect()
    }

    fn catalog(&self) -> Value {
        let tags: Vec<&str> = if self.tagged {
            vec!["prefrontal:work.wait/v1", "call.yield/v1"]
        } else {
            vec!["prefrontal:work.wait/v1"]
        };
        json!({"generation": "fake-core", "catalog_digest": "fake-core",
            "capabilities": {"late_results": true},
            "tools": [{"name": "work", "description": "wait on a worker", "semantics": 1,
                "schema_digest": "b".repeat(64), "capabilities": tags,
                "result_format": "tool-result/v1",
                "input_schema": {"type": "object", "properties": {}},
                "reply": {"max_ms": if self.pending_withdrawal.load(Ordering::SeqCst) { 1000 } else { 600_000 }}}]})
    }

    /// A terminal late result for call `key`, in the harness module's custody under the
    /// test scope, as core would publish it once the handed-back work finished.
    fn finish(&self, key: &str, text: &str) {
        self.finish_with_result(key, json!({"content": [{"type": "text", "text": text}]}));
    }

    fn finish_with_result(&self, key: &str, result: Value) {
        let mut late = self.late.lock().unwrap();
        let event = format!("event-{}", late.len() + 1);
        late.push(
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
            .with_result(result),
        );
    }
}

struct YieldingRoute(Arc<Yielding>);

#[async_trait]
impl Route for YieldingRoute {
    fn declares_tool_result_v1(&self) -> bool {
        true
    }

    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        let provider = &self.0;
        provider.requests.lock().unwrap().push(body.clone());
        match body["name"].as_str() {
            Some("tool.catalog") => Ok(provider.catalog()),
            Some("work") => {
                let _open = stop_tests::Open::new(provider);
                provider.called.notify_one();
                let mut end = provider.end.subscribe();
                let handed_back = *end.wait_for(Option::is_some).await.unwrap();
                Ok(if handed_back == Some(true) {
                    let text = provider.interim_text.lock().unwrap();
                    let text = text.as_deref().unwrap_or("Still waiting on the worker.");
                    json!({"content": [{"type": "text", "text": text}],
                        "held": {"reason": "running", "yielded": !provider.release.served()}})
                } else {
                    json!({"content": [{"type": "text", "text": "The worker finished."}]})
                })
            }
            Some("tool.yield") => Ok(match provider.answer {
                Answer::UnknownThenAccepted if provider.named("tool.yield").len() == 1 => {
                    json!({"answer": "unknown_call"})
                }
                Answer::RefusedThenAccepted if provider.named("tool.yield").len() < 3 => {
                    json!({"answer": "not_yieldable"})
                }
                Answer::Accepted | Answer::UnknownThenAccepted | Answer::RefusedThenAccepted => {
                    provider.end.send_replace(Some(true));
                    json!({"answer": "accepted"})
                }
                Answer::NotYieldable => json!({"answer": "not_yieldable"}),
            }),
            Some("late_results") => {
                let late = provider.late.lock().unwrap();
                let since = body["arguments"]["since"]["seq"].as_u64().unwrap_or(0) as usize;
                Ok(json!(LateResultsReply {
                    entries: late.iter().skip(since).cloned().collect(),
                    cursor: Cursor {
                        provider_incarnation: "first".into(),
                        seq: late.len() as u64,
                    },
                    more: false,
                }))
            }
            Some("late_results.ack") => Ok(json!({})),
            Some("tool.withdraw") if provider.pending_withdrawal.load(Ordering::SeqCst) => {
                Err(Outcome::ProviderError {
                    code: "withdraw_pending".into(),
                    message: "stop not confirmed".into(),
                    detail: json!({"retry_after_ms": 1000}),
                })
            }
            Some("tool.withdraw") => stop_tests::withdraw(provider, &body).await,
            _ => Ok(json!({"answer": "unknown_call"})),
        }
    }
    async fn close(&self) {}
}

struct YieldingProvider(Arc<Yielding>);

#[async_trait]
impl Provider for YieldingProvider {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["prefrontal-core".into()])
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        let serves = match capability {
            cortexkit_role_tool_provider::CALL_YIELD_V1 => self.0.serves_yield,
            cortexkit_role_tool_provider::HELD_RELEASE_V1 => self.0.release.served(),
            _ => false,
        };
        Ok(if serves {
            vec!["prefrontal-core".into()]
        } else {
            Vec::new()
        })
    }
    async fn open_release(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        held_release_tests::open(&self.0, module_id, bind, scope)
    }
    async fn open(
        &self,
        _: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        Ok(OpenedRoute {
            route: Arc::new(YieldingRoute(self.0.clone())),
            pushes: mpsc::channel(1).1,
        })
    }
}

/// A call's record, as the durable call path keeps it, reduced to what this test reads.
#[derive(Default)]
struct Log {
    held: AtomicBool,
    yielded: std::sync::Mutex<Option<(HandedBack, Outcome)>>,
    noticed: Arc<AtomicBool>,
    interim_cut: std::sync::Mutex<Option<ResultCut>>,
}

#[async_trait]
impl CallLog for Log {
    fn held(&self, _: &str, _: bool) {
        self.held.store(true, Ordering::SeqCst);
    }
    fn late(&self, _: &Intake) {}
    async fn withdrawal(&self, _: &Value, _: Option<&Intake>) {}
    async fn yielded(&self, call: &HandedBack, intake: &Intake) -> Option<NoticeDone> {
        *self.yielded.lock().unwrap() = Some((call.clone(), intake.outcome.clone()));
        *self.interim_cut.lock().unwrap() = intake.cut;
        let noticed = self.noticed.clone();
        Some(Box::new(move || noticed.store(true, Ordering::SeqCst)))
    }
}

#[tokio::test(start_paused = true)]
async fn yielded_result_and_late_notice_each_use_their_own_cut() {
    let active = result_intake::CUT_TOOL_RESULTS;
    for interim_len in [7, 51_201] {
        let provider = Yielding::new(Answer::Accepted);
        *provider.interim_text.lock().unwrap() = Some("x".repeat(interim_len));
        let rig = rig(provider).await;
        let key = "msg_y/call";
        let call = rig.start(key).await;
        rig.hand_back().await;
        let outcome = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .unwrap()
            .unwrap();
        let expected_cut = (active && interim_len == 51_201).then(|| ResultCut::new(0, 1));
        let result = json!(outcome);
        let prefix = if expected_cut.is_some() {
            51_200
        } else {
            interim_len
        };
        assert_eq!(result["result"]["content"][0]["text"], "x".repeat(prefix));
        assert!(result["result"].get("held").is_none());
        if expected_cut.is_some() {
            assert_eq!(
                result["result"]["content"][1]["text"],
                "\n[The runner cut this result: 0 more lines (1 byte) were left out.]"
            );
        }
        assert_eq!(*rig.log.interim_cut.lock().unwrap(), expected_cut);
        assert!(rig.lane.held_calls().is_empty());

        rig.yielding
            .finish(key, &format!("{}z", "y\r\n".repeat(2_000)));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !rig.log.noticed.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the terminal result did not become a notice");
        let notices = rig.notices.0.lock().unwrap();
        let [(_, notice)] = notices.as_slice() else {
            panic!("expected one notice")
        };
        assert_eq!(notice.send_id, "call_yield:msg_y/call");
        if active {
            assert_eq!(
                notice.text.matches("[The runner cut this result:").count(),
                1
            );
            assert!(notice
                .text
                .contains("[The runner cut this result: 1 more line (1 byte) was left out.]"));
            assert!(!notice.text.contains("y\r\nz"));
        } else {
            assert!(!notice.text.contains("[The runner cut this result:"));
            assert!(notice.text.contains("y\r\nz"));
        }
        assert_eq!(*rig.log.interim_cut.lock().unwrap(), expected_cut);
        assert_eq!(rig.yielding.named("work").len(), 1);
    }
}

#[derive(Default)]
struct Notices(std::sync::Mutex<Vec<(String, ProviderNotice)>>, AtomicBool);

#[tokio::test(start_paused = true)]
async fn late_result_already_stored_before_restart_sends_unknown_notice_for_a_gone_legacy_scope() {
    use cortexkit_role_llm_runner::call_yield::YieldedCall;
    use cortexkit_role_tool_provider::late_results::LateEntry;

    let dir = crate::tests::module_data_dir();
    let path = dir.path().join("store.db");
    let scope = tests::scope();
    let call = HandedBack {
        call: YieldedCall::new(crate::MODULE_ID, "msg_held/legacy-call"),
        provider: "aft".into(),
        tool: "work".into(),
        scope: scope.clone(),
        dispatch_epoch: None,
    };
    let key = call.call.call_key.clone();
    {
        let (_, ledger) = crate::tests::open(&path);
        let entry = LateEntry::new(
            "result",
            "reserved:prefrontal-core",
            &scope.scope_ref,
            scope.epoch,
            format!("reserved:{}", crate::MODULE_ID),
            &key,
            "event",
            100,
        )
        .with_result(json!({"content":[{"type":"text","text":"must-not-be-shown"}]}));
        ledger
            .lock()
            .unwrap()
            .store_late_entries(
                "aft",
                &[(
                    "event".into(),
                    key.clone(),
                    serde_json::to_string(&entry).unwrap(),
                )],
                100,
            )
            .unwrap();
    }
    let (_, ledger) = crate::tests::open(&path);
    assert!(stored_late_result(&ledger, "aft", &key, &scope, crate::MODULE_ID, None).is_none());
    let provider = Arc::new(super::held_tests::ScopedProvider::default());
    provider.refuse(scope.epoch, "scope_not_live");
    provider.set_legacy_scope(LegacyScope::Rejected);
    let notices = Arc::new(Notices::default());
    let done = Arc::new(AtomicBool::new(false));
    let sent = done.clone();
    tokio::time::timeout(
        LATE_SLOW,
        call_yield::deliver_late_notice(
            ledger.clone(),
            call,
            provider.source(scope.epoch),
            NoticeTarget::Runner(notices.clone()),
            Some(Box::new(move || sent.store(true, Ordering::SeqCst))),
            Policy::current(result_intake::Format::Legacy),
            ResultHooks::default(),
        ),
    )
    .await
    .expect("permanent absence did not release the owed notice");
    assert!(done.load(Ordering::SeqCst));
    let notices = notices.0.lock().unwrap();
    let [(_, notice)] = notices.as_slice() else {
        panic!("expected one notice")
    };
    assert!(notice.text.contains("outcome_unknown"), "{}", notice.text);
    assert!(!notice.text.contains("must-not-be-shown"));
    assert!(ledger
        .lock()
        .unwrap()
        .late_entries("aft", &key)
        .unwrap()
        .is_empty());
}

#[async_trait]
impl NoticeSender for Notices {
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        self.0
            .lock()
            .unwrap()
            .push((module_id.to_owned(), notice.clone()));
        !self.1.load(Ordering::SeqCst)
    }
}

struct Rig {
    _root: tempfile::TempDir,
    ledger: SharedLedger,
    yielding: Arc<Yielding>,
    pub provider: Arc<dyn Provider>,
    lane: Arc<Lane>,
    log: Arc<Log>,
    notices: Arc<Notices>,
    session: SessionHandle,
}

async fn rig(yielding: Arc<Yielding>) -> Rig {
    let (root, ledger) = tests::freeze_ledger();
    let provider: Arc<dyn Provider> = Arc::new(YieldingProvider(yielding.clone()));
    let selections =
        vec![
            serde_json::from_value(json!({"module_id": "prefrontal-core", "allow": "all"}))
                .unwrap(),
        ];
    let lane = Lane::freeze_carried_by(
        crate::MODULE_ID,
        provider.clone(),
        ledger.clone(),
        tests::scope(),
        &selections,
        SessionBind::new(tool_harness(), "ses_native"),
    )
    .await
    .unwrap();
    // Each rig's session has an id of its own: tests run in parallel in one process.
    let session = SessionHandle {
        id: SessionId(uuid::Uuid::new_v4().to_string()),
        native_id: NativeSessionId("ses_native".into()),
        host: HostHandle {
            id: HostId("opencode2".into()),
            harness: HarnessIdentity::Opencode2,
        },
    };
    Rig {
        _root: root,
        ledger,
        yielding,
        provider,
        lane,
        log: Arc::default(),
        notices: Arc::default(),
        session,
    }
}

impl Rig {
    /// Start a recorded call of `work` keyed `key`, and wait until it reaches the provider.
    async fn start(&self, key: &'static str) -> tokio::task::JoinHandle<Outcome> {
        self.start_with_policy(key, result_intake::CUT_TOOL_RESULTS)
            .await
    }

    async fn start_with_policy(
        &self,
        key: &'static str,
        cut: bool,
    ) -> tokio::task::JoinHandle<Outcome> {
        let (lane, log, notices, session) = (
            self.lane.clone(),
            self.log.clone(),
            self.notices.clone(),
            self.session.clone(),
        );
        let call = tokio::spawn(async move {
            lane.execute_identified(
                NoticeTarget::Runner(notices),
                session,
                "work",
                CallIdentity {
                    step: None,
                    image_types: None,
                    upgrade: None,
                    cancelled: None,
                    tool_call_id: "call_1",
                    call_key: key,
                    record: None,
                    log: Some(log),
                    late_ready: None,
                    kept_restart: None,
                    dispatch: None,
                    cut: result_intake::CutSettings {
                        cut,
                        ..result_intake::CutSettings::shared()
                    },
                    hooks: Default::default(),
                },
                json!({}),
            )
            .await
            .outcome
        });
        tokio::time::timeout(Duration::from_secs(5), self.yielding.called.notified())
            .await
            .expect("the call never reached its provider");
        call
    }

    async fn hand_back(&self) {
        self.hand_back_for(PERSON_MESSAGE).await;
    }

    async fn hand_back_for(&self, reason: &'static str) {
        tokio::time::timeout(
            Duration::from_secs(10),
            hand_back(&self.provider, &self.session.id.0, reason),
        )
        .await
        .expect("the hand-back never finished")
        .unwrap();
    }

    async fn pending_person_steer(&self) {
        tokio::time::timeout(
            Duration::from_secs(5),
            hand_back_for_person(
                &self.provider,
                &self.session.id.0,
                "steer",
                "run".into(),
                || true,
            ),
        )
        .await
        .unwrap()
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_sent_tool_deadline_is_unknown() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("silent").await;
    let answer = json!(call.await.unwrap());
    assert_eq!(answer["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(answer["detail"]["cause"], "deadline");
    assert_eq!(
        answer["message"],
        "this call may have run; check its effects before repeating it"
    );
    assert_eq!(rig.yielding.named("work").len(), 1);
}

/// A held reply is not the call's answer, and the provider owns when the answer comes (a
/// person may take minutes to consent), so the call waits past its reply deadline for the
/// provider's late result.
#[tokio::test(start_paused = true)]
async fn a_held_reply_waits_past_the_tool_deadline_for_its_late_result() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let mut call = rig.start("held-long").await;
    rig.yielding.end.send_replace(Some(true));
    assert!(
        tokio::time::timeout(Duration::from_secs(601), &mut call)
            .await
            .is_err(),
        "the held call was settled before its provider answered"
    );
    assert!(rig.log.held.load(Ordering::SeqCst));
    rig.yielding.finish("held-long", "Consented and ran.");
    let answer = tokio::time::timeout(Duration::from_secs(60), call)
        .await
        .expect("the late result never settled the held call")
        .unwrap();
    let Outcome::Completed { result } = answer else {
        panic!("the held call did not complete with its late result: {answer:?}");
    };
    assert!(
        result.to_string().contains("Consented and ran."),
        "{result}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_permanently_pending_withdrawal_releases_the_tool_and_stops_retrying() {
    let provider = Yielding::new(Answer::NotYieldable);
    provider.pending_withdrawal.store(true, Ordering::SeqCst);
    let rig = rig(provider).await;
    let call = rig.start("pending-stop").await;
    rig.yielding.end.send_replace(Some(true));
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(rig.log.held.load(Ordering::SeqCst));
    rig.lane.cancel("pending-stop", Stop::Other).await;
    let answer = json!(tokio::time::timeout(Duration::from_secs(7), call)
        .await
        .expect("withdrawal held up the tool after its deadline and grace")
        .unwrap());
    assert_eq!(answer["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(answer["detail"]["cause"], "withdraw_deadline");
    let before = rig.yielding.named("tool.withdraw").len();
    assert!(
        before > 0 && before < 8,
        "{before} requests before the answer"
    );
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(rig.yielding.named("tool.withdraw").len(), 8);
}

#[tokio::test(start_paused = true)]
async fn refused_late_notice_is_still_owed() {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let key = "msg_1/call_1";
    rig.notices.1.store(true, Ordering::SeqCst);
    let call = rig.start(key).await;
    rig.hand_back().await;
    assert!(matches!(call.await.unwrap(), Outcome::Completed { .. }));
    rig.yielding.finish(key, "The worker finished.");

    tokio::time::timeout(Duration::from_secs(10), async {
        while rig.notices.0.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the runner was never asked to store the notice");
    assert!(
        !rig.log.noticed.load(Ordering::SeqCst),
        "a refused notice must stay owed"
    );
    assert_eq!(
        rig.ledger
            .lock()
            .unwrap()
            .late_entries("prefrontal-core", key)
            .unwrap()
            .len(),
        1
    );
}

/// The person's steer asks the waiting call's provider to hand it back. The provider's
/// held reply marked `yielded` ends the call at once on its interim content, never as a
/// held call, and is recorded with the call. The call's later result reaches the session
/// as a notice from the provider naming the call, and its stored entries go once the
/// notice was taken. A second steer asks nothing more.
#[tokio::test]
async fn a_handed_back_call_ends_on_its_interim_content_and_its_result_comes_as_a_notice() {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.hand_back().await;
    assert_eq!(
        rig.yielding.named("tool.yield"),
        vec![json!({"name": "tool.yield",
            "arguments": {"call_key": "msg_1/call_1", "reason": "person_message"}})]
    );
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the handed-back call didn't end")
        .unwrap();
    let interim = Outcome::Completed {
        result: json!({"content": [{"type": "text", "text": "Still waiting on the worker."}]}),
    };
    assert_eq!(
        outcome, interim,
        "the call ends on the held reply's content, without `held`"
    );
    assert!(
        rig.lane.held_calls().is_empty(),
        "a handed-back call is never a held call"
    );
    assert!(!rig.log.held.load(Ordering::SeqCst));
    let (recorded, recorded_outcome) = rig.log.yielded.lock().unwrap().clone().unwrap();
    assert_eq!(recorded.call.carrier, crate::MODULE_ID);
    assert_eq!(recorded.call.call_key, "msg_1/call_1");
    assert_eq!(recorded.provider, "prefrontal-core");
    assert_eq!(recorded.tool, "work");
    assert_eq!(
        recorded_outcome, interim,
        "the outcome is recorded with the identity"
    );

    rig.hand_back().await;
    assert_eq!(
        rig.yielding.named("tool.yield").len(),
        1,
        "a call is asked once"
    );

    rig.yielding
        .finish("msg_1/call_1", "The worker finished: 3 files changed.");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !rig.log.noticed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the late result never reached the session");
    let notices = rig.notices.0.lock().unwrap().clone();
    assert_eq!(notices.len(), 1);
    let (sender, notice) = &notices[0];
    assert_eq!(sender, "prefrontal-core", "the notice is the provider's");
    assert_eq!(notice.send_id, "call_yield:msg_1/call_1");
    assert!(notice.wakes);
    assert_eq!(
        notice.text,
        call_yield::notice_text(
            "work",
            "msg_1/call_1",
            &Outcome::Completed {
                result: json!({"content": [{"type": "text",
                    "text": "The worker finished: 3 files changed."}]})
            }
        )
    );
    assert!(notice.text.contains("msg_1/call_1"));
    assert!(
        rig.ledger
            .lock()
            .unwrap()
            .late_entries("prefrontal-core", "msg_1/call_1")
            .unwrap()
            .is_empty(),
        "the notice took the stored entries"
    );
}

/// The scope owner's urgent message asks with reason `urgent_notice` and ends the call the
/// same way. A call asked for either reason is never asked again for either: neither a
/// second urgent message nor the person's steer asks it again, and a call first asked for
/// the person's steer isn't asked again for an urgent message.
#[tokio::test]
async fn an_urgent_message_asks_with_its_own_reason_and_no_call_is_asked_twice() {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.hand_back_for(URGENT_NOTICE).await;
    assert_eq!(
        rig.yielding.named("tool.yield"),
        vec![json!({"name": "tool.yield",
            "arguments": {"call_key": "msg_1/call_1", "reason": "urgent_notice"}})]
    );
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the handed-back call didn't end")
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content": [{"type": "text", "text": "Still waiting on the worker."}]}),
        },
        "the call ends on the held reply's content"
    );
    assert!(rig.log.yielded.lock().unwrap().is_some());
    rig.hand_back_for(URGENT_NOTICE).await;
    rig.hand_back_for(PERSON_MESSAGE).await;
    assert_eq!(
        rig.yielding.named("tool.yield").len(),
        1,
        "a call was asked again"
    );

    let rig = self::rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.hand_back_for(PERSON_MESSAGE).await;
    rig.hand_back_for(URGENT_NOTICE).await;
    let reasons: Vec<_> = rig
        .yielding
        .named("tool.yield")
        .iter()
        .map(|ask| ask["arguments"]["reason"].clone())
        .collect();
    assert_eq!(
        reasons,
        ["person_message", "urgent_notice"],
        "a refused call is asked again by the next message"
    );
    rig.yielding.end.send_replace(Some(false));
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap();
}

/// A provider that won't hand the call back leaves it waiting under its ordinary limits:
/// it ends with its real result, and nothing is recorded as handed back. Each new message
/// asks once more.
#[tokio::test]
async fn a_call_its_provider_wont_hand_back_keeps_waiting() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.hand_back().await;
    rig.hand_back().await;
    assert_eq!(rig.yielding.named("tool.yield").len(), 2);
    assert!(!call.is_finished(), "the call stopped waiting");
    rig.yielding.end.send_replace(Some(false));
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content": [{"type": "text", "text": "The worker finished."}]})
        }
    );
    assert!(rig.log.yielded.lock().unwrap().is_none());
}

/// Nothing is asked of a provider whose manifest doesn't say it serves `tool.yield`, nor
/// of a call of a tool without the `call.yield/v1` tag.
#[tokio::test]
async fn only_a_tagged_tool_of_a_provider_serving_yields_is_asked() {
    for (serves_yield, tagged) in [(false, true), (true, false)] {
        let yielding = Arc::new(Yielding {
            serves_yield,
            tagged,
            ..Arc::into_inner(Yielding::new(Answer::Accepted)).unwrap()
        });
        let rig = rig(yielding).await;
        let call = rig.start("msg_1/call_1").await;
        rig.hand_back().await;
        assert!(
            rig.yielding.named("tool.yield").is_empty(),
            "serves_yield {serves_yield}, tagged {tagged}"
        );
        rig.yielding.end.send_replace(Some(false));
        tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn a_pending_person_steer_leaves_an_untagged_call_alone() {
    let yielding = Arc::new(Yielding {
        tagged: false,
        ..Arc::into_inner(Yielding::new(Answer::Accepted)).unwrap()
    });
    let rig = rig(yielding).await;
    rig.pending_person_steer().await;
    let call = rig.start("msg_1/call_1").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(rig.yielding.named("tool.yield").is_empty());
    rig.yielding.end.send_replace(Some(false));
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap();
    settle_person_steer(&rig.provider, &rig.session.id.0, "steer");
}

#[tokio::test]
async fn a_persons_pending_steer_retries_a_late_yield_that_overtook_the_call() {
    let rig = rig(Yielding::new(Answer::UnknownThenAccepted)).await;
    rig.pending_person_steer().await;
    let call = rig.start("msg_1/call_1").await;
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the late yield was not retried")
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content": [{"type": "text", "text": "Still waiting on the worker."}]}),
        }
    );
    let expected = json!({"name": "tool.yield",
        "arguments": {"call_key": "msg_1/call_1", "reason": "person_message"}});
    assert_eq!(rig.yielding.named("tool.yield"), vec![expected; 2]);
    settle_person_steer(&rig.provider, &rig.session.id.0, "steer");
}

/// A tool can refuse only for a moment. The message still waits then, so the call is asked
/// again, two seconds later and then ever more rarely.
#[tokio::test(start_paused = true)]
async fn a_call_refused_for_a_moment_is_asked_again_while_the_message_waits() {
    for reason in [PERSON_MESSAGE, URGENT_NOTICE] {
        let rig = rig(Yielding::new(Answer::RefusedThenAccepted)).await;
        let call = rig.start("msg_1/call_1").await;
        let began = tokio::time::Instant::now();
        match reason {
            PERSON_MESSAGE => rig.pending_person_steer().await,
            _ => rig.hand_back_for(reason).await,
        }
        let outcome = tokio::time::timeout(Duration::from_secs(20), call)
            .await
            .expect("the refused call was not asked again")
            .unwrap();
        assert_eq!(
            outcome,
            Outcome::Completed {
                result: json!({"content": [{"type": "text", "text": "Still waiting on the worker."}]}),
            }
        );
        assert_eq!(rig.yielding.named("tool.yield").len(), 3, "{reason}");
        assert_eq!(began.elapsed().as_secs(), 6, "{reason}: 2 s, then 4 s");
        settle_person_steer(&rig.provider, &rig.session.id.0, "steer");
    }
}

/// The person took the message back, so nothing waits for the call any more.
#[tokio::test(start_paused = true)]
async fn a_refused_call_is_left_alone_once_no_message_waits() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.pending_person_steer().await;
    settle_person_steer(&rig.provider, &rig.session.id.0, "steer");
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(rig.yielding.named("tool.yield").len(), 1);
    rig.yielding.end.send_replace(Some(false));
    call.await.unwrap();
}

/// A stop (the turn ended) that reaches a call a message has asked to hand back, before
/// its provider answered, doesn't give the call up: the provider's handed-back reply
/// still ends it on its interim content, it is recorded as handed back and never
/// withdrawn, and its later result still reaches the session as a notice.
#[tokio::test]
async fn a_stop_after_the_ask_still_ends_the_call_handed_back() {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let call = rig.start("msg_1/call_1").await;
    // The ask goes out on a task of its own, which hasn't run when the stop comes.
    let asking = hand_back(&rig.provider, &rig.session.id.0, PERSON_MESSAGE);
    rig.lane.cancel("msg_1/call_1", Stop::Other).await;
    asking.await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the stopped call didn't end")
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content": [{"type": "text", "text": "Still waiting on the worker."}]}),
        },
        "the stop gave up a call its provider handed back"
    );
    assert!(rig.log.yielded.lock().unwrap().is_some());
    assert!(rig.yielding.named("tool.withdraw").is_empty());
    rig.yielding
        .finish("msg_1/call_1", "Finished after the stop.");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !rig.log.noticed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the late result never reached the session");
    let notices = rig.notices.0.lock().unwrap().clone();
    assert_eq!(notices.len(), 1);
    assert!(notices[0].1.text.contains("Finished after the stop."));
}

/// A stop that reaches a call whose provider refuses the yield ends the call at once, as
/// any stop does, without waiting out the yield's five seconds; nothing is recorded as
/// handed back.
#[tokio::test]
async fn a_stop_after_a_refused_ask_ends_the_call_at_once() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("msg_1/call_1").await;
    let asking = hand_back(&rig.provider, &rig.session.id.0, PERSON_MESSAGE);
    rig.lane.cancel("msg_1/call_1", Stop::Other).await;
    asking.await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .expect("the stop waited on a refused yield")
        .unwrap();
    assert_eq!(outcome, Outcome::Cancelled);
    assert!(rig.log.yielded.lock().unwrap().is_none());
    assert_eq!(rig.yielding.named("tool.yield").len(), 1);
}

/// A held reply marked `yielded` that answers no yield of this runner's is an ordinary
/// held reply: the call is held, and waits for its late result.
#[tokio::test]
async fn a_yielded_reply_nobody_asked_for_holds_the_call() {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.yielding.end.send_replace(Some(true));
    tokio::time::timeout(Duration::from_secs(5), async {
        while rig.lane.held_calls().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the call was not held");
    assert!(rig.log.held.load(Ordering::SeqCst));
    assert!(rig.log.yielded.lock().unwrap().is_none());
    rig.yielding.finish("msg_1/call_1", "done");
    let outcome = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Completed {
            result: json!({"content": [{"type": "text", "text": "done"}]})
        }
    );
}

/// The notice's exact bytes, which the model reads: it names the call and says the work
/// went on, so the model doesn't start the same work again.
#[test]
fn the_notice_text_is_pinned() {
    let finished = Outcome::Completed {
        result: json!({"content": [{"type": "text", "text": "line one"},
            {"type": "image", "mimeType": "image/png", "data": "AAAA"},
            {"type": "text", "text": "line two"}]}),
    };
    assert_eq!(
        call_yield::notice_text("work", "msg_1/call_1", &finished),
        "<system-reminder>\n[HANDED-BACK CALL FINISHED]\nThe `work` call msg_1/call_1 was handed \
         back early so a new message could go in. It kept running, and has now \
         finished; this is its result:\n\nline one\n[image content omitted]\nline two\n\
         </system-reminder>"
    );
    let failed = Outcome::Completed {
        result: json!({"content": [{"type": "text", "text": "The call never ran."}],
            "isError": true}),
    };
    assert_eq!(
        call_yield::notice_text("room_wait", "e1/call_2", &failed),
        "<system-reminder>\n[HANDED-BACK CALL FINISHED]\nThe `room_wait` call e1/call_2 was \
         handed back early so a new message could go in. It kept running, and has now \
         ended with an error:\n\nThe call never ran.\n</system-reminder>"
    );
}

async fn late_notice_for(result: Value, cut: bool) -> String {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let key = "msg_1/call_1";
    let call = rig.start_with_policy(key, cut).await;
    rig.hand_back().await;
    assert!(matches!(call.await.unwrap(), Outcome::Completed { .. }));
    rig.yielding.finish_with_result(key, result);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !rig.log.noticed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the late result never reached the session");
    let notices = rig.notices.0.lock().unwrap();
    assert_eq!(notices.len(), 1);
    notices[0].1.text.clone()
}

async fn assert_late_notice_limits(result: Value, expected: Option<String>) {
    let notice = late_notice_for(result.clone(), false).await;
    let (heading, body) = notice.split_once("\n\n").unwrap();
    let body = body.strip_suffix("\n</system-reminder>").unwrap();
    assert!(
        body.len() <= 65_536,
        "late notice exposed {} bytes of result text",
        body.len()
    );
    assert!(heading.ends_with("has now ended with an error:"));
    assert_eq!(
        body,
        cortexkit_role_llm_runner::tool_result_limit::OUTPUT_DISCARDED
    );
    let notice = late_notice_for(result, true).await;
    let (heading, body) = notice.split_once("\n\n").unwrap();
    let body = body.strip_suffix("\n</system-reminder>").unwrap();
    if let Some(expected) = expected {
        assert!(heading.ends_with("has now finished; this is its result:"));
        assert_eq!(body, expected);
    } else {
        assert!(heading.ends_with("has now ended with an error:"));
        let error: Value = serde_json::from_str(body).unwrap();
        assert_eq!(error["outcome"], "outcome_unknown");
        assert_eq!(error["code"], "invalid_provider_reply");
        assert_eq!(error["detail"]["cause"], "undecodable_reply");
    }
}

#[tokio::test(start_paused = true)]
async fn late_notice_limit_counts_the_newline_between_text_parts() {
    assert_late_notice_limits(
        json!({"content": [
            {"type": "text", "text": "a".repeat(32_768)},
            {"type": "text", "text": "b".repeat(32_768)},
        ]}),
        Some(format!(
            "{}\n{}\n\n[The runner cut this result: 0 more lines (14336 bytes) were left out.]",
            "a".repeat(32_768),
            "b".repeat(18_432)
        )),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn late_notice_limit_counts_the_image_omission_label() {
    assert_late_notice_limits(json!({"content": [
        {"type": "text", "text": "x".repeat(65_535)},
        {"type": "image", "data": "AA==", "mimeType": "image/png", "width": 1, "height": 1},
    ]}),Some(format!("{}\n[image content omitted]\n\n[The runner cut this result: 0 more lines (14335 bytes) were left out.]", "x".repeat(51_200))))
    .await;
}

#[tokio::test(start_paused = true)]
async fn late_notice_limit_counts_json_escaping_and_quotes() {
    // A JSON scalar is invalid on the negotiated tool-result/v1 route.
    assert_late_notice_limits(json!("\n".repeat(32_768)), None).await;
}

#[tokio::test(start_paused = true)]
async fn late_notice_limit_preserves_the_rendered_text_when_it_fits() {
    let body = json!({"content": [
        {"type": "text", "text": "café"},
        {"type": "image", "data": "AA==", "mimeType": "image/png", "width": 1, "height": 1},
        {"type": "text", "text": "done"},
    ]});
    let wrapper = json!({"output":"not the notice text", "result":body});
    let notice = late_notice_for(wrapper.clone(), false).await;
    assert_eq!(late_notice_for(body, true).await, notice);
    assert!(late_notice_for(wrapper, true)
        .await
        .contains("invalid_provider_reply"));
    assert_eq!(
        notice,
        "<system-reminder>\n[HANDED-BACK CALL FINISHED]\nThe `work` call msg_1/call_1 was handed \
         back early so a new message could go in. It kept running, and has now \
         finished; this is its result:\n\ncafé\n[image content omitted]\ndone\n\
         </system-reminder>"
    );
}

/// What prefrontal-core needs before it treats a call as one it may hand back: the route
/// the call goes out on declares `call-yield/v1` as a consumer capability, beside
/// `tool-result/v1` and `held-reply/v1`, and the call itself names its `call_key`. Both
/// hold for a call to prefrontal-core's own tools, as for any provider's, so neither is why
/// a provider would refuse to hand such a call back.
#[tokio::test]
async fn a_call_to_core_goes_out_on_a_route_declaring_hand_backs_and_names_its_key() {
    let (opened, _peer, body, _connection) = tests::sdk::opened(
        "prefrontal-core",
        Some(&subc_protocol::BindIdentity::new(
            tool_harness(),
            "ses_native",
        )),
        &tests::scope(),
    )
    .await;
    assert_eq!(body["target"]["module_id"], "prefrontal-core");
    assert!(
        body["consumer_capabilities"]
            .as_array()
            .is_some_and(|declared| declared.contains(&json!("call-yield/v1"))),
        "the route to core doesn't declare hand-backs: {body}"
    );
    opened.route.close().await;
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("msg_1/call_1").await;
    let sent = rig.yielding.named("work");
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        sent[0]["call_key"], "msg_1/call_1",
        "the call to core names no key: {}",
        sent[0]
    );
    rig.yielding.end.send_replace(Some(false));
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap();
}
