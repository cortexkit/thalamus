//! What a call gets while its provider is away, on a paused clock.
use super::*;
use crate::native_tools::{open_test_support::refusal, test_log::Log};
use std::{collections::VecDeque, sync::Mutex as StdMutex};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

/// How the stand-in answers one `bash` request, after recording that it got it unless the
/// request never left.
enum Sent {
    Done,
    /// The route was closed before the request was written.
    ClosedBefore,
    /// The daemon refused the request before forwarding it.
    Reloading,
    /// The request was written and its route then ended.
    LostAfter,
}

/// A provider whose opens and requests are scripted. An empty script opens and answers.
#[derive(Default)]
struct Scripted {
    max_ms: u64,
    opens: StdMutex<VecDeque<RouteOpenError>>,
    always: StdMutex<Option<RouteOpenError>>,
    replies: StdMutex<VecDeque<Sent>>,
    /// Each open of a route for a call.
    attempts: StdMutex<Vec<Instant>>,
    /// The requests that reached the provider.
    received: StdMutex<Vec<Value>>,
    /// The requests handed to a route, whether or not they were written.
    handed: StdMutex<Vec<(Instant, Value)>>,
}

struct ScriptedRoute(Arc<Scripted>);

#[async_trait]
impl Route for ScriptedRoute {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        assert_eq!(body["name"], "tool.catalog");
        Ok(
            json!({"generation":"g","catalog_digest":"d","tools":[{"name":"bash",
            "description":"work","semantics":1,"schema_digest":"a".repeat(64),"capabilities":[],
            "input_schema":{"type":"object"},"reply":{"max_ms":self.0.max_ms}}]}),
        )
    }
    async fn request_model_tool(
        &self,
        body: Value,
        _: Duration,
    ) -> Result<ProviderReply, ToolFailure> {
        let reply = self
            .0
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Sent::Done);
        self.0
            .handed
            .lock()
            .unwrap()
            .push((Instant::now(), body.clone()));
        match reply {
            Sent::Done => {
                self.0.received.lock().unwrap().push(body);
                Ok(ProviderReply::new(
                    json!({"content":[{"type":"text","text":"DONE"}]}),
                ))
            }
            Sent::ClosedBefore => {
                Err(ToolFailure::from(Outcome::unavailable_for("aft")).unsent(true))
            }
            Sent::Reloading => Err(reloading().into()),
            Sent::LostAfter => {
                self.0.received.lock().unwrap().push(body);
                Err(lost().into())
            }
        }
    }
    async fn close(&self) {}
}

#[async_trait]
impl Provider for Arc<Scripted> {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["aft".into()])
    }
    async fn open(
        &self,
        _: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        unreachable!("the lane opens with open_detailed")
    }
    async fn open_detailed(
        &self,
        _: &str,
        _: Option<&subc_protocol::BindIdentity>,
        _: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.attempts.lock().unwrap().push(Instant::now());
        let error = self
            .opens
            .lock()
            .unwrap()
            .pop_front()
            .or_else(|| self.always.lock().unwrap().clone());
        match error {
            Some(error) => Err(error),
            None => Ok(self.opened()),
        }
    }
    async fn open_catalog(
        &self,
        _: &str,
        _: &subc_protocol::BindIdentity,
        _: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, RouteOpenError> {
        Ok(self.opened())
    }
}

/// The push channels of the routes a stand-in opened, so that none of them ends.
static PUSHES: StdMutex<Vec<mpsc::Sender<Value>>> = StdMutex::new(Vec::new());

impl Scripted {
    fn opened(self: &Arc<Self>) -> OpenedRoute {
        let (sender, pushes) = mpsc::channel(1);
        PUSHES.lock().unwrap().push(sender);
        OpenedRoute {
            route: Arc::new(ScriptedRoute(self.clone())),
            pushes,
        }
    }
    fn received(&self) -> usize {
        self.received.lock().unwrap().len()
    }
    fn attempts(&self) -> usize {
        self.attempts.lock().unwrap().len()
    }
}

fn reloading() -> Outcome {
    Outcome::ProviderError {
        code: "module_reloading".into(),
        message: "not forwarded".into(),
        detail: Value::Null,
    }
}

fn lost() -> Outcome {
    Outcome::unknown("provider_route_closed", json!({"cause":"route_closed"}))
}

fn away(code: &str, detail: Value) -> RouteOpenError {
    RouteOpenError {
        outcome: Outcome::unavailable_for("aft"),
        refusal: Some(Box::new(refusal(code, detail))),
    }
}

fn unavailable() -> Value {
    json!({"outcome":"provider_unavailable","provider":"aft","message":"provider_unavailable: aft"})
}

struct Rig {
    _root: tempfile::TempDir,
    provider: Arc<Scripted>,
    lane: Arc<Lane>,
}

struct NoNotices;
#[async_trait]
impl NoticeSender for NoNotices {
    async fn send(&self, _: &str, _: &ProviderNotice) -> bool {
        false
    }
}

async fn rig_of(module: &str, max_ms: u64) -> Rig {
    let (root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(Scripted {
        max_ms,
        ..Default::default()
    });
    let selection = serde_json::from_value(json!({"module_id":module,"allow":"all"})).unwrap();
    let lane = Lane::freeze(
        Arc::new(provider.clone()),
        ledger,
        tests::scope(),
        &[selection],
        SessionBind::new(tool_harness(), "native"),
    )
    .await
    .unwrap();
    Rig {
        _root: root,
        provider,
        lane,
    }
}

async fn rig(max_ms: u64) -> Rig {
    rig_of("aft", max_ms).await
}

impl Rig {
    fn start(&self, key: &'static str) -> tokio::task::JoinHandle<Value> {
        let lane = self.lane.clone();
        let session = SessionHandle {
            id: SessionId("s".into()),
            native_id: NativeSessionId("native".into()),
            host: HostHandle {
                id: HostId("h".into()),
                harness: HarnessIdentity::Opencode2,
            },
        };
        tokio::spawn(async move {
            json!(
                lane.execute(
                    NoticeTarget::Runner(Arc::new(NoNotices)),
                    session,
                    "bash",
                    key,
                    json!({}),
                )
                .await
            )
        })
    }

    /// Run one call and say how long it took.
    async fn run(&self, key: &'static str) -> (Value, Duration) {
        let started = Instant::now();
        let outcome = self.start(key).await.unwrap();
        (outcome, started.elapsed())
    }
}

/// Tokio's timer rounds a sleep up to the next millisecond.
fn assert_took(took: Duration, expected: Duration) {
    assert!(
        took >= expected && took < expected + Duration::from_millis(100),
        "expected about {expected:?}, took {took:?}"
    );
}

fn waits(log: &Log) -> Vec<Value> {
    log.events("a tool call's wait for its provider ended")
}

#[tokio::test(start_paused = true)]
async fn a_call_runs_once_when_its_provider_is_back() {
    let rig = rig(600_000).await;
    *rig.provider.opens.lock().unwrap() = vec![
        away(
            "module_warming",
            json!({"expected_back":true,"state":"starting"})
        );
        3
    ]
    .into();
    let log = Log::default();
    let (outcome, took) = {
        let _guard = log.enter();
        rig.run("key").await
    };
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert_took(took, 7 * SECOND);
    let received = rig.provider.received.lock().unwrap().clone();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["call_key"], "key");
    assert!(received[0]["schema_pin"]
        .as_str()
        .is_some_and(|pin| !pin.is_empty()));
    let waits = waits(&log);
    assert_eq!(waits.len(), 1, "{waits:?}");
    let line = &waits[0];
    assert!(
        (7_000..7_100).contains(&line["waited_ms"].as_u64().unwrap()),
        "{line}"
    );
    for (field, value) in [
        ("provider", "aft"),
        ("tool", "bash"),
        ("ended", "sent"),
        ("code", "module_warming"),
        ("state", "starting"),
        ("expected_back", "true"),
        ("reason", "none"),
    ] {
        assert_eq!(line[field], value, "{line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_call_waits_for_the_whole_budget_and_then_fails_as_unavailable() {
    let rig = rig(600_000).await;
    *rig.provider.always.lock().unwrap() = Some(away("target_unavailable", Value::Null));
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome, unavailable());
    assert_took(took, crate::absent::AWAY_BUDGET);
    assert_eq!(rig.provider.received(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_call_stops_waiting_at_its_own_deadline() {
    let rig = rig(10_000).await;
    *rig.provider.always.lock().unwrap() = Some(away("module_warming", Value::Null));
    let log = Log::default();
    let (outcome, took) = {
        let _guard = log.enter();
        rig.run("key").await
    };
    assert_eq!(outcome, unavailable());
    assert_took(took, 10 * SECOND);
    assert_eq!(rig.provider.received(), 0);
    assert_eq!(waits(&log)[0]["ended"], "unavailable");
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_does_not_come_back_by_itself_fails_the_call_at_once() {
    for (code, detail) in [
        (
            "target_unavailable",
            json!({"expected_back":false,"state":"disabled"}),
        ),
        (
            "target_unavailable",
            json!({"expected_back":false,"state":"failed"}),
        ),
        (
            "target_unavailable",
            json!({"expected_back":false,"reason":"role_not_provided"}),
        ),
        ("unknown_module", Value::Null),
    ] {
        let rig = rig(600_000).await;
        *rig.provider.always.lock().unwrap() = Some(away(code, detail.clone()));
        let log = Log::default();
        let (outcome, took) = {
            let _guard = log.enter();
            rig.run("key").await
        };
        assert_eq!(outcome, unavailable(), "{code} {detail}");
        assert_took(took, Duration::ZERO);
        assert_eq!(rig.provider.attempts(), 1, "{code} {detail}");
        // A call that failed unsent is logged however short it was, with the daemon's reasons.
        let waits = waits(&log);
        assert_eq!(waits.len(), 1, "{waits:?}");
        assert_eq!(waits[0]["code"], code);
        assert_eq!(
            waits[0]["state"],
            detail["state"].as_str().unwrap_or("none")
        );
        assert_eq!(
            waits[0]["reason"],
            detail["reason"].as_str().unwrap_or("none")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_provider_nobody_promised_back_is_waited_for_a_minute() {
    let stopped = || {
        away(
            "target_unavailable",
            json!({"expected_back":false,"state":"stopped"}),
        )
    };
    let rig = rig(600_000).await;
    *rig.provider.always.lock().unwrap() = Some(stopped());
    let (outcome, took) = rig.run("never").await;
    assert_eq!(outcome, unavailable());
    assert_took(took, 60 * SECOND);
    assert_eq!(rig.provider.received(), 0);

    // Moved elsewhere: back within the minute.
    *rig.provider.always.lock().unwrap() = None;
    *rig.provider.opens.lock().unwrap() = vec![stopped(); 2].into();
    let (outcome, took) = rig.run("moved").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert_took(took, 3 * SECOND);
    assert_eq!(rig.provider.received(), 1);
}

/// Once the daemon does expect the provider, as when it starts at its new place, the
/// minute no longer applies.
#[tokio::test(start_paused = true)]
async fn a_promised_return_lifts_the_one_minute_limit() {
    let rig = rig(600_000).await;
    let mut opens = VecDeque::from(vec![away(
        "target_unavailable",
        json!({"expected_back":false}),
    )]);
    // Pauses of 1, 2, 4 and then 5 s: the last of these refusals comes after 77 s.
    opens.extend(vec![
        away("module_warming", json!({"expected_back":true}));
        17
    ]);
    *rig.provider.opens.lock().unwrap() = opens;
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert!(took > 75 * SECOND, "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_provider_stopped_for_an_update_is_waited_for_past_a_minute() {
    let rig = rig(600_000).await;
    let updating = away(
        "target_unavailable",
        json!({"state":"disabled","expected_back":true,"reason":"updating","until_ms":1_800_000_600_000_u64}),
    );
    *rig.provider.opens.lock().unwrap() = vec![updating; 18].into();
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert!(took > 75 * SECOND, "{took:?}");
}

/// An open the daemon never answered sent no call, so it is asked again like a refusal.
#[tokio::test(start_paused = true)]
async fn an_unanswered_open_counts_as_away() {
    for outcome in [Outcome::DeadlineExceeded, lost()] {
        let rig = rig(600_000).await;
        rig.provider
            .opens
            .lock()
            .unwrap()
            .push_back(outcome.clone().into());
        let (answer, _) = rig.run("back").await;
        assert_eq!(answer["outcome"], "completed", "{answer}");
        assert_eq!(rig.provider.received(), 1);
        *rig.lane.entries[0].route.lock().await = None;
        *rig.provider.always.lock().unwrap() = Some(outcome.into());
        let (answer, _) = rig.run("never").await;
        assert_eq!(answer, unavailable());
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_at_once() {
    let rig = rig(600_000).await;
    *rig.provider.always.lock().unwrap() = Some(away("module_warming", Value::Null));
    let call = rig.start("key");
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let stopped = Instant::now();
    rig.lane.cancel("key", Stop::Other).await;
    assert_eq!(call.await.unwrap(), json!({"outcome":"cancelled"}));
    assert_eq!(stopped.elapsed(), Duration::ZERO);
    let attempts = rig.provider.attempts();
    *rig.provider.always.lock().unwrap() = None;
    tokio::time::sleep(30 * SECOND).await;
    assert_eq!(rig.provider.attempts(), attempts);
    assert_eq!(rig.provider.received(), 0);
}

/// The route closed before the request was written: the call goes out on a new route, under
/// its own key and pin, and waits for one like any other call.
#[tokio::test(start_paused = true)]
async fn a_route_found_closed_before_sending_is_opened_again() {
    let rig = rig(600_000).await;
    // An earlier call leaves its route in the lane.
    let (outcome, _) = rig.run("earlier").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(Sent::ClosedBefore);
    let refused = away("target_unavailable", json!({"expected_back":true}));
    *rig.provider.opens.lock().unwrap() = vec![refused; 2].into();
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert_took(took, 3 * SECOND);
    assert_eq!(rig.provider.received(), 2);
    let handed = rig.provider.handed.lock().unwrap();
    assert_eq!(handed.len(), 3);
    assert_eq!(handed[1].1["call_key"], "key");
    assert_eq!(handed[1].1, handed[2].1, "the call went out unchanged");
}

/// A request that was written may have run, so it is never sent again.
#[tokio::test(start_paused = true)]
async fn a_request_lost_after_sending_is_not_sent_again() {
    let rig = rig(600_000).await;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(Sent::LostAfter);
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome, json!(lost()));
    assert_took(took, Duration::ZERO);
    assert_eq!(rig.provider.received(), 1);
    assert_eq!(rig.provider.attempts(), 1);
}

/// A provider can take routes while the daemon still refuses its requests. The first
/// refusal is answered with a new route at once, the later ones after a pause.
#[tokio::test(start_paused = true)]
async fn a_request_refused_before_forwarding_waits_like_a_refused_open() {
    let rig = rig(600_000).await;
    rig.provider.replies.lock().unwrap().extend([
        Sent::Reloading,
        Sent::Reloading,
        Sent::Reloading,
    ]);
    let log = Log::default();
    let (outcome, took) = {
        let _guard = log.enter();
        rig.run("key").await
    };
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert_took(took, 3 * SECOND);
    assert_eq!(rig.provider.received(), 1);
    assert_eq!(rig.provider.handed.lock().unwrap().len(), 4);
    let waits = waits(&log);
    assert_eq!(waits.len(), 1, "one line for the whole wait: {waits:?}");
    assert_eq!(waits[0]["code"], "module_reloading");
    assert_eq!(waits[0]["ended"], "sent");

    // Without an end the call fails at its budget with the daemon's refusal.
    let rig = self::rig(20_000).await;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend((0..100).map(|_| Sent::Reloading));
    let (outcome, took) = rig.run("key").await;
    assert_eq!(outcome, json!(reloading()));
    assert_took(took, 20 * SECOND);
    assert_eq!(rig.provider.received(), 0);
}

/// Calls to another computer keep their earlier rules: no wait for a provider the daemon
/// doesn't expect back, no end at the call's deadline, one new route after a refusal.
#[tokio::test(start_paused = true)]
async fn a_call_on_another_computer_keeps_its_rules() {
    let rig = rig_of("fed:peer:aft", 10_000).await;
    *rig.provider.opens.lock().unwrap() = vec![away(
        "target_unavailable",
        json!({"expected_back":false,"state":"stopped"}),
    )]
    .into();
    let (outcome, took) = rig.run("gone").await;
    assert_eq!(outcome, unavailable());
    assert_took(took, Duration::ZERO);

    *rig.provider.opens.lock().unwrap() = vec![away("module_warming", Value::Null); 5].into();
    let (outcome, took) = rig.run("away").await;
    assert_eq!(outcome["outcome"], "completed", "{outcome}");
    assert_took(took, 17 * SECOND);

    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([Sent::Reloading, Sent::Reloading]);
    let (outcome, _) = rig.run("reloading").await;
    assert_eq!(outcome, json!(reloading()));
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(Sent::ClosedBefore);
    let (outcome, _) = rig.run("closed").await;
    assert_eq!(outcome, unavailable());
    assert_eq!(rig.provider.received(), 1);
}

/// What the lane's proof rests on, against the real SDK: a route the daemon ended before
/// the request says that nothing was written, one it ended after the request doesn't.
#[tokio::test]
async fn the_sdk_route_tells_closed_before_writing_from_lost_after() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{read_frame, write_frame};
    let goodbye = || {
        let flags = Flags::new(false, Priority::Interactive, false);
        Frame::build(FrameType::Goodbye, flags, 7, 1, 0, vec![]).unwrap()
    };
    let bind = SessionBind::new(tool_harness(), "native");
    tokio::time::timeout(30 * SECOND, async {
        let (opened, mut owner, _, _connection) =
            tests::sdk::opened("aft", Some(&bind.identity), &tests::scope()).await;
        write_frame(&mut owner, &goodbye()).await.unwrap();
        while !opened.route.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let failure = opened
            .route
            .request_model_tool(json!({"name":"bash"}), 60 * SECOND)
            .await
            .err()
            .unwrap();
        assert!(failure.unsent, "{:?}", failure.outcome_for_test());
        assert_eq!(json!(failure.outcome_for_test()), unavailable());
        while let Ok(Some(frame)) = read_frame(&mut owner).await {
            assert_ne!(frame.header.ty, FrameType::Request, "the call was written");
        }

        let (opened, mut owner, _, _connection) =
            tests::sdk::opened("aft", Some(&bind.identity), &tests::scope()).await;
        let route = opened.route.clone();
        let call = tokio::spawn(async move {
            route
                .request_model_tool(json!({"name":"bash"}), 60 * SECOND)
                .await
        });
        while read_frame(&mut owner).await.unwrap().unwrap().header.ty != FrameType::Request {}
        write_frame(&mut owner, &goodbye()).await.unwrap();
        let failure = call.await.unwrap().err().unwrap();
        assert!(!failure.unsent, "{:?}", failure.outcome_for_test());
        assert!(failure.unknown().is_some());
    })
    .await
    .expect("the stand-in daemon stalled");
}
