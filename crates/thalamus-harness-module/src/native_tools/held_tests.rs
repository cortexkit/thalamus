use super::*;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};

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
        ("expired", "answer expired"),
    ] {
        let (_root, ledger) = tests::freeze_ledger();
        let lane = Lane::freeze(
            tests::FakeAft::new(1000),
            ledger,
            tests::scope(),
            &tests::selections(),
            None,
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
        assert!(result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(expected));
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
        None,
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

/// Tool-provider's limit is 65,536 model-visible bytes, inclusive, measured as the
/// provider sent the body with its format's measure: a result over it is discarded
/// whole as a `tool_result_too_large` error that says the tool ran; a refusal over it
/// keeps its code and only loses its message.
#[test]
fn a_provider_answer_over_64_kib_is_discarded_whole() {
    let legacy = tool_with_format(None);
    let fits = Outcome::Completed {
        result: json!("x".repeat(65_536)),
    };
    assert_eq!(bounded(&legacy, fits.clone()), fits);
    let Outcome::ProviderError {
        code,
        message,
        detail,
    } = bounded(
        &legacy,
        Outcome::Completed {
            result: json!("x".repeat(65_537)),
        },
    )
    else {
        panic!("an oversized result was kept");
    };
    assert_eq!(code, "tool_result_too_large");
    assert!(message.contains("ran") && message.contains("discarded"));
    assert_eq!(
        detail,
        json!({"reason": "tool_result_too_large", "bytes": 65_537, "limit": 65_536})
    );

    // A tool-result/v1 reply counts its text parts only: an image and
    // structuredContent never reach the model, so they don't count.
    let v1 = tool_with_format(Some("tool-result/v1"));
    let with_media = Outcome::Completed {
        result: json!({"content": [
            {"type": "text", "text": "y".repeat(60_000)},
            {"type": "image", "data": "A".repeat(80_000), "mimeType": "image/png",
             "width": 1, "height": 1},
        ], "structuredContent": {"big": "z".repeat(80_000)}}),
    };
    assert_eq!(bounded(&v1, with_media.clone()), with_media);
    assert!(matches!(
        bounded(&v1, Outcome::Completed {
            result: json!({"content": [
                {"type": "text", "text": "y".repeat(40_000)},
                {"type": "text", "text": "y".repeat(40_000)},
            ]}),
        }),
        Outcome::ProviderError { code, .. } if code == "tool_result_too_large"
    ));

    let refusal = bounded(
        &v1,
        Outcome::ProviderError {
            code: "quota_exceeded".into(),
            message: "q".repeat(70_000),
            detail: json!({"kept": true}),
        },
    );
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

/// A provider's late-results feed that a test adds entries to while calls wait. It
/// records when each read reached it and how many entries it answered, and the cursor
/// each acknowledgement names.
#[derive(Default)]
struct Feed {
    entries: std::sync::Mutex<Vec<LateEntry>>,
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
        let entries = self.entries.lock().unwrap();
        let page = entries[since..].to_vec();
        self.reads
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), page.len()));
        json!(LateResultsReply {
            entries: page,
            cursor: Cursor {
                provider_incarnation: "first".into(),
                seq: entries.len() as u64
            },
            more: false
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
    async fn request(&self, body: Value) -> Result<Value, Outcome> {
        Ok(self.answer(&body))
    }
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
        None,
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
    keep_late_source(&ledger, "aft", "s1", || {
        panic!("an offered route was built again")
    });
    tokio::time::sleep(LATE_SOURCE_KEPT + LATE_IDLE).await;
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
struct SlowOpen {
    armed: std::sync::atomic::AtomicBool,
    opening: tokio::sync::Notify,
    open: tokio::sync::Semaphore,
    calls: Arc<std::sync::Mutex<Vec<Value>>>,
}
struct Recorded(Arc<std::sync::Mutex<Vec<Value>>>);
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

/// A cancel that arrives while a call's route is still opening stops the call: it never
/// reaches its provider, and it ends cancelled.
#[tokio::test]
async fn a_cancel_while_the_route_opens_stops_the_call() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(SlowOpen {
        armed: Default::default(),
        opening: Default::default(),
        open: tokio::sync::Semaphore::new(0),
        calls: Default::default(),
    });
    let lane = Lane::freeze(
        provider.clone(),
        ledger.clone(),
        tests::scope(),
        &tests::selections(),
        None,
    )
    .await
    .unwrap();
    provider
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let host: Arc<dyn crate::runner::host::Host> =
        Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let call = {
        let lane = lane.clone();
        tokio::spawn(async move {
            lane.execute(
                NoticeTarget::Host(host, "key".into()),
                session("s1"),
                "bash",
                "call-1",
                json!({"command": "true"}),
            )
            .await
        })
    };
    provider.opening.notified().await;
    lane.cancel("call-1").await;
    provider.open.add_permits(1);
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call didn't end")
        .unwrap();
    assert_eq!(outcome, Outcome::Cancelled);
    assert!(
        provider.calls.lock().unwrap().is_empty(),
        "the cancelled call reached its provider"
    );
}

/// A feed holding one late result for `held-call` from each of two custodians, the
/// harness module and the Pi module, each saying whose custody it was in.
struct TwoCustodians;
#[async_trait]
impl Route for TwoCustodians {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        if body["name"] == "late_results.ack" {
            return Ok(json!({}));
        }
        let entry = |custodian: &str, event: &str| {
            LateEntry::new(
                "result",
                "reserved:prefrontal-core",
                "agent-scope",
                9,
                format!("reserved:{custodian}"),
                "held-call",
                event,
                100,
            )
            .with_result(json!({"content":[{"type":"text","text":custodian}]}))
        };
        Ok(json!(LateResultsReply {
            entries: vec![
                entry(crate::MODULE_ID, "event-1"),
                entry(OTHER_RUNNER, "event-2"),
            ],
            cursor: Cursor {
                provider_incarnation: "first".into(),
                seq: 2
            },
            more: false
        }))
    }
    async fn close(&self) {}
}

/// Another runner module, which carries calls of its own on the same provider.
const OTHER_RUNNER: &str = "other-runner";

/// A provider names the module that sent a call, as its route attested it, the
/// custodian of the call's late result: `thalamus-harness` for this module's calls, and
/// another runner's id for that runner's. A held call takes only the result in its own
/// module's custody, under either module id.
#[tokio::test]
async fn a_held_call_takes_the_late_result_in_its_own_modules_custody() {
    for carrier in [crate::MODULE_ID, OTHER_RUNNER] {
        let (_root, ledger) = tests::freeze_ledger();
        let lane = Lane::freeze_carried_by(
            carrier,
            tests::FakeAft::new(1000),
            ledger,
            tests::scope(),
            &tests::selections(),
            None,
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
        let route: Arc<dyn Route> = Arc::new(TwoCustodians);
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            lane.entries[0].await_held(&route, &session, "held-call"),
        )
        .await
        .unwrap_or_else(|_| panic!("{carrier}'s held call never took its result"));
        assert_eq!(result["content"][0]["text"], carrier);
    }
}
