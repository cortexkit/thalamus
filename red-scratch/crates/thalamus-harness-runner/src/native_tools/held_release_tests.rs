//! Letting a held call go for a message ([`held_release`]).
use super::*;
use std::collections::VecDeque;

/// What the provider does with the next request to let a held call go.
enum Next {
    /// The route isn't opened.
    Refuse,
    /// The route opens and the request never leaves: it closed first.
    Unsent,
    Answer(Value),
    /// The request arrives, and no answer comes.
    Silent,
}

/// How the stand-in provider lets held calls go. Without a script it says that it can't.
#[derive(Default)]
pub(super) struct Release {
    script: std::sync::Mutex<Option<VecDeque<Next>>>,
    /// Requests that reached the provider.
    asked: std::sync::Mutex<Vec<Value>>,
    opened: std::sync::Mutex<Vec<(String, Value, Value)>>,
    closed: AtomicBool,
}

impl Release {
    pub(super) fn served(&self) -> bool {
        self.script.lock().unwrap().is_some()
    }

    fn asked(&self) -> Vec<Value> {
        self.asked.lock().unwrap().clone()
    }
}

struct ReleaseRoute(Arc<Yielding>, Next);

pub(super) fn open(
    provider: &Arc<Yielding>,
    module_id: &str,
    bind: Option<&subc_protocol::BindIdentity>,
    scope: Option<&crate::management::SessionScope>,
) -> Result<OpenedRoute, RouteOpenError> {
    let release = &provider.release;
    release
        .opened
        .lock()
        .unwrap()
        .push((module_id.to_owned(), json!(bind), json!(scope)));
    let next = release.script.lock().unwrap().as_mut().unwrap().pop_front();
    match next.expect("one request more than the test allows") {
        Next::Refuse => Err(Outcome::unavailable_for(module_id).into()),
        next => Ok(OpenedRoute {
            route: Arc::new(ReleaseRoute(provider.clone(), next)),
            pushes: mpsc::channel(1).1,
        }),
    }
}

#[async_trait]
impl Route for ReleaseRoute {
    async fn request(&self, _: Value, _: Duration) -> Result<Value, Outcome> {
        unreachable!()
    }
    async fn request_model_tool(
        &self,
        body: Value,
        _: Duration,
    ) -> Result<ProviderReply, ToolFailure> {
        if matches!(self.1, Next::Unsent) {
            return Err(ToolFailure::from(Outcome::unavailable()).unsent(true));
        }
        self.0.release.asked.lock().unwrap().push(body);
        match &self.1 {
            Next::Answer(answer) => Ok(ProviderReply::new(answer.clone())),
            _ => std::future::pending().await,
        }
    }
    async fn close(&self) {
        self.0.release.closed.store(true, Ordering::SeqCst);
    }
}

/// A call that its provider holds, which answers requests to let it go by `script`.
async fn held(
    provider: Arc<Yielding>,
    script: Option<Vec<Next>>,
) -> (Rig, tokio::task::JoinHandle<Outcome>) {
    *provider.release.script.lock().unwrap() = script.map(VecDeque::from);
    let rig = rig(provider).await;
    let call = rig.start("msg_1/call_1").await;
    rig.yielding.end.send_replace(Some(true));
    while !rig.log.held.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    (rig, call)
}

fn accepted() -> Next {
    Next::Answer(json!({"answer": "accepted"}))
}

fn request(reason: &str) -> Value {
    json!({"name": "tool.yield", "arguments": {"call_key": "msg_1/call_1", "reason": reason}})
}

async fn settled(call: tokio::task::JoinHandle<Outcome>) -> Outcome {
    tokio::time::timeout(Duration::from_secs(120), call)
        .await
        .expect("the held call never settled")
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_message_lets_a_held_call_go_and_its_late_entry_is_its_result() {
    for reason in [PERSON_MESSAGE, URGENT_NOTICE] {
        let (rig, call) = held(Yielding::new(Answer::NotYieldable), Some(vec![accepted()])).await;
        rig.hand_back_for(reason).await;
        // A second message, whatever its reason, asks nothing more.
        rig.hand_back_for(PERSON_MESSAGE).await;
        rig.hand_back_for(URGENT_NOTICE).await;
        let release = &rig.yielding.release;
        assert_eq!(release.asked(), [request(reason)]);
        let bind = subc_protocol::BindIdentity::new(tool_harness(), "ses_native");
        assert_eq!(
            *release.opened.lock().unwrap(),
            [(
                "prefrontal-core".to_owned(),
                json!(bind),
                json!(tests::scope())
            )],
            "a route of its own, under the call's own session and scope"
        );
        assert!(release.closed.load(Ordering::SeqCst));
        assert!(!call.is_finished(), "only the late entry ends the call");
        rig.yielding
            .finish("msg_1/call_1", "Still running as task build-7.");
        let Outcome::Completed { result } = settled(call).await else {
            panic!("the released call has no result");
        };
        assert!(result.to_string().contains("task build-7"), "{result}");
        assert!(rig.lane.held_calls().is_empty());
        assert!(
            rig.log.yielded.lock().unwrap().is_none(),
            "a released call is no yielded call"
        );
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert!(rig.notices.0.lock().unwrap().is_empty());
        assert_eq!(rig.yielding.named("work").len(), 1);
        assert!(rig.yielding.named("tool.withdraw").is_empty());
    }
}

/// Refused or unanswered, the call goes on waiting, and is never asked for again.
#[tokio::test(start_paused = true)]
async fn a_call_that_is_not_let_go_waits_on_and_is_not_asked_for_again() {
    for next in [
        Next::Answer(json!({"answer": "not_yieldable", "reason": "no_session_notice"})),
        Next::Answer(json!({"answer": "unknown_call"})),
        Next::Silent,
    ] {
        let (rig, call) = held(Yielding::new(Answer::NotYieldable), Some(vec![next])).await;
        rig.hand_back().await;
        rig.hand_back_for(URGENT_NOTICE).await;
        assert_eq!(rig.yielding.release.asked().len(), 1);
        tokio::time::sleep(Duration::from_secs(1_000)).await;
        assert!(!call.is_finished());
        assert_eq!(rig.lane.held_calls().len(), 1);
        rig.yielding.finish("msg_1/call_1", "Approved and ran.");
        assert!(matches!(settled(call).await, Outcome::Completed { .. }));
    }
}

/// Nothing reached the provider, so the request is sent again, and a later message may ask.
#[tokio::test(start_paused = true)]
async fn a_request_that_never_arrived_is_sent_again() {
    let (rig, call) = held(
        Yielding::new(Answer::NotYieldable),
        Some(vec![Next::Refuse, Next::Unsent, accepted()]),
    )
    .await;
    rig.hand_back().await;
    assert_eq!(rig.yielding.release.asked(), [request(PERSON_MESSAGE)]);
    call.abort();

    let (rig, call) = held(
        Yielding::new(Answer::NotYieldable),
        Some(vec![Next::Refuse, Next::Refuse, Next::Refuse, accepted()]),
    )
    .await;
    rig.hand_back().await;
    assert!(rig.yielding.release.asked().is_empty());
    rig.hand_back_for(URGENT_NOTICE).await;
    assert_eq!(rig.yielding.release.asked(), [request(URGENT_NOTICE)]);
    call.abort();
}

/// The call's result is stored after the message came and before its provider could be asked:
/// the call is about to take that result, so nobody asks to let it go.
#[tokio::test(start_paused = true)]
async fn a_call_whose_result_came_first_is_not_asked_for() {
    let (rig, call) = held(
        Yielding::new(Answer::NotYieldable),
        Some(vec![Next::Refuse, accepted()]),
    )
    .await;
    let asking = hand_back(&rig.provider, &rig.session.id.0, PERSON_MESSAGE);
    while rig.yielding.release.opened.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // Stored without waking the call, which would otherwise end at once.
    rig.yielding.finish("msg_1/call_1", "Approved and ran.");
    let entry = rig.yielding.late.lock().unwrap().pop().unwrap();
    let entry = serde_json::to_string(&entry).unwrap();
    let entry = ("event-1".to_owned(), "msg_1/call_1".to_owned(), entry);
    rig.ledger
        .lock()
        .unwrap()
        .store_late_entries("prefrontal-core", &[entry], 1)
        .unwrap();
    asking.await.unwrap();
    assert!(rig.yielding.release.asked().is_empty());
    assert_eq!(rig.yielding.release.opened.lock().unwrap().len(), 1);
    call.abort();
}

#[tokio::test(start_paused = true)]
async fn a_call_that_cannot_be_let_go_is_not_asked_for() {
    let untagged = Arc::new(Yielding {
        tagged: false,
        ..Arc::into_inner(Yielding::new(Answer::NotYieldable)).unwrap()
    });
    let no_yield = Arc::new(Yielding {
        serves_yield: false,
        ..Arc::into_inner(Yielding::new(Answer::NotYieldable)).unwrap()
    });
    for (provider, script) in [
        (untagged, Some(vec![])),
        (no_yield, Some(vec![])),
        // Its manifest doesn't declare `held-release/v1`.
        (Yielding::new(Answer::NotYieldable), None),
    ] {
        let (rig, call) = held(provider, script).await;
        rig.hand_back().await;
        assert!(rig.yielding.release.opened.lock().unwrap().is_empty());
        assert!(rig.yielding.named("tool.yield").is_empty());
        assert!(!call.is_finished());
        call.abort();
    }
}

/// A restart asks running calls alone: a held one is safe with its provider.
#[tokio::test(start_paused = true)]
async fn a_daemon_shutdown_leaves_a_held_call_alone() {
    let (rig, call) = held(Yielding::new(Answer::NotYieldable), Some(vec![])).await;
    hand_back_for_shutdown(
        &rig.provider,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await;
    assert!(rig.yielding.release.opened.lock().unwrap().is_empty());
    call.abort();
}

/// The person's message still waits to reach the run when the provider holds the call.
#[tokio::test(start_paused = true)]
async fn a_call_held_after_the_persons_message_is_let_go_for_it() {
    let provider = Yielding::new(Answer::NotYieldable);
    *provider.release.script.lock().unwrap() = Some(VecDeque::from([accepted()]));
    let rig = rig(provider).await;
    let call = rig.start("msg_1/call_1").await;
    rig.pending_person_steer().await;
    assert!(rig.yielding.release.asked().is_empty());
    rig.yielding.end.send_replace(Some(true));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(rig.yielding.release.asked(), [request(PERSON_MESSAGE)]);
    settle_person_steer(&rig.provider, &rig.session.id.0, "steer");
    call.abort();
}

#[tokio::test]
async fn a_release_goes_out_on_a_route_that_declares_all_four_capabilities() {
    assert!(
        cortexkit_role_tool_provider::consumer_reads_held_release_v1(Some(
            &subc_route::RELEASE_CAPABILITIES
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        ))
    );
    // The routes that carry calls stay as providers know them.
    assert!(
        !subc_route::SESSION_CAPABILITIES.contains(&cortexkit_role_tool_provider::HELD_RELEASE_V1)
    );
}
