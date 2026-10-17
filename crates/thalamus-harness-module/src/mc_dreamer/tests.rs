use super::*;
use crate::mc_relay::{self, Failure, Provider, Reply, Route};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex as StdMutex,
};

const NOW: i64 = 1_900_000_000_000;

/// A Magic Context stand-in that checks the attempt credential the way MC does
/// and records every request it receives.
pub(super) struct Fake {
    pub seen: StdMutex<Vec<Value>>,
    pub start: AtomicBool,
    pub stop: AtomicBool,
    /// MC restarted: no old credential is known any more.
    pub forget: AtomicBool,
    pub allowed: StdMutex<Vec<&'static str>>,
    pub tool_refusal: StdMutex<Option<&'static str>>,
    pub budget_action: StdMutex<Option<&'static str>>,
    pub entry: StdMutex<String>,
    pub agent: StdMutex<&'static str>,
    /// When set, `dream.child.pending` answers with no entries.
    pub idle: AtomicBool,
    /// How MC answers a declaration (a withdrawal is always answered):
    /// `accept`, `uncounted` (answered without counting it), `error` (an ERROR
    /// frame) or `down` (no answer at all).
    pub declaration: StdMutex<&'static str>,
}
impl Fake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: StdMutex::new(vec![]),
            start: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            forget: AtomicBool::new(false),
            allowed: StdMutex::new(vec!["ctx_memory"]),
            tool_refusal: StdMutex::new(None),
            budget_action: StdMutex::new(None),
            entry: StdMutex::new("entry-1".into()),
            agent: StdMutex::new("dreamer"),
            idle: AtomicBool::new(false),
            declaration: StdMutex::new("accept"),
        })
    }
    /// MC's ownership answer, shaped like the vector's `answer_example`.
    fn ownership(&self, request: &Value) -> Result<Reply, Failure> {
        let declaring = !request["claimant"].is_null();
        let mode = if declaring {
            *self.declaration.lock().unwrap()
        } else {
            "accept"
        };
        let counted = declaring && mode == "accept";
        let answer = json!({"ok":true,"v":1,"activated":true,
            "runner":{"kind":"host","source":"default_for_harness"},
            "claimant_declared":counted,
            "published":if counted { json!(["curate","classify-memories"]) } else { json!([]) },
            "withheld":[{"task":"map-memories","reason":"claimant_agent:dreamer-memory-mapper"}]});
        match mode {
            "down" => Err(Failure::new("relay_unavailable")),
            "error" => Ok(Reply::Module(
                serde_json::to_vec(&json!({"code":"invalid_params","message":"invalid_claimant"}))
                    .unwrap(),
            )),
            _ => Ok(Reply::Answer(serde_json::to_vec(&answer).unwrap())),
        }
    }
    fn control(&self) -> Value {
        let stop = self.stop.load(Ordering::SeqCst);
        json!({"ok":true,"start":self.start.load(Ordering::SeqCst) && !stop,"stop":stop,"retire":stop,
            "claim_deadline_ms":NOW + 15_000,"heartbeat_interval_ms":5000})
    }
    fn response(&self, request: Value) -> Value {
        self.seen.lock().unwrap().push(request.clone());
        let entry = self.entry.lock().unwrap().clone();
        let method = request["method"].as_str().unwrap();
        if method == "dream.child.pending" {
            if self.idle.load(Ordering::SeqCst) {
                return json!({"ok":true,"entries":[]});
            }
            return json!({"ok":true,"entries":[{"entry_id":entry,"deadline_ms":NOW + 60_000}]});
        }
        if method == "dream.child.claim" {
            assert_eq!(
                request["capabilities"],
                serde_json::to_value(wire::Capabilities::declared()).unwrap()
            );
            return json!({"ok":true,"entry_id":entry,"token":format!("token-{entry}"),
                "descriptor":{"scope":{"project":"/project","session":"session-1","generation":4},
                    "invocation":"invocation-1","task":"curate",
                    "task_lease":{"scope":{"project":"/project","session":"session-1","generation":4},"invocation":"invocation-1","expires_at_ms":NOW + 120_000},
                    "domain":{"key":"dreaming","holder":"owner","generation":1,"expires_at_ms":NOW + 120_000},
                    "parent_session_id":"session-1","child_id":format!("child-{entry}"),"directory":"/project",
                    "agent":*self.agent.lock().unwrap(),"allowed_tools":*self.allowed.lock().unwrap(),"max_steps":2,
                    "model":{"model":"fake/model/with/slash","qualifier":"high"},"system":"system",
                    "prompt":"PRIVATE_DREAM_PROMPT","deadline_ms":NOW + 60_000,"token_budget":1000},
                "control":{"ok":true,"start":false,"stop":false,"retire":false,
                    "claim_deadline_ms":NOW + 15_000,"heartbeat_interval_ms":5000}});
        }
        if self.forget.load(Ordering::SeqCst) {
            return json!({"ok":false,"refusal":"not_found"});
        }
        if request["token"] != format!("token-{}", request["entry_id"].as_str().unwrap())
            || request["child_id"] != format!("child-{}", request["entry_id"].as_str().unwrap())
        {
            return json!({"ok":false,"refusal":"stale_attempt"});
        }
        match method {
            "dream.child.opened" | "dream.child.heartbeat" => self.control(),
            "dream.child.event" => {
                if request["event"]["kind"] == "complete" {
                    self.stop.store(true, Ordering::SeqCst);
                }
                match (
                    request["event"]["kind"].as_str(),
                    *self.budget_action.lock().unwrap(),
                ) {
                    (Some("usage"), Some(action)) => json!({"ok":true,"budget_action":action}),
                    (Some("usage"), None) => json!({"ok":true,"budget_action":"continue"}),
                    _ => json!({"ok":true}),
                }
            }
            "dream.child.tool" => match *self.tool_refusal.lock().unwrap() {
                Some(refusal) => json!({"ok":false,"refusal":refusal}),
                None => {
                    json!({"ok":true,"output":{"effect":"applied"},"receipt":{"tool":"ctx_memory","affected_ids":["memory-1"],"details":{"committed":true}}})
                }
            },
            "dream.child.cleanup" if self.stop.load(Ordering::SeqCst) => json!({"ok":true}),
            "dream.child.cleanup" => json!({"ok":false,"refusal":"stop_required"}),
            "dream.child.unavailable" => json!({"ok":true}),
            method => panic!("unexpected method {method}"),
        }
    }
    /// Methods in order; an ownership call is `declare` or `withdraw`.
    fn methods(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|r| match r["method"].as_str().unwrap() {
                wire::OWNERSHIP_METHOD if r["claimant"].is_null() => "withdraw".to_owned(),
                wire::OWNERSHIP_METHOD => "declare".to_owned(),
                method => method.trim_start_matches("dream.child.").to_owned(),
            })
            .collect()
    }
    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}
struct FakeProvider(Arc<Fake>);
#[async_trait]
impl Provider for FakeProvider {
    async fn open(
        &self,
        _: &crate::management::SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        assert_eq!((harness, session), ("opencode", "session-1"));
        assert_eq!(root, std::path::Path::new("/project"));
        Ok(self.0.clone())
    }
}
#[async_trait]
impl Route for Fake {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        if request["method"] == wire::OWNERSHIP_METHOD {
            self.seen.lock().unwrap().push(request.clone());
            return self.ownership(&request);
        }
        Ok(Reply::Answer(
            serde_json::to_vec(&self.response(request)).unwrap(),
        ))
    }
    fn close(&self) {}
}
fn fixture() -> (Arc<Session>, Arc<Fake>) {
    let path = crate::tests::scratch::scratch("dreamer").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let fake = Fake::new();
    let relay = mc_relay::Relay::new(Some(Arc::new(FakeProvider(fake.clone()))), 32);
    let scope = serde_json::from_value(
        json!({"owner":{"kind":"reserved","module_id":"thalamus-harness"},"ref":"scope","epoch":1}),
    )
    .unwrap();
    let route = relay.session(Some(scope), "/project".into(), "opencode".into());
    (
        Session::new(
            "binding".into(),
            "session-1".into(),
            route,
            Journal::open(store).unwrap(),
        )
        .unwrap(),
        fake,
    )
}
fn restarted(session: &Session) -> Arc<Session> {
    Session::new(
        session.binding.clone(),
        session.native.clone(),
        session.route.clone(),
        session.journal.clone(),
    )
    .unwrap()
}
fn target<'a>(entry_id: &'a str, host_child_id: &'a str) -> Target<'a> {
    Target {
        instance: "host",
        entry_id,
        host_child_id,
    }
}
fn opened(entry_id: &str) -> Option<Event> {
    Some(Event::Opened {
        entry_id: entry_id.into(),
        host_child_id: "child".into(),
    })
}
/// Claims, opens and starts `entry-1`; returns the start command.
async fn start(session: &Session, fake: &Fake) -> Value {
    let open = session.check_in_at("host", None, NOW).await.unwrap();
    assert_eq!(open["kind"], "open");
    assert_eq!(open["title"], "thalamus-dreamer:entry-1");
    assert_eq!(open["parent_session_id"], "session-1");
    assert_eq!(open["directory"], "/project");
    let hold = session
        .check_in_at("host", opened("entry-1"), NOW)
        .await
        .unwrap();
    assert_eq!(hold["kind"], "hold", "prompt offered before MC admitted it");
    assert!(!hold.to_string().contains("PRIVATE_DREAM_PROMPT"));
    fake.start.store(true, Ordering::SeqCst);
    let start = session
        .check_in_at("host", None, NOW + 1_000)
        .await
        .unwrap();
    assert_eq!(start["kind"], "start");
    start
}
fn step() -> Report {
    Report::Step
}
fn usage(id: &str) -> Report {
    Report::Usage {
        message_id: id.into(),
        usage: wire::Usage {
            input: 10,
            output: 5,
            cache_read: 2,
            cache_write: 1,
        },
        completed: false,
    }
}

#[tokio::test]
async fn dream_attempt_runs_on_bound_route_with_module_held_credential() {
    let (session, fake) = fixture();
    let start = start(&session, &fake).await;
    assert_eq!(start["attempt"]["prompt"], "PRIVATE_DREAM_PROMPT");
    assert_eq!(start["attempt"]["allowed_tools"], json!(["ctx_memory"]));
    assert_eq!(start["attempt"]["max_steps"], 2);
    assert_eq!(start["attempt"]["model"]["model"], "fake/model/with/slash");
    assert!(
        !start.to_string().contains("token-entry-1"),
        "the plugin must never receive the MC attempt credential"
    );
    let running = session
        .check_in_at("host", None, NOW + 1_100)
        .await
        .unwrap();
    assert_eq!(running["kind"], "running", "prompt handed out twice");
    let t = target("entry-1", "child");
    assert_eq!(
        session.report_at(t, step(), NOW + 1_200).await.unwrap(),
        json!({"ok":true})
    );
    let arguments = json!({"action":"write","content":"fact","token":"forged","child_id":"forged"});
    let tool = session
        .tool_at(t, "call-1", "ctx_memory", &arguments, NOW + 1_300)
        .await
        .unwrap();
    assert_eq!(tool, json!({"ok":true,"output":{"effect":"applied"}}));
    assert_eq!(
        session
            .report_at(t, usage("m1"), NOW + 1_400)
            .await
            .unwrap(),
        json!({"ok":true,"budget_action":"continue"})
    );
    let complete = Report::Complete {
        text: "done".into(),
        length_capped: false,
    };
    assert_eq!(
        session.report_at(t, complete, NOW + 1_500).await.unwrap(),
        json!({"ok":true})
    );
    let retired = Some(Event::Retired {
        entry_id: "entry-1".into(),
    });
    assert_eq!(
        session
            .check_in_at("host", retired, NOW + 1_600)
            .await
            .unwrap()["kind"],
        "wait"
    );
    assert_eq!(
        fake.methods(),
        [
            "declare",
            "pending",
            "claim",
            "opened",
            "heartbeat",
            "event",
            "tool",
            "event",
            "event",
            "event",
            "heartbeat",
            "cleanup"
        ]
    );
    let seen = fake.seen.lock().unwrap();
    let epoch = seen[2]["claimant_epoch"].clone();
    for request in &seen[3..] {
        assert_eq!(request["token"], "token-entry-1");
        assert_eq!(request["child_id"], "child-entry-1");
        assert_eq!(request["claimant_epoch"], epoch);
    }
    assert_eq!(seen[3]["host_child_id"], "child");
    // Model arguments travel as data; the credential comes from the module's record.
    assert_eq!(seen[6]["arguments"], arguments);
    let events: Vec<_> = seen
        .iter()
        .filter(|r| r["method"] == "dream.child.event")
        .map(|r| {
            (
                r["seq"].as_u64().unwrap(),
                r["event"]["kind"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        events,
        [(1, "step"), (2, "receipt"), (3, "usage"), (4, "complete")]
    );
    assert_eq!(seen[11]["quiescent"], true);
    assert_eq!(seen[11]["retired"], true);
    drop(seen);
    assert!(session.journal.unfinished("binding").unwrap().is_none());
}

#[tokio::test]
async fn stale_attempt_identity_is_refused_without_reaching_mc() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let before = fake.count();
    let args = json!({"action":"write","content":"fact"});
    for (instance, entry, child) in [
        ("host", "entry-0", "child"),
        ("host", "entry-1", "other-child"),
        ("replacement-host", "entry-1", "child"),
    ] {
        let t = Target {
            instance,
            entry_id: entry,
            host_child_id: child,
        };
        assert_eq!(
            session
                .tool_at(t, "call-1", "ctx_memory", &args, NOW + 1_200)
                .await
                .unwrap(),
            json!({"ok":false,"refusal":"stale_attempt"}),
            "{instance}/{entry}/{child} reached the tool route"
        );
        let complete = Report::Complete {
            text: "stale".into(),
            length_capped: false,
        };
        assert_eq!(
            session.report_at(t, complete, NOW + 1_200).await.unwrap()["refusal"],
            "stale_attempt"
        );
    }
    assert_eq!(fake.count(), before, "a stale identity reached MC");
    // The current identity still works, so the refusals above were not vacuous.
    let t = target("entry-1", "child");
    assert_eq!(
        session
            .tool_at(t, "call-1", "ctx_memory", &args, NOW + 1_300)
            .await
            .unwrap()["ok"],
        true
    );
}

#[tokio::test]
async fn tools_outside_the_descriptor_never_reach_mc() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let before = fake.count();
    let t = target("entry-1", "child");
    for tool in ["bash", "read", "ctx_search", "aft_outline", "task"] {
        assert_eq!(
            session
                .tool_at(t, "call-x", tool, &json!({}), NOW + 1_200)
                .await
                .unwrap(),
            json!({"ok":false,"refusal":"tool_not_admitted"}),
            "{tool} was admitted"
        );
    }
    assert_eq!(fake.count(), before, "a non-descriptor tool reached MC");
    assert_eq!(
        session
            .check_in_at("host", None, NOW + 1_300)
            .await
            .unwrap()["kind"],
        "running",
        "a refused tool name must not end the attempt"
    );
}

#[tokio::test]
async fn restart_retires_live_child_before_new_claim() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let restarted = restarted(&session);
    let before = fake.count();
    let command = restarted
        .check_in_at("host", None, NOW + 2_000)
        .await
        .unwrap();
    assert_eq!(
        command["kind"], "retire",
        "restart skipped child retirement"
    );
    assert_eq!(command["host_child_id"], "child");
    assert_eq!(command["title"], "thalamus-dreamer:entry-1");
    assert_eq!(command["session_id"], "session-1");
    assert_eq!(
        fake.count(),
        before,
        "restart contacted MC before retirement"
    );
    // The old attempt can no longer act through the module.
    let t = target("entry-1", "child");
    assert_eq!(
        restarted
            .tool_at(t, "zombie", "ctx_memory", &json!({}), NOW + 2_100)
            .await
            .unwrap()["refusal"],
        "stale_attempt"
    );
    let complete = Report::Complete {
        text: "stale completion".into(),
        length_capped: false,
    };
    assert_eq!(
        restarted.report_at(t, complete, NOW + 2_100).await.unwrap()["refusal"],
        "stale_attempt"
    );
    assert_eq!(fake.count(), before);
    assert_eq!(
        restarted
            .check_in_at("host", None, NOW + 2_200)
            .await
            .unwrap()["kind"],
        "retire",
        "retirement must be acknowledged before anything else"
    );
    let retired = Some(Event::Retired {
        entry_id: "entry-1".into(),
    });
    // The child is gone, but MC still holds a started claim. No renewal is sent
    // until that claim lapses, so the restarted module cannot extend it.
    assert_eq!(
        restarted
            .check_in_at("host", retired, NOW + 2_300)
            .await
            .unwrap()["kind"],
        "wait"
    );
    assert_eq!(fake.count(), before);
    fake.stop.store(true, Ordering::SeqCst);
    *fake.entry.lock().unwrap() = "entry-2".into();
    restarted
        .check_in_at("host", None, NOW + 16_000)
        .await
        .unwrap();
    assert_eq!(fake.methods()[before..], ["heartbeat", "cleanup"]);
    let next = restarted
        .check_in_at("host", None, NOW + 17_100)
        .await
        .unwrap();
    assert_eq!(next["kind"], "open");
    assert_eq!(next["entry_id"], "entry-2");
    // A restarted module is a new claimant, so it declares again before polling.
    assert_eq!(
        fake.methods()[before..],
        ["heartbeat", "cleanup", "declare", "pending", "claim"]
    );
}

#[tokio::test]
async fn restart_before_child_ack_retires_by_title_and_returns_unstarted_attempt() {
    let (session, fake) = fixture();
    assert_eq!(
        session.check_in_at("host", None, NOW).await.unwrap()["kind"],
        "open"
    );
    let restarted = restarted(&session);
    let command = restarted
        .check_in_at("host", None, NOW + 100)
        .await
        .unwrap();
    assert_eq!(command["kind"], "retire");
    assert!(command["host_child_id"].is_null());
    assert_eq!(command["title"], "thalamus-dreamer:entry-1");
    let retired = Some(Event::Retired {
        entry_id: "entry-1".into(),
    });
    restarted
        .check_in_at("host", retired, NOW + 200)
        .await
        .unwrap();
    // Never started, so the pre-start shortcut returns the attempt at once.
    assert_eq!(
        fake.methods(),
        ["declare", "pending", "claim", "unavailable"]
    );
}

#[tokio::test]
async fn step_cap_aborts_without_paying_for_another_step() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let t = target("entry-1", "child");
    for _ in 0..2 {
        assert_eq!(
            session.report_at(t, step(), NOW + 1_200).await.unwrap()["ok"],
            true
        );
    }
    let before = fake.count();
    assert_eq!(
        session.report_at(t, step(), NOW + 1_300).await.unwrap(),
        json!({"ok":false,"refusal":"step_budget"})
    );
    assert_eq!(fake.count(), before, "the over-cap step reached MC");
    assert_eq!(
        session
            .check_in_at("host", None, NOW + 1_400)
            .await
            .unwrap()["kind"],
        "retire"
    );
}

#[tokio::test]
async fn token_finalize_blocks_tools_and_stop_retires() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let t = target("entry-1", "child");
    *fake.budget_action.lock().unwrap() = Some("finalize");
    assert_eq!(
        session
            .report_at(t, usage("m1"), NOW + 1_200)
            .await
            .unwrap()["budget_action"],
        "finalize"
    );
    let before = fake.count();
    assert_eq!(
        session
            .tool_at(t, "call-1", "ctx_memory", &json!({}), NOW + 1_300)
            .await
            .unwrap()["refusal"],
        "token_budget"
    );
    assert_eq!(fake.count(), before);
    *fake.budget_action.lock().unwrap() = Some("stop");
    assert_eq!(
        session
            .report_at(t, usage("m2"), NOW + 1_400)
            .await
            .unwrap()["budget_action"],
        "stop"
    );
    assert_eq!(
        session
            .check_in_at("host", None, NOW + 1_500)
            .await
            .unwrap()["kind"],
        "retire"
    );
}

#[tokio::test]
async fn deadline_aborts_the_attempt() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let before = fake.count();
    let t = target("entry-1", "child");
    assert_eq!(
        session.report_at(t, step(), NOW + 60_000).await.unwrap()["refusal"],
        "deadline"
    );
    assert_eq!(fake.count(), before);
    assert_eq!(
        session
            .check_in_at("host", None, NOW + 60_100)
            .await
            .unwrap()["kind"],
        "retire"
    );
}

#[tokio::test]
async fn mc_credential_refusal_retires_without_cleanup() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    fake.forget.store(true, Ordering::SeqCst);
    let t = target("entry-1", "child");
    assert_eq!(
        session
            .tool_at(t, "call-1", "ctx_memory", &json!({}), NOW + 1_200)
            .await
            .unwrap()["refusal"],
        "not_found"
    );
    assert_eq!(
        session
            .check_in_at("host", None, NOW + 1_300)
            .await
            .unwrap()["kind"],
        "retire"
    );
    let before = fake.count();
    let retired = Some(Event::Retired {
        entry_id: "entry-1".into(),
    });
    session
        .check_in_at("host", retired, NOW + 1_400)
        .await
        .unwrap();
    assert_eq!(fake.count(), before, "nothing left at MC to acknowledge");
    assert!(session.journal.unfinished("binding").unwrap().is_none());
}

/// The claimant declares the `dreamer-reviewer` agent, whose children have no
/// tools. A descriptor naming any tool other than `ctx_memory` is still
/// returned to Magic Context before a hidden child is created.
#[tokio::test]
async fn unsupported_descriptor_is_returned_before_any_child() {
    for allowed in [
        vec!["ctx_memory", "read"],
        vec!["read"],
        vec!["grep"],
        vec!["ctx_search"],
        vec!["aft_outline"],
    ] {
        let (session, fake) = fixture();
        *fake.allowed.lock().unwrap() = allowed.clone();
        assert_eq!(
            session.check_in_at("host", None, NOW).await.unwrap()["kind"],
            "wait",
            "{allowed:?} reached a child"
        );
        assert_eq!(
            fake.methods(),
            ["declare", "pending", "claim", "unavailable"]
        );
        assert!(session.journal.unfinished("binding").unwrap().is_none());
    }
}

#[tokio::test]
async fn reviewer_descriptor_runs_with_no_tools() {
    let (session, fake) = fixture();
    *fake.agent.lock().unwrap() = "dreamer-reviewer";
    *fake.allowed.lock().unwrap() = vec![];
    let start = start(&session, &fake).await;
    assert_eq!(start["attempt"]["allowed_tools"], json!([]));
    let before = fake.count();
    // The descriptor names no tool, so not even `ctx_memory` reaches MC.
    assert_eq!(
        session
            .tool_at(
                target("entry-1", "child"),
                "call-1",
                "ctx_memory",
                &json!({}),
                NOW + 1_200
            )
            .await
            .unwrap(),
        json!({"ok":false,"refusal":"tool_not_admitted"})
    );
    assert_eq!(fake.count(), before);
}

#[tokio::test]
async fn plugin_restart_retires_existing_child_without_reclaiming() {
    let (session, fake) = fixture();
    start(&session, &fake).await;
    let before = fake.count();
    let command = session
        .check_in_at("replacement-host", None, NOW + 1_100)
        .await
        .unwrap();
    assert_eq!(command["kind"], "retire");
    assert_eq!(command["host_child_id"], "child");
    assert_eq!(fake.count(), before);
}

async fn idle_check_in(session: &Session, now_ms: i64) -> Value {
    session.check_in_at("host", None, now_ms).await.unwrap()
}
fn last_failure(session: &Session) -> Value {
    session.route.diagnostics().snapshot()["last_failure"]["reason"].clone()
}

#[tokio::test]
async fn declares_before_polling_then_renews_on_schedule_and_withdraws() {
    // MC forgets a declaration after ten minutes; renewal must land well inside.
    const { assert!(OWNERSHIP_RENEWAL_MS * 2 < 10 * 60_000) };
    let (session, fake) = fixture();
    fake.idle.store(true, Ordering::SeqCst);
    assert_eq!(idle_check_in(&session, NOW).await["kind"], "wait");
    assert_eq!(fake.methods(), ["declare", "pending"]);
    assert_eq!(
        fake.seen.lock().unwrap()[0],
        json!({"method":"dream.ownership","v":1,
            "claimant":serde_json::to_value(wire::Claimant::declared()).unwrap()})
    );
    // Polling continues on the existing declaration until renewal is due.
    let mut now = NOW;
    while now + 10_000 < NOW + OWNERSHIP_RENEWAL_MS {
        now += 10_000;
        idle_check_in(&session, now).await;
    }
    idle_check_in(&session, NOW + OWNERSHIP_RENEWAL_MS - 1).await;
    let methods = fake.methods();
    assert!(methods.len() > 10);
    assert!(
        methods[1..].iter().all(|m| m == "pending"),
        "renewed early: {methods:?}"
    );
    let before = methods.len();
    idle_check_in(&session, NOW + OWNERSHIP_RENEWAL_MS).await;
    assert_eq!(fake.methods()[before..], ["declare", "pending"]);
    let before = fake.count();
    idle_check_in(&session, NOW + 2 * OWNERSHIP_RENEWAL_MS).await;
    assert_eq!(fake.methods()[before..], ["declare", "pending"]);
    session.withdraw().await;
    assert_eq!(fake.methods().last().unwrap(), "withdraw");
    assert!(fake.seen.lock().unwrap().last().unwrap()["claimant"].is_null());
    // A withdrawn claimant asks for nothing more.
    let before = fake.count();
    idle_check_in(&session, NOW + 3 * OWNERSHIP_RENEWAL_MS).await;
    assert_eq!(fake.count(), before);
}

#[tokio::test]
async fn refused_declaration_means_no_dream_work() {
    for mode in ["error", "uncounted"] {
        let (session, fake) = fixture();
        *fake.declaration.lock().unwrap() = mode;
        assert_eq!(idle_check_in(&session, NOW).await["kind"], "wait");
        idle_check_in(&session, NOW + 60_000).await;
        idle_check_in(&session, NOW + 2 * OWNERSHIP_RENEWAL_MS).await;
        assert_eq!(fake.methods(), ["declare"], "{mode} still polled");
        assert_eq!(last_failure(&session), "dreamer_ownership_refused");
    }
}

#[tokio::test]
async fn no_poll_until_mc_accepts_the_declaration() {
    let (session, fake) = fixture();
    fake.idle.store(true, Ordering::SeqCst);
    *fake.declaration.lock().unwrap() = "down";
    idle_check_in(&session, NOW).await;
    idle_check_in(&session, NOW + 500).await;
    assert_eq!(fake.methods(), ["declare"]);
    // MC was unreachable, not refusing: the declaration is retried on the poll backoff.
    *fake.declaration.lock().unwrap() = "accept";
    idle_check_in(&session, NOW + 1_000).await;
    assert_eq!(fake.methods(), ["declare", "declare", "pending"]);
}

#[tokio::test]
async fn failed_renewal_stops_polling_and_withdraws() {
    for mode in ["error", "uncounted", "down"] {
        let (session, fake) = fixture();
        fake.idle.store(true, Ordering::SeqCst);
        idle_check_in(&session, NOW).await;
        *fake.declaration.lock().unwrap() = mode;
        assert_eq!(
            idle_check_in(&session, NOW + OWNERSHIP_RENEWAL_MS).await["kind"],
            "wait"
        );
        idle_check_in(&session, NOW + OWNERSHIP_RENEWAL_MS + 60_000).await;
        assert_eq!(
            fake.methods(),
            ["declare", "pending", "declare", "withdraw"],
            "{mode}"
        );
        assert_eq!(last_failure(&session), "dreamer_ownership_lapsed");
    }
}

#[tokio::test]
async fn closing_before_any_declaration_sends_nothing_and_takes_no_work() {
    let (session, fake) = fixture();
    session.withdraw().await;
    idle_check_in(&session, NOW).await;
    assert_eq!(fake.count(), 0);
}
