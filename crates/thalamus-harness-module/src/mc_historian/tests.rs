use super::*;
use crate::mc_relay::{self, Failure, Provider, Reply, Route};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex as StdMutex,
};

pub(super) struct Fake {
    pub seen: StdMutex<Vec<Value>>,
    pub refuse: AtomicBool,
}
impl Fake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: StdMutex::new(vec![]),
            refuse: AtomicBool::new(false),
        })
    }
    pub fn response(&self, request: Value) -> Value {
        self.seen.lock().unwrap().push(request.clone());
        match request["method"].as_str().unwrap() {
            "historian.pending" => {
                json!({"ok":true,"runs":[{"run_id":"run-1","session_id":"session-1","chunk_fingerprint":"fp","prompt_bytes_len":21,"deadline_ms":crate::now().0 + 60_000}]})
            }
            "historian.claim" => {
                json!({"ok":true,"run_id":"run-1","session_id":"session-1","attempt":1,"token":"current-token","prompt":{"system":"system","user":"historian prompt"},"model_chain":["fake/model"],"await_budget_ms":60_000,"claim_deadline_ms":crate::now().0 + 60_000,"heartbeat_interval_ms":1000})
            }
            "historian.heartbeat" if self.refuse.load(Ordering::SeqCst) => {
                json!({"ok":false,"refusal":"superseded_token"})
            }
            "historian.heartbeat" => {
                json!({"ok":true,"claim_deadline_ms":crate::now().0+60_000,"heartbeat_interval_ms":1000})
            }
            "historian.complete" => json!({"ok":true,"accepted":true,"publish":"immediate"}),
            method => panic!("unexpected method {method}"),
        }
    }
    fn methods(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|r| r["method"].as_str().unwrap().to_owned())
            .collect()
    }
}
struct FakeProvider(Arc<Fake>);
#[async_trait]
impl Provider for FakeProvider {
    async fn open(
        &self,
        _: &crate::management::SessionScope,
        _: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        assert_eq!((harness, session), ("opencode", "session-1"));
        Ok(self.0.clone())
    }
}
#[async_trait]
impl Route for Fake {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        Ok(Reply::Answer(
            serde_json::to_vec(&self.response(serde_json::from_slice(&bytes).unwrap())).unwrap(),
        ))
    }
    fn close(&self) {}
}
fn fixture() -> (Arc<Session>, Arc<Fake>) {
    let path = crate::tests::scratch::scratch("historian").join("store.sqlite");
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
fn identity() -> Identity {
    Identity {
        run_id: "run-1".into(),
        attempt: 1,
        token: "current-token".into(),
    }
}
fn result(token: &str) -> Event {
    Event::Result { identity: Identity { token: token.into(), ..identity() }, report: serde_json::from_value(json!({"output":{"text":"summary","length_capped":false},"invocations":[{"provider_id":"fake","model_id":"model","started_at":1,"ended_at":2,"status":"completed","input_tokens":11,"output_tokens":7,"cache_read_tokens":3,"cache_write_tokens":2,"error":null}]})).unwrap(), retired: true }
}
async fn start(session: &Session) {
    assert_eq!(session.check_in(None).await.unwrap()["kind"], "run");
    session
        .check_in(Some(Event::Opened {
            identity: identity(),
            child_id: "child-1".into(),
        }))
        .await
        .unwrap();
}

#[tokio::test]
async fn claim_heartbeat_complete_uses_bound_route_and_current_token() {
    let (session, fake) = fixture();
    start(&session).await;
    assert_eq!(
        session
            .check_in(Some(result("current-token")))
            .await
            .unwrap()["kind"],
        "wait"
    );
    assert_eq!(
        fake.methods(),
        [
            "historian.pending",
            "historian.claim",
            "historian.heartbeat",
            "historian.complete"
        ]
    );
    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen[0], json!({"method":"historian.pending","v":1}));
    assert_eq!(seen[3]["token"], "current-token");
    assert_eq!(seen[3]["output"]["text"], "summary");
    assert_eq!(seen[3]["invocations"][0]["input_tokens"], 11);
    assert!(session.journal.unfinished("binding").unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn heartbeat_refusal_aborts_plugin_without_completing() {
    let (session, fake) = fixture();
    start(&session).await;
    fake.refuse.store(true, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(2)).await;
    let command = session.check_in(None).await.unwrap();
    assert_eq!(command["kind"], "retire");
    assert_eq!(command["child_id"], "child-1");
    session
        .check_in(Some(result("current-token")))
        .await
        .unwrap();
    assert!(!fake.methods().iter().any(|m| m == "historian.complete"));
}

#[tokio::test]
async fn stale_plugin_token_never_completes() {
    let (session, fake) = fixture();
    start(&session).await;
    session.check_in(Some(result("stale-token"))).await.unwrap();
    assert!(
        !fake.methods().iter().any(|m| m == "historian.complete"),
        "stale plugin result completed under the live token"
    );
}

#[tokio::test(start_paused = true)]
async fn restart_retires_live_child_before_new_claim() {
    let (session, fake) = fixture();
    start(&session).await;
    let restarted = Session::new(
        session.binding.clone(),
        session.native.clone(),
        session.route.clone(),
        session.journal.clone(),
    )
    .unwrap();
    let before = fake.methods();
    let command = restarted.check_in(None).await.unwrap();
    assert_eq!(
        command["kind"], "retire",
        "restart skipped child reconciliation"
    );
    assert_eq!(command["child_id"], "child-1");
    assert_eq!(
        fake.methods(),
        before,
        "restart contacted MC before retirement"
    );
    restarted
        .check_in(Some(result("current-token")))
        .await
        .unwrap();
    assert_eq!(fake.methods(), before);
    restarted
        .check_in(Some(Event::Retired {
            identity: identity(),
        }))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(restarted.check_in(None).await.unwrap()["kind"], "run");
}

#[tokio::test]
async fn restart_without_child_ack_still_requires_retirement() {
    let (session, _) = fixture();
    session.check_in(None).await.unwrap();
    let restarted = Session::new(
        session.binding.clone(),
        session.native.clone(),
        session.route.clone(),
        session.journal.clone(),
    )
    .unwrap();
    let command = restarted.check_in(None).await.unwrap();
    assert_eq!(command["kind"], "retire");
    assert!(command["child_id"].is_null());
    assert_eq!(command["session_id"], "session-1");
}

#[tokio::test]
async fn plugin_restart_retires_existing_child_without_reclaiming() {
    let (session, fake) = fixture();
    start(&session).await;
    let before = fake.methods();
    let command = session
        .check_in_from("replacement-plugin", None)
        .await
        .unwrap();
    assert_eq!(command["kind"], "retire");
    assert_eq!(command["child_id"], "child-1");
    assert_eq!(fake.methods(), before);
}
