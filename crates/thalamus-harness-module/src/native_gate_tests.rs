//! The serving-lifetime fence on native tool execution. The plugin decides a runner
//! session's tool calls from a record the module pushed earlier, which can be stale;
//! the module therefore checks the runner's committed lifetime again before a call
//! reaches its provider. Each refusal here is checked against the provider's own
//! request log, with the lane open and every other check passing, beside a positive
//! control that shows the same fixture does reach the provider.
use super::*;

/// The runner session the launch serves, keyed as the runner keys it: through the
/// binding's own session reference, never a computed or invented one.
fn runner_session(root: &std::path::Path) -> String {
    crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new(root, "opencode", "native-gate"),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: None,
        role_versions: None,
    }
    .session_ref()
    .unwrap()
}

struct Fixture {
    _root: Scratch,
    manager: Managed,
    owner: Arc<crate::native_tools::tests::FakeAft>,
    session: SessionHandle,
    store: Arc<cortexkit_store::SqliteStore>,
    _runner: Arc<crate::runner::Runner>,
    session_ref: String,
}

/// A native-tools session whose launch serves a runner session, with the
/// runner's record of that session written as `record` (none when `None`).
async fn fixture(record: Option<Value>) -> Fixture {
    let root = Scratch(scratch::scratch("native-gate"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger.clone(),
        Arc::new(Health::default()),
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(1000);
    instance.config.native_tools.enabled = true;
    instance.native_provider = Some(owner.clone());
    let manager = Managed::new(instance);
    let session = manager
        .open_session(
            "caller",
            OpenOptions {
                scope: Some(&crate::native_tools::tests::scope()),
                native_tools: &crate::native_tools::tests::selections(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let runner = crate::runner::Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.0.as_ref().unwrap().clone(),
        None,
    )
    .unwrap();
    manager.set_runner(&runner);
    let session_ref = runner_session(&root.0);
    manager
        .slot("caller")
        .await
        .lock()
        .await
        .as_ref()
        .unwrap()
        .launch
        .set_runner_session(Some(&session_ref));
    let f = Fixture {
        _root: root,
        manager,
        owner,
        session,
        store,
        _runner: runner,
        session_ref,
    };
    if let Some(record) = record {
        f.put_record(record);
    }
    f
}

impl Fixture {
    /// A live record of the runner session, bound to this launch's native session.
    fn live(&self) -> Value {
        json!({"lineage":"lin_gate","host":{"native_id":self.session.native_id.0}})
    }
    fn put_record(&self, record: Value) {
        self.store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,0)
                     ON CONFLICT(session_ref) DO UPDATE SET record=excluded.record",
                    [&self.session_ref, &record.to_string()],
                )
                .map(|_| ())
            })
            .unwrap();
    }
    fn tombstone(&self, lineage: &str) {
        self.store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO harness_runner_tombstone(session_ref,lineage,expired_at) VALUES (?1,?2,1)",
                    [self.session_ref.as_str(), lineage],
                )
                .map(|_| ())
            })
            .unwrap();
    }
    /// How many requests for `call_id` reached the tool provider.
    fn provider_calls(&self, call_id: &str) -> usize {
        self.owner
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["tool_call_id"] == call_id)
            .count()
    }
    async fn execute(&self, tool: &str, call_id: &str) -> (hyper::StatusCode, Value) {
        native_http_status(
            &self.manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":tool,"call_id":call_id,"args":{"filePath":"src/main.rs"}}),
        )
        .await
    }
}

fn not_served() -> Value {
    json!({"error":"session_not_served"})
}

#[tokio::test]
async fn native_execution_live_runner_session_reaches_the_provider() {
    let f = fixture(None).await;
    f.put_record(f.live());
    let (status, reply) = f.execute("read", "call_live").await;
    assert_eq!(status, hyper::StatusCode::OK, "{reply}");
    assert_eq!(reply["result"]["outcome"], "completed");
    assert_eq!(f.provider_calls("call_live"), 1);
}

#[tokio::test]
async fn native_execution_ended_lifetime_keeps_preflight_marker() {
    let f = fixture(None).await;
    let mut record = f.live();
    record["ended_reason"] = json!("session_gone");
    f.put_record(record);
    let (status, reply) = f.execute("read", "call_ended").await;
    assert_eq!(
        (status, reply),
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(
        f.provider_calls("call_ended"),
        0,
        "an ended session ran a tool"
    );
}

#[tokio::test]
async fn native_execution_retired_lifetime_keeps_preflight_marker() {
    // Expiry: the record itself says the lifetime is over.
    let f = fixture(None).await;
    let mut record = f.live();
    record["expired_at"] = json!(1);
    f.put_record(record);
    assert_eq!(
        f.execute("read", "call_expired").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_expired"), 0);
    // A deletion journaled against an older copy: the record still looks live, but the
    // current lineage has a tombstone, which is the authority.
    let f = fixture(None).await;
    f.put_record(f.live());
    f.tombstone("lin_gate");
    assert_eq!(
        f.execute("read", "call_tombstoned").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_tombstoned"), 0);
}

#[tokio::test]
async fn native_execution_unbound_session_keeps_preflight_marker() {
    // The runner's record names another native session.
    let f = fixture(Some(
        json!({"lineage":"lin_gate","host":{"native_id":"ses_elsewhere"}}),
    ))
    .await;
    assert_eq!(
        f.execute("read", "call_rebound").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_rebound"), 0);
    // The runner holds no record of the session at all.
    let f = fixture(None).await;
    assert_eq!(
        f.execute("read", "call_unrecorded").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_unrecorded"), 0);
}

#[tokio::test]
async fn native_execution_unreadable_lifetime_refuses_before_the_provider() {
    let f = fixture(None).await;
    f.store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,'not json',0)",
                [&f.session_ref],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(
        f.execute("read", "call_unreadable").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_unreadable"), 0);
}

#[tokio::test]
async fn native_execution_inactive_launch_keeps_preflight_marker() {
    let f = fixture(None).await;
    f.put_record(f.live());
    f.manager
        .slot("caller")
        .await
        .lock()
        .await
        .as_ref()
        .unwrap()
        .launch
        .revoke();
    assert_eq!(
        f.execute("read", "call_revoked").await,
        (
            hyper::StatusCode::UNAUTHORIZED,
            json!({"error":"unauthorized"})
        )
    );
    assert_eq!(f.provider_calls("call_revoked"), 0);
}

#[tokio::test]
async fn native_execution_outside_plan_preserves_tool_not_selected() {
    let f = fixture(None).await;
    f.put_record(f.live());
    let (status, reply) = f.execute("not_in_the_plan", "call_unselected").await;
    assert_eq!(status, hyper::StatusCode::OK);
    assert_eq!(
        reply["result"],
        json!({"outcome":"provider_error","code":"tool_not_selected","message":"tool not selected at open","detail":null})
    );
    assert_eq!(f.provider_calls("call_unselected"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_and_execution_ticket_are_serialized() {
    let f = Arc::new(fixture(None).await);
    f.put_record(f.live());
    // The provider holds this call without answering: it is in flight.
    f.owner.mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let held = {
        let f = f.clone();
        tokio::spawn(async move { f.execute("read", "call_in_flight").await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while f.provider_calls("call_in_flight") == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first call never reached the provider");
    // The session ends while that call is in flight. Writing the end is not blocked by
    // the call: no lock the fence takes is held while the provider works.
    let mut ended = f.live();
    ended["ended_reason"] = json!("session_gone");
    let writing = std::time::Instant::now();
    f.put_record(ended);
    assert!(
        writing.elapsed() < Duration::from_millis(500),
        "ending the session waited for an in-flight call"
    );
    // A call issued after the end never reaches the provider; the one admitted before
    // it stays a single in-flight call and is not repeated.
    assert_eq!(
        f.execute("read", "call_after_end").await,
        (hyper::StatusCode::UNAUTHORIZED, not_served())
    );
    assert_eq!(f.provider_calls("call_after_end"), 0);
    assert_eq!(f.provider_calls("call_in_flight"), 1);
    held.abort();
}
