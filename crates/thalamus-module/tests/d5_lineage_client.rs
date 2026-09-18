#![forbid(unsafe_code)]

mod common;
#[path = "../src/d5_client.rs"]
mod d5_client;
#[path = "support/d5_lineage_client/rig.rs"]
mod rig;
#[path = "support/d5_lineage_client/vectors.rs"]
mod vectors;

use async_trait::async_trait;
use d5_client::D5Client;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::RouteBindRequest;
use subc_client_rs::{
    serve_with, BindDecision, ConsumerOptions, HandlerOutcome, ModuleHandler, RequestCtx,
    SubcConsumer,
};
use subc_protocol::{manifest::*, BindIdentity};
use thalamus_core::d5_protocol::*;

const PEER: &str = "scripted-d5-peer";
type Script = Arc<ScriptState>;
#[derive(Default)]
struct ScriptState {
    queue: Mutex<VecDeque<(Value, HandlerOutcome)>>,
    received: Mutex<Vec<Vec<u8>>>,
    violations: Mutex<Vec<String>>,
    hold: Mutex<Option<Arc<Hold>>>,
}

impl ScriptState {
    fn lock(
        &self,
    ) -> std::sync::LockResult<std::sync::MutexGuard<'_, VecDeque<(Value, HandlerOutcome)>>> {
        self.queue.lock()
    }

    fn assert_calls(&self, expected: &[Value]) {
        let calls: Vec<Value> = self
            .received
            .lock()
            .unwrap()
            .iter()
            .map(|body| serde_json::from_slice(body).expect("received invalid application JSON"))
            .collect();
        assert_eq!(
            calls, expected,
            "every received application call must be accounted for"
        );
        let violations = self.violations.lock().unwrap();
        assert!(violations.is_empty(), "script violations: {violations:?}");
    }

    fn violation(&self, message: String) -> HandlerOutcome {
        self.violations.lock().unwrap().push(message.clone());
        HandlerOutcome::Error {
            code: "script_violation".into(),
            message,
        }
    }
}

struct Hold {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    finished: tokio::sync::Semaphore,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            finished: tokio::sync::Semaphore::new(0),
        })
    }

    async fn wait(signal: &tokio::sync::Semaphore) {
        tokio::time::timeout(Duration::from_secs(10), signal.acquire())
            .await
            .expect("peer barrier was not reached")
            .unwrap()
            .forget();
    }
}

struct Peer {
    script: Script,
    binds: Arc<Mutex<Vec<Value>>>,
}

#[async_trait]
impl ModuleHandler for Peer {
    async fn on_bind(&self, req: &RouteBindRequest) -> BindDecision {
        self.binds.lock().unwrap().push(
            json!({"target": req.target, "identity": req.identity, "principal": req.principal}),
        );
        if req.identity.session == "refused" {
            return BindDecision::reject("lineage_denied", "scripted route refusal");
        }
        BindDecision::accept()
    }
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        // Record before parsing or script lookup so an unexpected retry remains
        // visible to the test even when the caller expects a transport error.
        self.script.received.lock().unwrap().push(body.clone());
        let step = self.script.lock().unwrap().pop_front();
        let Some((expected, response)) = step else {
            return self
                .script
                .violation("unexpected or duplicate application call".into());
        };
        match serde_json::from_slice::<Value>(&body) {
            Ok(actual) if actual == expected => {}
            actual => {
                return self
                    .script
                    .violation(format!("request mismatch: {actual:?}; expected {expected}"))
            }
        }
        if response == HandlerOutcome::Streamed {
            let hold = self.script.hold.lock().unwrap().take();
            let Some(hold) = hold else {
                return self
                    .script
                    .violation("held response requires a barrier".into());
            };
            hold.entered.add_permits(1);
            Hold::wait(&hold.release).await;
            hold.finished.add_permits(1);
        }
        response
    }
}

fn manifest() -> ModuleManifest {
    ModuleManifest {
        module_id: PEER.into(),
        module_version: "0.0.0".into(),
        protocol_ver: subc_protocol::PROTOCOL_VERSION,
        trust_tier: TrustTier::FirstParty,
        provides: vec![ProviderRole::InternalService {
            service_id: "mc.lineage".into(),
            transport: InternalTransport::Bulk,
            agent_facing: false,
            operations: vec![],
        }],
        consumes: vec![],
        scheduled_tasks: vec![],
        bindings: Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: vec![],
            identity: IdentityBinding {
                requires: vec![],
                optional: vec![],
            },
        },
    }
}

async fn invoke(client: &D5Client, request: Value) -> Result<Value, D5ClientError> {
    macro_rules! call { ($method:ident, $request:expr, $op:literal) => { client.$method($request).await.map(|result| json!({$op:{"result":result}})) }; }
    match serde_json::from_value::<LineageRequest>(request).unwrap() {
        LineageRequest::ScopeOpen { request } => call!(scope_open, request, "scope.open"),
        LineageRequest::Ticket { request } => call!(ticket, request, "ticket"),
        LineageRequest::Prepare { request } => call!(prepare, *request, "prepare"),
        LineageRequest::Resolve { request } => call!(resolve, request, "resolve"),
        LineageRequest::Redeem { request } => call!(redeem, request, "redeem"),
        LineageRequest::Release { request } => call!(release, request, "release"),
        LineageRequest::Cancel { request } => call!(cancel, request, "cancel"),
        LineageRequest::Begin { request } => call!(begin, request, "begin"),
        LineageRequest::Put { request } => call!(put, request, "put"),
        LineageRequest::Finish { request } => call!(finish, request, "finish"),
        LineageRequest::CapacityBegin { request } => {
            call!(capacity_begin, request, "capacity.begin")
        }
        LineageRequest::CapacityPut { request } => call!(capacity_put, request, "capacity.put"),
        LineageRequest::CapacityFinish { request } => {
            call!(capacity_finish, request, "capacity.finish")
        }
        LineageRequest::CapacityCheck { request } => {
            call!(capacity_check, request, "capacity.check")
        }
    }
}

async fn setup(
    rig: &rig::Rig,
) -> (
    D5Client,
    Arc<SubcConsumer>,
    Script,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    let script = Arc::new(ScriptState::default());
    let binds = Arc::new(Mutex::new(Vec::new()));
    let task = spawn_peer(rig, script.clone(), binds.clone());
    let mut probe = common::connect_consumer(&rig.connection).await;
    common::wait_for_catalog(&mut probe, PEER, Duration::from_secs(10)).await;
    let consumer = Arc::new(
        SubcConsumer::connect(&rig.connection, ConsumerOptions::default())
            .await
            .unwrap(),
    );
    let client = D5Client::new(
        consumer.clone(),
        PEER.into(),
        BindIdentity {
            project_root: rig.root.clone(),
            harness: "d5-wire-test".into(),
            session: "mc.lineage".into(),
        },
    );
    (client, consumer, script, binds, task)
}

#[tokio::test]
async fn all_fourteen_operations_preserve_routed_wire_and_typed_negatives() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, binds, task) = setup(&rig).await;
    let pairs = vectors::pairs();
    let mut operations = std::collections::BTreeSet::new();
    let mut expected_calls = Vec::new();
    for (request, expected) in pairs {
        expected_calls.push(request.clone());
        operations.insert(request["op"].as_str().unwrap().to_owned());
        script.lock().unwrap().push_back((
            request.clone(),
            HandlerOutcome::Response(serde_json::to_vec(&expected).unwrap()),
        ));
        let actual =
            tokio::time::timeout(Duration::from_secs(10), invoke(&client, request.clone()))
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("{}: {error}", request["op"]));
        assert_eq!(actual, expected, "{}", request["op"]);
        assert!(
            script.lock().unwrap().is_empty(),
            "required operation omitted"
        );
    }
    script.assert_calls(&expected_calls);
    assert_eq!(operations.len(), 14);
    {
        let binds = binds.lock().unwrap();
        assert_eq!(binds.len(), 1, "stable route reused");
        assert_eq!(
            binds[0]["target"],
            json!({"kind":"internal_service","module_id":PEER,"service_id":"mc.lineage"})
        );
        assert_eq!(binds[0]["identity"]["session"], "mc.lineage");
        assert_eq!(
            binds[0]["identity"]["project_root"],
            rig.root.to_str().unwrap()
        );
        assert_eq!(
            binds[0]["principal"],
            json!({"kind":"direct"}),
            "daemon stamped authenticated key-holder, not a caller-authored field"
        );
    }
    consumer.close().await;
    task.abort();
}

#[tokio::test]
async fn wrong_malformed_empty_and_module_errors_never_become_success() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    let request = json!({"op":"scope.open","P":"p","agent":"a"});
    for reply in [
        br#"{"ticket":{"result":{"kind":"ISSUED","ticket":{"resolve_generation":0,"P":"p","agent":"a","incarnation":1}}}}"#.to_vec(),
        b"{".to_vec(), vec![],
        br#"{"scope.open":{"result":{"kind":"OPENED","incarnation":1,"lineage_id":"lineage","created":false}}}"#.to_vec(),
        br#"{"scope.open":{"result":{"kind":"OPENED","incarnation":1,"lineage_id":"lineage","resolve_generation":null,"created":false}}}"#.to_vec(),
    ] {
        script.lock().unwrap().push_back((request.clone(), HandlerOutcome::Response(reply)));
        assert!(matches!(invoke(&client, request.clone()).await, Err(D5ClientError::Protocol(_))));
        assert!(script.lock().unwrap().is_empty());
    }
    script.assert_calls(&vec![request.clone(); 5]);
    consumer.close().await;
    assert!(invoke(&client, request).await.is_err());
    task.abort();
}

#[tokio::test]
async fn module_unknown_channel_is_dispatched_exactly_once() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    let request = json!({"op":"scope.open","P":"p","agent":"a"});
    script.lock().unwrap().push_back((
        request.clone(),
        HandlerOutcome::Error {
            code: "unknown_channel".into(),
            message: "peer-authored error must not trigger replay".into(),
        },
    ));
    assert!(matches!(
        invoke(&client, request.clone()).await,
        Err(D5ClientError::Transport(_))
    ));
    script.assert_calls(std::slice::from_ref(&request));
    assert!(script.lock().unwrap().is_empty());
    let expected = vectors::pairs().remove(0).1;
    script.lock().unwrap().push_back((
        request.clone(),
        HandlerOutcome::Response(serde_json::to_vec(&expected).unwrap()),
    ));
    assert_eq!(invoke(&client, request.clone()).await.unwrap(), expected);
    script.assert_calls(&[request.clone(), request.clone()]);
    consumer.close().await;
    assert!(invoke(&client, request).await.is_err());
    task.abort();
}

#[tokio::test]
async fn unavailable_peer_is_an_error_not_an_absent_client() {
    let rig = rig::Rig::start().await;
    let consumer = Arc::new(
        SubcConsumer::connect(&rig.connection, ConsumerOptions::default())
            .await
            .unwrap(),
    );
    let client = D5Client::new(
        consumer.clone(),
        "not-installed".into(),
        BindIdentity {
            project_root: rig.root.clone(),
            harness: "d5-wire-test".into(),
            session: "mc.lineage".into(),
        },
    );
    assert!(tokio::time::timeout(
        Duration::from_secs(40),
        invoke(&client, json!({"op":"scope.open","P":"p","agent":"a"}))
    )
    .await
    .unwrap()
    .is_err());
    consumer.close().await;
}

#[tokio::test]
async fn cancelled_prepare_recovers_with_original_ticket_and_no_automatic_replay() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    let pairs = vectors::pairs();
    let prepare = pairs
        .iter()
        .find(|(r, _)| r["op"] == "prepare" && r["source_segment"]["kind"] == "ref")
        .unwrap()
        .0
        .clone();
    let hold = Hold::new();
    *script.hold.lock().unwrap() = Some(hold.clone());
    script
        .lock()
        .unwrap()
        .push_back((prepare.clone(), HandlerOutcome::Streamed));
    {
        let pending = invoke(&client, prepare.clone());
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("prepare completed before receipt barrier: {result:?}"),
            () = Hold::wait(&hold.entered) => {}
        }
        script.assert_calls(std::slice::from_ref(&prepare));
        tokio::select! {
            biased;
            result = &mut pending => panic!("held prepare completed without release: {result:?}"),
            () = tokio::task::yield_now() => {}
        }
        // Dropping the polled future cancels locally only after confirmed receipt.
    }
    let (resolve, expected) = pairs.iter().find(|(r, _)| r["op"] == "resolve").unwrap();
    for field in [
        "P",
        "agent",
        "incarnation",
        "admission_ticket",
        "attempt_id",
        "F",
    ] {
        assert_eq!(resolve[field], prepare[field], "recovery changed {field}");
    }
    script.lock().unwrap().push_back((
        resolve.clone(),
        HandlerOutcome::Response(serde_json::to_vec(expected).unwrap()),
    ));
    assert_eq!(invoke(&client, resolve.clone()).await.unwrap(), *expected);
    hold.release.add_permits(1);
    Hold::wait(&hold.finished).await;
    script.assert_calls(&[prepare, resolve.clone()]);
    assert!(script.lock().unwrap().is_empty());
    consumer.close().await;
    task.abort();
}

#[tokio::test]
async fn lost_response_remains_transport_error_and_capacity_cas_identity_is_unchanged() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    let pairs = vectors::pairs();
    let (request, expected) = pairs
        .iter()
        .find(|(r, _)| r["op"] == "capacity.begin")
        .unwrap();
    let hold = Hold::new();
    *script.hold.lock().unwrap() = Some(hold.clone());
    script
        .lock()
        .unwrap()
        .push_back((request.clone(), HandlerOutcome::Streamed));
    let close = async {
        Hold::wait(&hold.entered).await;
        script.assert_calls(std::slice::from_ref(request));
        consumer.close().await;
    };
    let (result, ()) = tokio::join!(invoke(&client, request.clone()), close);
    assert!(
        matches!(result, Err(D5ClientError::Transport(_))),
        "lost reply classification: {result:?}"
    );
    hold.release.add_permits(1);
    Hold::wait(&hold.finished).await;
    let replacement = Arc::new(
        SubcConsumer::connect(&rig.connection, ConsumerOptions::default())
            .await
            .unwrap(),
    );
    let reattached = D5Client::new(
        replacement.clone(),
        PEER.into(),
        BindIdentity {
            project_root: rig.root.clone(),
            harness: "d5-wire-test".into(),
            session: "mc.lineage".into(),
        },
    );
    script.lock().unwrap().push_back((
        request.clone(),
        HandlerOutcome::Response(serde_json::to_vec(expected).unwrap()),
    ));
    assert_eq!(
        invoke(&reattached, request.clone()).await.unwrap(),
        *expected
    );
    assert!(script.lock().unwrap().is_empty());
    script.assert_calls(&[request.clone(), request.clone()]);
    replacement.close().await;
    task.abort();
}

#[tokio::test]
async fn frame_boundary_is_enforced_on_real_routed_reply_and_before_request_send() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    let (request, expected) = vectors::pairs().remove(0);
    let mut reply = serde_json::to_vec(&expected).unwrap();
    reply.resize(subc_protocol::MAX_FRAME_BODY_LEN as usize, b' ');
    script
        .lock()
        .unwrap()
        .push_back((request.clone(), HandlerOutcome::Response(reply)));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), invoke(&client, request))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    assert!(script.lock().unwrap().is_empty());
    let oversized = ScopeRequest {
        predecessor_key: SessionKey::new("p".repeat(subc_protocol::MAX_FRAME_BODY_LEN as usize))
            .unwrap(),
        agent: AgentId::new("a").unwrap(),
    };
    assert!(matches!(
        client.scope_open(oversized).await,
        Err(D5ClientError::Protocol(_))
    ));
    assert!(script.lock().unwrap().is_empty());
    consumer.close().await;
    task.abort();
}

#[tokio::test]
async fn refused_route_does_not_dispatch_or_invent_a_negative_proof() {
    let rig = rig::Rig::start().await;
    let (_, consumer, script, binds, task) = setup(&rig).await;
    let client = D5Client::new(
        consumer.clone(),
        PEER.into(),
        BindIdentity {
            project_root: rig.root.clone(),
            harness: "d5-wire-test".into(),
            session: "refused".into(),
        },
    );
    assert!(matches!(
        invoke(&client, json!({"op":"scope.open","P":"p","agent":"a"})).await,
        Err(D5ClientError::Transport(_))
    ));
    assert!(script.lock().unwrap().is_empty());
    assert_eq!(binds.lock().unwrap().len(), 1);
    consumer.close().await;
    task.abort();
}

fn spawn_peer(
    rig: &rig::Rig,
    script: Script,
    binds: Arc<Mutex<Vec<Value>>>,
) -> tokio::task::JoinHandle<()> {
    let peer = Peer { script, binds };
    let conn = rig.connection.clone();
    tokio::spawn(async move {
        serve_with(&conn, manifest(), peer).await.unwrap();
    })
}

#[tokio::test]
async fn same_adapter_recovers_route_after_actual_peer_disconnect_and_restart() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, binds, task) = setup(&rig).await;
    let (request, expected) = vectors::pairs().remove(0);
    script.lock().unwrap().push_back((
        request.clone(),
        HandlerOutcome::Response(serde_json::to_vec(&expected).unwrap()),
    ));
    assert_eq!(invoke(&client, request.clone()).await.unwrap(), expected);
    let consumer_epoch = consumer.current_epoch();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let mut probe = common::connect_consumer(&rig.connection).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        for corr in 100.. {
            if !common::catalog_list(&mut probe, corr)
                .await
                .iter()
                .any(|m| m["module_id"] == PEER)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("peer socket must disconnect, not just its handler task");
    let task = spawn_peer(&rig, script.clone(), binds.clone());
    common::wait_for_catalog(&mut probe, PEER, Duration::from_secs(10)).await;
    script.lock().unwrap().push_back((
        request.clone(),
        HandlerOutcome::Response(serde_json::to_vec(&expected).unwrap()),
    ));
    assert_eq!(invoke(&client, request.clone()).await.unwrap(), expected);
    assert_eq!(
        consumer.current_epoch(),
        consumer_epoch,
        "same consumer connection must recover the peer route"
    );
    script.assert_calls(&[request.clone(), request]);
    assert_eq!(
        binds.lock().unwrap().len(),
        2,
        "restarted peer requires a fresh bind"
    );
    consumer.close().await;
    task.abort();
}

#[tokio::test]
async fn sealed_prepare_and_original_ticket_resolve_preserve_positive_receipt() {
    let rig = rig::Rig::start().await;
    let (client, consumer, script, _, task) = setup(&rig).await;
    // Independently authored JSON pins transport values, not a claim that an MC
    // estimator or seal verifier approved this synthetic receipt.
    let receipt: Value = serde_json::from_str(include_str!(
        "support/d5_lineage_client/sealed_receipt.json"
    ))
    .unwrap();
    let pairs = vectors::pairs();
    let prepare = pairs
        .iter()
        .find(|(r, _)| r["op"] == "prepare" && r["source_segment"]["kind"] == "ref")
        .unwrap()
        .0
        .clone();
    let resolve = pairs
        .iter()
        .find(|(r, _)| r["op"] == "resolve")
        .unwrap()
        .0
        .clone();
    for request in [&prepare, &resolve] {
        assert_eq!(request["P"], receipt["predecessor_key"]);
        for field in [
            "agent",
            "incarnation",
            "attempt_id",
            "F",
            "admission_ticket",
        ] {
            assert_eq!(
                request[field], receipt[field],
                "positive recovery changed {field}"
            );
        }
    }
    let outcome = json!({"kind":"SEALED","receipt":receipt});
    let fence = json!({"kind":"SEALED","receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab"});
    let prepared = json!({"prepare":{"result":{"attempt_outcome":outcome,"p_fence":fence,"fence_generation":1}}});
    let resolved = json!({"resolve":{"result":{"kind":"RESOLVED","attempt_outcome":outcome,"p_fence":fence,"fence_generation":1,"resolve_generation":0}}});
    for (request, expected) in [(&prepare, prepared), (&resolve, resolved)] {
        script.lock().unwrap().push_back((
            request.clone(),
            HandlerOutcome::Response(serde_json::to_vec(&expected).unwrap()),
        ));
        assert_eq!(invoke(&client, request.clone()).await.unwrap(), expected);
    }
    script.assert_calls(&[prepare, resolve]);
    assert!(script.lock().unwrap().is_empty());
    consumer.close().await;
    task.abort();
}
