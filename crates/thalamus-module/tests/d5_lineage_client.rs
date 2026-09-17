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
type Script = Arc<Mutex<VecDeque<(Value, HandlerOutcome)>>>;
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
        let (expected, response) = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected or duplicate application call");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            expected,
            "actual routed request changed identity or wire shape"
        );
        if response == HandlerOutcome::Streamed {
            // The request reached the peer, but the caller may cancel before a
            // terminal reply. This deliberately leaves remote work ambiguous.
            tokio::time::sleep(Duration::from_secs(2)).await;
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
    let script = Arc::new(Mutex::new(VecDeque::new()));
    let binds = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        script: script.clone(),
        binds: binds.clone(),
    };
    let conn = rig.connection.clone();
    let task = tokio::spawn(async move {
        serve_with(&conn, manifest(), peer).await.unwrap();
    });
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
    for (request, expected) in pairs {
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
    assert!(script.lock().unwrap().is_empty());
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
    script
        .lock()
        .unwrap()
        .push_back((prepare.clone(), HandlerOutcome::Streamed));
    assert!(
        tokio::time::timeout(Duration::from_secs(1), invoke(&client, prepare.clone()))
            .await
            .is_err()
    );
    assert!(
        script.lock().unwrap().is_empty(),
        "prepare must reach the peer before cancellation"
    );
    let (resolve, expected) = pairs.iter().find(|(r, _)| r["op"] == "resolve").unwrap();
    assert_eq!(resolve["admission_ticket"], prepare["admission_ticket"]);
    assert_eq!(resolve["attempt_id"], prepare["attempt_id"]);
    assert_eq!(resolve["F"], prepare["F"]);
    script.lock().unwrap().push_back((
        resolve.clone(),
        HandlerOutcome::Response(serde_json::to_vec(expected).unwrap()),
    ));
    assert_eq!(invoke(&client, resolve.clone()).await.unwrap(), *expected);
    tokio::time::sleep(Duration::from_millis(1100)).await;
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
    script
        .lock()
        .unwrap()
        .push_back((request.clone(), HandlerOutcome::Streamed));
    let close = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !script.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        consumer.close().await;
    };
    let (result, ()) = tokio::join!(invoke(&client, request.clone()), close);
    assert!(
        matches!(result, Err(D5ClientError::Transport(_))),
        "lost reply classification: {result:?}"
    );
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
