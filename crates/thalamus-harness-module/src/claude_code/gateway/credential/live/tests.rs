use super::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, connection_file, read_frame, write_frame, ConnectionInfo, Endpoint,
};
use tokio::net::TcpListener;

struct Fixture {
    path: PathBuf,
    task: tokio::task::JoinHandle<()>,
    methods: Arc<std::sync::Mutex<Vec<String>>>,
    requests: Arc<std::sync::Mutex<Vec<Value>>>,
    opens: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
    _root: tempfile::TempDir,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

enum Reply {
    EmptyListing,
    VaultError {
        code: &'static str,
        class: &'static str,
    },
    RouteError(&'static str),
}

async fn fixture(reply: Reply, busy_opens: usize) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: 1,
        wire_version: Some(subc_protocol::PROTOCOL_VERSION),
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: subc_transport::generate_key().unwrap(),
        daemon_id: subc_transport::generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let path = root.path().join("connection.json");
    connection_file::write_atomic(&path, &info).unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    let methods = Arc::new(std::sync::Mutex::new(Vec::new()));
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let connections = Arc::new(AtomicUsize::new(0));
    let observed_connections = connections.clone();
    let observed_opens = opens.clone();
    let observed_methods = methods.clone();
    let observed_requests = requests.clone();
    let task = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.unwrap();
        observed_connections.fetch_add(1, Ordering::SeqCst);
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        while let Ok(Some(request)) = read_frame(&mut peer).await {
            if request.header.ty != FrameType::Request {
                continue;
            }
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let (ty, answer) = if request.header.channel == 0 {
                match body["op"].as_str().unwrap() {
                    "server.describe" => (
                        FrameType::Response,
                        json!({"op":"server.describe","protocol_ver":2,"subc_ops":["route.open"],"capabilities":[],"connected_clients":1}),
                    ),
                    "route.open" => {
                        assert_eq!(body["target"]["module_id"], "claustrum");
                        assert!(body["consumer_identity"].is_null());
                        let attempt = observed_opens.fetch_add(1, Ordering::SeqCst);
                        if attempt < busy_opens {
                            (
                                FrameType::Error,
                                json!({"code":"route_busy","message":"try again","detail":{"retry_after_ms":1}}),
                            )
                        } else {
                            (
                                FrameType::Response,
                                json!({"op":"route.open","route_channel":7 + attempt,"route_epoch":1}),
                            )
                        }
                    }
                    other => panic!("unexpected control request {other}"),
                }
            } else {
                let method = body["method"].as_str().unwrap();
                observed_methods.lock().unwrap().push(method.into());
                observed_requests.lock().unwrap().push(body.clone());
                match reply {
                    Reply::RouteError(code) => (
                        FrameType::Error,
                        json!({"code":code,"message":"route refused","detail":{"retry_after_ms":1}}),
                    ),
                    Reply::VaultError { code, class } => (
                        FrameType::Response,
                        json!({"result":{"error":{"code":code,"class":class}}}),
                    ),
                    Reply::EmptyListing => {
                        assert_eq!(method, "credential.list_scoped");
                        (
                            FrameType::Response,
                            json!({"result":{"view":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","credentials":[],"grant_tuples":[],"grants":0}}),
                        )
                    }
                }
            };
            let flags = if ty == FrameType::Error {
                Flags(0).with_daemon_origin()
            } else {
                Flags(0)
            };
            let answer = Frame::build(
                ty,
                flags,
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                serde_json::to_vec(&answer).unwrap(),
            )
            .unwrap();
            if write_frame(&mut peer, &answer).await.is_err() {
                break;
            }
        }
    });
    Fixture {
        path,
        task,
        methods,
        requests,
        opens,
        connections,
        _root: root,
    }
}

fn resolver(fixture: &Fixture) -> ModuleResolver {
    ModuleResolver::new(fixture.path.clone())
}

#[tokio::test]
async fn connection_is_lazy_a_failed_first_connect_is_not_cached_and_success_is_shared() {
    let fixture = fixture(Reply::EmptyListing, 0).await;
    let vault = super::super::Vault::claustrum(fixture.path.clone());
    tokio::task::yield_now().await;
    assert_eq!(
        fixture.connections.load(Ordering::SeqCst),
        0,
        "construction connected to the vault"
    );
    let held = fixture.path.with_extension("unavailable");
    std::fs::rename(&fixture.path, &held).unwrap();
    let error = vault.roster().await.unwrap_err();
    assert_eq!(error.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert!(error.message.contains("credential_transport"));
    assert!(error.retry);
    assert!(fixture.methods.lock().unwrap().is_empty());
    std::fs::rename(held, &fixture.path).unwrap();
    assert!(vault.roster().await.unwrap().is_empty());
    assert!(vault
        .resolver
        .list_scoped()
        .await
        .unwrap()
        .credentials
        .is_empty());
    assert_eq!(fixture.connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.methods.lock().unwrap().as_slice(),
        ["credential.list_scoped", "credential.list_scoped"]
    );
}

#[tokio::test]
#[ignore = "needs claustrum-client 0.17.3: route_busy is Transient"]
async fn route_busy_stays_retryable_and_the_next_scoped_read_reuses_the_consumer() {
    let fixture = fixture(Reply::EmptyListing, 1).await;
    let vault = super::super::Vault::claustrum(fixture.path.clone());
    // Scoped reads are single attempts in the vault client. The refusal remains
    // retryable for the next gateway request, rather than an SDK replay.
    let busy = vault.roster().await.unwrap_err();
    assert_eq!(busy.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert!(busy.message.contains("route_busy"));
    assert!(busy.retry);
    assert!(
        fixture.methods.lock().unwrap().is_empty(),
        "a busy route forwarded a vault read"
    );
    assert!(vault.roster().await.unwrap().is_empty());
    assert_eq!(fixture.connections.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 2);
}

#[tokio::test]
#[ignore = "needs claustrum-client 0.17.3: route_busy is Transient"]
async fn an_established_busy_route_gets_503_without_replay() {
    let fixture = fixture(Reply::RouteError("route_busy"), 0).await;
    let vault = super::super::Vault::claustrum(fixture.path.clone());
    let busy = vault.roster().await.unwrap_err();
    assert_eq!(busy.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert!(busy.message.contains("route_busy"));
    assert!(busy.retry);
    assert_eq!(
        fixture.methods.lock().unwrap().as_slice(),
        ["credential.list_scoped"]
    );
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resolve_reopens_a_dead_route_and_resends_only_once() {
    let fixture = fixture(Reply::RouteError("stale_route_epoch"), 0).await;
    let error = resolver(&fixture)
        .resolve("raw-capability", None, false)
        .await
        .unwrap_err();
    assert!(error.is_transport());
    assert_eq!(error.code(), "stale_route_epoch");
    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["method"], "credential.get");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scoped_reads_keep_min_ttl_and_auth_failure_reports_keep_the_record_version() {
    let fixture = fixture(
        Reply::VaultError {
            code: "vault_unavailable",
            class: "transient",
        },
        0,
    )
    .await;
    let resolver = resolver(&fixture);
    assert!(resolver
        .get_scoped_with_min_ttl("credential", 600_000)
        .await
        .unwrap_err()
        .retryable());
    assert!(resolver
        .report_auth_failure("credential", 7, 401)
        .await
        .unwrap_err()
        .retryable());
    assert_eq!(
        *fixture.requests.lock().unwrap(),
        vec![
            json!({"method":"credential.get_scoped","params":{"credential_id":"credential","min_ttl_ms":600_000}}),
            json!({"method":"credential.report_auth_failure","params":{"credential_id":"credential","record_version":7,"provider_status":401}}),
        ]
    );
}

#[tokio::test]
async fn transient_vault_replies_are_outages_for_gateway_listing_and_token_reads() {
    let fixture = fixture(
        Reply::VaultError {
            code: "vault_unavailable",
            class: "transient",
        },
        0,
    )
    .await;
    let resolver = resolver(&fixture);
    let vault = super::super::Vault::new(Arc::new(resolver));
    let choice = crate::routing::Choice {
        account_id: "account".into(),
        credential_id: "credential".into(),
        method: Some(crate::routing::GATEWAY_METHOD.into()),
        provider: Some("gateway".into()),
    };
    let listing = vault.gateway_account(&choice).await.unwrap_err();
    assert_eq!(listing.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(listing.kind, "overloaded_error");
    assert!(listing.retry);
    let account = super::super::Account {
        account_id: "account".into(),
        credential_id: "credential".into(),
        plan_tier: None,
        routing: Some(choice),
    };
    let Err(token) = vault.lease(&account, true).await else {
        panic!("an unavailable vault supplied a token");
    };
    assert_eq!(token.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(token.kind, "overloaded_error");
    assert!(token.retry);
    assert_eq!(
        fixture.methods.lock().unwrap().as_slice(),
        ["credential.list_scoped", "credential.get_scoped"]
    );
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn permanent_and_auth_vault_replies_get_400_without_replay() {
    for (code, class) in [
        ("no_grant", "permanent"),
        ("reauth_needed", "auth_required"),
    ] {
        let fixture = fixture(Reply::VaultError { code, class }, 0).await;
        let vault = super::super::Vault::claustrum(fixture.path.clone());
        let error = vault.roster().await.unwrap_err();
        assert_eq!(error.status, hyper::StatusCode::BAD_REQUEST);
        assert_eq!(error.kind, "invalid_request_error");
        assert!(!error.retry);
        assert_eq!(
            fixture.methods.lock().unwrap().as_slice(),
            ["credential.list_scoped"]
        );
        assert_eq!(fixture.opens.load(Ordering::SeqCst), 1);
    }
}
