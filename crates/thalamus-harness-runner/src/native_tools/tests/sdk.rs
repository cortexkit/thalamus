use super::*;
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, ConnectionInfo, Endpoint, SCHEMA_VERSION,
};

pub(crate) async fn opened(
    module: &str,
    bind: Option<&subc_protocol::BindIdentity>,
    scope: &crate::management::SessionScope,
) -> (OpenedRoute, TcpStream, Value, tempfile::TempDir) {
    opened_with(|provider| async move {
        provider
            .open_detailed(module, bind, Some(scope))
            .await
            .unwrap()
    })
    .await
}

/// Capture the route-open request from the real SDK-backed provider and hand
/// the daemon end back to the test so its replies and disconnects remain explicit.
pub async fn opened_with<F>(
    open: impl FnOnce(Arc<dyn Provider>) -> F,
) -> (OpenedRoute, TcpStream, Value, tempfile::TempDir)
where
    F: std::future::Future<Output = OpenedRoute>,
{
    open_with_client(|provider| open(provider)).await
}

pub(super) async fn open_with_client<F>(
    open: impl FnOnce(Arc<SubcProvider>) -> F,
) -> (OpenedRoute, TcpStream, Value, tempfile::TempDir)
where
    F: std::future::Future<Output = OpenedRoute>,
{
    open_mode(false, open).await
}

pub(super) async fn open_mode<F>(
    personal: bool,
    open: impl FnOnce(Arc<SubcProvider>) -> F,
) -> (OpenedRoute, TcpStream, Value, tempfile::TempDir)
where
    F: std::future::Future<Output = OpenedRoute>,
{
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let path = dir.path().join("connection.json");
    std::fs::write(&path, serde_json::to_vec(&info).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let daemon = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let request = loop {
            let request = read_frame(&mut peer).await.unwrap().unwrap();
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if body["op"] != "server.describe" {
                break request;
            }
            let body = json!({"op":"server.describe","protocol_ver":2, "subc_ops":["route.open","catalog.list","catalog.watch"],
                "capabilities":[subc_protocol::scope::FLOW_SCOPES_CAPABILITY,
                    subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY,
                    subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY], "connected_clients":1});
            let response = Frame::build(
                FrameType::Response,
                Flags(0),
                0,
                0,
                request.header.corr,
                body.to_string().into_bytes(),
            )
            .unwrap();
            write_frame(&mut peer, &response).await.unwrap();
        };
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["op"], "route.open");
        let response = Frame::build(
            FrameType::Response,
            Flags(0),
            0,
            0,
            request.header.corr,
            json!({"op":"route.open", "route_channel":7, "route_epoch":1})
                .to_string()
                .into_bytes(),
        )
        .unwrap();
        write_frame(&mut peer, &response).await.unwrap();
        (peer, body)
    };
    let provider = if personal {
        SubcProvider::personal(path, Default::default())
    } else {
        SubcProvider::with_upgrade(path, Default::default())
    };
    let (opened, (peer, body)) = tokio::join!(open(provider), daemon);
    (opened, peer, body, dir)
}

#[tokio::test]
async fn catalog_is_read_once_per_watch_push_not_per_query() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let path = dir.path().join("catalog-connection.json");
    subc_transport::connection_file::write_atomic(&path, &info).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = reads.clone();
    let (change, mut changed) = mpsc::channel(1);
    let daemon = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let mut generation = 1;
        let mut watch_corr = None;
        loop {
            let (request, body) = tokio::select! {
                request = read_frame(&mut peer) => {
                    let Some(request) = request.unwrap() else { break; };
                    if request.header.ty != FrameType::Request { continue; }
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    (request, body)
                }
                Some(()) = changed.recv() => {
                    generation += 1;
                    let push = Frame::build(FrameType::StreamData, Flags(0), 0, 0, watch_corr.unwrap(),
                        json!({"op":"catalog.watch","generation":generation}).to_string().into_bytes()).unwrap();
                    write_frame(&mut peer, &push).await.unwrap();
                    continue;
                }
            };
            let reply = match body["op"].as_str().unwrap() {
                "server.describe" => {
                    json!({"op":"server.describe","protocol_ver":2,"subc_ops":["catalog.watch","catalog.list"],"capabilities":[],"connected_clients":1})
                }
                "catalog.watch" => {
                    watch_corr = Some(request.header.corr);
                    json!({"op":"catalog.watch","generation":generation})
                }
                "catalog.list" => {
                    observed.fetch_add(1, Ordering::SeqCst);
                    let roles = if generation == 1 {
                        json!([])
                    } else {
                        json!([{"role":"tool_provider","tools":[],"identity_scope":[],
                            "concurrency":"serial","emits_push":false,"sub_supervises":false}])
                    };
                    json!({"op":"catalog.list","generation":generation,"subc_ops":[], "modules":[{
                        "module_id":format!("tools-{generation}"), "roles":roles,"control_ops":[],
                        "capabilities":{"provides":["test/v1"],"requires":[],"must_never_reach":[]}
                    }]})
                }
                other => panic!("unexpected catalog request {other}"),
            };
            let ty = if body["op"] == "catalog.watch" {
                FrameType::StreamData
            } else {
                FrameType::Response
            };
            let reply = Frame::build(
                ty,
                Flags(0),
                0,
                0,
                request.header.corr,
                serde_json::to_vec(&reply).unwrap(),
            )
            .unwrap();
            write_frame(&mut peer, &reply).await.unwrap();
        }
    });
    let upgrade: Arc<crate::runner::daemon_upgrade::Upgrade> = Default::default();
    let provider = SubcProvider::with_upgrade(path.clone(), upgrade.clone());
    // Another part of the module that follows the same daemon reads the same copy.
    let other = SubcProvider::with_upgrade(path, upgrade);
    assert_eq!(provider.tool_provider_listed("tools-1"), None);
    for _ in 0..20 {
        assert_eq!(
            other.modules_providing("test/v1").await.unwrap(),
            ["tools-1"]
        );
        assert_eq!(
            provider.modules_providing("test/v1").await.unwrap(),
            ["tools-1"]
        );
        assert_eq!(provider.tool_provider_listed("tools-1"), Some(false));
    }
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "queries polled catalog.list"
    );
    change.send(()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if provider.modules_providing("test/v1").await.unwrap() == ["tools-2"] {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the watch advance never refreshed the catalog");
    assert_eq!(provider.tool_provider_listed("tools-2"), Some(true));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    daemon.abort();
    let _ = daemon.await;
}
