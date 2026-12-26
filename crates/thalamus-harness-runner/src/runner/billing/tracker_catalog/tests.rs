use super::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, read_frame, write_frame, ConnectionInfo,
    Endpoint, SCHEMA_VERSION,
};

#[test]
fn tracker_retention_catalog_absence_does_not_survive_an_upgrade_or_closed_watch() {
    let upgrade = Upgrade::default();
    let (source, catalog) = TrackerCatalog::channel();
    source.send_replace((0, TrackerInstallation::Absent));
    assert!(catalog.absent(&upgrade));
    upgrade.raise();
    assert!(!catalog.absent(&upgrade));
    upgrade.clear();
    assert!(!catalog.absent(&upgrade));
    source.send_replace((upgrade.generation(), TrackerInstallation::Absent));
    assert!(catalog.absent(&upgrade));
    drop(source);
    assert!(!catalog.absent(&upgrade));
}

#[tokio::test]
async fn tracker_retention_catalog_follows_changes_without_polling_and_fails_closed() {
    use TrackerInstallation::{Absent, Installed, Unknown};

    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    subc_transport::connection_file::write_atomic(&path, &info).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = reads.clone();
    let (change, mut changes) = tokio::sync::mpsc::channel::<Value>(1);
    let daemon = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            CATALOG_BUDGET,
        )
        .await
        .unwrap();
        let mut generation = 1;
        let mut modules = json!([]);
        let mut complete = json!(true);
        let mut watch_corr = None;
        loop {
            let (request, request_body): (_, Value) = tokio::select! {
                request = read_frame(&mut peer) => {
                    let Some(request) = request.unwrap() else { break; };
                    if request.header.ty != FrameType::Request { continue; }
                    let body = serde_json::from_slice(&request.body).unwrap();
                    (request, body)
                }
                Some(next) = changes.recv() => {
                    generation += 1;
                    modules = next["modules"].clone();
                    complete = next["complete"].clone();
                    let push = Frame::build(FrameType::StreamData, Flags(0), 0, 0, watch_corr.unwrap(),
                        json!({"op":"catalog.watch", "generation":generation}).to_string().into_bytes()).unwrap();
                    write_frame(&mut peer, &push).await.unwrap();
                    continue;
                }
            };
            let (kind, reply) = match request_body["op"].as_str().unwrap() {
                "server.describe" => (
                    FrameType::Response,
                    json!({"op":"server.describe", "protocol_ver":2,"subc_ops":["catalog.watch","catalog.list"],"capabilities":[],"connected_clients":1}),
                ),
                "catalog.watch" => {
                    watch_corr = Some(request.header.corr);
                    (
                        FrameType::StreamData,
                        json!({"op":"catalog.watch", "generation":generation}),
                    )
                }
                "catalog.list" => {
                    observed.fetch_add(1, Ordering::SeqCst);
                    (
                        FrameType::Response,
                        json!({"op":"catalog.list", "generation":generation, "subc_ops":[],
                            "modules":modules, "catalog_complete":complete}),
                    )
                }
                other => panic!("unexpected catalog request {other}"),
            };
            let response = Frame::build(
                kind,
                Flags(0),
                0,
                0,
                request.header.corr,
                reply.to_string().into_bytes(),
            )
            .unwrap();
            write_frame(&mut peer, &response).await.unwrap();
        }
    });
    let upgrade = Arc::new(Upgrade::default());
    let catalog = TrackerCatalog::start(&tokio::runtime::Handle::current(), path, upgrade.clone());
    let mut listing = catalog.0.clone();
    let mut expect = async |installation| {
        timeout(
            CATALOG_BUDGET,
            listing.wait_for(|state| state.1 == installation),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(catalog.absent(&upgrade), installation == Absent);
    };
    expect(Absent).await;
    for _ in 0..20 {
        assert!(catalog.absent(&upgrade));
    }
    assert_eq!(reads.load(Ordering::SeqCst), 1);

    change
        .send(json!({"complete": true, "modules": [{
            "module_id":"astrocyte", "state":"stopped", "roles":[], "control_ops":[],
            "capabilities":{"provides":[],"requires":[],"must_never_reach":[]}
        }]}))
        .await
        .unwrap();
    expect(Installed).await;
    // The daemon is still adding modules, or is an older one that can't tell.
    for complete in [json!(false), Value::Null] {
        let none = json!({"complete": complete, "modules": []});
        change.send(none).await.unwrap();
        expect(Unknown).await;
        change
            .send(json!({"complete": true, "modules": []}))
            .await
            .unwrap();
        expect(Absent).await;
    }
    change
        .send(json!({"modules": "an unreadable catalog"}))
        .await
        .unwrap();
    expect(Unknown).await;
    daemon.abort();
    let _ = daemon.await;
}
