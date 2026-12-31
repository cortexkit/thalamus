use super::*;
use serde_json::json;

async fn launch_for_wire_test(
    root: &std::path::Path,
    observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>) + Send + 'static,
) -> (
    tokio::task::JoinHandle<Result<(), Error>>,
    TcpStream,
    tokio::task::JoinHandle<()>,
) {
    launch_with_daemon_ops(root, observe, &[]).await
}

pub(super) async fn launch_with_daemon_ops(
    root: &std::path::Path,
    observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>) + Send + 'static,
    ops: &[&str],
) -> (
    tokio::task::JoinHandle<Result<(), Error>>,
    TcpStream,
    tokio::task::JoinHandle<()>,
) {
    launch_with_daemon_caps(root, observe, ops, &[]).await
}

pub(super) async fn launch_with_daemon_caps(
    root: &std::path::Path,
    observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>) + Send + 'static,
    ops: &[&str],
    capabilities: &[&str],
) -> (
    tokio::task::JoinHandle<Result<(), Error>>,
    TcpStream,
    tokio::task::JoinHandle<()>,
) {
    launch_with_daemon_sdk(root, observe, ops, capabilities, None).await
}

pub(super) async fn launch_with_daemon_sdk(
    root: &std::path::Path,
    observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>) + Send + 'static,
    ops: &[&str],
    capabilities: &[&str],
    extension: Option<crate::module_secrets::test_daemon::Extension>,
) -> (
    tokio::task::JoinHandle<Result<(), Error>>,
    TcpStream,
    tokio::task::JoinHandle<()>,
) {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    use subc_transport::connection_file::{ConnectionInfo, Endpoint};
    use tokio::net::TcpListener;

    assert!(std::env::var_os("THALAMUS_HARNESS_CONFIG").is_none());
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let connection_path = root.join("connection.json");
    let key = vec![7; 32];
    let daemon_id = [9; 16];
    // SDK consumers require a supported daemon version before they open routes.
    let version = "0.49.3";
    connection_file::write_atomic(
        &connection_path,
        &ConnectionInfo {
            schema: 1,
            wire_version: Some(2),
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: version.into(),
        },
    )
    .unwrap();
    // This fixture models an unregistered start over its private TCP connection.
    let task = tokio::spawn(run_inner(
        connection_path,
        root.join("user.jsonc"),
        observe,
        None,
        tokio::time::Instant::now(),
    ));
    let (mut control, _) = listener.accept().await.unwrap();
    subc_transport::authenticate_server(
        &mut control,
        &key,
        &daemon_id,
        version,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let hello = read_frame(&mut control).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let ack = ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: ops.iter().map(|op| (*op).to_owned()).collect(),
        subc_capabilities: capabilities.iter().map(|name| (*name).to_owned()).collect(),
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: crate::MODULE_ID.into(),
                storage_namespace: crate::MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: root.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    write_frame(
        &mut control,
        &Frame::build(
            FrameType::HelloAck,
            flags(),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let sdk = tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        let vault = crate::module_secrets::test_daemon::State::default();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    clients.spawn(crate::module_secrets::test_daemon::serve_with(accepted.unwrap().0,
                        key.clone(), daemon_id, version.into(), vault.clone(), extension.clone()));
                }
                _ = clients.join_next(), if !clients.is_empty() => {},
            }
        }
    });
    (task, control, sdk)
}

async fn startup_error_records_a_clean_stop(inject: &str, expected: &str) {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("user.jsonc"), "{}").unwrap();
    // Inject only after the runner has opened and applied its startup migrations.
    let store = root.path().join("store.db");
    let inject = inject.to_owned();
    let (module, _control, sdk) = launch_for_wire_test(root.path(), move |_, _| {
        rusqlite::Connection::open(store)
            .unwrap()
            .execute_batch(&inject)
            .unwrap();
    })
    .await;
    let stopped = tokio::time::timeout(Duration::from_secs(60), module).await;
    sdk.abort();
    let error = stopped
        .expect("failed startup kept the module running")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains(expected), "{error}");
    let sidecar: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.path().join("store.high-water")).unwrap())
            .unwrap();
    assert_eq!(sidecar["state"], "closed", "startup skipped the clean stop");
}

#[tokio::test]
async fn a_stream_service_start_error_runs_the_orderly_stop() {
    startup_error_records_a_clean_stop(
        "UPDATE cortexkit_schema_version SET version = version + 1 WHERE namespace = 'thalamus'",
        "store chain thalamus is at version 2; this build knows up to 1",
    )
    .await;
}

#[tokio::test]
async fn a_restart_sweep_error_runs_the_orderly_stop() {
    startup_error_records_a_clean_stop("DROP TABLE harness_delivery", "harness_delivery").await;
}

#[cfg(any(unix, windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_reaches_ready_while_the_tombstone_prune_is_blocked() {
    let root = crate::tests::module_data_dir();
    // A Pi endpoint runs HeadTools::resume during startup, without launching a head.
    std::fs::write(root.path().join("config.json"), br#"{"format":2,"pi":{}}"#).unwrap();
    std::fs::write(
        root.path().join("user.jsonc"),
        br#"{"pi":{"enabled":true}}"#,
    )
    .unwrap();
    let (observe, serving) = tokio::sync::oneshot::channel();
    let (entered, pruning) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let (module, control, sdk) = launch_for_wire_test(root.path(), move |runner, serving| {
        runner.store.before_tombstone_prune_for_test(move || {
            let _ = entered.send(());
            // Dropping the sender also releases a synchronous prune if the test fails.
            let _ = blocked.recv();
        });
        assert!(observe.send(serving.subscribe()).is_ok());
    })
    .await;
    let mut serving = tokio::time::timeout(Duration::from_secs(60), serving)
        .await
        .expect("the module did not open its runner")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), pruning)
        .await
        .expect("the module did not start its tombstone prune")
        .unwrap();
    let ready = tokio::time::timeout(
        Duration::from_secs(60),
        serving.wait_for(|state| matches!(state, Serving::Ready { .. })),
    )
    .await
    .is_ok_and(|result| result.is_ok());
    drop(release);
    drop(control);
    let stopped = tokio::time::timeout(Duration::from_secs(60), module).await;
    sdk.abort();
    assert!(
        ready,
        "startup did not reach ready while the tombstone prune was blocked"
    );
    stopped.expect("the module did not stop").unwrap().unwrap();
}

/// A start removes what a stopped program install left, and lets no time limit erase a
/// chat before it has seen the computer's date for an hour.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_cleans_up_installs_and_distrusts_the_date_at_first() {
    let root = crate::tests::module_data_dir();
    std::fs::write(
        root.path().join("user.jsonc"),
        br#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    )
    .unwrap();
    let harnesses = root.path().join("harnesses");
    let leftover = harnesses
        .join("claude-code")
        .join(format!(".install-{}", uuid::Uuid::new_v4()));
    for folder in [&harnesses, leftover.parent().unwrap(), &leftover] {
        crate::private_fs::create_dir(folder).unwrap();
    }
    let (observe, expiry) = tokio::sync::oneshot::channel();
    let (module, control, sdk) = launch_for_wire_test(root.path(), move |runner, _| {
        let long_past = crate::runner::retention::Deadline::after(1, 1);
        let _ = observe.send(runner.expiry_for("chat", "lineage", Some(long_past)));
    })
    .await;
    let expiry = tokio::time::timeout(Duration::from_secs(60), expiry)
        .await
        .expect("the module did not open its runner")
        .unwrap();
    assert_eq!(expiry, None);
    tokio::time::timeout(Duration::from_secs(60), async {
        while leftover.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start kept a stopped install's files");
    drop(control);
    tokio::time::timeout(Duration::from_secs(60), module)
        .await
        .expect("the module did not stop")
        .unwrap()
        .unwrap();
    sdk.abort();
}

async fn carry_containment_start(enabled: bool, expected_message: &str) {
    // The shared capture observes this thread; keep startup on the test's current-thread runtime.
    let (lines, _capture) = crate::logging::tests::Lines::of(&[
        "a restart keeps this module's hosts",
        "a restart stops this module's hosts",
    ]);
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("user.jsonc"),
        serde_json::to_vec(&json!({"carry_containment": enabled})).unwrap(),
    )
    .unwrap();
    let (mut task, mut control, sdk) = launch_for_wire_test(root.path(), |_, _| {}).await;
    loop {
        let request = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            1,
            serde_json::to_vec(&json!({"op": "health.check"})).unwrap(),
        )
        .unwrap();
        write_frame(&mut control, &request).await.unwrap();
        let response = tokio::select! {
            ended = &mut task => panic!("module startup ended before its runner: {ended:?}"),
            frame = read_frame(&mut control) => frame.unwrap().unwrap(),
        };
        let response: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        if response["metrics"].get("placement_live_runs").is_some() {
            assert_eq!(response["metrics"]["carry_containment"], json!(enabled));
            assert_eq!(
                response["metrics"]["components"]["agent_streams"]["ready"],
                true
            );
            break;
        }
    }
    drop(control);
    task.await.unwrap().unwrap();
    sdk.abort();
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "lifecycle");
    assert_eq!(logged[0].message, expected_message);
    assert_eq!(
        logged[0].fields,
        crate::logging::tests::fields(&[("carry_containment", &enabled.to_string())])
    );
    println!(
        "{} carry_containment={}",
        logged[0].message, logged[0].fields["carry_containment"]
    );
}

#[tokio::test]
async fn carry_containment_true_is_logged_once_at_start() {
    tokio::time::timeout(
        Duration::from_secs(60),
        carry_containment_start(true, "a restart keeps this module's hosts"),
    )
    .await
    .expect("module startup did not finish");
}

#[tokio::test]
async fn carry_containment_false_is_logged_once_at_start() {
    tokio::time::timeout(
        Duration::from_secs(60),
        carry_containment_start(false, "a restart stops this module's hosts"),
    )
    .await
    .expect("module startup did not finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bind_and_ping_answer_while_compatibility_digest_work_is_blocked() {
    let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    struct Release(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
    impl Drop for Release {
        fn drop(&mut self) {
            *self.0 .0.lock().unwrap() = true;
            self.0 .1.notify_all();
        }
    }
    // Release even on assertion failure, so a synchronous-hashing regression cannot hang.
    let release = Release(gate.clone());
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (mut client, mut server) = tokio::io::duplex(8192);
    let (tx, mut rx) = mpsc::channel(8);
    let (_serving, watched) = tokio::sync::watch::channel(Serving::Starting);
    let finished = completed.clone();
    let task = tokio::spawn(async move {
        let health = Arc::new(Health::default());
        let drain = crate::drain::Drain::default();
        let hashing = blocking_compat(move || {
            entered.send(()).unwrap();
            let (lock, wake) = &*gate;
            let _released = wake
                .wait_while(lock.lock().unwrap(), |open| !*open)
                .unwrap();
            finished.store(true, std::sync::atomic::Ordering::SeqCst);
            crate::holder_launch::compat::Compat::this_build()
        });
        // As at startup, both futures are polled by the same task.
        let (served, prepared) = tokio::join!(
            serve_from(&mut server, &tx, health, watched, &drain, None, None),
            hashing,
        );
        served.unwrap();
        prepared.unwrap();
    });
    waiting.await.unwrap();
    let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
        "principal":{"kind":"unverified"},"identity":{"harness":"desktop","session":""},
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
    let frame = Frame::build(
        FrameType::Request,
        flags(),
        0,
        0,
        1,
        serde_json::to_vec(&bind).unwrap(),
    )
    .unwrap();
    write_frame(&mut client, &frame).await.unwrap();
    let ack = tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("route.bind waited for blocked compatibility digest work")
        .unwrap();
    assert_eq!(
        (ack.header.ty, ack.header.channel, ack.header.corr),
        (FrameType::Response, 0, 1)
    );
    assert!(matches!(
        serde_json::from_slice::<subc_protocol::session::ModuleControlResponse>(&ack.body).unwrap(),
        subc_protocol::session::ModuleControlResponse::RouteBindAck {}
    ));
    let ping = Frame::build(FrameType::Ping, flags(), 0, 0, 2, vec![]).unwrap();
    write_frame(&mut client, &ping).await.unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("ping waited for blocked compatibility digest work")
        .unwrap();
    assert_eq!(
        (pong.header.ty, pong.header.channel, pong.header.corr),
        (FrameType::Pong, 0, 2)
    );
    assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
    drop(release);
    drop(client);
    task.await.unwrap();
    assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn removed_runner_sign_in_is_an_unknown_management_op_for_every_caller() {
    let manifest = serde_json::to_value(manifest(None)).unwrap();
    assert!(!manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!(subc_protocol::peer::OPERATOR_APP_CAPABILITY)));
    assert!(!manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .any(|role| role["operations"].as_array().is_some_and(|ops| ops
            .iter()
            .any(|op| op["name"] == "connectors.runner_sign_in"))));
    let (mut client, mut server) = tokio::io::duplex(8192);
    let (tx, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(async move {
        serve_with_runner(&mut server, &tx, Arc::new(Health::default()), None, None).await
    });
    for (principal, harness, operator_app) in [
        (
            json!({"kind":"unverified"}),
            "desktop",
            json!({"app":"example-desktop","pid":42}),
        ),
        (json!({"kind":"direct"}), "desktop", json!(null)),
        (
            json!({"kind":"reserved","module_id":"callosum"}),
            "fed-phone:123",
            json!(null),
        ),
        (
            json!({"kind":"reserved","module_id":"cingulate"}),
            "desktop",
            json!(null),
        ),
    ] {
        let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
            "principal":principal,"identity":{"harness":harness,"session":""},
            "operator_app":operator_app,
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            1,
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap();
        write_frame(&mut client, &frame).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
        let mut replies = Vec::new();
        for method in ["connectors.runner_sign_in", "unknown.management_op"] {
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                7,
                1,
                2,
                serde_json::to_vec(&json!({"method":method})).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(60), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reply.header.ty, FrameType::Error);
            replies.push(serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap());
        }
        assert_eq!(replies[0], replies[1]);
        assert_eq!(replies[0]["code"], "invalid_request");
        assert_eq!(replies[0]["message"], "unknown management method");
    }
    drop(client);
    task.await.unwrap().unwrap();
}

/// A route without a scope may do more than a scoped one, so a scope that can't be read
/// refuses the bind. A member that a newer service adds to a scope doesn't.
#[tokio::test]
async fn a_bind_whose_scope_cannot_be_read_is_refused() {
    let health = Arc::new(Health::default());
    let scope = json!({"owner": {"kind": "reserved", "module_id": "prefrontal-core"},
        "ref": "scope-1", "scope_epoch": 1, "kind": "head", "owner_authorized": false});
    let mut newer = scope.clone();
    newer["added_later"] = json!({"any": "thing"});
    let mut unknown = scope.clone();
    unknown["kind"] = json!("added-later");
    for (scope, bound) in [
        (json!(null), true),
        (scope, true),
        (newer, true),
        (unknown, false),
        (json!("scope-1"), false),
    ] {
        let bind = json!({"op": "route.bind", "route_channel": 7, "epoch": 1, "scope": scope,
            "principal": {"kind": "direct"}, "identity": {"harness": "desktop", "session": ""},
            "target": {"kind": "management_surface", "module_id": crate::MODULE_ID}});
        let body = serde_json::to_vec(&bind).unwrap();
        let frame = Frame::build(FrameType::Request, flags(), 0, 0, 1, body).unwrap();
        assert_eq!(control(&frame, &health).await.is_ok(), bound, "{bind}");
    }
}

async fn import_wire_frame(
    client: &mut tokio::io::DuplexStream,
    replies: &mut mpsc::Receiver<Frame>,
    channel: u16,
    body: &serde_json::Value,
) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        flags(),
        channel,
        u32::from(channel != 0),
        1,
        serde_json::to_vec(body).unwrap(),
    )
    .unwrap();
    write_frame(client, &frame).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), replies.recv())
        .await
        .expect("import request did not answer")
        .unwrap()
}

async fn import_wire_bind(
    client: &mut tokio::io::DuplexStream,
    replies: &mut mpsc::Receiver<Frame>,
    principal: serde_json::Value,
    session: &str,
) {
    let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
        "principal":principal,"identity":{"harness":"pi","session":session},
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
    assert_eq!(
        import_wire_frame(client, replies, 0, &bind).await.header.ty,
        FrameType::Response
    );
}

async fn import_wire_refusal(
    client: &mut tokio::io::DuplexStream,
    replies: &mut mpsc::Receiver<Frame>,
    method: &str,
    params: serde_json::Value,
    expected: &str,
) -> serde_json::Value {
    let response = import_wire_frame(
        client,
        replies,
        7,
        &json!({"method":method,"params":params}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Error, "{method}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["code"], expected, "{method}: {body}");
    body
}

async fn import_wire_list(
    client: &mut tokio::io::DuplexStream,
    replies: &mut mpsc::Receiver<Frame>,
    params: serde_json::Value,
) {
    let response = import_wire_frame(
        client,
        replies,
        7,
        &json!({"method":"import.list_sources","params":params}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Response);
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert!(body["result"]["source"]["state"].is_string(), "{body}");
    assert!(body["result"]["sessions"].is_array(), "{body}");
}

#[tokio::test]
async fn import_wire_routes_listing_and_enforces_caller_admission() {
    let f = crate::runner::stand_in::fixture_for(crate::pi_head::HARNESS);
    let (mut client, mut server) = tokio::io::duplex(8192);
    let (tx, mut replies) = mpsc::channel(8);
    let runner = f.runner.clone();
    let task = tokio::spawn(async move {
        serve_with_runner(
            &mut server,
            &tx,
            Arc::new(Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    let prefrontal = json!({"kind":"reserved","module_id":"prefrontal"});
    let mc = json!({"kind":"reserved","module_id":"magic-context"});
    for (principal, can_list, can_install, can_page) in [
        (prefrontal, false, true, false),
        (
            json!({"kind":"reserved","module_id":"prefrontal-core"}),
            false,
            true,
            false,
        ),
        (mc.clone(), true, false, true),
        (json!({"kind":"direct"}), true, false, false),
        (json!({"kind":"unverified"}), false, false, false),
        (
            json!({"kind":"reserved","module_id":"other"}),
            false,
            false,
            false,
        ),
    ] {
        import_wire_bind(&mut client, &mut replies, principal, "").await;
        let params = json!({"harness":"pi","limit":1});
        if can_list {
            import_wire_list(&mut client, &mut replies, params).await;
        } else {
            import_wire_refusal(
                &mut client,
                &mut replies,
                "import.list_sources",
                params,
                "caller_forbidden",
            )
            .await;
        }
        for (method, params, allowed) in [
            (
                "import.prepare",
                json!({"request_key":"k","import_id":"run","source":{"harness":"pi","session":"id"},"tag_floor":0}),
                can_install,
            ),
            (
                "import.discard",
                json!({"prepare_id":format!("prep_{}", "a".repeat(64))}),
                can_install,
            ),
            (
                "import.install",
                json!({"request_key":"k","import_id":"run","source":{"harness":"pi","session":"id"},"tag_floor":0}),
                can_install,
            ),
            (
                "import.install_view",
                json!({"request_key":"k","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
                can_install,
            ),
        ] {
            let expected = if allowed && method == "import.install_view" {
                "not_installed"
            } else if allowed {
                "unavailable"
            } else {
                "caller_forbidden"
            };
            import_wire_refusal(&mut client, &mut replies, method, params, expected).await;
        }
        let expected = if can_page {
            "transient"
        } else {
            "compaction_not_permitted"
        };
        let body = import_wire_refusal(
            &mut client,
            &mut replies,
            "harness_move.list_page",
            json!({"list_id":"imp_list","offset":0,"limit":100}),
            expected,
        )
        .await;
        if !can_page {
            assert_eq!(body["detail"]["reason"], "provider_mismatch");
        }
    }
    import_wire_bind(&mut client, &mut replies, mc.clone(), "").await;
    import_wire_refusal(
        &mut client,
        &mut replies,
        "harness_move.list_page",
        json!({"list_id":"move_list","offset":0,"limit":100}),
        "transient",
    )
    .await;
    import_wire_bind(&mut client, &mut replies, mc, "ses_bound").await;
    import_wire_refusal(
        &mut client,
        &mut replies,
        "harness_move.list_page",
        json!({"list_id":"imp_list","offset":0,"limit":100}),
        "list_gone",
    )
    .await;
    drop(client);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn import_wire_validates_before_looking_up_used_request_keys() {
    let f = crate::runner::stand_in::fixture_for(crate::pi_head::HARNESS);
    f.store.with_conn_fenced(|tx| tx.execute_batch(
        "INSERT INTO thalamus_import_claim
         (harness, session, request_key, request_digest, session_ref_new, phase)
         VALUES ('pi', 'old', 'claimed', 'other-digest', 'ref', 'claimed');
         INSERT INTO thalamus_import_receipt VALUES ('import.install_view', 'landed', 'other-digest', '{}');
         INSERT INTO thalamus_import_preparation
         (prepare_id, request_key, request_digest, import_id, harness, session, tag_floor, state)
         VALUES ('prep_old', 'prepared', 'other-digest', 'run', 'pi', 'old', 0, 'preparing');",
    )).unwrap();
    let (mut client, mut server) = tokio::io::duplex(8192);
    let (tx, mut replies) = mpsc::channel(8);
    let runner = f.runner.clone();
    let task = tokio::spawn(async move {
        serve_with_runner(
            &mut server,
            &tx,
            Arc::new(Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    import_wire_bind(
        &mut client,
        &mut replies,
        json!({"kind":"reserved","module_id":"prefrontal"}),
        "",
    )
    .await;
    for (op, params, extra) in [
        (
            "import.prepare",
            json!({"request_key":"prepared","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
            "params",
        ),
        (
            "import.install",
            json!({"request_key":"claimed","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
            "source",
        ),
        (
            "import.install_view",
            json!({"request_key":"landed","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
            "params",
        ),
    ] {
        let mut malformed = params.clone();
        if extra == "source" {
            malformed["source"]["path"] = json!("/not/accepted");
        } else {
            malformed["unexpected"] = json!(true);
        }
        import_wire_refusal(&mut client, &mut replies, op, malformed, "invalid_params").await;
        import_wire_refusal(
            &mut client,
            &mut replies,
            op,
            params,
            "request_key_conflict",
        )
        .await;
    }
    for (op, params) in [
        (
            "import.install",
            json!({"request_key":"landed","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
        ),
        (
            "import.install_view",
            json!({"request_key":"claimed","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
        ),
    ] {
        let expected = if op == "import.install_view" {
            "not_installed"
        } else {
            "unavailable"
        };
        import_wire_refusal(&mut client, &mut replies, op, params, expected).await;
    }
    import_wire_bind(&mut client, &mut replies, json!({"kind":"direct"}), "").await;
    for params in [
        json!({"harness":"pi","after":"bad!"}),
        json!({"harness":"pi","after":"bnVsbA"}),
        json!({"harness":"pi","limit":0}),
        json!({"harness":"pi","limit":501}),
        json!({"harness":"pi","request_key":"never-stored"}),
    ] {
        import_wire_refusal(
            &mut client,
            &mut replies,
            "import.list_sources",
            params,
            "invalid_params",
        )
        .await;
    }
    import_wire_list(
        &mut client,
        &mut replies,
        json!({"harness":"pi","limit":500,"after":"WzEsImlkIl0"}),
    )
    .await;
    let counts = f.store.with_read(|conn| conn.query_row(
        "SELECT (SELECT COUNT(*) FROM thalamus_import_claim), (SELECT COUNT(*) FROM thalamus_import_receipt)",
        [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
    )).unwrap();
    assert_eq!(counts, (1, 1));
    drop(client);
    task.await.unwrap().unwrap();
}

/// Every op a host's list declares reaches the runner through the frame loop. The
/// loop recognizes runner ops by name before it looks at the route's harness, so an op
/// declared for a host and missing from that recognition is offered by `role.describe`
/// and then answered "unknown management method", which a caller can't tell from a
/// runner that is down. With no runner behind the loop, a recognized op is refused as
/// unavailable (or answered, for the ops the loop serves itself); only an unrecognized
/// one gets the unknown-method reply.
#[tokio::test]
async fn every_op_a_host_declares_is_recognized_by_the_frame_loop() {
    let (mut client, mut server) = tokio::io::duplex(1 << 16);
    let (tx, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(async move {
        serve_with_runner(&mut server, &tx, Arc::new(Health::default()), None, None).await
    });
    let hosts: [(&str, &[&str]); 4] = [
        ("opencode2", crate::runner::OPS_OPENCODE2),
        (crate::pi_head::HARNESS, crate::runner::OPS_PI),
        ("claude-code", crate::runner::OPS_CLAUDE_CODE),
        ("antigravity", crate::runner::OPS_ANTIGRAVITY),
    ];
    for (channel, (harness, ops)) in (7u16..).zip(hosts) {
        assert!(!ops.is_empty(), "{harness}");
        let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":{"kind":"reserved","module_id":"prefrontal-core"},
            "identity":{"harness":harness,"session":"ses_recognized"},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            1,
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap();
        write_frame(&mut client, &frame).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
        for (corr, method) in (2u64..).zip(ops.iter()) {
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                channel,
                1,
                corr,
                serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(60), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let body = serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap();
            assert_ne!(
                body["message"], "unknown management method",
                "{harness} declares {method}, and the frame loop doesn't recognize it"
            );
        }
    }
    drop(client);
    task.await.unwrap().unwrap();
}

/// A call that the frame loop takes for a session's passes over the module's own operations.
#[test]
fn no_operation_of_the_modules_own_is_taken_for_a_sessions() {
    let called = |method: &str| {
        session_call(&serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap())
    };
    assert!(called("session.send") && called("session.entries"));
    for own in [
        "events_get",
        diagnostics_findings::OPERATION,
        crate::agent_streams::RESTORE_OPERATION,
        retention_apply::OPERATION,
        pi_repair::OPERATION,
        chat_import::LIST_SOURCES,
        crate::runner::harness_move::LIST_PAGE,
        // The first view after a change of harness (`harness_move::calls`).
        "session.install_view",
        crate::scenario_copy::OPERATION,
        "harness.status",
    ] {
        assert!(!called(own), "{own}");
    }
    assert!(!session_call(
        br#"{"method":"session.send","method":"events_get"}"#
    ));
}

/// The member names of a RESPONSE body, which must be a JSON object.
fn keys(frame: &Frame) -> Vec<String> {
    serde_json::from_slice::<serde_json::Value>(&frame.body)
        .unwrap()
        .as_object()
        .expect("a role reply body is an object")
        .keys()
        .cloned()
        .collect()
}

#[test]
fn role_replies_and_the_harness_extension_share_one_result_envelope() {
    use cortexkit_role_llm_runner::wire::read_reply;
    let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
    let describe = crate::runner::describe();
    let frame = runner_reply(&request, &describe.to_string()).unwrap();
    assert_eq!(keys(&frame), ["result"]);
    // The contract's reader refuses a bare answer or extra top-level members, so
    // decoding through it proves the body is the one envelope.
    let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
        read_reply(&frame.body).expect("the answer inside the envelope must contain majors");
    assert_eq!(
        decoded.majors[0].version,
        cortexkit_role_llm_runner::PROVIDES
    );
    assert_eq!(
        read_reply::<serde_json::Value>(&frame.body).unwrap(),
        describe
    );
    for text in ["{\"state\":\"active\"}", "\"ack\"", "{\"messages\":[]}"] {
        let response = runner_reply(&request, text).unwrap();
        assert_eq!(response.header.ty, FrameType::Response);
        assert_eq!(response.body, format!("{{\"result\":{text}}}").as_bytes());
        assert_eq!(
            read_reply::<serde_json::Value>(&response.body).unwrap(),
            serde_json::from_str::<serde_json::Value>(text).unwrap()
        );
    }
    let extension = runner_reply(&request, "{\"ok\":true}").unwrap();
    assert_eq!(
        read_reply::<serde_json::Value>(&extension.body).unwrap(),
        json!({"ok":true})
    );
    let refusal = crate::runner::Refusal::invalid("delivery");
    let error = refusal_frame(&request, &refusal).unwrap();
    assert_eq!(error.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&error.body).unwrap(),
        json!({"code":"invalid_params","message":refusal.message,"detail":{"field":"delivery"}})
    );
}

/// A subscription ended because its caller may no longer read the session ends with
/// the refusal a new subscribe would get, so the caller doesn't retry; any other
/// failure ends it with a retryable error.
#[test]
fn a_revoked_subscription_ends_with_its_refusal_not_a_retryable_error() {
    let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
    let revoked: crate::Error = Box::new(crate::runner::subscribe::ReadRevoked(
        crate::runner::Refusal::new("scope_owner_mismatch", "not a reader", None),
    ));
    let (reason, ended) = stream_end_frame(&request, &revoked);
    let ended = ended.unwrap();
    assert_eq!(reason, "read revoked");
    assert_eq!(ended.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&ended.body).unwrap()["code"],
        "scope_owner_mismatch"
    );
    let other: crate::Error = "the store went away".into();
    let (reason, ended) = stream_end_frame(&request, &other);
    assert_eq!(reason, "error");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&ended.unwrap().body).unwrap()["code"],
        "transient"
    );
}

#[test]
fn subscribe_stream_frames_carry_the_bare_event() {
    let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
    let event = json!({"kind":"run_started","seq":3,"run_id":"r1"});
    let frame = stream_frame(&request, event.clone()).unwrap();
    assert_eq!(frame.header.ty, FrameType::StreamData);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap(),
        event
    );
}

/// A build without the `test-support` feature ignores the stand-in variable: with it
/// set to a loopback address, Claude Code's gateway still sends with a subscription,
/// which goes to Anthropic (`Upstream::Subscription`). The
/// vault comes from the shared startup resolver, since this build compiles no
/// other vault: `claude_code::gateway::stand_in` exists only with the feature.
#[cfg(not(feature = "test-support"))]
#[test]
fn a_build_without_test_support_never_redirects_the_claude_code_gateway() {
    std::env::set_var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM", "127.0.0.1:9");
    let ends = claude_code_gateway_ends(Arc::new(
        cortexkit_claustrum_client::UnavailableCredentialResolver,
    ));
    std::env::remove_var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM");
    let (upstream, _vault) = ends.expect("a shipped build's gateway ends never fail");
    assert_eq!(format!("{upstream:?}"), "Subscription");
}

/// A test build takes the stand-in its environment names. One that isn't on loopback is
/// refused, so the gateway doesn't start and no Claude Code session runs. Without the
/// variable the gateway sends with a subscription, which goes to Anthropic
/// (`Upstream::Subscription`), as a shipped build always does.
#[cfg(feature = "test-support")]
#[test]
fn a_test_build_sends_to_the_named_loopback_stand_in_only() {
    use crate::claude_code::gateway::stand_in::UPSTREAM_ENV;
    let resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver> =
        Arc::new(cortexkit_claustrum_client::UnavailableCredentialResolver);
    std::env::set_var(UPSTREAM_ENV, "127.0.0.1:9");
    let taken = claude_code_gateway_ends(resolver.clone());
    std::env::set_var(UPSTREAM_ENV, "10.0.0.7:443");
    let remote = claude_code_gateway_ends(resolver.clone());
    std::env::remove_var(UPSTREAM_ENV);
    let unset = claude_code_gateway_ends(resolver);
    let (upstream, _vault) = taken.expect("a loopback stand-in is taken");
    assert!(
        format!("{upstream:?}").contains("http://127.0.0.1:9"),
        "{upstream:?}"
    );
    let refusal = remote
        .err()
        .expect("a remote stand-in is refused")
        .to_string();
    assert!(refusal.contains("loopback"), "{refusal}");
    let (upstream, _vault) = unset.expect("without the variable the gateway is Anthropic's");
    assert_eq!(format!("{upstream:?}"), "Subscription");
}
