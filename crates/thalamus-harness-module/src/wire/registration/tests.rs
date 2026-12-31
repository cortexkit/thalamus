use super::*;
use serde_json::json;
use subc_protocol::claim::ClaimPurpose;

fn request() -> ClaimMintRequest {
    ClaimMintRequest::new(ClaimPurpose::SelfConnection)
}
fn response(request: &Frame, ty: FrameType, body: serde_json::Value) -> Frame {
    Frame::build(
        ty,
        flags(),
        0,
        0,
        request.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn mint_keeps_serving_control_and_fails_closed_when_the_connection_ends() {
    let (mut daemon, mut module) = tokio::io::duplex(8192);
    let (tx, mut outgoing) = mpsc::channel(QUEUE_CAPACITY);
    let claims = Arc::new(Claims::new(tx.clone()));
    let minter = claims.clone();
    let serving = tokio::spawn(async move {
        let drain = crate::drain::Drain::default();
        let (_state, watched) = tokio::sync::watch::channel(Serving::Unavailable);
        serve_from(
            &mut module,
            &tx,
            Arc::new(Health::default()),
            watched,
            &drain,
            Some(minter),
            None,
        )
        .await
    });
    let minter = claims.clone();
    let mint = tokio::spawn(async move { minter.mint(request()).await });
    let first = outgoing.recv().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&first.body).unwrap()["op"],
        "claim.mint"
    );
    let ping = Frame::build(FrameType::Ping, flags(), 0, 0, 44, vec![]).unwrap();
    write_frame(&mut daemon, &ping).await.unwrap();
    let pong = outgoing.recv().await.unwrap();
    assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 44));
    write_frame(
        &mut daemon,
        &response(
            &first,
            FrameType::Response,
            json!({"op":"claim.mint", "claim":"synthetic-claim", "expires_at_ms":0}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_value(mint.await.unwrap().unwrap()).unwrap()["claim"],
        "synthetic-claim"
    );
    let minter = claims.clone();
    let waiting = tokio::spawn(async move { minter.mint(request()).await });
    outgoing.recv().await.unwrap();
    drop(daemon);
    serving.await.unwrap().unwrap();
    assert!(matches!(
        waiting.await.unwrap(),
        Err(ClaimError::Unavailable)
    ));
    assert!(matches!(
        claims.mint(request()).await,
        Err(ClaimError::Unavailable)
    ));
}

#[tokio::test(start_paused = true)]
async fn rate_limit_retries_are_correlated_and_bounded_by_one_deadline() {
    let (tx, mut outgoing) = mpsc::channel(QUEUE_CAPACITY);
    let claims = Arc::new(Claims::new(tx));
    let minter = claims.clone();
    let mint = tokio::spawn(async move { minter.mint(request()).await });
    let first = outgoing.recv().await.unwrap();
    assert!(claims.receive(&response(&first, FrameType::Error,
        json!({"code":subc_protocol::error_codes::CLAIM_RATE_LIMITED, "message":"wait", "detail":{"retry_after_ms":1}}))));
    let second = tokio::time::timeout(MINT_BUDGET, outgoing.recv())
        .await
        .expect("no rate-limit retry")
        .unwrap();
    assert_ne!(first.header.corr, second.header.corr);
    assert!(claims.receive(&response(&second, FrameType::Error,
        json!({"code":subc_protocol::error_codes::CLAIM_RATE_LIMITED, "message":"wait", "detail":{"retry_after_ms":60000}}))));
    assert!(matches!(mint.await.unwrap(), Err(ClaimError::Timeout)));
    assert!(claims
        .connection
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .pending
        .is_empty());
}

#[tokio::test]
async fn malformed_mint_replies_and_mismatched_correlations_never_issue_a_claim() {
    let (tx, mut outgoing) = mpsc::channel(QUEUE_CAPACITY);
    let claims = Arc::new(Claims::new(tx));
    let minter = claims.clone();
    let mint = tokio::spawn(async move { minter.mint(request()).await });
    let first = outgoing.recv().await.unwrap();
    let mut wrong = response(
        &first,
        FrameType::Response,
        json!({"op":"claim.mint", "claim":"other", "expires_at_ms":0}),
    );
    wrong.header.corr += 1;
    assert!(!claims.receive(&wrong));
    assert!(claims.receive(&response(
        &first,
        FrameType::Response,
        json!({"op":"claim.present", "claim":"not-a-mint"})
    )));
    assert!(matches!(mint.await.unwrap(), Err(ClaimError::Protocol)));
}

#[test]
fn only_a_requested_stop_can_finish_an_adopted_connection_successfully() {
    assert!(connection_result(Ok(()), true, false).is_err());
    assert!(connection_result(Ok(()), true, true).is_ok());
    assert!(connection_result(Ok(()), false, false).is_ok());
    assert!(connection_result(Err("broken".into()), true, true).is_err());
}

#[tokio::test]
async fn hello_ack_must_match_the_registration_version_and_correlation() {
    for (version, corr) in [(PROTOCOL_VERSION + 1, 1), (PROTOCOL_VERSION, 2)] {
        let (mut daemon, mut module) = tokio::io::duplex(8192);
        let registration = tokio::spawn(async move { handshake(&mut module, None).await });
        let hello = read_frame(&mut daemon).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: version,
            subc_ops: vec![],
            subc_capabilities: vec![],
            machine_id: None,
            storage: None,
        };
        let ack = Frame::build(
            FrameType::HelloAck,
            flags(),
            0,
            0,
            corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap();
        write_frame(&mut daemon, &ack).await.unwrap();
        assert!(
            registration.await.unwrap().is_err(),
            "accepted mismatched registration ACK"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_is_ready_before_consumers_and_remains_readable_while_minting() {
    use subc_os::registration_channel::{
        registration_socketpair, ChildDescriptorSlots, DAEMON_PID_ENV, REGISTRATION_FD_ENV,
    };
    use subc_transport::{ConnectionInfo, Endpoint};
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connection = ConnectionInfo {
        schema: 1,
        wire_version: Some(PROTOCOL_VERSION),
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
    connection_file::write_atomic(&path, &connection).unwrap();
    let (owner, channel, registration_env) = registration_socketpair().unwrap();
    owner.set_nonblocking(true).unwrap();
    let mut owner = tokio::net::UnixStream::from_std(owner).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "wire::registration::tests::supervised_start",
            "--ignored",
            "--nocapture",
        ])
        .env("THALAMUS_TEST_REGISTRATION_CONNECTION", &path)
        .env("SUBC_MODULE_ID", crate::MODULE_ID)
        .env(REGISTRATION_FD_ENV, registration_env)
        .env(DAEMON_PID_ENV, std::process::id().to_string())
        .env_remove("SUBC_LAUNCH_NONCE")
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut slots = ChildDescriptorSlots::default();
    slots.channel(channel).unwrap();
    slots.install(&mut child);
    let mut child = child.spawn().unwrap();
    let proof = async {
        // The child is a fresh process of the whole test binary. Alone it says hello
        // in well under a second, but beside the full parallel suite its start can
        // take several. The test proves ordering, not start time, so the waits are wide.
        subc_transport::authenticate_server(
            &mut owner,
            &connection.key,
            &connection.daemon_id,
            &connection.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut owner).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        assert!(
            serde_json::from_slice::<serde_json::Value>(&hello.body).unwrap()["launch_nonce"]
                .is_null()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err(),
            "a consumer connected before registration completed"
        );
        let storage = cortexkit_store_types::StorageDescriptor {
            module_id: crate::MODULE_ID.into(),
            storage_namespace: crate::MODULE_ID.into(),
            isolation: cortexkit_store_types::Isolation::Module,
            backend: cortexkit_store_types::StorageBackend::Sqlite {
                path: root.path().join("store.db").display().to_string(),
            },
        };
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![],
            machine_id: None,
            storage: Some(serde_json::to_value(storage).unwrap()),
        };
        write_frame(
            &mut owner,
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
        let mut consumers = tokio::task::JoinSet::new();
        let mint = loop {
            tokio::select! {
                frame = read_frame(&mut owner) => break frame.unwrap().unwrap(),
                accepted = listener.accept() => {
                    let (mut peer, _) = accepted.unwrap();
                    let connection = connection.clone();
                    consumers.spawn(async move {
                        let _ = subc_transport::authenticate_server(&mut peer, &connection.key, &connection.daemon_id,
                            &connection.daemon_ver, Duration::from_secs(60)).await;
                        let _ = read_frame(&mut peer).await;
                    });
                }
            }
        };
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&mint.body).unwrap()["op"],
            "claim.mint",
            "consumers could not obtain claims after registration"
        );
        write_frame(
            &mut owner,
            &Frame::build(FrameType::Ping, flags(), 0, 0, 77, vec![]).unwrap(),
        )
        .await
        .unwrap();
        let pong = read_frame(&mut owner).await.unwrap().unwrap();
        assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 77));
    };
    let proved = tokio::time::timeout(Duration::from_secs(60), proof).await;
    drop(owner);
    if proved.is_err() {
        let _ = child.kill();
    }
    let output = tokio::task::spawn_blocking(move || child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        proved.is_ok(),
        "registration never became claim-ready: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.status.success(),
        "supervised start failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a module process that registration_is_ready_before_consumers_and_remains_readable_while_minting starts"]
async fn supervised_start() {
    let Some(path) = std::env::var_os("THALAMUS_TEST_REGISTRATION_CONNECTION") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    assert!(
        crate::wire::run(path.into(), dir.path().join("user.jsonc"))
            .await
            .is_err(),
        "unrequested registration loss must fail after the shutdown drain"
    );
}
