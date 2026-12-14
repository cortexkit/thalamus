use super::*;
use serde_json::{json, Value};
use subc_protocol::config::{ConfigChanged, ConfigReviewReply, ConfigReviewRequest};

fn view(status: ConfigStatus, generation: u64, carry: bool) -> ConfigView {
    let settings = settings::Settings {
        carry_containment: carry,
        ..Default::default()
    };
    ConfigView::new(
        generation,
        serde_json::to_value(settings).unwrap(),
        Default::default(),
        vec![],
        status,
    )
}

#[test]
fn config_gate_pending_is_selected_before_active_and_nacked_on_refusal() {
    let active = view(ConfigStatus::Active, 4, true);
    let mut pending = view(ConfigStatus::Pending, 5, false);
    pending.attempt = Some(11);
    let chosen = select(ConfigGetReply::new(
        Some(active.clone()),
        Some(pending.clone()),
    ));
    assert!(!chosen.settings.unwrap().carry_containment);
    assert_eq!(
        chosen.report.unwrap(),
        ConfigAppliedRequest::new(5, 11, ConfigApplyResult::Ack, vec![])
    );

    pending.effective["pi"]["env"] = json!({"NODE_OPTIONS": "not safe"});
    let chosen = select(ConfigGetReply::new(Some(active), Some(pending)));
    assert!(chosen.settings.unwrap().carry_containment);
    let report = chosen.report.unwrap();
    assert_eq!(
        (report.generation, report.attempt, report.result),
        (5, 11, ConfigApplyResult::Nack)
    );
    assert!(report.reasons[0].contains("/pi/env/NODE_OPTIONS"));
}

#[test]
fn config_gate_approved_fallbacks_and_unstamped_views_never_read_files() {
    for (status, generation) in [
        (ConfigStatus::Unstamped, 0),
        (ConfigStatus::Failed, 4),
        (ConfigStatus::Gated, 4),
    ] {
        let unstamped = status == ConfigStatus::Unstamped;
        let chosen = select(ConfigGetReply::new(
            Some(view(status, generation, false)),
            None,
        ));
        assert!(!chosen.settings.unwrap().carry_containment);
        assert!(chosen.report.is_none());
        assert_eq!(chosen.unstamped, unstamped);
    }
    for view in [
        None,
        Some(ConfigView::new(
            1,
            json!({}),
            Default::default(),
            vec![],
            ConfigStatus::Gated,
        )),
        Some(view(ConfigStatus::Unknown("future".into()), 4, false)),
    ] {
        let chosen = select(ConfigGetReply::new(view, None));
        assert!(chosen.settings.is_none());
        assert!(chosen.report.is_none());
        assert!(!chosen.unstamped, "a stamped computer runs the defaults");
    }
    // An unstamped view the module can't use leaves the person's file as the authority.
    let chosen = select(ConfigGetReply::new(
        Some(view(ConfigStatus::Unstamped, 3, false)),
        None,
    ));
    assert!(chosen.settings.is_none());
    assert!(chosen.unstamped);
}

async fn send_body(
    stream: &mut (impl AsyncWrite + Unpin),
    ty: FrameType,
    corr: u64,
    body: &impl Serialize,
) {
    write_frame(
        stream,
        &Frame::build(ty, flags(), 0, 0, corr, serde_json::to_vec(body).unwrap()).unwrap(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn config_gate_schema_and_review_are_served_on_the_control_channel() {
    let output =
        std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_SURFACES").map(std::path::PathBuf::from);
    let (mut daemon, mut module) = tokio::io::duplex(128 * 1024);
    let (tx, mut rx) = mpsc::channel(4);
    let serve =
        tokio::spawn(async move { serve(&mut module, &tx, Arc::new(Health::default())).await });
    send_body(
        &mut daemon,
        FrameType::Request,
        8,
        &json!({"op": SCHEMA_OP}),
    )
    .await;
    let answer = rx.recv().await.unwrap();
    assert_eq!(answer.header.corr, 8);
    if let Some(output) = &output {
        std::fs::write(output.join("settings-schema.json"), &answer.body).unwrap();
    }
    let answer: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(answer["op"], SCHEMA_OP);
    assert_eq!(
        answer["schema_digest"],
        "sha256:ba86b8654186461ad1eae3cdceaa3d587573f124adb667441483c95c9be31896"
    );
    assert_eq!(
        answer["schema"],
        declaration(&crate::tests::absolute_path("/user/settings.jsonc"))
            .unwrap()
            .schema
    );

    send_body(
        &mut daemon,
        FrameType::Request,
        9,
        &ConfigReviewRequest::new(0, vec![], None),
    )
    .await;
    let answer = rx.recv().await.unwrap();
    assert_eq!(answer.header.corr, 9);
    if let Some(output) = &output {
        std::fs::write(output.join("settings-review-default.json"), &answer.body).unwrap();
    }
    let answer: ConfigReviewReply = serde_json::from_slice(&answer.body).unwrap();
    assert!(answer.refusals.is_empty());
    assert!(answer
        .fields
        .iter()
        .any(|f| f.path == "/carry_containment"
            && f.new == subc_config::RecordedValue::new(json!(true))));

    send_body(
        &mut daemon,
        FrameType::Push,
        10,
        &ConfigChanged::new(80, vec!["/pi/enabled".into()]),
    )
    .await;
    send_body(
        &mut daemon,
        FrameType::Request,
        11,
        &json!({"op":"health.check"}),
    )
    .await;
    assert_eq!(
        rx.recv().await.unwrap().header.corr,
        11,
        "the hint sends no reply or request"
    );
    drop(daemon);
    serve.await.unwrap().unwrap();
}

struct Daemon {
    root: tempfile::TempDir,
    listener: tokio::net::TcpListener,
    control: TcpStream,
    child: tokio::task::JoinHandle<Result<(), Error>>,
}

const KEY: [u8; 32] = [7; 32];
const DAEMON_ID: [u8; 16] = [9; 16];
const DAEMON_VERSION: &str = "0.50.18";

impl Daemon {
    async fn start() -> Self {
        use cortexkit_store_types::{Isolation, StorageBackend};
        use subc_transport::connection_file::{ConnectionInfo, Endpoint};
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("connection.json");
        let user = root.path().join("user.jsonc");
        std::fs::write(&user, r#"{"carry_containment":true,"pi":{"enabled":true}}"#).unwrap();
        #[cfg(unix)]
        let deployment = r#"{"format":2,"pi":{}}"#;
        #[cfg(windows)]
        let deployment = r#"{"format":2}"#;
        std::fs::write(root.path().join("config.json"), deployment).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        connection_file::write_atomic(
            &path,
            &ConnectionInfo {
                schema: 1,
                wire_version: Some(PROTOCOL_VERSION),
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port: listener.local_addr().unwrap().port(),
                }],
                key: KEY.into(),
                daemon_id: DAEMON_ID,
                pid: std::process::id(),
                daemon_ver: DAEMON_VERSION.into(),
            },
        )
        .unwrap();
        let child = tokio::spawn(run_inner(
            path,
            user.clone(),
            |_, _| {},
            None,
            tokio::time::Instant::now(),
        ));
        let (mut control, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut control,
            &KEY,
            &DAEMON_ID,
            DAEMON_VERSION,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut control).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body: ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
        let mut capabilities = vec![
            "drain-daemon-shutdown/v1".to_owned(),
            "drain-daemon-shutdown/v2".to_owned(),
        ];
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            capabilities.push("live-upgrade/v1".to_owned());
        }
        assert_eq!(body.module_capabilities, Some(capabilities));
        send_body(
            &mut control,
            FrameType::HelloAck,
            hello.header.corr,
            &ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: vec![CONFIG_GATE_CAPABILITY.into()],
                machine_id: None,
                storage: Some(
                    serde_json::to_value(StorageDescriptor {
                        module_id: MODULE_ID.into(),
                        storage_namespace: MODULE_ID.into(),
                        isolation: Isolation::Module,
                        backend: StorageBackend::Sqlite {
                            path: root.path().join("store.db").display().to_string(),
                        },
                    })
                    .unwrap(),
                ),
            },
        )
        .await;
        let declared = read_frame(&mut control).await.unwrap().unwrap();
        let declaration: ConfigDeclareRequest = serde_json::from_slice(&declared.body).unwrap();
        assert_eq!(Path::new(&declaration.user_file), user);
        assert_eq!(declaration.schema, settings::schema());
        assert!(declaration.project_dirs.is_empty());
        send_body(
            &mut control,
            FrameType::Response,
            declared.header.corr,
            &ConfigDeclareReply::new(),
        )
        .await;
        Self {
            root,
            listener,
            control,
            child,
        }
    }

    async fn get(&mut self) -> u64 {
        let frame = read_frame(&mut self.control).await.unwrap().unwrap();
        assert_eq!(frame.header.ty, FrameType::Request);
        assert_eq!(
            serde_json::from_slice::<ConfigGetRequest>(&frame.body).unwrap(),
            ConfigGetRequest::new()
        );
        frame.header.corr
    }

    async fn stop(self) {
        drop(self.control);
        self.child.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn config_gate_no_approved_config_runs_the_built_in_defaults_and_shows_degraded() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut daemon = Daemon::start().await;
        // The gate never reads the person's file, so this non-default value must not
        // reach the start.
        std::fs::write(
            daemon.root.path().join("user.jsonc"),
            r#"{"carry_containment":false}"#,
        )
        .unwrap();
        let corr = daemon.get().await;
        send_body(
            &mut daemon.control,
            FrameType::Error,
            corr,
            &ErrorBody::new("config_gated", "not stamped for this module"),
        )
        .await;
        let vault = crate::module_secrets::test_daemon::State::default();
        let mut consumers = tokio::task::JoinSet::new();
        let mut corr = 42;
        let health = loop {
            send_body(
                &mut daemon.control,
                FrameType::Request,
                corr,
                &json!({"op":"health.check"}),
            )
            .await;
            // Every frame the module sends here answers a health check: a defaults start
            // has no approved generation to report with `config.applied`.
            let frame = loop {
                tokio::select! {
                    frame = read_frame(&mut daemon.control) => break frame.unwrap().unwrap(),
                    consumer = daemon.listener.accept() => {
                        consumers.spawn(crate::module_secrets::test_daemon::serve(consumer.unwrap().0, KEY.into(), DAEMON_ID, DAEMON_VERSION.into(), vault.clone()));
                    }
                }
            };
            assert_eq!(frame.header.corr, corr);
            let health: Value = serde_json::from_slice(&frame.body).unwrap();
            if health["metrics"]["components"]["agent_streams"]["ready"] == true {
                break health;
            }
            corr += 1;
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        let metrics = &health["metrics"];
        assert_eq!(
            health["summary"],
            "Settings aren't approved; the runner is using defaults"
        );
        assert_eq!(metrics["components"]["settings"]["ready"], false);
        assert!(metrics["reason"]
            .as_str()
            .unwrap()
            .contains("NoApprovedConfig"));
        assert_eq!(metrics["carry_containment"], true);
        assert!(daemon.root.path().join("store.db").exists());
        daemon.stop().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn config_gate_pending_ack_follows_runner_readiness_and_uses_only_the_delivered_view() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut daemon = Daemon::start().await;
        let corr = daemon.get().await;
        let mut pending = view(ConfigStatus::Pending, 5, false);
        pending.attempt = Some(17);
        let active = view(ConfigStatus::Active, 4, true);
        let vault = crate::module_secrets::test_daemon::State::default();
        let mut consumers = tokio::task::JoinSet::new();
        send_body(&mut daemon.control, FrameType::Response, corr, &ConfigGetReply::new(Some(active), Some(pending))).await;
        let applied = loop {
            tokio::select! {
                frame = read_frame(&mut daemon.control) => break frame.unwrap().unwrap(),
                consumer = daemon.listener.accept() => {
                    consumers.spawn(crate::module_secrets::test_daemon::serve(consumer.unwrap().0, KEY.into(), DAEMON_ID, DAEMON_VERSION.into(), vault.clone()));
                }
            }
        };
        assert_eq!(serde_json::from_slice::<ConfigAppliedRequest>(&applied.body).unwrap(),
            ConfigAppliedRequest::new(5, 17, ConfigApplyResult::Ack, vec![]));
        // The frame loop remains responsive during the report and the accepted view is
        // already observable. The file and the active generation both had the opposite value.
        send_body(&mut daemon.control, FrameType::Request, 42, &json!({"op":"health.check"})).await;
        let health = read_frame(&mut daemon.control).await.unwrap().unwrap();
        let health: Value = serde_json::from_slice(&health.body).unwrap();
        assert_eq!(health["metrics"]["carry_containment"], false);
        assert_eq!(health["metrics"]["components"]["agent_streams"]["ready"], true);
        assert!(daemon.root.path().join("store.db").exists());
        send_body(&mut daemon.control, FrameType::Response, applied.header.corr, &ConfigAppliedReply::new()).await;
        daemon.stop().await;
    }).await.unwrap();
}
