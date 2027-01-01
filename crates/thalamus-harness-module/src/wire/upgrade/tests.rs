use super::*;
use crate::runner::daemon_upgrade_tests::CallRig;
use cortexkit_store_types::{Isolation, StorageBackend};
use serde::Serialize;
use serde_json::{json, Value};
use subc_protocol::{
    config::*,
    manifest::ExecutionMode,
    session::{DRAIN_DAEMON_SHUTDOWN_CAPABILITY, LIVE_UPGRADE_CAPABILITY},
};
use tokio::{
    io::DuplexStream,
    net::{UnixListener, UnixStream},
    time::timeout,
};

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "../../harness_ops/wire_tests.rs"]
mod harness_management;

const KEY: [u8; 32] = [7; 32];
const DAEMON_ID: [u8; 16] = [19; 16];
const VERSION: &str = "0.53.0";
const TOKEN: &str = "mRKL1_atdB6Jt1fDYJw4Nwxy7xdhxfjK-WoPQwR_d48";
const WINDOW: Duration = Duration::from_secs(5);

struct Daemon {
    _root: tempfile::TempDir,
    path: PathBuf,
    deployment: PathBuf,
    user: PathBuf,
    listener: UnixListener,
    ack: ModuleHelloAckBody,
}

impl Daemon {
    fn new() -> Self {
        use connection_file::{ConnectionInfo, Endpoint};
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("connection.json");
        let socket = root.path().join("subc.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        connection_file::write_atomic(
            &path,
            &ConnectionInfo {
                schema: 1,
                wire_version: Some(PROTOCOL_VERSION),
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port: 1,
                }],
                key: KEY.into(),
                daemon_id: DAEMON_ID,
                pid: std::process::id(),
                daemon_ver: VERSION.into(),
            },
        )
        .unwrap();
        let mut file: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        file["local_endpoint"] = json!({"kind":"unix", "path":socket});
        std::fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();
        let deployment = root.path().join("config.json");
        let user = root.path().join("user.jsonc");
        let ack = ModuleHelloAckBody {
            resume_token: Some(TOKEN.into()),
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![],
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
        };
        Self {
            _root: root,
            path,
            deployment,
            user,
            listener,
            ack,
        }
    }

    fn running(
        &self,
        signal: Arc<Upgrade>,
        serving: watch::Sender<Serving>,
    ) -> (Control<'_>, DuplexStream) {
        let management = harness_ops::StatusReader::stored(
            self.deployment.parent().unwrap().canonicalize().unwrap(),
        );
        self.running_with_management(signal, serving, Arc::new(management))
    }

    fn running_with_management(
        &self,
        signal: Arc<Upgrade>,
        serving: watch::Sender<Serving>,
        management: Arc<harness_ops::StatusReader>,
    ) -> (Control<'_>, DuplexStream) {
        let (module, daemon) = tokio::io::duplex(16 * 1024);
        let control = Control::new(
            &self.path,
            manifest(None),
            self.deployment.parent().unwrap(),
            &self.deployment,
            &self.user,
            Box::new(module),
            self.ack.clone(),
            Default::default(),
            management,
            Default::default(),
            serving,
            crate::personal::Access::default(),
            &signal.scopes.clone(),
            signal,
            false,
        )
        .unwrap();
        (control, daemon)
    }

    async fn accept(&self, token: &str) -> (UnixStream, u64) {
        let (mut stream, _) = self.listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut stream,
            &KEY,
            &DAEMON_ID,
            VERSION,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut stream)
            .await
            .unwrap()
            .expect("resume HELLO");
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body: ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
        assert_eq!(body.resume_token.as_deref(), Some(token));
        assert!(body.launch_nonce.is_none());
        // A resume declares the same module capabilities as the first HELLO.
        assert_eq!(
            body.module_capabilities.as_deref(),
            Some(
                &[
                    DRAIN_DAEMON_SHUTDOWN_CAPABILITY.to_owned(),
                    DRAIN_DAEMON_SHUTDOWN_V2_CAPABILITY.to_owned(),
                    LIVE_UPGRADE_CAPABILITY.to_owned()
                ][..]
            )
        );
        assert_eq!(
            serde_json::to_value(body.manifest).unwrap(),
            serde_json::to_value(manifest(None)).unwrap()
        );
        (stream, hello.header.corr)
    }
}

async fn send(
    stream: &mut (impl AsyncWrite + Unpin),
    ty: FrameType,
    corr: u64,
    body: impl Serialize,
) {
    let body = serde_json::to_vec(&body).unwrap();
    write_frame(
        stream,
        &Frame::build(ty, flags(), 0, 0, corr, body).unwrap(),
    )
    .await
    .unwrap();
}

async fn announce(stream: &mut (impl AsyncWrite + Unpin), window: Duration) {
    send(
        stream,
        FrameType::Push,
        0,
        subc_protocol::session::ModuleControlCommand::Upgrading {
            reconnect_by_ms: crate::now().0 + window.as_millis() as u64,
        },
    )
    .await;
}

async fn ping(stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    write_frame(
        stream,
        &Frame::build(FrameType::Ping, flags(), 0, 0, 41, vec![]).unwrap(),
    )
    .await
    .unwrap();
    let reply = read_frame(stream).await.unwrap().unwrap();
    assert_eq!((reply.header.ty, reply.header.corr), (FrameType::Pong, 41));
}

#[tokio::test]
async fn announced_daemon_upgrade_resumes_the_same_runner_and_takes_up_a_held_tool() {
    timeout(Duration::from_secs(10), async {
        let rig = CallRig::new(ExecutionMode::Mutating, true).await;
        let waiter = rig.start(true).await;
        let runner = &rig.fixture.runner;
        let (serving, _) = watch::channel(Serving::Ready {
            runner: runner.clone(),
            events: None,
            restorer: None,
            #[cfg(feature = "test-support")]
            opencode2: None,
        });
        let daemon = Daemon::new();
        let (mut control, mut old) = daemon.running(runner.daemon_upgrade.clone(), serving.clone());
        let config = LaunchConfig::resolve(Path::new(""), Default::default(), Default::default());
        let (end, ()) = tokio::join!(control.wait(Some((&config, true))), async {
            announce(&mut old, WINDOW).await;
            timeout(Duration::from_secs(1), async {
                while !runner.daemon_upgrade.cut_off(0) { tokio::task::yield_now().await; }
            }).await.expect("module.upgrading did not reach the tool lane");
            rig.cut_route(&waiter).await;
            rig.publish_reply();
            write_frame(&mut old, &Frame::build(FrameType::Goodbye, flags(), 0, 0, 0, vec![]).unwrap()).await.unwrap();
            drop(old);
            let (mut new, corr) = daemon.accept(TOKEN).await;
            let mut ack = daemon.ack.clone();
            ack.resume_token = Some("rotated-token".into());
            send(&mut new, FrameType::HelloAck, corr, &ack).await;
            ping(&mut new).await;
            let reply = waiter.await.unwrap();
            assert_eq!(reply["result"]["result"]["content"][0]["text"], "RETAINED RESULT", "{reply}");
            assert_eq!(rig.sent_keys(), ["reply/call"]);
            assert!(matches!(&*serving.borrow(), Serving::Ready { runner: active, .. } if Arc::ptr_eq(active, runner)));
            assert!(runner.session(&rig.reference).unwrap().is_some());
            announce(&mut new, WINDOW).await;
            drop(new);
            let (mut final_wire, corr) = daemon.accept("rotated-token").await;
            send(&mut final_wire, FrameType::HelloAck, corr, &ack).await;
            ping(&mut final_wire).await;
        });
        assert!(!end.restart);
        end.result.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn unannounced_control_close_is_still_a_stop() {
    let daemon = Daemon::new();
    let (serving, _) = watch::channel(Serving::Starting);
    let (mut control, old) = daemon.running(Default::default(), serving);
    drop(old);
    let end = timeout(Duration::from_secs(1), control.wait(None))
        .await
        .unwrap();
    assert!(!end.restart);
    end.result.unwrap();
    assert!(timeout(Duration::from_millis(10), daemon.listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn missed_resume_deadline_takes_the_restart_row() {
    let daemon = Daemon::new();
    let (serving, _) = watch::channel(Serving::Starting);
    let (mut control, mut old) = daemon.running(Default::default(), serving);
    announce(&mut old, Duration::from_millis(100)).await;
    drop(old);
    // An accepted socket that never answers authentication must not outlast the notice.
    let end = timeout(Duration::from_secs(1), control.wait(None))
        .await
        .unwrap();
    assert!(end.restart);
    assert!(control.signal.stopping());
}

#[tokio::test]
async fn refused_resume_takes_the_restart_row_without_another_attempt() {
    let daemon = Daemon::new();
    let (serving, _) = watch::channel(Serving::Starting);
    let (mut control, mut old) = daemon.running(Default::default(), serving);
    announce(&mut old, WINDOW).await;
    drop(old);
    let (end, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(control.wait(None), async {
            let (mut new, corr) = daemon.accept(TOKEN).await;
            send(
                &mut new,
                FrameType::Error,
                corr,
                ErrorBody::new(
                    subc_protocol::error_codes::RESUME_REFUSED,
                    "registration gone",
                ),
            )
            .await;
        })
    })
    .await
    .unwrap();
    assert!(end.restart);
    assert!(control.signal.stopping());
}

/// Turning Settings protection on approves the settings that the module already runs with. The
/// daemon hints at the approved view, and a view without an answer counts as refused. What
/// applies while the module runs is taken from it.
#[tokio::test]
async fn a_hint_at_approved_settings_is_answered_and_the_process_goes_on() {
    // Hosts that never came up are no reason to refuse settings that are in use.
    for (same, ready, live) in [
        (true, true, false),
        (true, false, false),
        (false, true, false),
        (true, true, true),
        (false, true, true),
    ] {
        timeout(Duration::from_secs(10), async {
            let mut daemon = Daemon::new();
            daemon
                .ack
                .subc_capabilities
                .push(CONFIG_GATE_CAPABILITY.into());
            let (serving, _) = watch::channel(Serving::Unavailable);
            let (mut control, mut stream) = daemon.running(Default::default(), serving);
            let config =
                LaunchConfig::resolve(Path::new(""), Default::default(), Default::default());
            let daemon_side = async {
                let hint = subc_protocol::config::ConfigChanged::new(1, vec![]);
                send(&mut stream, FrameType::Push, 0, hint).await;
                let declare = read_frame(&mut stream).await.unwrap().unwrap();
                let _: ConfigDeclareRequest = serde_json::from_slice(&declare.body).unwrap();
                let corr = declare.header.corr;
                send(
                    &mut stream,
                    FrameType::Response,
                    corr,
                    ConfigDeclareReply::new(),
                )
                .await;
                let get = read_frame(&mut stream).await.unwrap().unwrap();
                let _: ConfigGetRequest = serde_json::from_slice(&get.body).unwrap();
                let mut settings = config.settings.clone();
                if !same {
                    settings.carry_containment = !settings.carry_containment;
                }
                let mut settings = serde_json::to_value(settings).unwrap();
                if live {
                    settings["personal_apps"] = json!({"prof-1": {"guidance": false}});
                }
                let mut approved = ConfigView::new(
                    1,
                    settings,
                    Default::default(),
                    vec![],
                    ConfigStatus::Pending,
                );
                approved.attempt = Some(3);
                let reply = ConfigGetReply::new(None, Some(approved));
                send(&mut stream, FrameType::Response, get.header.corr, reply).await;
                let applied = read_frame(&mut stream).await.unwrap().unwrap();
                let report: ConfigAppliedRequest = serde_json::from_slice(&applied.body).unwrap();
                assert_eq!((report.generation, report.attempt), (1, 3));
                assert_eq!(report.result.is_ack(), same);
                assert_eq!(report.reasons.is_empty(), same);
                // A view that needs a new start is taken by that start as a whole.
                let guidance = config.personal.guidance("prof-1", None).on;
                assert_eq!(guidance, !(live && same));
                let corr = applied.header.corr;
                send(
                    &mut stream,
                    FrameType::Response,
                    corr,
                    ConfigAppliedReply::new(),
                )
                .await;
                ping(&mut stream).await;
            };
            tokio::select! {
                _ = control.wait(Some((&config, ready))) => panic!("the module ended"),
                () = daemon_side => {}
            }
        })
        .await
        .unwrap();
    }
}

/// Without Settings protection a view has no attempt and gets no answer, but it counts.
#[tokio::test]
async fn a_change_in_the_persons_file_reaches_the_running_module() {
    let mut daemon = Daemon::new();
    daemon
        .ack
        .subc_capabilities
        .push(CONFIG_GATE_CAPABILITY.into());
    let (serving, _) = watch::channel(Serving::Unavailable);
    let (mut control, mut stream) = daemon.running(Default::default(), serving);
    let config = LaunchConfig::resolve(Path::new(""), Default::default(), Default::default());
    let daemon_side = async {
        let hint = subc_protocol::config::ConfigChanged::new(0, vec![]);
        send(&mut stream, FrameType::Push, 0, hint).await;
        let declare = read_frame(&mut stream).await.unwrap().unwrap();
        let corr = declare.header.corr;
        send(
            &mut stream,
            FrameType::Response,
            corr,
            ConfigDeclareReply::new(),
        )
        .await;
        let get = read_frame(&mut stream).await.unwrap().unwrap();
        let mut settings = serde_json::to_value(&config.settings).unwrap();
        settings["personal_apps"] = json!({"prof-1": {"background_extensions": ["npm:x"]}});
        let view = ConfigView::new(
            0,
            settings,
            Default::default(),
            vec![],
            ConfigStatus::Unstamped,
        );
        let reply = ConfigGetReply::new(Some(view), None);
        send(&mut stream, FrameType::Response, get.header.corr, reply).await;
        while config.personal.background_extensions("prof-1").is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        ping(&mut stream).await;
    };
    timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = control.wait(Some((&config, true))) => panic!("the module ended"),
            () = daemon_side => {}
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn resumed_settings_ack_only_when_the_retained_settings_match() {
    for same in [true, false] {
        timeout(Duration::from_secs(10), async {
            let daemon = Daemon::new();
            let (serving, _) = watch::channel(Serving::Unavailable);
            let (mut control, mut old) = daemon.running(Default::default(), serving.clone());
            let config =
                LaunchConfig::resolve(Path::new(""), Default::default(), Default::default());
            let (end, ()) = tokio::join!(control.wait(Some((&config, true))), async {
                announce(&mut old, WINDOW).await;
                drop(old);
                let (mut new, corr) = daemon.accept(TOKEN).await;
                let mut ack = daemon.ack.clone();
                ack.subc_capabilities.push(CONFIG_GATE_CAPABILITY.into());
                send(&mut new, FrameType::HelloAck, corr, ack).await;
                let declare = read_frame(&mut new).await.unwrap().unwrap();
                let request: ConfigDeclareRequest = serde_json::from_slice(&declare.body).unwrap();
                assert_eq!(Path::new(&request.user_file), daemon.user);
                send(
                    &mut new,
                    FrameType::Response,
                    declare.header.corr,
                    ConfigDeclareReply::new(),
                )
                .await;
                let get = read_frame(&mut new).await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_slice::<ConfigGetRequest>(&get.body).unwrap(),
                    ConfigGetRequest::new()
                );
                let mut settings = config.settings.clone();
                if !same {
                    settings.carry_containment = !settings.carry_containment;
                }
                let mut candidate = ConfigView::new(
                    5,
                    serde_json::to_value(settings).unwrap(),
                    Default::default(),
                    vec![],
                    ConfigStatus::Pending,
                );
                candidate.attempt = Some(17);
                send(
                    &mut new,
                    FrameType::Response,
                    get.header.corr,
                    ConfigGetReply::new(None, Some(candidate)),
                )
                .await;
                let applied = read_frame(&mut new).await.unwrap().expect("config.applied");
                let report: ConfigAppliedRequest = serde_json::from_slice(&applied.body).unwrap();
                assert_eq!(report.result.is_ack(), same);
                if !same {
                    assert!(report
                        .reasons
                        .iter()
                        .any(|reason| reason.contains("changed during the daemon upgrade")));
                }
                send(
                    &mut new,
                    FrameType::Response,
                    applied.header.corr,
                    ConfigAppliedReply::new(),
                )
                .await;
                if same {
                    ping(&mut new).await;
                }
            });
            assert_eq!(end.restart, !same);
            if same {
                assert!(matches!(&*serving.borrow(), Serving::Unavailable));
            }
        })
        .await
        .unwrap();
    }
}
