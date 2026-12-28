use super::*;
use crate::{
    compaction::client::SubcRoutes, native_tools::SubcProvider, neutral::provider::Route as _,
    runner::daemon_upgrade::Upgrade,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use subc_protocol::{scope::ScopeKind, BindIdentity, Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, connection_file, generate_daemon_id, generate_key, read_frame,
    write_frame, ConnectionInfo, Endpoint, SCHEMA_VERSION,
};
use tokio::net::{TcpListener, TcpStream};

fn scope(epoch: u64) -> SessionScope {
    SessionScope {
        owner: Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: "agent-scope".into(),
        epoch,
        project_id: None,
    }
}

/// A daemon where the scope is live at one epoch, or at none (`0`), and which counts the
/// questions with the time of each.
#[derive(Default)]
struct Daemon {
    live: AtomicU64,
    asked: Mutex<Vec<Instant>>,
    /// Holds an answer back until it is notified.
    gate: Mutex<Option<Arc<Notify>>>,
}

#[async_trait]
impl Describe for Daemon {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        self.asked.lock().unwrap().push(Instant::now());
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        let epoch = self.live.load(SeqCst);
        let stamp = ScopeStamp::new(owner.clone(), scope_ref, epoch, ScopeKind::Head);
        Ok(Described {
            live: (epoch > 0).then_some(stamp),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    }
}

pub(crate) struct Rig {
    upgrade: Arc<Upgrade>,
    pub(crate) epochs: Arc<ScopeEpochs>,
    daemon: Arc<Daemon>,
    pub(crate) followed: Arc<FollowedEpochs>,
}

pub(crate) fn rig(live: u64) -> Rig {
    let daemon = Arc::new(Daemon::default());
    daemon.live.store(live, SeqCst);
    let upgrade = Arc::new(Upgrade::default());
    let epochs = upgrade.scopes.clone();
    let followed = epochs.follow_for_test(daemon.clone());
    Rig {
        upgrade,
        epochs,
        daemon,
        followed,
    }
}

impl Rig {
    /// Open under epoch 1, as a daemon does that opens a route only under the live epoch.
    /// Answers the epochs tried.
    async fn open(&self) -> (Result<u64, &'static str>, Vec<u64>) {
        let tried = Mutex::new(Vec::new());
        let opened = self
            .epochs
            .open(
                Some(&scope(1)),
                |error| *error == SCOPE_ENDED,
                |scope| {
                    let epoch = scope.unwrap().epoch;
                    tried.lock().unwrap().push(epoch);
                    let live = self.daemon.live.load(SeqCst);
                    async move {
                        match epoch == live {
                            true => Ok(epoch),
                            false => Err(SCOPE_ENDED),
                        }
                    }
                },
            )
            .await;
        (opened, tried.into_inner().unwrap())
    }

    fn asked(&self) -> usize {
        self.daemon.asked.lock().unwrap().len()
    }
}

#[tokio::test(start_paused = true)]
async fn opens_refused_at_the_same_time_share_one_question() {
    let rig = rig(2);
    let gate = Arc::new(Notify::new());
    *rig.daemon.gate.lock().unwrap() = Some(gate.clone());
    let release = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        gate.notify_one();
    };
    let (first, second, third, ()) = tokio::join!(rig.open(), rig.open(), rig.open(), release);
    for (opened, tried) in [first, second, third] {
        assert_eq!((opened, tried), (Ok(2), vec![1, 2]));
    }
    assert_eq!(rig.asked(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_open_that_succeeds_or_fails_otherwise_asks_nothing() {
    let rig = rig(1);
    assert_eq!(rig.open().await, (Ok(1), vec![1]));
    let failed: Result<(), _> = rig
        .epochs
        .open(
            Some(&scope(1)),
            |error| *error == SCOPE_ENDED,
            |_| async { Err("module_reloading") },
        )
        .await;
    assert_eq!(failed, Err("module_reloading"));
    // An unscoped route has no epoch.
    let failed: Result<(), _> = rig
        .epochs
        .open(
            None,
            |error| *error == SCOPE_ENDED,
            |_| async { Err(SCOPE_ENDED) },
        )
        .await;
    assert_eq!(failed, Err(SCOPE_ENDED));
    assert_eq!(rig.asked(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_waits_between_questions_double_up_to_fifteen_seconds() {
    let rig = rig(0);
    let start = Instant::now();
    for _ in 0..600 {
        assert_eq!(rig.open().await, (Err(SCOPE_ENDED), vec![1]));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let asked: Vec<_> = rig.daemon.asked.lock().unwrap().clone();
    let asked: Vec<_> = asked
        .into_iter()
        .map(|at| (at - start).as_secs_f64().round() as u64)
        .collect();
    assert_eq!(asked, [0, 1, 3, 7, 15, 30, 45]);

    // One question is still due for the opens refused since the last one. Then nothing wants a
    // route any more.
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(rig.asked(), 8);
    assert!(rig.epochs.refused().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_daemon_that_doesnt_serve_the_question_leaves_the_open_refused() {
    let epochs = Arc::new(ScopeEpochs::default());
    let tries = AtomicUsize::new(0);
    let opened: Result<(), _> = epochs
        .open(
            Some(&scope(1)),
            |error| *error == SCOPE_ENDED,
            |_| {
                tries.fetch_add(1, SeqCst);
                async { Err(SCOPE_ENDED) }
            },
        )
        .await;
    assert_eq!((opened, tries.load(SeqCst)), (Err(SCOPE_ENDED), 1));
    assert!(epochs.refused().is_empty());
}

/// Serve one client: a route opens only under epoch 2, and each request is answered `{}`.
/// `requests` counts those, and `refused` the opens that weren't granted.
async fn serve(
    mut peer: TcpStream,
    info: ConnectionInfo,
    requests: Arc<AtomicUsize>,
    refused: Arc<AtomicUsize>,
) {
    let budget = Duration::from_secs(2);
    authenticate_server(
        &mut peer,
        &info.key,
        &info.daemon_id,
        &info.daemon_ver,
        budget,
    )
    .await
    .unwrap();
    while let Ok(Some(request)) = read_frame(&mut peer).await {
        if request.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let (ty, reply) = match body["op"].as_str() {
            Some("server.describe") => (
                FrameType::Response,
                json!({"op": "server.describe", "protocol_ver": 2, "subc_ops": ["route.open"],
                    "capabilities": [subc_protocol::scope::FLOW_SCOPES_CAPABILITY,
                        subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY,
                        subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY],
                    "connected_clients": 1}),
            ),
            Some("route.open") if body["scope"]["scope_epoch"] == 2 => (
                FrameType::Response,
                json!({"op": "route.open", "route_channel": 7, "route_epoch": 1}),
            ),
            Some("route.open") => {
                refused.fetch_add(1, SeqCst);
                (
                    FrameType::Error,
                    json!({"code": SCOPE_ENDED, "message": "the epoch has ended"}),
                )
            }
            _ => {
                requests.fetch_add(1, SeqCst);
                (FrameType::Response, json!({}))
            }
        };
        let header = &request.header;
        let body = reply.to_string().into_bytes();
        let frame = Frame::build(
            ty,
            Flags(0),
            header.channel,
            header.epoch,
            header.corr,
            body,
        );
        write_frame(&mut peer, &frame.unwrap()).await.unwrap();
    }
}

/// Tools, a compaction provider or hook, and a step-transform declaration open their routes
/// through three different clients. Each takes the later epoch by itself.
#[tokio::test]
async fn every_kind_of_provider_route_opens_again_under_the_live_epoch() {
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
        daemon_ver: "0.64.18".into(),
    };
    let path = dir.path().join("connection.json");
    connection_file::write_atomic(&path, &info).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let refused = Arc::new(AtomicUsize::new(0));
    let daemon = tokio::spawn({
        let (requests, refused) = (requests.clone(), refused.clone());
        async move {
            while let Ok((peer, _)) = listener.accept().await {
                tokio::spawn(serve(peer, info.clone(), requests.clone(), refused.clone()));
            }
        }
    });

    for kind in ["tools", "compaction", "declaration"] {
        let rig = rig(2);
        let upgrade = rig.upgrade.clone();
        let budget = Duration::from_secs(5);
        let old = scope(1);
        let sent = match kind {
            "tools" => {
                use crate::native_tools::Provider as _;
                let bind = BindIdentity::new("opencode2", "s");
                let provider = SubcProvider::with_upgrade(path.clone(), upgrade);
                let opened = provider
                    .open_detailed("aft", Some(&bind), Some(&old))
                    .await
                    .map_err(|error| format!("{:?}", error.outcome))
                    .unwrap();
                assert_eq!(opened.route.scope_epoch(), Some(2));
                opened.route.request(json!({}), budget).await.is_ok()
            }
            "compaction" => {
                let routes = crate::neutral::route::Routes::new(path.clone(), upgrade);
                let route = routes.session("magic-context", "opencode2", "s", old);
                route
                    .call(b"{\"method\":\"x\"}".to_vec(), budget)
                    .await
                    .is_ok()
            }
            _ => {
                let routes = SubcRoutes::new(path.clone(), upgrade);
                let client = routes.client("magic-context", Some(&old));
                client
                    .step_transform("transform.declare", &json!({}), budget)
                    .await
                    .is_ok()
            }
        };
        assert!(sent, "{kind}");
        assert_eq!((rig.asked(), rig.followed.epochs()), (1, vec![2]), "{kind}");
        assert_eq!(
            (refused.swap(0, SeqCst), requests.swap(0, SeqCst)),
            (1, 1),
            "{kind}: one refused open, and the request sent once"
        );
    }
    daemon.abort();
}
