//! Local-only: drives a private OpenCode 2.0.26 through this runner. The host and its
//! scripted OpenAI-compatible model come from `probes/opencode2/host.py`, so no real model
//! provider is called. Each run uses a fresh scratch root, never port 9999, and checks that
//! the listener on 9999 (the operator's own OpenCode) is unchanged. Reproduce the binary with
//! `sh probes/opencode2/install.sh /tmp/oc2-2.0.26 2.0.26` and pass its path in
//! THALAMUS_OPENCODE2_BIN.
use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio_stream::StreamExt;

/// Line protocol over stdin/stdout: the first line is the endpoint; then `hold`, `arrived`,
/// `release`, `requests` and `stop` each answer one JSON line. Closing stdin also stops and
/// deletes the host, so a failing test cannot leave the private server running.
const DRIVER: &str = r#"
import json, os, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
sys.path.insert(0, sys.argv[2])
from host import Host, Model, listener_9999
before = listener_9999()
TOKEN = "private-live-runner-token"
admitted = set()
class Module(BaseHTTPRequestHandler):
    def log_message(self, *_): pass
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        assert self.headers['Authorization'] == 'Bearer ' + TOKEN
        reply = {'protocol_version': 2, 'request_id': body['request_id']}
        if self.path == '/bridge/v2/admit':
            assert body['opencode_version'] == '2.0.26'
            admitted.add(body['session_id'])
            temporary = host.root / 'admissions.pending'
            temporary.write_text(json.dumps(sorted(admitted)))
            temporary.replace(host.root / 'admissions.json')
            reply.update(decision='allow', magic_context=None)
        elif self.path == '/bridge/v2/hook':
            reply['decision'] = 'allow' if body['session_id'] in admitted else 'deny'
        elif self.path == '/bridge/v2/observe': reply['accepted'] = True
        raw = json.dumps(reply).encode()
        self.send_response(200); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(raw))); self.end_headers(); self.wfile.write(raw)
module = ThreadingHTTPServer(('127.0.0.1',0),Module)
threading.Thread(target=module.serve_forever,daemon=True).start()
class ManagedHost(Host):
    def env(self):
        env = super().env()
        env.update(THALAMUS_BRIDGE_URL='http://127.0.0.1:%d' % module.server_port, THALAMUS_BRIDGE_TOKEN_FD=str(self.pass_fds[0]), THALAMUS_OPENCODE_VERSION='2.0.26')
        return env
host = ManagedHost(sys.argv[1], plugin=Path(sys.argv[2]).parents[1] / 'opencode-plugin/thalamus', extra_config={"compaction": {"auto": False}})
read, write = os.pipe(); os.write(write,TOKEN.encode()); os.close(write); host.pass_fds=(read,)
(host.root / 'admissions.json').write_text('[]')
def say(value):
    print(json.dumps(value), flush=True)
try:
    info = host.start()
    # Plugin loading is separate from /api/info readiness. A creation event must
    # not outrun the real entry's event subscription.
    import time
    deadline = time.monotonic() + 20
    while True:
        status, _, listing = host.request('GET', '/api/plugin')
        if status == 200 and any(plugin.get('id') == 'thalamus' and plugin.get('state',{}).get('status') == 'active' for plugin in listing.get('data',[])):
            break
        assert time.monotonic() < deadline, 'real bridge did not become active'
        time.sleep(0.02)
    assert host.port != 9999
    say({"base": host.base, "password": host.password, "version": info["version"], "admissions": str(host.root / 'admissions.json')})
    for line in sys.stdin:
        command = line.strip()
        if command == "hold":
            Model.arrived.clear(); Model.release.clear(); say(True)
        elif command == "arrived":
            say(Model.arrived.wait(15))
        elif command == "release":
            Model.release.set(); say(True)
        elif command == "requests":
            say(len(Model.requests))
        elif command == "stop":
            break
finally:
    Model.release.set()
    stop = host.stop()
    say({"stop": stop, "cleaned": host.cleanup(), "operator_unchanged": listener_9999() == before})
"#;

struct Driver {
    _child: Child,
    stdin: Option<ChildStdin>,
    stdout: Lines<BufReader<ChildStdout>>,
}
impl Driver {
    async fn start(binary: &str) -> (Self, Value) {
        let probes = concat!(env!("CARGO_MANIFEST_DIR"), "/../../probes/opencode2");
        let mut child = tokio::process::Command::new("python3")
            .args(["-u", "-c", DRIVER, binary, probes])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("python3 runs the probe host");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut driver = Self {
            _child: child,
            stdin,
            stdout,
        };
        let ready = driver.read().await;
        (driver, ready)
    }
    async fn read(&mut self) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(60), self.stdout.next_line())
            .await
            .expect("probe host answers")
            .unwrap()
            .expect("probe host is running");
        serde_json::from_str(&line).unwrap()
    }
    async fn ask(&mut self, command: &str) -> Value {
        let stdin = self.stdin.as_mut().unwrap();
        stdin
            .write_all(format!("{command}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
        self.read().await
    }
    async fn stop(&mut self) -> Value {
        self.stdin
            .as_mut()
            .unwrap()
            .write_all(b"stop\n")
            .await
            .unwrap();
        self.stdin = None;
        self.read().await
    }
}
struct Recorded(std::path::PathBuf);
impl Admission for Recorded {
    fn admitted(&self, session: &NativeSessionId) -> bool {
        // Only the real plugin's authenticated creation handshake writes this file;
        // HTTP readiness or a session-create reply cannot manufacture admission.
        std::fs::read(&self.0)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
            .is_some_and(|ids| ids.contains(&session.0))
    }
}
struct Current;
#[async_trait::async_trait]
impl Currentness for Current {
    async fn still_current(
        &self,
        _: &DeliveryId,
        _: &SessionId,
        _: DeliveryClass,
    ) -> Result<bool, CurrentnessError> {
        Ok(true)
    }
}
struct WallClock;
impl Clock for WallClock {
    fn now(&self) -> Timestamp {
        Timestamp(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        )
    }
}
fn facts() -> HostFacts {
    let cap = |value| Capability::Host { value };
    HostFacts {
        scope: ScopeFacts {
            scope: ScopeId("scope".into()),
            authority_owner: "reserved:prefrontal-core".into(),
            owner_authorized: true,
            kind: ScopeKind::Head {
                agent_id: "agent".into(),
            },
        },
        capabilities: Capabilities {
            runner: cap(true),
            bridge: Capability::Host { value: true },
            steer: Capability::Host { value: None },
            steer_interrupts_tools: cap(false),
            queue: Capability::Host { value: None },
            start_turn_idle: cap(true),
            interrupt: cap(true),
            transcript_pages: cap(false),
            turn_end_quality: Capability::Host {
                value: Quality::Strong,
            },
            hooks: Capability::Host { value: vec![] },
            tools: Capability::Host {
                value: ToolEntry::Native,
            },
            replaces_builtins: Capability::Host {
                value: BTreeMap::new(),
            },
            tool_loading: Capability::Host {
                value: ToolLoading {
                    can_defer_definitions: false,
                    module_tools: AlwaysLoaded::Native,
                    mid_session_changes: false,
                },
            },
            system_notice: Capability::Host {
                value: SystemNoticeMode::Native,
            },
            ui_notice: cap(false),
            wire_only: Capability::Host { value: vec![] },
            emulated_history: Capability::Host {
                value: EmulatedHistory::NoPersistence,
            },
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "drives a private OpenCode 2.0.26 named by THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_runner_private_host() {
    let binary = std::env::var("THALAMUS_OPENCODE2_BIN")
        .expect("set THALAMUS_OPENCODE2_BIN to a private OpenCode 2.0.26 executable");
    let (mut driver, ready) = Driver::start(&binary).await;
    assert_eq!(ready["version"], "2.0.26");
    let scratch = thalamus_core::test_scratch_dir("opencode-runner-v2-live");
    std::fs::create_dir_all(&scratch).unwrap();
    let store = Arc::new(
        cortexkit_store::open_sqlite(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: scratch.join("ledger.sqlite").to_string_lossy().into_owned(),
            },
        })
        .unwrap(),
    );
    let ledger = Arc::new(Mutex::new(Ledger::open(store, HoldLimit(120_000)).unwrap()));
    let runner = Runner::new(
        ServerEndpoint {
            base_url: ready["base"].as_str().unwrap().into(),
            password: ready["password"].as_str().unwrap().into(),
        },
        ledger.clone(),
        Arc::new(Current),
        Arc::new(WallClock),
        facts(),
        RunnerOptions {
            admission: Arc::new(Recorded(ready["admissions"].as_str().unwrap().into())),
            stream_timeout: Duration::from_secs(300),
            maintenance_interval: Some(Duration::from_millis(50)),
            model: Some(ModelRef {
                id: "probe".into(),
                provider_id: "probe".into(),
            }),
            ..RunnerOptions::default()
        },
    )
    .unwrap();
    let host = HostHandle {
        id: HostId("private-v2".into()),
        harness: HarnessIdentity::Opencode,
    };
    let handle = runner
        .open_session(
            &host,
            &LaunchPlan {
                arguments: vec![],
                permission_rules: vec![],
            },
        )
        .await
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::<AdapterEventKind>::new()));
    let mut stream = runner.events(&handle).await.unwrap();
    let collector = seen.clone();
    tokio::spawn(async move {
        while let Some(event) = stream.next().await {
            if let Ok(event) = event {
                collector.lock().unwrap().push(event.kind);
            }
        }
    });
    let request = |id: &str, class, origin, text: &str| DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: handle.id.clone(),
        class,
        origin,
        text: text.into(),
        caller: DeliveryCaller::Core,
        hold_limit: None,
    };
    let state = |id: &str| {
        ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    };
    let ends = |seen: &Arc<Mutex<Vec<AdapterEventKind>>>| {
        seen.lock()
            .unwrap()
            .iter()
            .filter_map(|kind| match kind {
                AdapterEventKind::TurnEnded { turn_id, outcome } => {
                    Some((turn_id.clone(), *outcome))
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    // Turn ends arrive from the live event stream until the stream is cut below; afterwards
    // the wait reconciles from history itself.
    let mut reconcile = false;
    macro_rules! until {
        ($what:expr, $check:expr) => {{
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                if reconcile {
                    let _ = runner.reconcile(&handle).await;
                }
                if $check {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out: {}",
                    $what
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }};
    }

    // A held model call, a steer that joins it, a queued prompt and an ID collision.
    assert_eq!(driver.ask("hold").await, true);
    runner
        .submit(
            &handle,
            request(
                "s1",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "HOLD LIVE_ONE",
            ),
        )
        .await
        .unwrap();
    assert_eq!(driver.ask("arrived").await, true);
    let steer = runner
        .submit(
            &handle,
            request(
                "s2",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "LIVE_STEER café 🧭",
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        steer.state,
        ReceiptState::HandedToHost,
        "busy steer waits in the inbox"
    );
    assert_eq!(
        runner
            .submit(
                &handle,
                request(
                    "q1",
                    DeliveryClass::Queue,
                    DeliveryOrigin::Person,
                    "LIVE_QUEUE"
                ),
            )
            .await
            .unwrap()
            .state,
        ReceiptState::Accepted
    );
    let collision = request(
        "c1",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "CHANGED",
    );
    {
        let mut ledger = ledger.lock().unwrap();
        ledger.accept(collision.clone(), WallClock.now()).unwrap();
        ledger
            .bind_host_metadata(&collision.delivery_id, steer.host_metadata.clone().unwrap())
            .unwrap();
    }
    assert_eq!(
        runner.submit(&handle, collision).await.unwrap().state,
        ReceiptState::OutcomeUnknown,
        "a repeated ID with changed text landed on the real host"
    );
    assert_eq!(driver.ask("release").await, true);
    until!("steer and queue land", {
        ["s1", "s2", "q1"]
            .iter()
            .all(|id| matches!(state(id), ReceiptState::Landed { .. }))
            && ends(&seen).len() >= 2
    });
    assert_eq!(state("c1"), ReceiptState::OutcomeUnknown);

    // A notice to an idle session becomes its own turn and is stored as `synthetic`.
    runner
        .submit(
            &handle,
            request(
                "n1",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
                "LIVE_NOTICE",
            ),
        )
        .await
        .unwrap();
    until!("notice lands and its turn ends", {
        matches!(state("n1"), ReceiptState::Landed { .. }) && ends(&seen).len() >= 3
    });

    // Interrupt while the scripted model call is held: the turn ends `interrupted`. Then
    // interrupt the idle session: the host answers `interrupted: false` and nothing ends.
    assert_eq!(driver.ask("hold").await, true);
    runner
        .submit(
            &handle,
            request(
                "i1",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "INTERRUPT_ME",
            ),
        )
        .await
        .unwrap();
    assert_eq!(driver.ask("arrived").await, true);
    assert_eq!(runner.interrupt(&handle, "stop").await, Ok(Done));
    until!("interrupted turn ends", {
        ends(&seen).last().map(|(_, outcome)| *outcome) == Some(TurnOutcome::Interrupted)
    });
    assert_eq!(driver.ask("release").await, true);
    assert_eq!(runner.interrupt(&handle, "stop").await, Ok(Done));

    let applied = runner
        .session(&handle)
        .unwrap()
        .lock()
        .await
        .checkpoint
        .durable_seq;
    assert!(
        applied > 0,
        "no frame from the live event stream was applied"
    );

    // Cut the stream mid-execution: `begin_stream` starts a new stream generation, so every
    // frame the running connection still delivers is ignored, and this turn's end can only
    // come from the stored `idle` row.
    assert_eq!(driver.ask("hold").await, true);
    runner
        .submit(
            &handle,
            request(
                "d1",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "DROPPED_STREAM",
            ),
        )
        .await
        .unwrap();
    assert_eq!(driver.ask("arrived").await, true);
    runner.begin_stream(&handle).await.unwrap();
    let before = ends(&seen).len();
    assert_eq!(driver.ask("release").await, true);
    reconcile = true;
    until!("the end missed by the stream is reconciled", {
        ends(&seen).len() == before + 1
    });

    // A provider failure. The scripted model fails every request whose conversation contains
    // FAIL_TURN, so every later turn here would fail too; it runs last.
    runner
        .submit(
            &handle,
            request(
                "f1",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "FAIL_TURN",
            ),
        )
        .await
        .unwrap();
    until!("failed turn ends", {
        ends(&seen).last().map(|(_, outcome)| *outcome) == Some(TurnOutcome::Failed)
    });
    for _ in 0..3 {
        runner.reconcile(&handle).await.unwrap();
    }

    // Exactly one turn end per stored execution outcome, none repeated, in host order.
    let history = runner.history(&handle).await.unwrap();
    let stored: Vec<TurnOutcome> = history
        .iter()
        .filter(|row| row["type"] == "idle")
        .map(|row| match row["outcome"].as_str() {
            Some("succeeded") => TurnOutcome::Succeeded,
            Some("interrupted") => TurnOutcome::Interrupted,
            _ => TurnOutcome::Failed,
        })
        .collect();
    let ends = ends(&seen);
    assert_eq!(
        ends.iter().map(|(_, outcome)| *outcome).collect::<Vec<_>>(),
        stored,
        "turn ends disagree with the stored executions"
    );
    let mut ids: Vec<_> = ends.iter().map(|(id, _)| id.clone()).collect();
    ids.dedup();
    assert_eq!(ids.len(), ends.len(), "a turn ended twice");
    let rows = |id: &str| {
        let message = ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .host_metadata
            .unwrap()
            .message_id
            .0;
        history
            .iter()
            .filter(|row| row["id"] == message)
            .cloned()
            .collect::<Vec<_>>()
    };
    let steer_rows = rows("s2");
    assert_eq!(steer_rows.len(), 1);
    assert_eq!(steer_rows[0]["text"], "LIVE_STEER café 🧭");
    assert_eq!(rows("n1")[0]["type"], "synthetic");
    let requests = driver.ask("requests").await.as_u64().unwrap();
    assert!(requests > 0);
    eprintln!(
        "live 2.0.26: {} model requests, durable seq {applied} applied before the cut, turn ends {:?}",
        requests,
        ends.iter().map(|(_, outcome)| *outcome).collect::<Vec<_>>()
    );
    runner.close_session(&handle).await.unwrap();
    let stopped = driver.stop().await;
    assert_eq!(stopped["cleaned"], true, "{stopped}");
    assert_eq!(stopped["operator_unchanged"], true, "{stopped}");
}
