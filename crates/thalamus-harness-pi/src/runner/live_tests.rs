//! The runner against a real Pi 1.3.0 RPC child, with `probes/pi/mock_provider.py` as the
//! only model and a private agent directory, so no model quota is used and the operator's
//! `~/.pi` is never read or written. Ignored in CI, which has no Pi: run it by hand with
//! `THALAMUS_PI_BIN` naming the pinned release executable (for example
//! `<prefix>/node_modules/.bin/pi` from `npm install --prefix <prefix>
//! @earendil-works/pi-coding-agent@1.3.0`); it fails
//! when that is unset rather than passing without Pi.
//!
//! The extension here is a test stand-in for the bridge: it holds a model step until the
//! test releases it, and implements the notice command by reading the notice bytes from a
//! file the test writes (the real bridge fetches them from the module).
use super::tests::{assert_wire_clean, facts, host, plan, Gate, Recheck, TestClock};
use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::atomic::{AtomicBool, AtomicU64, AtomicU8},
    task::{Context, Poll},
};
use thalamus_harness::liveness::Liveness;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_stream::StreamExt;

const EXTENSION: &str = r#"
import { existsSync, readFileSync, writeFileSync } from "node:fs";
const DIR = process.env.THALAMUS_TEST_DIR;
function textOf(message) {
	const content = message?.content;
	if (typeof content === "string") return content;
	if (Array.isArray(content)) return content.map((part) => (part?.type === "text" ? part.text : "")).join("");
	return "";
}
export default function testBridge(pi) {
	pi.on("context", async (event, ctx) => {
		const users = event.messages.filter((m) => m.role === "user" || m.role === "custom");
		const newest = users.length ? textOf(users[users.length - 1]) : "";
		if (!newest.startsWith("HOLD_FOR_RELEASE ")) return undefined;
		const name = newest.split(" ")[1];
		writeFileSync(DIR + "/held-" + name, "");
		while (!existsSync(DIR + "/release-" + name) && !ctx.signal?.aborted) {
			await new Promise((resolve) => setTimeout(resolve, 20));
		}
		return undefined;
	});
	pi.registerCommand("thalamus-notice", {
		description: "Test stand-in for the bridge's notice command",
		handler: async (args) => {
			const id = args.trim();
			const content = readFileSync(DIR + "/notice-" + id, "utf8");
			await pi.sendMessage(
				{ customType: "thalamus-notice", content, display: false, details: { delivery_id: id } },
				{ deliverAs: "steer", triggerTurn: true },
			);
		},
	});
}
"#;

/// Records every byte written to Pi's stdin, for the wire scan.
struct Tap<W> {
    inner: W,
    log: Arc<Mutex<Vec<u8>>>,
}
impl<W: AsyncWrite + Unpin> AsyncWrite for Tap<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = &polled {
            self.log.lock().unwrap().extend_from_slice(&buf[..*written]);
        }
        polled
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct RealPi {
    pi: PathBuf,
    node_dir: PathBuf,
    root: PathBuf,
    wire: Arc<Mutex<Vec<u8>>>,
    exits: Arc<Mutex<Vec<ExitReason>>>,
}

impl RealPi {
    fn sessions(&self) -> PathBuf {
        self.root.join("sessions")
    }
}

#[async_trait]
impl Launcher for RealPi {
    async fn launch(
        &self,
        _: &HostHandle,
        native_id: &NativeSessionId,
        mode: LaunchMode,
    ) -> Result<PiStdio, LaunchError> {
        let suffix = format!("_{}.jsonl", native_id.0);
        let exists = std::fs::read_dir(self.sessions())
            .map(|dir| {
                dir.flatten()
                    .any(|entry| entry.file_name().to_string_lossy().ends_with(&suffix))
            })
            .unwrap_or(false);
        if mode == LaunchMode::Resume && !exists {
            return Err(LaunchError::SessionGone);
        }
        let stderr = std::fs::File::create(self.root.join(format!("{}.stderr", native_id.0)))
            .map_err(|_| LaunchError::Unavailable)?;
        let mut child = tokio::process::Command::new(&self.pi)
            .args(["--mode", "rpc", "--session-dir"])
            .arg(self.sessions())
            .args([
                "--session-id",
                &native_id.0,
                "--no-extensions",
                "--extension",
            ])
            .arg(self.root.join("bridge.mjs"))
            .args([
                "--no-skills",
                "--no-prompt-templates",
                "--no-context-files",
                "--no-mcp",
                "--no-approve",
                "--offline",
                "--provider",
                "probe",
                "--model",
                "probe",
            ])
            .current_dir(self.root.join("work"))
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", self.node_dir.display()))
            .env("HOME", self.root.join("home"))
            .env("TMPDIR", &self.root)
            .env("LANG", "en_US.UTF-8")
            .env("PI_CODING_AGENT_DIR", self.root.join("agent"))
            .env("PI_OFFLINE", "1")
            .env("PI_SKIP_VERSION_CHECK", "1")
            .env("PI_TELEMETRY", "0")
            .env("THALAMUS_TEST_DIR", &self.root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| LaunchError::Unavailable)?;
        let process_identity = child
            .id()
            .and_then(|pid| {
                thalamus_harness::process_identity::read_identity(pid)
                    .ok()
                    .flatten()
            })
            .expect("read launched Pi process identity");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let exits = self.exits.clone();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let reason = match child.wait().await {
                Ok(status) => {
                    #[cfg(unix)]
                    let signal = {
                        use std::os::unix::process::ExitStatusExt;
                        status.signal()
                    };
                    #[cfg(not(unix))]
                    let signal = None;
                    ExitReason::from_exit_status(status.code(), signal)
                }
                Err(_) => ExitReason::Unknown,
            };
            exits.lock().unwrap().push(reason);
            let _ = sender.send(reason);
        });
        Ok(PiStdio {
            stdin: Box::new(Tap {
                inner: stdin,
                log: self.wire.clone(),
            }),
            stdout: Box::new(stdout),
            exited: Box::pin(async move { receiver.await.unwrap_or(ExitReason::Unknown) }),
            process_identity: Some(process_identity),
        })
    }
}

fn node_dir() -> PathBuf {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .find(|dir| dir.join("node").is_file())
        .expect("node is not on PATH")
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn next_turn_end(events: &mut EventStream) -> TurnOutcome {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(30), events.next())
            .await
            .expect("no turn_ended from real Pi")
            .unwrap()
            .unwrap();
        if let AdapterEventKind::TurnEnded { outcome, .. } = event.kind {
            return outcome;
        }
    }
}

fn write(path: &Path, content: &str) {
    std::fs::write(path, content).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a local Pi 1.3.0 named by THALAMUS_PI_BIN"]
async fn real_pi_runner_delivery_turns_and_interrupt() {
    let pi = PathBuf::from(
        std::env::var_os("THALAMUS_PI_BIN").expect("THALAMUS_PI_BIN must name the Pi executable"),
    );
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().to_path_buf();
    for dir in ["home", "agent", "sessions", "work"] {
        std::fs::create_dir(root.join(dir)).unwrap();
    }
    let mut provider = tokio::process::Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../probes/pi/mock_provider.py"))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let port: u16 = BufReader::new(provider.stdout.take().unwrap())
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    write(
        &root.join("agent/models.json"),
        &serde_json::json!({"providers": {"probe": {
            "baseUrl": format!("http://127.0.0.1:{port}/v1"), "api": "openai-completions",
            "apiKey": "probe-fake-key",
            "models": [{"id": "probe", "name": "Probe", "contextWindow": 32768, "maxTokens": 1024,
                        "input": ["text"], "reasoning": false}]}}})
        .to_string(),
    );
    write(
        &root.join("agent/settings.json"),
        &serde_json::json!({"defaultProvider": "probe", "defaultModel": "probe",
            "compaction": {"enabled": false}, "retry": {"enabled": false}, "steeringMode": "all"})
        .to_string(),
    );
    write(&root.join("bridge.mjs"), EXTENSION);
    let launcher = Arc::new(RealPi {
        pi,
        node_dir: node_dir(),
        root: root.clone(),
        wire: Arc::new(Mutex::new(Vec::new())),
        exits: Arc::new(Mutex::new(Vec::new())),
    });
    let descriptor = StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: root.join("ledger.sqlite").to_string_lossy().into_owned(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let ledger = Arc::new(Mutex::new(Ledger::open(store, HoldLimit(600_000)).unwrap()));
    let runner = Runner::new(
        ledger.clone(),
        Arc::new(Recheck {
            mode: AtomicU8::new(0),
            calls: AtomicU64::new(0),
        }),
        Arc::new(TestClock(AtomicU64::new(1))),
        launcher.clone(),
        facts(),
        RunnerOptions {
            // No bridge here to admit the session; the stand-in extension has no fences.
            admission: Arc::new(Gate(AtomicBool::new(true))),
            open_timeout: Duration::from_secs(30),
            rpc_timeout: Duration::from_secs(10),
            maintenance_interval: None,
            ..RunnerOptions::default()
        },
    );
    let handle = runner.open_session(&host(), &plan()).await.unwrap();
    let mut events = runner.events(&handle).await.unwrap();
    let receipt = |id: &str| {
        ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    };
    let submit = |id: &str, class, origin, text: &str| {
        let runner = runner.clone();
        let request = DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: handle.id.clone(),
            class,
            origin,
            text: text.into(),
            caller: DeliveryCaller::Core,
            hold_limit: None,
        };
        let handle = handle.clone();
        async move { runner.submit(&handle, request).await.unwrap() }
    };
    let is_landed = |state: ReceiptState| matches!(state, ReceiptState::Landed { .. });

    // An idle steer starts a run and lands, with Unicode separators intact on both pipes.
    let text = "LIVE_STEER café\u{2028}two";
    submit("steer", DeliveryClass::Steer, DeliveryOrigin::Person, text).await;
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Succeeded);
    until("steer landed", || is_landed(receipt("steer"))).await;

    // A held run: a queue delivery waits in the module, a busy steer joins the run.
    submit(
        "held",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "HOLD_FOR_RELEASE first",
    )
    .await;
    until("first hold", || root.join("held-first").exists()).await;
    let queued = submit(
        "queue",
        DeliveryClass::Queue,
        DeliveryOrigin::Person,
        "LIVE_QUEUE",
    )
    .await;
    assert_eq!(queued.state, ReceiptState::Accepted);
    submit(
        "join",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "LIVE_JOIN",
    )
    .await;
    write(&root.join("release-first"), "");
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Succeeded);
    until("join landed", || is_landed(receipt("join"))).await;
    assert!(matches!(
        receipt("join"),
        ReceiptState::Landed {
            via: LandedVia::Native,
            ..
        }
    ));
    // The queue delivery was handed over only after the held run settled, so it ran as
    // a turn of its own.
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Succeeded);
    until("queue landed", || is_landed(receipt("queue"))).await;
    assert!(matches!(
        receipt("queue"),
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));

    // A notice lands as a custom_message keyed by details.delivery_id.
    let notice = "LIVE_NOTICE\nUnicode: café 🧭";
    write(&root.join("notice-n1"), notice);
    submit(
        "n1",
        DeliveryClass::Steer,
        DeliveryOrigin::SystemNotice,
        notice,
    )
    .await;
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Succeeded);
    until("notice landed", || is_landed(receipt("n1"))).await;

    // A provider failure settles with aborted:false; the stop reason makes it failed.
    submit(
        "fail",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "FAIL_BYTES",
    )
    .await;
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Failed);

    // Interrupt: the busy steer is withdrawn by clear_queue, then abort ends the run.
    submit(
        "abort",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "HOLD_FOR_RELEASE abort",
    )
    .await;
    until("abort hold", || root.join("held-abort").exists()).await;
    submit(
        "withdrawn",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "LIVE_WITHDRAWN",
    )
    .await;
    runner.interrupt_session(&handle).await.unwrap();
    assert_eq!(next_turn_end(&mut events).await, TurnOutcome::Interrupted);
    assert_eq!(receipt("withdrawn"), ReceiptState::OutcomeUnknown);
    assert_eq!(
        runner.withdrawn_by_interrupt(&handle).await.unwrap(),
        vec![DeliveryId("withdrawn".into())]
    );
    assert_eq!(
        runner.liveness(&handle).await.unwrap().unwrap().state,
        Liveness::Idle
    );

    // Transcript pages read back the person and notice rows stored above, in order.
    let page = runner.transcript(&handle, None).await.unwrap();
    let person: Vec<_> = page
        .messages
        .iter()
        .filter(|m| m.origin == DeliveryOrigin::Person)
        .map(|m| String::from_utf8(m.bytes.clone()).unwrap())
        .collect();
    assert_eq!(
        person,
        [
            text,
            "HOLD_FOR_RELEASE first",
            "LIVE_JOIN",
            "LIVE_QUEUE",
            "FAIL_BYTES",
            "HOLD_FOR_RELEASE abort"
        ]
    );
    assert!(page
        .messages
        .iter()
        .any(|m| m.origin == DeliveryOrigin::SystemNotice && m.bytes == notice.as_bytes()));

    let prompts = assert_wire_clean(&launcher.wire.lock().unwrap().clone());
    assert_eq!(prompts, 8);
    runner.close_session(&handle).await.unwrap();
    until("Pi exit on stdin close", || {
        !launcher.exits.lock().unwrap().is_empty()
    })
    .await;
    let exit = launcher.exits.lock().unwrap()[0];
    assert_eq!(
        exit,
        ExitReason::Exited,
        "Pi did not exit cleanly on stdin close"
    );
    let _ = provider.kill().await;
    assert_eq!(
        std::fs::read_dir(root.join("home")).unwrap().count(),
        0,
        "Pi wrote into HOME"
    );
}
