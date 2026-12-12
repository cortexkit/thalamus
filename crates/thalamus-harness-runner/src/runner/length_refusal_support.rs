//! Evidence collection shared by the opt-in real-host length-refusal observations.

use super::test_providers::Mc;
use serde_json::{json, Value};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
pub(crate) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    pub(crate) fn start() -> Self {
        let logs = Self::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .try_init()
            .expect("each observation runs in its own nextest process");
        logs
    }

    fn naming_any(&self, names: &[&str]) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| names.iter().any(|name| line.contains(name)))
            .map(str::to_owned)
            .collect()
    }
}

pub(crate) fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn spawn_port(mut command: Command) -> (Child, u16) {
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port = line.trim().parse().expect("stand-in published no port");
    (child, port)
}

pub(crate) struct Model {
    pub(crate) port: u16,
    proxy: Child,
    normal: Option<Child>,
    refusal: &'static str,
}

impl Drop for Model {
    fn drop(&mut self) {
        let _ = self.proxy.kill();
        let _ = self.proxy.wait();
        if let Some(normal) = self.normal.as_mut() {
            let _ = normal.kill();
            let _ = normal.wait();
        }
    }
}

impl Model {
    pub(crate) fn start(port: u16, upstream: u16, refusal: &'static str) -> Self {
        let mut command = Command::new("python3");
        command
            .arg(
                repo().join("crates/thalamus-harness-module/tests/support/length_refusal_model.py"),
            )
            .args([
                "--port",
                &port.to_string(),
                "--upstream",
                &upstream.to_string(),
            ])
            .args(["--refusal", refusal]);
        let (proxy, port) = spawn_port(command);
        Self {
            port,
            proxy,
            normal: None,
            refusal,
        }
    }

    /// Rebind the rig's unused model port, leaving the real host's launch unchanged.
    /// Normal answers still come from the rig's original stand-in implementation.
    pub(crate) fn replace(
        original: &mut Child,
        port: u16,
        script: &Path,
        refusal: &'static str,
    ) -> Self {
        original.kill().unwrap();
        original.wait().unwrap();
        let mut command = Command::new("python3");
        command.arg(script);
        let (normal, upstream) = spawn_port(command);
        let mut model = Self::start(port, upstream, refusal);
        model.normal = Some(normal);
        model
    }

    pub(crate) fn captures(&self) -> Value {
        let output = Command::new("curl")
            .args([
                "--fail",
                "--silent",
                &format!("http://127.0.0.1:{}/", self.port),
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "stand-in GET failed: {output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Snapshot compaction-provider calls while the first refusal is held, then release it.
    /// The offset separates calls recorded before release from those recorded afterward.
    pub(crate) async fn release_after_snapshot(&self, mc: &Mc) -> usize {
        if self.refusal == "none" {
            return mc.calls.lock().unwrap().len();
        }
        self.first_request().await;
        let before = mc.calls.lock().unwrap().len();
        self.release();
        before
    }

    /// Wait until the real host's first model request reached the stand-in, which holds
    /// its refusal until [`Self::release`].
    async fn first_request(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            if !self.captures()["captures"].as_array().unwrap().is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no first model request"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Let the held refusal go out.
    fn release(&self) {
        let status = Command::new("curl")
            .args([
                "--fail",
                "--silent",
                "-X",
                "POST",
                &format!("http://127.0.0.1:{}/release-refusal", self.port),
            ])
            .status()
            .unwrap();
        assert!(status.success(), "could not release the refusal");
    }

    /// Once the first model request is held, have `mc` answer every ride with a smaller
    /// view: a summary (`summary`) in place of everything through the session's first
    /// prompt, the newest entry the session's Setup named. Then release the refusal.
    pub(crate) async fn release_with_ride_view(&self, mc: &Mc, summary: &str) {
        use cortexkit_role_compaction::read::Role;
        use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
        self.first_request().await;
        let through = first_prompt_mid(mc).await;
        let view = View::seal(
            1,
            vec![
                Edit::new(
                    1,
                    EditOp::Insert {
                        at: InsertAt::Start,
                        message: InsertedMessage::new("head", Role::User, vec![summary.into()]),
                    },
                ),
                Edit::new(1, EditOp::Cut { through }),
            ],
        );
        *mc.ride_view.lock().unwrap() = Some(serde_json::to_value(view).unwrap());
        self.release();
    }

    pub(crate) fn evidence(&self) -> Value {
        let mut evidence = self.captures();
        let captures = evidence["captures"].as_array().unwrap();
        assert!(!captures.is_empty(), "the real host never called the model");
        let first_status = if self.refusal == "none" { 200 } else { 400 };
        assert_eq!(captures[0]["response_status"], first_status, "{evidence}");
        for request in &captures[1..] {
            assert_eq!(request["response_status"], 200, "{evidence}");
        }
        if self.refusal == "none" {
            assert_eq!(captures.len(), 1, "control must be one normal request");
        }
        let first_hash = captures[0]["sha256"].clone();
        let refused_at = evidence["refused_at_ms"].as_f64();
        let retries: Vec<Value> = captures.iter().skip(1).map(|request| json!({
            "after_refusal_ms": refused_at.map(|at| request["received_ms"].as_f64().unwrap() - at),
            "same_bytes_as_first": request["sha256"] == first_hash,
        })).collect();
        evidence["subsequent_requests"] = json!(retries);
        evidence
    }
}

/// The id of the entry holding [`FIRST_PROMPT`], as the session's compaction provider
/// was told of it before the first request was answered: an entry a notice carried
/// (Claude Code's step notices the prompt), else the newest entry the session's Setup
/// named (OpenCode 2 and Pi set up at the prompt's own step).
async fn first_prompt_mid(mc: &Mc) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let calls = mc.calls.lock().unwrap().clone();
        let noticed = calls.iter().find_map(|call| {
            call["params"]["entries"]
                .as_array()?
                .iter()
                .find(|entry| entry["parts"].to_string().contains(FIRST_PROMPT))?["mid"]
                .as_str()
                .map(str::to_owned)
        });
        if let Some(mid) = noticed {
            return mid;
        }
        if tokio::time::Instant::now() >= deadline {
            let setup = calls
                .iter()
                .rfind(|call| call["method"] == "compaction.setup")
                .expect("the step that sent the request set the session up");
            return setup["params"]["newest"]["mid"]
                .as_str()
                .unwrap_or_else(|| panic!("Setup named no newest entry: {setup}"))
                .to_owned();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The summary the ride's view puts in place of the refused history.
pub(crate) const SUMMARY: &str = "SUMMARY_AFTER_LENGTH_REFUSAL of the first turn.";
/// The first turn's prompt, which the view cuts away.
pub(crate) const FIRST_PROMPT: &str = "Observe one plain answer.";
/// The second turn's prompt.
pub(crate) const SECOND_PROMPT: &str = "Second turn after the refusal.";

impl Model {
    /// The bodies of the model requests the stand-in received after the refused one.
    pub(crate) fn later_bodies(&self) -> Vec<String> {
        self.captures()["captures"]
            .as_array()
            .unwrap()
            .iter()
            .skip(1)
            .map(|request| request["body"].to_string())
            .collect()
    }
}

/// The run ended `error` / `context_overflow` (llm-runner §6, §12.2) with the provider's
/// message, which holds `message`, and the host's own code `detail`; never
/// `context_ceiling`.
pub(crate) fn assert_context_overflow(status: &Value, message: &str, detail: &str) {
    assert_eq!(status["state"], "error", "{status}");
    let error = &status["error"];
    assert_eq!(error["class"], "permanent", "{status}");
    assert_eq!(error["provider_code"], "context_overflow", "{status}");
    assert_eq!(error["provider_detail_code"], detail, "{status}");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|text| text.contains(message)),
        "{status}"
    );
    assert!(status.get("reason").is_none(), "{status}");
    assert!(status.get("context_ceiling").is_none(), "{status}");
}

/// The params of the ride the session's compaction provider got after the refusal,
/// once the view it answered is kept for the session's next step (`kept` reads that).
/// Exactly one ride is asserted.
pub(crate) async fn ride_after_refusal(mc: &Mc, kept: impl Fn() -> bool) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while mc.calls_to("compaction.ride").is_empty() || !kept() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no ride, or its view wasn't kept: {:?}",
            mc.calls_to("compaction.ride")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(rides.len(), 1, "{rides:?}");
    rides[0]["params"].clone()
}

/// Whether session `reference`'s compaction state holds view 1, the ride's, waiting or
/// applied.
pub(crate) fn ride_view_kept(runner: &super::Runner, reference: &str) -> bool {
    runner
        .compaction()
        .and_then(|compaction| compaction.sessions.views(reference).ok())
        .is_some_and(|views| {
            views
                .pending
                .iter()
                .chain(views.applied.iter())
                .any(|view| view.version == 1)
        })
}

/// The second turn's first model request was rendered from the ride's view: it carries
/// the summary and the new prompt, and, when `refused_prompt_cut`, not the refused first
/// prompt.
pub(crate) fn assert_rendered_from_the_view(model: &Model, refused_prompt_cut: bool) {
    let bodies = model.later_bodies();
    assert!(!bodies.is_empty(), "the second turn sent no model request");
    assert!(bodies[0].contains(SUMMARY), "{}", bodies[0]);
    assert!(bodies[0].contains(SECOND_PROMPT), "{}", bodies[0]);
    if refused_prompt_cut {
        assert!(!bodies[0].contains(FIRST_PROMPT), "{}", bodies[0]);
    }
}

pub(crate) async fn emit(
    label: &str,
    session: &str,
    model: &Model,
    logs: &Logs,
    mc: &Mc,
    before: usize,
    facts: Value,
) {
    // Notice delivery is asynchronous; include statements through a stated observation tail.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let calls = mc.calls.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|call| call["method"] == "compaction.setup"),
        "Mc never received Setup"
    );
    let mut names = vec![session];
    if let Some(aliases) = facts["log_aliases"].as_array() {
        names.extend(aliases.iter().filter_map(Value::as_str));
    }
    let evidence = json!({
        "label": label, "session": session, "observation_tail_ms": 500,
        "model": model.evidence(), "compaction_calls": calls,
        "compaction_calls_after_refusal": if model.refusal == "none" { json!(null) } else { json!(&calls[before..]) },
        "session_logs": logs.naming_any(&names), "facts": facts,
    });
    println!("LENGTH_REFUSAL_EVIDENCE {evidence}");
}
