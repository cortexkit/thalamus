//! Measurements of real Claude Code 2.1.328 for the runner's proposed structured-output tool.
//! In that contract, `submit_tool` mode offers a schema-validating `submit_result` tool whose
//! call ends the run. This probe measures native sibling-call dispatch and turn endings only.
//!
//! This is deliberately a probe, not an implementation of structured output. The production
//! host and journal reader drive Claude Code. A private loopback server supplies scripted
//! Anthropic replies and three MCP tools, recording exact SSE and MCP payloads with timestamps.
//! Set `THALAMUS_CC_STRUCTURED_OUTPUT_REPORT` to retain the full JSON evidence report.

use super::*;
use std::time::Duration;

struct Standins {
    out: PathBuf,
    model: u16,
    mcp: u16,
    _process: Kill,
}

impl Standins {
    fn start(root: &Path, read_only: bool) -> Self {
        use std::io::BufRead;
        let out = root.join("structured-output-probe");
        std::fs::create_dir_all(&out).unwrap();
        let mut command = std::process::Command::new("python3");
        command
            .arg(repo().join("probes/claude-code-linux/structured-output-probe.py"))
            .arg("--out")
            .arg(&out)
            .stdout(std::process::Stdio::piped());
        if read_only {
            command.arg("--read-only");
        }
        let mut process = command.spawn().unwrap();
        let mut line = String::new();
        std::io::BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports: Value = serde_json::from_str(&line).unwrap();
        Self {
            out,
            model: ports["model"].as_u64().unwrap() as u16,
            mcp: ports["mcp"].as_u64().unwrap() as u16,
            _process: Kill(process),
        }
    }
}

struct Case {
    rig: Rig,
    standins: Standins,
    stdout: PathBuf,
}

impl Case {
    async fn start(label: &str, read_only: bool) -> Self {
        let root = crate::tests::scratch::scratch(label);
        std::fs::create_dir_all(&root).unwrap();
        let standins = Standins::start(&root, read_only);
        let stdout = root.join("claude-stdout.jsonl");
        let wrapper = root.join("capture-claude");
        let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
        // Keep every native result line, including those from the later --resume process.
        std::fs::write(
            &wrapper,
            format!("#!/bin/bash\nexec {executable:?} \"$@\" > >(tee -a {stdout:?})\n"),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let rig = Rig::start_running(root, None, &json!({}), wrapper).await;
        let case = Self {
            rig,
            standins,
            stdout,
        };
        case.install_standins();
        case
    }

    fn install_standins(&self) {
        self.rig
            .host
            .set_gateway(format!("http://127.0.0.1:{}", self.standins.model));
        #[cfg(feature = "test-support")]
        self.rig.host.use_direct_model_standin();
        // Admission and launch bookkeeping still use the module's real MCP Server. Only the
        // HTTP endpoint is replaced, so the probe can vary readOnlyHint and retain raw calls.
        self.rig.host.set_tools(Tools {
            server: self.rig.mcp.clone(),
            url: format!("http://127.0.0.1:{}", self.standins.mcp),
            lane: mcp::ModuleLane::new(self.rig.runner.clone(), self.rig.ledger.clone()),
        });
    }

    fn events(&self) -> Vec<Value> {
        json_lines(&self.standins.out.join("probe-events.jsonl"))
    }

    fn requests(&self) -> Vec<Value> {
        json_lines(&self.standins.out.join("requests.jsonl"))
            .into_iter()
            .map(|entry| {
                let raw = entry["body"].as_str().unwrap_or_default().to_owned();
                let body = serde_json::from_str(&raw).unwrap_or(Value::Null);
                json!({"seq": entry["seq"], "t": entry["t"], "kind": entry["kind"],
                    "path": entry["path"], "raw_body": raw, "body": body})
            })
            .collect()
    }

    fn results(&self) -> Vec<Value> {
        json_lines(&self.stdout)
            .into_iter()
            .filter(|event| event["type"] == "result")
            .collect()
    }

    async fn wait_status(&self, binding: &super::super::Binding, run: &Value) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let status = self
                .rig
                .call(binding, "run.status", json!({"run_id": run}))
                .await;
            if !matches!(status["state"].as_str(), Some("active" | "paused")) {
                return status;
            }
            if tokio::time::Instant::now() >= deadline {
                return json!({"state": "probe_timeout", "last_status": status});
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn send_initial(&self, binding: &super::super::Binding, send: Value) -> (Value, Value) {
        let run = self.rig.start_run(binding, send).await;
        let status = self.wait_status(binding, &run).await;
        (run, status)
    }

    async fn send_following(&self, binding: &super::super::Binding, send: Value) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let last = self.rig.call(binding, "session.send", send.clone()).await;
            if !last["run_id"].is_null() {
                return self.wait_status(binding, &last["run_id"]).await;
            }
            if tokio::time::Instant::now() >= deadline {
                return json!({"state": "not_started", "last_send_reply": last});
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn read(&self, binding: &super::super::Binding) -> Value {
        // Leave one busy-poll interval for the final journal lines, then exercise the same
        // dispatch surface as an app rather than reading the store's rows directly.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let body =
            json!({"method":"session.read", "params":{"from_ordinal":1,"limit":200}}).to_string();
        match self.rig.runner.dispatch(binding, body.as_bytes()).await {
            Ok(text) => serde_json::from_str(&text).unwrap(),
            Err(refusal) => json!({"refusal": format!("{refusal:?}")}),
        }
    }

    async fn initial_evidence(
        &self,
        binding: &super::super::Binding,
        run: Value,
        status: Value,
    ) -> Value {
        let reference = binding.session_ref().unwrap();
        let file = super::media::session_file(&self.rig, &reference);
        let session_read = self.read(binding).await;
        let journal = std::fs::read_to_string(file).unwrap_or_default();
        json!({
            "run_id": run,
            "run_status": status,
            "process_starts": self.rig.host.process_starts(&reference),
            "events": self.events(),
            "requests": self.requests(),
            "stream_json_results": self.results(),
            "session_file_lines": journal.lines().map(str::to_owned).collect::<Vec<_>>(),
            "session_read": session_read,
        })
    }

    async fn resume(&mut self) {
        self.rig.restart().await;
        self.install_standins();
    }
}

fn json_lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn continuation(case: &Case, status: Value, request_offset: usize, result_offset: usize) -> Value {
    let requests = case.requests();
    let results = case.results();
    json!({
        "run_status": status,
        "new_requests": requests[request_offset..],
        "new_stream_json_results": results[result_offset..],
    })
}

async fn dispatch_case(read_only: bool) -> Value {
    let label = if read_only {
        "read_only"
    } else {
        "not_read_only"
    };
    let case = Case::start(
        &format!("real-claude-code-structured-output-dispatch-{label}"),
        read_only,
    )
    .await;
    let binding = case.rig.binding(&format!("cc-dispatch-{label}"));
    let (run, status) = case
        .send_initial(
            &binding,
            json!({"prompt": format!("[[script:probe-dispatch]] DISPATCH_{label}"),
                "send_id": "dispatch", "model": model(), "plan": plan()}),
        )
        .await;
    json!({"case": label, "readOnlyHint": read_only,
        "initial": case.initial_evidence(&binding, run, status).await})
}

async fn interrupt_held_request(case: &Case, binding: &super::super::Binding) {
    let held = case.standins.out.join("request-held");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !held.exists() {
        assert!(tokio::time::Instant::now() < deadline, "no held request");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    use crate::runner::host::Host as _;
    let record = case
        .rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let target = record.host.clone().expect("the session has a host");
    case.rig
        .host
        .interrupt(&record.key, &target.id)
        .await
        .expect("write Claude Code's interrupt control request");
}

async fn ending_case(action: &str) -> Value {
    let case_label = format!("real-claude-code-structured-output-ending-{action}");
    let mut case = Case::start(&case_label, false).await;
    let binding = case.rig.binding(&format!("cc-ending-{action}"));
    let run = case
        .rig
        .start_run(
            &binding,
            json!({"prompt": format!("[[script:probe-{action}]] ENDING_{action}"),
                "send_id": "ending", "model": model(), "plan": plan()}),
        )
        .await;
    if action == "interrupt" {
        interrupt_held_request(&case, &binding).await;
    }
    let status = case.wait_status(&binding, &run).await;
    if action == "interrupt" {
        std::fs::write(case.standins.out.join("release-held-request"), "go").unwrap();
    }
    let initial = case.initial_evidence(&binding, run, status).await;
    if action == "interrupt" && initial["run_status"]["reason"] == "host_interrupted" {
        let result = case
            .rig
            .call(&binding, "run.result", json!({"run_id":initial["run_id"]}))
            .await;
        super::structured_output::sample("host-interrupted", &initial["run_status"], &result);
    }
    let request_offset = case.requests().len();
    let result_offset = case.results().len();
    let reference = binding.session_ref().unwrap();
    let starts = case.rig.host.process_starts(&reference);
    let same_status = case
        .send_following(
            &binding,
            json!({"prompt": format!("[[script:probe-follow]] FOLLOW_SAME_{action}"),
                "send_id": "follow-same"}),
        )
        .await;
    let same_after = case.rig.host.process_starts(&reference);
    let mut same = continuation(&case, same_status, request_offset, result_offset);
    same["process_starts_before"] = json!(starts);
    same["process_starts_after"] = json!(same_after);
    let same_request_offset = case.requests().len();
    let same_result_offset = case.results().len();
    case.resume().await;
    let resume_status = case
        .send_following(
            &binding,
            json!({"prompt": format!("[[script:probe-resume]] FOLLOW_RESUME_{action}"),
                "send_id": "follow-resume"}),
        )
        .await;
    let mut resumed = continuation(
        &case,
        resume_status,
        same_request_offset,
        same_result_offset,
    );
    resumed["process_starts_after"] = json!(case.rig.host.process_starts(&reference));
    json!({"case": action, "initial": initial, "following_same_process_attempt": same,
        "following_resume": resumed})
}

fn retain_report(report: &Value) {
    if let Some(path) = std::env::var_os("THALAMUS_CC_STRUCTURED_OUTPUT_REPORT") {
        let path = PathBuf::from(path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, serde_json::to_vec_pretty(report).unwrap()).unwrap();
        println!("CLAUDE_CODE_STRUCTURED_OUTPUT_REPORT {}", path.display());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_empty_end_turn_completes() {
    let evidence = ending_case("empty").await;
    let initial = &evidence["initial"];
    assert_eq!(
        initial["stream_json_results"][0]["terminal_reason"],
        "completed"
    );
    assert_eq!(initial["stream_json_results"][0]["result"], "");
    assert_eq!(
        initial["run_status"]["state"], "completed",
        "{}",
        initial["run_status"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_module_interrupt_does_not_report_host_exit() {
    let evidence = ending_case("interrupt").await;
    let initial = &evidence["initial"];
    let following = &evidence["following_same_process_attempt"];
    assert_eq!(
        following["process_starts_before"],
        following["process_starts_after"]
    );
    assert_eq!(following["run_status"]["state"], "completed");
    assert_eq!(initial["run_status"]["state"], "interrupted");
    assert_eq!(
        initial["run_status"]["reason"], "host_interrupted",
        "{}",
        initial["run_status"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement probe: needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; private loopback model and MCP"]
async fn real_claude_code_structured_output_dispatch_and_turn_endings() {
    let only = std::env::var("THALAMUS_CC_STRUCTURED_OUTPUT_ONLY").unwrap_or_default();
    assert!(
        matches!(
            only.as_str(),
            "" | "dispatch" | "endings" | "http400" | "empty" | "interrupt"
        ),
        "unknown probe selection {only:?}"
    );
    let mut report = json!({
        "claude_code_version": crate::claude_code::process::PINNED_VERSION,
        "selection": if only.is_empty() { "all" } else { &only },
        "dispatch": [],
        "turn_endings": [],
    });
    if only.is_empty() || only == "dispatch" {
        for read_only in [true, false] {
            report["dispatch"]
                .as_array_mut()
                .unwrap()
                .push(dispatch_case(read_only).await);
            retain_report(&report);
        }
    }
    for action in ["http400", "empty", "interrupt"] {
        if only.is_empty() || only == "endings" || only == action {
            report["turn_endings"]
                .as_array_mut()
                .unwrap()
                .push(ending_case(action).await);
            retain_report(&report);
        }
    }
    for case in report["dispatch"].as_array().unwrap() {
        println!(
            "CLAUDE_CODE_STRUCTURED_OUTPUT_DISPATCH {} {}",
            case["case"], case["initial"]["run_status"]
        );
    }
    for case in report["turn_endings"].as_array().unwrap() {
        println!(
            "CLAUDE_CODE_STRUCTURED_OUTPUT_ENDING {} initial={} same={} resume={}",
            case["case"],
            case["initial"]["run_status"],
            case["following_same_process_attempt"]["run_status"],
            case["following_resume"]["run_status"]
        );
    }
}
