//! The OpenCode scaling benchmark's runner half: real OpenCode 1.18.35, our plugin and the
//! module's runner, on a session that already holds a long seeded history.
//!
//! The runner's contract asks that a model step cost only what was added since the last
//! step, never what the session already holds: on a session of 150,000 messages the median
//! step may be at most twice the median on one of 1,000, and memory must stay flat. Our own
//! target is that the plugin's transform hook adds at most 10 ms to OpenCode's step at p50
//! and p99. This test produces that evidence; it asserts nothing about the numbers, because
//! today's runner is measured as a baseline and is expected to miss them. It fails only
//! when the rig itself is broken: the first warm-up (before any seeded history) fails, or a
//! completed model step recorded no runner work, which means the counters are not
//! connected to the step path.
//!
//! It is opt-in and runs only through `probes/opencode-scaling/drive.py runner` (or `all`),
//! which runs it once per session length N, passing its parameters in `THALAMUS_SCALING_*`
//! variables, and later turns the raw files written here into the report. For one N it:
//!
//! 1. starts the scripted loopback model (`probes/opencode-scaling/fake_model.py`);
//! 2. starts a runner session whose plugin is `probes/opencode-scaling/timed-plugin.mjs`,
//!    the real plugin wrapped to time its transform hook into `THALAMUS_SCALING_HOOK_LOG`,
//!    with the runner's step hook installed as the module installs it, and lets one short
//!    warm-up turn create the host and its OpenCode session;
//! 3. copies the cached seeded session (N messages ending in a completed compaction marker,
//!    built once by `seed.py` through OpenCode's own import) into that session, because the
//!    runner can only drive a session it created itself;
//! 4. runs more warm-up turns, unmeasured, so the runner takes in the copied history once;
//! 5. records the module's per-step counters (`crate::step_cost`) over the measured turns,
//!    each K model steps of which K-1 are tool calls, with resident memory of OpenCode and
//!    of this process sampled by the model at every request.
//!
//! Every turn has its own time limit and the whole run a budget below nextest's 900 s
//! limit (`.config/nextest.toml`). A turn that does not finish is recorded with its cause
//! and ends the measurement; a failed warm-up after the copy skips the measured turns. The
//! evidence is saved after every phase, so even a run stopped from outside leaves what it
//! measured, and `meta.json` names how the run ended in `outcome`.
//!
//! The private OpenCode server is started through `probes/opencode-scaling/owner-watch.sh`,
//! which stops it and its process group when this test process dies, because a test killed
//! at nextest's limit never runs the module's shutdown and an OpenCode 1 server does not
//! notice its owner's death by itself. The driver then checks that nothing from the run's
//! private folder is still running (`drive.py` `survivors`).
use super::{tests::owner, *};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name} must be a number"))
        })
        .unwrap_or(default)
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// Stops a child process when dropped, so a failed run leaves no model server behind.
struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Params {
    executable: PathBuf,
    out: PathBuf,
    root: Option<PathBuf>,
    n: u64,
    w: u64,
    k: u64,
    turns: u64,
    seed: u64,
    /// The most any one turn may take.
    turn_timeout: Duration,
    /// The most the whole run may take, cleanup excluded.
    budget: Duration,
}

/// The step path as the module wires it (`wire::start_compaction`): a compaction service on
/// the runner and the runner's own step hook on the bridge, so each model step runs the
/// runner's real step (`Runner::compaction_step`). Sessions here name no compaction
/// provider, so the service never calls one; its routes and bus are inert stand-ins.
pub(super) fn production_steps(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
) -> Arc<dyn crate::bridge::shim::StepHook> {
    use crate::compaction::client::{Client, Error as ClientError, Transport};
    struct NoProvider;
    #[async_trait::async_trait]
    impl Transport for NoProvider {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
            Err(ClientError::Unavailable)
        }
    }
    struct NoRoutes;
    impl crate::compaction::service::Routes for NoRoutes {
        fn client(&self, _: &str, _: crate::compaction::service::Project<'_>) -> Client {
            Client::new(Arc::new(NoProvider))
        }
    }
    struct NoBus;
    #[async_trait::async_trait]
    impl crate::compaction::publisher::Bus for NoBus {
        async fn publish_advance(
            &self,
            _: &crate::compaction::contract::notice::AdvanceNotice,
        ) -> Result<(), &'static str> {
            Ok(())
        }
    }
    let compaction = crate::compaction::service::Compaction::open(
        store.clone(),
        crate::high_water::test_handle(store),
        Arc::new(NoRoutes),
        Arc::new(NoBus),
        Arc::new(|| crate::now().0),
    )
    .expect("the compaction service opens on the test store");
    runner.set_compaction(compaction);
    Arc::new(crate::runner::compaction::Steps(Arc::downgrade(runner)))
}

/// One runner method call that gives up at `until`. A runner wedged on a lock or a host
/// read must end the turn, not the whole test.
async fn call(
    runner: &Runner,
    binding: &Binding,
    method: &str,
    params: Value,
    until: Instant,
) -> Result<Value, String> {
    let body = json!({"method": method, "params": params}).to_string();
    match tokio::time::timeout_at(until, runner.dispatch(binding, body.as_bytes())).await {
        Err(_) => Err(format!(
            "{method} did not answer before the turn's time limit"
        )),
        Ok(Ok(text)) => Ok(serde_json::from_str::<Value>(&text).unwrap_or(Value::Null)),
        Ok(Err(refusal)) => Err(format!("{method} refused: {refusal:?}")),
    }
}

/// Send `prompt` and wait at most `limit` for its run to end. Never panics: today's runner
/// is measured as it is, and a refusal or a stall is evidence for the report. The answer's
/// `state` is the run's final state, or `refused`, `never_started` or `timed_out`, with
/// `cause` saying why for anything but a completed run.
async fn turn(
    runner: &Runner,
    binding: &Binding,
    send_id: &str,
    prompt: &str,
    limit: Duration,
) -> Value {
    let params = json!({"prompt": prompt, "send_id": send_id,
                        "model": {"provider": "probe", "model": "probe"}});
    let sent_ns = unix_ns();
    let until = Instant::now() + limit;
    let end = |state: &str, cause: String, extra: Value| {
        let mut out = json!({"send_id": send_id, "sent_ns": sent_ns, "ended_ns": unix_ns(),
                             "limit_s": limit.as_secs_f64(), "state": state, "cause": cause});
        if let (Some(out), Some(extra)) = (out.as_object_mut(), extra.as_object()) {
            out.extend(extra.clone());
        }
        out
    };
    // A send can answer `pending` with no run id while the host starts; replaying the same
    // send answers its current state and names the run once it has started.
    let run_id = loop {
        match call(runner, binding, "session.send", params.clone(), until).await {
            Ok(reply) if !reply["run_id"].is_null() => break reply["run_id"].clone(),
            Ok(reply) if reply["state"] == "pending" => {}
            Ok(reply) => {
                return end(
                    "refused",
                    "the send was answered without a run".into(),
                    json!({"reply": reply}),
                )
            }
            Err(cause) => return end("refused", cause, json!({})),
        }
        if Instant::now() >= until {
            return end(
                "never_started",
                "no run started before the turn's time limit".into(),
                json!({}),
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    loop {
        let status = match call(
            runner,
            binding,
            "run.status",
            json!({"run_id": run_id}),
            until,
        )
        .await
        {
            Ok(status) => status,
            Err(cause) => return end("timed_out", cause, json!({"run_id": run_id})),
        };
        match status["state"].as_str() {
            Some("active" | "paused") => {}
            Some("completed") => {
                return end(
                    "completed",
                    String::new(),
                    json!({"run_id": run_id, "status": status}),
                )
            }
            other => {
                let state = other.unwrap_or("unknown").to_owned();
                return end(
                    &state,
                    format!("the run ended {state}"),
                    json!({"run_id": run_id, "status": status}),
                );
            }
        }
        if Instant::now() >= until {
            return end(
                "timed_out",
                "the run did not end before the turn's time limit".into(),
                json!({"run_id": run_id, "status": status}),
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `python3 probes/opencode-scaling/seed.py graft ...`, whose stdout is one JSON object,
/// given at most until `until` before the child is killed.
async fn graft(
    repo: &Path,
    params: &Params,
    target_db: &Path,
    session: &str,
    until: Instant,
) -> Result<Value, String> {
    let mut command = std::process::Command::new("python3");
    command
        .arg(repo.join("probes/opencode-scaling/seed.py"))
        .arg("graft")
        .args(["--n", &params.n.to_string(), "--w", &params.w.to_string()])
        .args(["--seed", &params.seed.to_string()])
        .arg("--target-db")
        .arg(target_db)
        .args(["--session", session])
        .env("THALAMUS_OPENCODE_BIN", &params.executable)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if let Some(root) = &params.root {
        command.arg("--root").arg(root);
    }
    let mut child = command
        .spawn()
        .map_err(|error| format!("python3 could not run seed.py: {error}"))?;
    // Polled rather than waited on, so a graft that outlasts the budget is killed instead
    // of holding the run past it.
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("seed.py graft did not finish within the run's budget".into());
            }
        }
    }
    let output = child
        .wait_with_output()
        .map_err(|error| format!("seed.py graft output unreadable: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "seed.py graft failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| format!("seed.py printed no manifest: {e}"))
}

/// The run's evidence folder, written after every phase.
struct Evidence {
    dir: PathBuf,
    meta: Value,
}

impl Evidence {
    fn save(&self) {
        std::fs::write(
            self.dir.join("meta.json"),
            serde_json::to_vec_pretty(&self.meta).unwrap(),
        )
        .unwrap();
    }
    fn save_module(&self, steps: &[crate::step_cost::StepRecord]) {
        std::fs::write(
            self.dir.join("module.json"),
            serde_json::to_vec_pretty(&json!({"steps": steps,
                "module_pid": self.meta["module_pid"], "opencode_pid": self.meta["opencode_pid"]}))
            .unwrap(),
        )
        .unwrap();
    }
    /// Record how the run ended and save.
    fn end(&mut self, outcome: &str, cause: impl Into<String>) {
        self.meta["outcome"] = json!(outcome);
        self.meta["cause"] = json!(cause.into());
        self.meta["ended_ns"] = json!(unix_ns());
        self.save();
    }
}

/// Everything one run starts, so cleanup can stop it whatever phase the run reached.
struct Live {
    _model: Kill,
    model_url: String,
    root: PathBuf,
    manager: Arc<crate::opencode::Manager>,
    runner: Arc<Runner>,
    binding: Binding,
    /// OpenCode's process group, once the host is known: the last resort if the manager
    /// cannot stop it in time.
    host_group: Option<u32>,
}

impl Live {
    /// Stop the host and the runner within a bounded time, then remove the scratch folder.
    async fn stop(self) {
        let until = Instant::now() + Duration::from_secs(20);
        let _ = call(
            &self.runner,
            &self.binding,
            "harness.delete",
            json!({}),
            until,
        )
        .await;
        let stopped = tokio::time::timeout(Duration::from_secs(30), self.manager.shutdown()).await;
        if stopped.is_err() {
            if let Some(group) = self.host_group {
                // `kill` with a negative id signals the whole process group: the private
                // host and every tool process it started.
                let _ = std::process::Command::new("kill")
                    .args(["-s", "KILL", "--", &format!("-{group}")])
                    .status();
            }
        }
        drop(self.runner);
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// A launcher, written into `root`, that starts `executable` through
/// `probes/opencode-scaling/owner-watch.sh` with this process as the owner: if this test
/// process is killed (nextest's time limit), the module's shutdown never runs, and the
/// launcher stops the private OpenCode server and its process group instead. The host
/// clears the environment when it asks for OpenCode's version, so everything the launcher
/// needs is written into it rather than passed in variables. `root` goes on the command
/// line so the driver can find a server that survived anyway.
fn owner_watched(repo: &Path, root: &Path, executable: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let quote = |path: &Path| format!("'{}'", path.display().to_string().replace('\'', "'\\''"));
    let watch = repo.join("probes/opencode-scaling/owner-watch.sh");
    let launcher = root.join("opencode-owner-watched");
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nexec /bin/sh {} {} {} {} \"$@\"\n",
            quote(&watch),
            std::process::id(),
            quote(root),
            quote(executable)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).unwrap();
    launcher
}

async fn start(repo: &Path, params: &Params, n: u64, root: PathBuf) -> Live {
    let mut model = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode-scaling/fake_model.py"))
        .args(["--steps", &params.k.to_string()])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("python3 runs the fake model");
    let mut line = String::new();
    std::io::BufReader::new(model.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port: u16 = line
        .trim()
        .parse()
        .expect("the fake model printed its port");
    assert_ne!(port, 9999, "port 9999 is the operator's");
    let model_url = format!("http://127.0.0.1:{port}");

    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: owner_watched(repo, &root, &params.executable),
        plugin: repo.join("probes/opencode-scaling/timed-plugin.mjs"),
        // A context far above the seeded window, so neither OpenCode nor the runner stops
        // a step at a context ceiling; the fake model reports tiny usage either way.
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{
            "npm":"@ai-sdk/openai-compatible","name":"Loopback scaling model",
            "options":{"baseURL":format!("{model_url}/v1"),"apiKey":"fake"},
            "models":{"probe":{"name":"Scaling probe","limit":{"context":2_000_000,"output":4096}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
    };
    let manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            config,
            root.clone(),
            ledger.clone(),
            Arc::new(crate::health::Health::default()),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    manager.set_step_hook(production_steps(&runner, &store));
    let _watcher = runner.spawn_watcher();
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new(&project, "opencode", format!("scaling-{n}"));
    Live {
        _model: Kill(model),
        model_url,
        root,
        manager,
        runner,
        binding,
        host_group: None,
    }
}

/// Record, from the first warm-up to the last measured turn, what one N costs. Returns the
/// module's step records; `evidence.meta["outcome"]` says how far it got.
async fn measure(
    repo: &Path,
    params: &Params,
    live: &mut Live,
    evidence: &mut Evidence,
) -> Vec<crate::step_cost::StepRecord> {
    let deadline = Instant::now() + params.budget;
    let limit = || {
        params
            .turn_timeout
            .min(deadline.saturating_duration_since(Instant::now()))
    };
    let first = turn(
        &live.runner,
        &live.binding,
        "warm-0",
        "SCALING_WARMUP 0",
        limit(),
    )
    .await;
    evidence.meta["warmups"] = json!([first.clone()]);
    if first["state"] != "completed" {
        let cause = format!(
            "the first warm-up, before any seeded history, ended {}: {}",
            first["state"], first["cause"]
        );
        evidence.end("first_warmup_failed", cause);
        return Vec::new();
    }
    let until = Instant::now() + Duration::from_secs(30);
    let record = match live.runner.session(&live.binding.session_ref().unwrap()) {
        Ok(Some(record)) if record.host.is_some() => record,
        _ => {
            evidence.end("host_unknown", "the runner holds no host for the session");
            return Vec::new();
        }
    };
    let native = record.host.as_ref().unwrap().native_id.0.clone();
    let Ok((_, host, _)) =
        tokio::time::timeout_at(until, live.manager.runner_test_endpoint(&record.key)).await
    else {
        evidence.end("host_unknown", "the manager did not name the host in time");
        return Vec::new();
    };
    live.host_group = Some(host.process.group);
    evidence.meta["opencode_pid"] = json!(host.process.pid);
    let data = host.state_dir.join("data/opencode");
    let databases: Vec<PathBuf> = std::fs::read_dir(&data)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "db"))
                .collect()
        })
        .unwrap_or_default();
    if databases.len() != 1 {
        evidence.end(
            "host_unknown",
            format!("expected one OpenCode database in {data:?}, found {databases:?}"),
        );
        return Vec::new();
    }
    let grafted_ns = unix_ns();
    let manifest = match graft(repo, params, &databases[0], &native, deadline).await {
        Ok(manifest) => manifest,
        Err(cause) => {
            evidence.end("graft_failed", cause);
            return Vec::new();
        }
    };
    std::fs::write(
        evidence.dir.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    evidence.meta["adopt"] =
        json!({"graft": manifest["graft"], "grafted_ns": grafted_ns, "warmups_after_graft": []});
    evidence.save();
    // The runner takes in the copied history on its next observation; these turns give it
    // that chance outside the measured steps.
    for index in 1..3 {
        let warm = turn(
            &live.runner,
            &live.binding,
            &format!("warm-{index}"),
            &format!("SCALING_WARMUP {index}"),
            limit(),
        )
        .await;
        let ms = (warm["ended_ns"].as_f64().unwrap_or(0.0)
            - warm["sent_ns"].as_f64().unwrap_or(0.0))
            / 1e6;
        evidence.meta["adopt"]["warmups_after_graft"]
            .as_array_mut()
            .unwrap()
            .push(json!({"state": warm["state"], "cause": warm["cause"], "ms": ms}));
        evidence.meta["warmups"]
            .as_array_mut()
            .unwrap()
            .push(warm.clone());
        evidence.save();
        if warm["state"] != "completed" {
            let cause = format!(
                "warm-up {index} after the seeded history was copied in ended {}: {}; the measured turns were skipped",
                warm["state"], warm["cause"]
            );
            evidence.end("adoption_failed", cause);
            return Vec::new();
        }
    }

    let model_url = live.model_url.clone();
    let pids = json!({"pids": {"opencode": host.process.pid, "module": std::process::id()}});
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        super::real_system_tests::http(&format!("{model_url}/control"), None, "POST", pids),
    )
    .await;
    crate::step_cost::start();
    evidence.meta["prompts"] = json!([]);
    for index in 0..params.turns {
        let label = format!("runner-n{}-t{index}", params.n);
        let mut result = turn(
            &live.runner,
            &live.binding,
            &format!("measure-{index}"),
            &format!("SCALING_TURN {label}"),
            limit(),
        )
        .await;
        result["label"] = json!(label);
        let done = result["state"] == "completed";
        let cause = format!(
            "measured turn {index} ended {}: {}",
            result["state"], result["cause"]
        );
        evidence.meta["prompts"]
            .as_array_mut()
            .unwrap()
            .push(result);
        evidence.save_module(&crate::step_cost::snapshot());
        evidence.save();
        if !done {
            let steps = crate::step_cost::finish();
            evidence.end("turn_failed", cause);
            return steps;
        }
    }
    let steps = crate::step_cost::finish();
    evidence.end("completed", "");
    steps
}

async fn run_one(repo: &Path, params: &Params) {
    let n = params.n;
    let dir = params.out.join(format!("runner-n{n}"));
    std::fs::create_dir_all(&dir).unwrap();
    for stale in [
        "hooks.jsonl",
        "module.json",
        "model.json",
        "meta.json",
        "manifest.json",
    ] {
        let _ = std::fs::remove_file(dir.join(stale));
    }
    // The private host inherits this process's environment (minus OpenCode, bridge and
    // credential variables), which is how the timing wrapper learns where to write. Set
    // before the host starts; nothing else in this process reads it.
    std::env::set_var("THALAMUS_SCALING_HOOK_LOG", dir.join("hooks.jsonl"));
    // The private host's folder. Named in the evidence before anything starts, so the
    // driver can find and stop the host's server if this process is killed mid-run.
    let root = crate::tests::scratch::scratch("real-opencode1-scaling");
    let mut evidence = Evidence {
        dir,
        meta: json!({
            "mode": "runner", "n": n, "w": params.w, "k": params.k, "turns": params.turns,
            "seed": params.seed, "turn_timeout_s": params.turn_timeout.as_secs(),
            "budget_s": params.budget.as_secs(), "module_pid": std::process::id(),
            "build": if cfg!(debug_assertions) { "debug" } else { "release" },
            "scratch_root": root, "opencode_bin": params.executable,
            "started_ns": unix_ns(), "outcome": "running", "warmups": [], "prompts": [],
        }),
    };
    evidence.save();
    let _recording = crate::step_cost::EXCLUSIVE.lock().await;
    let mut live = start(repo, params, n, root).await;
    let steps = measure(repo, params, &mut live, &mut evidence).await;
    evidence.save_module(&steps);
    let log = tokio::time::timeout(
        Duration::from_secs(30),
        super::real_system_tests::http(
            &format!("{}/log", live.model_url),
            None,
            "GET",
            Value::Null,
        ),
    )
    .await
    .unwrap_or(Value::Null);
    std::fs::write(
        evidence.dir.join("model.json"),
        serde_json::to_vec_pretty(&log).unwrap(),
    )
    .unwrap();
    std::env::remove_var("THALAMUS_SCALING_HOOK_LOG");
    live.stop().await;

    // The rig's own failures, after the evidence is saved.
    assert_ne!(
        evidence.meta["outcome"], "first_warmup_failed",
        "the runner could not finish a turn on an empty session: {}",
        evidence.meta["cause"]
    );
    let unwired = crate::step_cost::unwired(&steps);
    assert!(
        unwired.is_empty(),
        "{} completed model steps recorded no runner work at all (step records {unwired:?}): \
         the module's counters are not connected to the step path, so every counter in \
         this run is meaningless",
        unwired.len()
    );
    let measured = evidence.meta["prompts"]
        .as_array()
        .map(|prompts| prompts.iter().filter(|p| p["state"] == "completed").count())
        .unwrap_or(0);
    let stepped = steps.iter().filter(|s| s.last && s.status == 200).count();
    assert!(
        measured == 0 || stepped >= measured,
        "{measured} measured turns completed but only {stepped} model steps reached the \
         module's step route: the recorder is not on the step path"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN and THALAMUS_SCALING_OUT; run through probes/opencode-scaling/drive.py"]
async fn real_opencode1_scaling_step_cost() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let params = Params {
        // Absolute, because the owner-watch launcher starts it from another folder.
        executable: std::path::absolute(
            std::env::var_os("THALAMUS_OPENCODE_BIN")
                .expect("set THALAMUS_OPENCODE_BIN to OpenCode 1.18.35"),
        )
        .expect("THALAMUS_OPENCODE_BIN resolves"),
        // Absolute, because OpenCode writes the hook log from its own working folder.
        out: std::path::absolute(
            std::env::var_os("THALAMUS_SCALING_OUT")
                .expect("set THALAMUS_SCALING_OUT to the evidence folder"),
        )
        .expect("THALAMUS_SCALING_OUT resolves"),
        root: std::env::var_os("THALAMUS_SCALING_ROOT").map(PathBuf::from),
        n: env_number("THALAMUS_SCALING_N", 1_000),
        w: env_number("THALAMUS_SCALING_W", 200),
        k: env_number("THALAMUS_SCALING_K", 8),
        turns: env_number("THALAMUS_SCALING_TURNS", 4),
        seed: env_number("THALAMUS_SCALING_SEED", 1),
        turn_timeout: Duration::from_secs(env_number("THALAMUS_SCALING_TURN_TIMEOUT", 150)),
        // nextest stops a test at 900 s (`.config/nextest.toml`); this leaves room for the
        // host's start, cleanup and saving the evidence.
        budget: Duration::from_secs(env_number("THALAMUS_SCALING_BUDGET", 720)),
    };
    eprintln!("scaling runner run, N={}", params.n);
    run_one(&repo, &params).await;
}
