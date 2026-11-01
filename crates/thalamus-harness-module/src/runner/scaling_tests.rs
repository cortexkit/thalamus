//! The OpenCode scaling benchmark's runner half: real OpenCode 1.18.35, our plugin and the
//! module's runner, on a session whose host already holds a long finished history.
//!
//! The runner's contract asks that a model step cost only what was added since the last
//! step, never what the session already holds. The acceptance gate compares, on the same
//! scripted model and turns: stock OpenCode on 1,000 messages (driven by `drive.py`), this
//! runner on 1,000 messages with no cut, and this runner on 150,000 messages behind a cut
//! that leaves a window of about 1,000. This test produces the runner's evidence; it
//! asserts nothing about the numbers. It fails only when the rig itself is broken: the
//! first warm-up fails, or no model step recorded any runner work, which means the
//! counters are not connected to the step path.
//!
//! It is opt-in and runs only through `probes/opencode-scaling/drive.py runner` (or `all`),
//! which runs it once per session length N, passing its parameters in `THALAMUS_SCALING_*`
//! variables, and later turns the raw files written here into the report. For one N it:
//!
//! 1. starts the scripted loopback model (`probes/opencode-scaling/fake_model.py`) and a
//!    runner wired as the module wires it (`Manager::set_runner`), hosting a scripted
//!    compaction provider that answers Setup and serves the views this test publishes;
//! 2. sends a short warm-up turn whose plan names that provider, which creates the private
//!    host and its OpenCode session; the plugin is `probes/opencode-scaling/timed-plugin.mjs`,
//!    the real plugin wrapped to time its transform hook into `THALAMUS_SCALING_HOOK_LOG`;
//! 3. waits for the runner to park the idle host (a short `THALAMUS_OPENCODE_IDLE_MS`), then
//!    seeds the stopped host's own session with N finished messages through the real
//!    `opencode import`, run in that host's environment and folder
//!    (`seed.py import-into`); the messages follow the first turn;
//! 4. sends a warm-up turn, which relaunches the host; the hook then hands the runner the
//!    whole uncompacted session once, and the runner takes in every finished message;
//! 5. when N is above the window W, publishes a view that cuts after the message just
//!    before the newest W, through the runner's normal cut path: the provider's view
//!    reaches `Runner::compaction_deliver`, the runner prepares the cut, and the next
//!    model hook activates it and writes OpenCode's native marker pair; from then on
//!    OpenCode's own loading hands the hook only the window;
//! 6. runs a few more unmeasured warm-up turns at either size, then records the module's
//!    per-step counters (`crate::step_cost`) over the measured turns, each K model steps
//!    of which K-1 are tool calls, with resident memory of OpenCode and of this process
//!    sampled by the model at every request.
//!
//! Every turn has its own time limit and the whole run a budget. A turn that does not
//! finish is recorded with its cause and ends the measurement. The evidence is saved
//! after every phase, so even a run stopped from outside leaves what it measured, and
//! `meta.json` names how the run ended in `outcome`.
//!
//! The private OpenCode server is started through `probes/opencode-scaling/owner-watch.sh`,
//! which stops it when this test process dies, because a killed test never runs the
//! module's shutdown and an OpenCode 1 server does not notice its owner's death by itself.
//! The driver then checks that nothing from the run's private folder is still running
//! (`drive.py` `survivors`).
#![cfg(target_os = "linux")]
use super::{tests::owner, *};
use crate::compaction::{
    client::{Client, Error as ClientError, Transport},
    contract::{
        lineage::MessageRef,
        notice::ViewReady,
        view::{CompactionView, ViewCut, ViewRange},
    },
    service::{Compaction, Project, Routes},
};
use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

/// How long the host must sit idle before the runner parks it. Short, so the run does
/// not wait a minute before seeding; long enough that no gap between turns reaches it.
const IDLE_MS: &str = "15000";

/// The compaction provider named in the plan, as the module's tests name it.
const PROVIDER: &str = "magic-context";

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

/// The compaction provider the plan names, answering on the runner's provider route with
/// the contract's wire shapes. Setup answers ready with an empty head and no context
/// ceiling, so no step ever waits on a ceiling; `view.get` serves the views this test
/// publishes; a ride answers `nothing`.
#[derive(Default)]
struct ScriptedProvider {
    views: Mutex<BTreeMap<u64, CompactionView>>,
    /// The provider methods the runner called, in order, for the evidence.
    calls: Mutex<Vec<String>>,
}
struct ProviderRoute(Arc<ScriptedProvider>);
#[async_trait::async_trait]
impl Transport for ProviderRoute {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
        let body: Value = serde_json::from_slice(&body).map_err(|_| ClientError::Unavailable)?;
        let method = body["method"].as_str().unwrap_or_default().to_owned();
        self.0.calls.lock().unwrap().push(method.clone());
        let params = &body["params"];
        let answer = match method.as_str() {
            "role.describe" => json!({"majors":[{"version":"compaction-provider/v1",
                "ops":crate::compaction::contract::REQUIRED_OPS}],
                "implementation_version":"scaling","capabilities":[]}),
            "compaction.setup" => json!({"answer":"ready","request_id":params["request_id"],
                "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},
                "replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]}}),
            "view.get" => match params["view_version"]
                .as_u64()
                .and_then(|version| self.0.views.lock().unwrap().get(&version).cloned())
            {
                Some(view) => json!({"answer":"view","view":view}),
                None => json!({"answer":"refuse","code":"unknown_version","reason":"none"}),
            },
            "compaction.ride" => json!({"answer":"nothing"}),
            _ => json!({}),
        };
        Ok(answer.to_string().into_bytes())
    }
}
struct ProviderRoutes(Arc<ScriptedProvider>);
impl Routes for ProviderRoutes {
    fn client(&self, _provider: &str, _project: Project<'_>) -> Client {
        Client::new(Arc::new(ProviderRoute(self.0.clone())))
    }
}
/// Advance notices go nowhere: nothing in this benchmark reads them.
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
/// One `view_ready` delivery, as the module's view consumer hands it to the runner.
struct ViewDelivery {
    ready: ViewReady,
    acks: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl crate::compaction::consumer::Delivery for ViewDelivery {
    fn ready(&self) -> &ViewReady {
        &self.ready
    }
    fn provider(&self) -> &str {
        PROVIDER
    }
    async fn ack(&self) -> Result<(), &'static str> {
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The plan of the first send: no tools and no system text, so the request stays the
/// same as stock OpenCode's apart from our plugin, and the scripted provider for
/// compaction, so the runner can take a cut.
fn plan() -> Value {
    let composition = json!({"providers": [], "step_transform_items": []});
    json!({
        "tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition)
            .expect("an empty composition has a digest"),
        "composition": composition,
        "compaction_item": {"provider": PROVIDER, "params": {}},
        "render_tags": true,
    })
}

/// The number of history turns that give a session at least `n` messages when each turn
/// is a user message and `k` assistant steps. `drive.py` `build_turns` is the same rule.
fn build_turns(n: u64, k: u64) -> u64 {
    n.div_ceil(k + 1)
}

struct Params {
    executable: PathBuf,
    out: PathBuf,
    n: u64,
    w: u64,
    k: u64,
    turns: u64,
    seed: u64,
    /// One tool output in this many is 128 KiB (`seed.py --large-every`).
    large_every: u64,
    /// Where the session's history comes from: `import` (OpenCode's import into the parked
    /// host, then the runner's cut above W) or `turns` (real turns through the runner).
    history: String,
    /// The most any one turn may take.
    turn_timeout: Duration,
    /// The most the whole run may take, cleanup excluded.
    budget: Duration,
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
    plan: Option<&Value>,
) -> Value {
    let mut params = json!({"prompt": prompt, "send_id": send_id,
                            "model": {"provider": "probe", "model": "probe"}});
    if let Some(plan) = plan {
        params["plan"] = plan.clone();
    }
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
        // How often the run's status is read. Each read is a runner call the module serves
        // while the run's steps go on; stock OpenCode is driven by one blocking request
        // instead, so the interval is a knob to show how much these reads cost a step.
        tokio::time::sleep(Duration::from_millis(env_number(
            "THALAMUS_SCALING_POLL_MS",
            50,
        )))
        .await;
    }
}

/// `python3 probes/opencode-scaling/seed.py import-into ...`: seed the stopped host's
/// session with N finished messages through the real `opencode import`. The child is
/// killed at `until`. Its output goes to files under `scratch`, so a long import can never
/// block on a full pipe; the result is the manifest file it writes.
async fn seed_host(
    repo: &Path,
    params: &Params,
    state_dir: &Path,
    session: &str,
    start_ms: u64,
    scratch: &Path,
    until: Instant,
) -> Result<Value, String> {
    std::fs::create_dir_all(scratch).map_err(|e| format!("seed scratch folder: {e}"))?;
    let manifest = scratch.join("manifest.json");
    let log = |name: &str| {
        std::fs::File::create(scratch.join(name)).map_err(|e| format!("seed log {name}: {e}"))
    };
    let mut child = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode-scaling/seed.py"))
        .arg("import-into")
        .args(["--n", &params.n.to_string(), "--w", &params.w.to_string()])
        .args(["--seed", &params.seed.to_string()])
        .args(["--large-every", &params.large_every.to_string()])
        .arg("--state-dir")
        .arg(state_dir)
        .args(["--session", session, "--start-ms", &start_ms.to_string()])
        .arg("--scratch")
        .arg(scratch)
        .arg("--manifest")
        .arg(&manifest)
        .env("THALAMUS_OPENCODE_BIN", &params.executable)
        .stdout(log("seed.out")?)
        .stderr(log("seed.err")?)
        .spawn()
        .map_err(|error| format!("python3 could not run seed.py: {error}"))?;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("seed.py import-into did not finish within the run's budget".into());
            }
        }
    };
    if !status.success() {
        let stderr = std::fs::read_to_string(scratch.join("seed.err")).unwrap_or_default();
        let tail = &stderr[stderr.len().saturating_sub(4000)..];
        return Err(format!("seed.py import-into failed ({status}): {tail}"));
    }
    let text = std::fs::read(&manifest).map_err(|e| format!("seed.py wrote no manifest: {e}"))?;
    serde_json::from_slice(&text).map_err(|e| format!("seed.py manifest unreadable: {e}"))
}

/// A process's CPU time so far (user plus system), in milliseconds, from `/proc/<pid>/stat`;
/// `None` once the process is gone. The gate compares CPU, not wall time: a shared build
/// server makes wall time noisy, and stock OpenCode's own step time dominates it.
fn cpu_ms(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Fields after the command name, which is in parentheses and may contain spaces.
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    // utime and stime are fields 14 and 15 of the stat line, so 11 and 12 here.
    let ticks: u64 = fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?;
    // The kernel reports these in USER_HZ clock ticks, which Linux fixes at 100 per
    // second for user space (the rig runs only on Linux).
    Some(ticks * 10)
}

/// CPU of this process's threads, summed by thread name, to show where the module's
/// time goes during the measured turns.
fn thread_cpu_ms() -> std::collections::BTreeMap<String, u64> {
    let mut by_name = std::collections::BTreeMap::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return by_name;
    };
    for task in tasks.flatten() {
        let path = task.path();
        let name = std::fs::read_to_string(path.join("comm")).unwrap_or_default();
        let Ok(stat) = std::fs::read_to_string(path.join("stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let ticks = fields
            .get(11)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
            + fields
                .get(12)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
        *by_name.entry(name.trim().to_owned()).or_insert(0) += ticks * 10;
    }
    by_name
}

/// CPU of every live process in a process group, summed: the host's group holds its
/// supervisor and OpenCode itself. Reads `/proc` only.
fn group_cpu_ms(group: u32) -> Option<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        // pgrp is field 5 of the stat line, so 2 here.
        if fields.get(2).and_then(|value| value.parse::<u32>().ok()) == Some(group) {
            total += cpu_ms(pid).unwrap_or(0);
        }
    }
    Some(total)
}

/// seed.py's own root, `<repo>/target/opencode-scaling`, where its cached sessions live.
fn seed_root(repo: &Path) -> PathBuf {
    std::fs::canonicalize(repo)
        .unwrap_or_else(|_| repo.to_path_buf())
        .join("target/opencode-scaling")
}

/// History mode `head`: the session is a head the runner adopts, as a person's long
/// session is. `seed.py build` makes (and caches) a session of N finished messages whose
/// newest compaction marker leaves W after it, through OpenCode's own import. Its
/// database is copied into the head's folder, and the head is started and adopted the way
/// core starts one (`harness.host_start`, then `session.adopt`). The runner then holds only
/// the window after the marker; the history before it never reaches the runner or the
/// hook. Returns the seed manifest; the binding then names the seeded session.
async fn start_head(
    repo: &Path,
    params: &Params,
    live: &mut Live,
    until: Instant,
) -> Result<Value, String> {
    let scratch = live.root.join("seed");
    std::fs::create_dir_all(&scratch).map_err(|e| format!("seed scratch folder: {e}"))?;
    let mut child = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode-scaling/seed.py"))
        .arg("build")
        .args(["--n", &params.n.to_string(), "--w", &params.w.to_string()])
        .args(["--seed", &params.seed.to_string()])
        .args(["--large-every", &params.large_every.to_string()])
        .arg("--root")
        .arg(seed_root(repo))
        .env("THALAMUS_OPENCODE_BIN", &params.executable)
        .stdout(std::fs::File::create(scratch.join("build.out")).map_err(|e| e.to_string())?)
        .stderr(std::fs::File::create(scratch.join("build.err")).map_err(|e| e.to_string())?)
        .spawn()
        .map_err(|error| format!("python3 could not run seed.py: {error}"))?;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(500)).await
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("seed.py build did not finish within the run's budget".into());
            }
        }
    };
    let out = std::fs::read_to_string(scratch.join("build.out")).unwrap_or_default();
    if !status.success() {
        let err = std::fs::read_to_string(scratch.join("build.err")).unwrap_or_default();
        return Err(format!(
            "seed.py build failed ({status}): {}",
            &err[err.len().saturating_sub(4000)..]
        ));
    }
    // The manifest is the JSON object seed.py prints; anything before it is the watchdog's.
    let start = out.find("\n{").map_or(0, |at| at + 1);
    let manifest: Value = serde_json::from_str(&out[start..])
        .map_err(|e| format!("seed.py build printed no manifest: {e}"))?;
    let native = manifest["session_id"]
        .as_str()
        .ok_or("manifest names no session")?
        .to_owned();
    let key = manifest["key"]
        .as_str()
        .ok_or("manifest names no cache key")?;
    let database = seed_root(repo).join("cache").join(key).join("tree").join(
        manifest["database"]
            .as_str()
            .ok_or("manifest names no database")?,
    );
    // build() empties the sandbox each run; the head runs in the session's project folder.
    let project = PathBuf::from(
        manifest["project"]
            .as_str()
            .ok_or("manifest names no project")?,
    );
    std::fs::create_dir_all(&project).map_err(|e| format!("project folder: {e}"))?;
    let _ = std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&project)
        .status();
    let head = live.root.join(crate::opencode::head_folder(
        &thalamus_harness::contract::NativeSessionId(native.clone()),
    ));
    let data = head.join("data/opencode");
    std::fs::create_dir_all(&data).map_err(|e| format!("head folder: {e}"))?;
    for dir in [&head, &head.join("data"), &data] {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("head folder permissions: {e}"))?;
    }
    let copied = Instant::now();
    rusqlite::Connection::open(&database)
        .and_then(|conn| {
            conn.execute(
                "VACUUM INTO ?1",
                [data.join("opencode.db").to_string_lossy().as_ref()],
            )
        })
        .map_err(|e| format!("copy the seeded database into the head folder: {e}"))?;
    let mut manifest = manifest;
    manifest["copy_seconds"] = json!(copied.elapsed().as_secs_f64());
    live.binding.identity = BindIdentity::new("opencode", &native);
    live.binding.set_folder(&project);
    let start = call(
        &live.runner,
        &live.binding,
        HOST_START_EXTENSION,
        json!({"send_id":"host-start","plan":plan(),"model":{"provider":"probe","model":"probe"}}),
        until,
    )
    .await
    .map_err(|cause| format!("host_start refused: {cause}"))?;
    if start["started"] != true {
        return Err(format!("host_start answered {start}"));
    }
    call(
        &live.runner,
        &live.binding,
        "session.adopt",
        json!({"send_id":"adopt","plan":plan()}),
        until,
    )
    .await
    .map_err(|cause| format!("adopt refused: {cause}"))?;
    Ok(manifest)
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
    provider: Arc<ScriptedProvider>,
    binding: Binding,
    /// OpenCode's process group, once the host is known: the last resort if the manager
    /// cannot stop it in time.
    host_group: Option<u32>,
}

impl Live {
    /// Stop the host and the runner within a bounded time, then remove the scratch folder.
    async fn stop(self) {
        let _ =
            tokio::time::timeout(Duration::from_secs(20), self.runner.erase(&self.binding)).await;
        let stopped = tokio::time::timeout(Duration::from_secs(30), self.manager.shutdown()).await;
        if stopped.is_err() {
            if let Some(group) = self.host_group {
                eprintln!("host shutdown timed out; unproven saved group left running: {group}");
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
    let mut allowed_roots = vec![root.clone()];
    if params.history == "head" {
        // A seeded head runs in the seeded session's own project folder, under seed.py's root.
        allowed_roots.push(seed_root(repo));
    }
    let config = crate::opencode::Config {
        allowed_roots,
        session_events: false,
        executable: owner_watched(repo, &root, &params.executable),
        plugin: repo.join("probes/opencode-scaling/timed-plugin.mjs"),
        // A context far above the seeded window, so OpenCode never stops a step at a
        // context limit; the provider sets no ceiling and the fake model reports tiny usage.
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{
            "npm":"@ai-sdk/openai-compatible","name":"Loopback scaling model",
            "options":{"baseURL":format!("{model_url}/v1"),"apiKey":"fake"},
            "models":{"probe":{"name":"Scaling probe","limit":{"context":2_000_000,"output":4096}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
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
        // The plan fetches nothing (no tool or text items), but a runner refuses any plan
        // without a tool-provider route.
        Some(Arc::new(super::tests::fakes::ProviderHandle(
            super::tests::fakes::FakeProvider::with_modules(&[]),
        ))),
    )
    .unwrap();
    let provider = Arc::new(ScriptedProvider::default());
    runner.set_compaction(
        Compaction::open(
            store.clone(),
            crate::high_water::test_handle(&store),
            Arc::new(ProviderRoutes(provider.clone())),
            Arc::new(NoBus),
            Arc::new(|| crate::now().0),
        )
        .expect("the compaction service opens on the test store"),
    );
    // Wired as the module wires it (`wire::start_compaction`): window batches go to the
    // runner's ingest and every model step through its step hook.
    manager.set_runner(&runner);
    let _watcher = runner.spawn_watcher();
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", format!("scaling-{n}"));
    binding.set_folder(&project);
    Live {
        _model: Kill(model),
        model_url,
        root,
        manager,
        runner,
        provider,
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
    let head_mode = params.history == "head";
    if head_mode {
        match start_head(repo, params, live, deadline).await {
            Ok(manifest) => {
                evidence.meta["adopt"] = json!({"history": "head", "seed": {
                    "messages": manifest["messages"], "parts": manifest["parts"],
                    "history": manifest["history"], "window": manifest["window"],
                    "cached": manifest["cached"], "import_seconds": manifest["import_seconds"],
                    "copy_seconds": manifest["copy_seconds"]}});
                evidence.save();
            }
            Err(cause) => {
                evidence.end("head_failed", cause);
                return Vec::new();
            }
        }
    }
    let reference = live.binding.session_ref().unwrap();
    let plan = plan();
    let first = turn(
        &live.runner,
        &live.binding,
        "warm-0",
        "SCALING_WARMUP 0",
        limit(),
        (!head_mode).then_some(&plan),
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
    let record = match live.runner.session(&reference) {
        Ok(Some(record)) if record.host.is_some() => record,
        _ => {
            evidence.end("host_unknown", "the runner holds no host for the session");
            return Vec::new();
        }
    };
    let native = record.host.as_ref().unwrap().native_id.0.clone();
    let until = Instant::now() + Duration::from_secs(30);
    let Ok((_, host, _)) =
        tokio::time::timeout_at(until, live.manager.runner_test_endpoint(&record.key)).await
    else {
        evidence.end("host_unknown", "the manager did not name the host in time");
        return Vec::new();
    };
    live.host_group = Some(host.process.group);
    let state_dir = host.state_dir.clone();
    if head_mode {
        evidence.meta["adopt"]["native_session"] = json!(native);
        evidence.meta["adopt"]["state_dir"] = json!(state_dir);
    } else {
        evidence.meta["adopt"] = json!({"native_session": native, "state_dir": state_dir,
                                       "history": params.history});
    }
    evidence.save();

    let mut warm_index = 1;
    let warm = |index: usize| (format!("warm-{index}"), format!("SCALING_WARMUP {index}"));
    macro_rules! warm_up {
        ($phase:expr) => {{
            let (send_id, prompt) = warm(warm_index);
            warm_index += 1;
            let result = turn(&live.runner, &live.binding, &send_id, &prompt, limit(), None).await;
            evidence.meta["warmups"]
                .as_array_mut()
                .unwrap()
                .push(json!({"phase": $phase, "state": result["state"], "cause": result["cause"],
                    "ms": (result["ended_ns"].as_f64().unwrap_or(0.0)
                        - result["sent_ns"].as_f64().unwrap_or(0.0)) / 1e6}));
            evidence.save();
            if result["state"] != "completed" {
                let cause = format!(
                    "the {} warm-up ended {}: {}; the measured turns were skipped",
                    $phase, result["state"], result["cause"]
                );
                evidence.end("adoption_failed", cause);
                return Vec::new();
            }
        }};
    }

    // The ordinal the runner's cut goes through, when it places one.
    let through: Option<u64> = 'history: {
        // A head's history before its marker never reaches the runner: nothing to take in
        // and no cut to place; its window starts at the marker already.
        if head_mode {
            break 'history None;
        }
        if params.history == "turns" {
            // The history is made of real turns through the runner, the same scripted turns
            // `drive.py stock --history turns` sends stock OpenCode: each is a user message
            // and K assistant steps. No import, no parking, no cut.
            let built = Instant::now();
            let count = build_turns(params.n, params.k);
            for index in 0..count {
                let label = format!("build-{index}");
                let result = turn(
                    &live.runner,
                    &live.binding,
                    &label,
                    &format!("SCALING_TURN {label}"),
                    limit(),
                    None,
                )
                .await;
                if result["state"] != "completed" {
                    let cause = format!(
                        "history turn {index} ended {}: {}",
                        result["state"], result["cause"]
                    );
                    evidence.end("history_failed", cause);
                    return Vec::new();
                }
            }
            evidence.meta["adopt"]["built"] =
                json!({"turns": count, "seconds": built.elapsed().as_secs_f64()});
            evidence.save();
            break 'history None;
        }
        // The host must be stopped while OpenCode's import writes its database. The runner
        // stops an idle host itself (parking); its next send relaunches the same session.
        let parking = Instant::now();
        let parked = loop {
            if live
                .runner
                .session(&reference)
                .ok()
                .flatten()
                .is_some_and(|session| session.parked)
            {
                break true;
            }
            if Instant::now() >= deadline.min(parking + Duration::from_secs(180)) {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        evidence.meta["adopt"]["park_wait_s"] = json!(parking.elapsed().as_secs_f64());
        if !parked {
            evidence.end("host_not_parked", "the runner did not park the idle host");
            return Vec::new();
        }

        // Every seeded message is created after the first turn's messages, which all exist by
        // now, so OpenCode orders the seeded history after them.
        let start_ms = unix_ns() / 1_000_000 + 1;
        let manifest = match seed_host(
            repo,
            params,
            &state_dir,
            &native,
            start_ms,
            &live.root.join("seed"),
            deadline,
        )
        .await
        {
            Ok(manifest) => manifest,
            Err(cause) => {
                evidence.end("seed_failed", cause);
                return Vec::new();
            }
        };
        std::fs::write(
            evidence.dir.join("manifest.json"),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        evidence.meta["adopt"]["seed"] = json!({
        "messages": manifest["messages"], "parts": manifest["parts"],
        "history": manifest["history"], "window": manifest["window"],
        "import_seconds": manifest["import_seconds"], "export_bytes": manifest["export_bytes"],
        "cut_mid": manifest["cut_mid"], "last_mid": manifest["last_mid"]});
        evidence.save();
        // The next prompt must be created after the newest seeded message.
        let last_ms = manifest["last_ms"].as_u64().unwrap_or(0);
        while unix_ns() / 1_000_000 <= last_ms + 5 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // This send relaunches the host, whose next hook hands the runner the whole session.
        warm_up!("relaunch");

        // The plugin's shim reports finished messages to the module in batches sent after
        // the model step, not during it; wait until the runner has numbered the newest
        // seeded one. A host parked meanwhile is woken by another turn.
        let ingest = Instant::now();
        let last_mid = manifest["last_mid"].as_str().unwrap_or_default().to_owned();
        let assigned = |mid: &str| {
            live.runner
                .store
                .snapshot(&reference, |tx| tx.message_assignment(mid))
                .ok()
                .flatten()
        };
        // How far numbering got, sampled every few seconds, so a stalled intake shows where.
        let progress = |live: &Live| {
            let session = live.runner.session(&reference).ok().flatten();
            let entries = session.as_ref().and_then(|s| {
                live.runner
                    .store
                    .snapshot(&reference, |tx| tx.window_len(&s.lineage))
                    .ok()
            });
            // The window intake's own state: an intake error or refusal stops numbering.
            let transport = live
                .runner
                .store
                .snapshot(&reference, |tx| tx.transport())
                .ok()
                .map(|(_, t)| {
                    json!({"ingest_error": t["ingest_error"], "refusal": t["refusal"],
                                "acked": t["acked"], "native_pending": t["native_pending"]})
                });
            json!({"s": ingest.elapsed().as_secs_f64(), "entries": entries,
               "parked": session.as_ref().map(|s| s.parked), "transport": transport})
        };
        evidence.meta["adopt"]["ingest_progress"] = json!([]);
        let mut sampled = Instant::now();
        // Numbering normally finishes; if it stops moving for a minute short of the newest
        // seeded message, the run records how many are missing and goes on to the cut, so a
        // lost message is reported rather than ending the measurement.
        let mut last_entries = None;
        let mut moved = Instant::now();
        let complete = loop {
            if assigned(&last_mid).is_some() {
                break true;
            }
            if sampled.elapsed() >= Duration::from_secs(5) {
                sampled = Instant::now();
                let sample = progress(live);
                if sample["entries"] != last_entries.clone().unwrap_or(Value::Null) {
                    last_entries = Some(sample["entries"].clone());
                    moved = Instant::now();
                }
                evidence.meta["adopt"]["ingest_progress"]
                    .as_array_mut()
                    .unwrap()
                    .push(sample);
                evidence.save();
            }
            if Instant::now() >= deadline {
                evidence.end(
                    "ingest_incomplete",
                    "the runner did not number every seeded message",
                );
                return Vec::new();
            }
            if moved.elapsed() >= Duration::from_secs(60) {
                break false;
            }
            if live
                .runner
                .session(&reference)
                .ok()
                .flatten()
                .is_some_and(|session| session.parked)
            {
                warm_up!("ingest");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        evidence.meta["adopt"]["ingest_wait_s"] = json!(ingest.elapsed().as_secs_f64());
        // Where the seeded messages landed: the stored transcript's ends, and the ordinals of
        // the first and last seeded messages. OpenCode orders the seeded history before the
        // relaunch turn; the ordinals show whether the runner numbered it in that order.
        {
            let lineage = live
                .runner
                .session(&reference)
                .ok()
                .flatten()
                .map(|s| s.lineage);
            let writers = lineage
                .and_then(|lineage| {
                    live.runner
                        .store
                        .snapshot(&reference, |tx| tx.window_writers(&lineage))
                        .ok()
                })
                .unwrap_or_default();
            let ends: Vec<_> = writers
                .iter()
                .take(6)
                .chain(writers.iter().rev().take(6).rev())
                .map(|(ordinal, mid, _)| json!([ordinal, mid]))
                .collect();
            let seeded: Vec<_> = manifest["head_mids"]
                .as_array()
                .into_iter()
                .chain(manifest["tail_mids"].as_array())
                .flatten()
                .filter_map(Value::as_str)
                .map(|mid| json!([mid, assigned(mid).map(|a| a.ordinal)]))
                .collect();
            evidence.meta["adopt"]["intake"] = json!({"complete": complete,
            "entries": writers.len(), "ends": ends, "seeded": seeded});
            evidence.save();
        }

        // The cut, through the runner's normal path: a provider view whose cut is the message
        // just before the newest W. The runner prepares it now and the next model hook
        // activates it and writes OpenCode's native marker pair.
        let mut through = None;
        if let Some(cut_mid) = manifest["cut_mid"].as_str() {
            let Some(at) = assigned(cut_mid) else {
                evidence.end("cut_unplaced", "the cut message has no ordinal");
                return Vec::new();
            };
            let lineage = live
                .runner
                .session(&reference)
                .ok()
                .flatten()
                .map(|s| s.lineage);
            let Some(lineage) = lineage else {
                evidence.end("cut_unplaced", "the session vanished before the cut");
                return Vec::new();
            };
            let summary = json!([{"info":{"role":"user"},"parts":[{"type":"text",
            "text":"Summary of the session before the cut."}]}]);
            let view = CompactionView::new(
                &reference,
                2,
                &lineage,
                MessageRef {
                    ordinal: at.ordinal,
                    mid: cut_mid.into(),
                },
                vec![ViewRange::replace(0, at.ordinal + 1, summary.to_string())],
            )
            .with_cut(ViewCut::new("scaling-cut", at.ordinal));
            live.provider
                .views
                .lock()
                .unwrap()
                .insert(view.view_version, view.clone());
            let delivery = ViewDelivery {
                ready: ViewReady::for_view(&view),
                acks: Default::default(),
            };
            let delivered = Instant::now();
            live.runner.compaction_deliver(&delivery).await;
            let prepared = live
                .runner
                .store
                .snapshot(&reference, |tx| tx.prepared_cut::<Value>())
                .ok()
                .flatten()
                .is_some();
            evidence.meta["adopt"]["cut"] = json!({"through": at.ordinal, "mid": cut_mid,
            "lineage": lineage, "acks": delivery.acks.load(Ordering::SeqCst),
            "prepared": prepared, "deliver_s": delivered.elapsed().as_secs_f64()});
            evidence.save();
            through = Some(at.ordinal);
        }
        through
    };
    // The same unmeasured turns at every size: they activate a prepared cut and let both
    // sessions settle before measurement.
    for _ in 0..3 {
        warm_up!("settle");
    }
    let head = call(
        &live.runner,
        &live.binding,
        "session.head",
        json!({}),
        Instant::now() + Duration::from_secs(60),
    )
    .await
    .unwrap_or(Value::Null);
    evidence.meta["adopt"]["head_before_measure"] = json!({"first_ordinal": head["first_ordinal"], "last_ordinal": head["last_ordinal"],
               "cut": head["cut"], "lineage_id": head["lineage_id"]});
    if let Some(through) = through {
        if head["first_ordinal"].as_u64() != Some(through + 1) {
            evidence.end(
                "cut_not_active",
                format!(
                    "after the settle turns the window starts at {}, not {}",
                    head["first_ordinal"],
                    through + 1
                ),
            );
            return Vec::new();
        }
    }
    evidence.meta["provider_calls"] = json!(live.provider.calls.lock().unwrap().clone());
    evidence.save();

    // The relaunched host has a new process; the model samples its memory by pid.
    let until = Instant::now() + Duration::from_secs(30);
    let Ok((_, host, _)) =
        tokio::time::timeout_at(until, live.manager.runner_test_endpoint(&record.key)).await
    else {
        evidence.end(
            "host_unknown",
            "the manager did not name the relaunched host in time",
        );
        return Vec::new();
    };
    live.host_group = Some(host.process.group);
    evidence.meta["opencode_pid"] = json!(host.process.pid);
    let model_url = live.model_url.clone();
    let pids = json!({"pids": {"opencode": host.process.pid, "module": std::process::id()}});
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        super::real_system_tests::http(&format!("{model_url}/control"), None, "POST", pids),
    )
    .await;
    crate::step_cost::start();
    let group = host.process.group;
    let cpu_before = (cpu_ms(std::process::id()), group_cpu_ms(group));
    let threads_before = thread_cpu_ms();
    crate::step_cost::take_tally();
    evidence.meta["measure_started_ns"] = json!(unix_ns());
    evidence.meta["prompts"] = json!([]);
    for index in 0..params.turns {
        let label = format!("runner-n{}-t{index}", params.n);
        let mut result = turn(
            &live.runner,
            &live.binding,
            &format!("measure-{index}"),
            &format!("SCALING_TURN {label}"),
            limit(),
            None,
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
    // Batches the shim sends after the last step still belong to the measured turns.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let cpu_after = (cpu_ms(std::process::id()), group_cpu_ms(group));
    let spent = |before: Option<u64>, after: Option<u64>| {
        after.zip(before).map(|(a, b)| a.saturating_sub(b))
    };
    evidence.meta["measured_cpu_ms"] = json!({"module": spent(cpu_before.0, cpu_after.0),
        "opencode": spent(cpu_before.1, cpu_after.1)});
    // Threads that ended during the turns are missing from the second sample, so a
    // name's delta can undercount; a thread that started counts from zero.
    let threads: std::collections::BTreeMap<String, u64> = thread_cpu_ms()
        .into_iter()
        .map(|(name, after)| {
            let before = threads_before.get(&name).copied().unwrap_or(0);
            (name, after.saturating_sub(before))
        })
        .filter(|(_, spent)| *spent > 0)
        .collect();
    evidence.meta["measured_thread_cpu_ms"] = json!(threads);
    evidence.meta["measured_tally"] = json!(crate::step_cost::take_tally());
    // The module's CPU while nothing runs, over a fixed span: background work that accrues
    // with time, against which the turns' CPU is compared.
    let idle_ms = env_number("THALAMUS_SCALING_IDLE_MS", 0);
    if idle_ms > 0 {
        let before = (cpu_ms(std::process::id()), thread_cpu_ms());
        tokio::time::sleep(Duration::from_millis(idle_ms)).await;
        let after = (cpu_ms(std::process::id()), thread_cpu_ms());
        let threads: std::collections::BTreeMap<String, u64> = after
            .1
            .into_iter()
            .map(|(name, spent)| {
                let was = before.1.get(&name).copied().unwrap_or(0);
                (name, spent.saturating_sub(was))
            })
            .filter(|(_, spent)| *spent > 0)
            .collect();
        evidence.meta["idle_cpu_ms"] = json!({"span_ms": idle_ms,
            "module": spent(before.0, after.0), "threads": threads,
            "tally": crate::step_cost::take_tally()});
    }
    // The cost of the run.status call the rig polls with while a turn runs, measured
    // back to back on the last run: the polls scale with the host's turn time, so their
    // per-call cost separates the rig's polling from the runner's own work.
    let probes = env_number("THALAMUS_SCALING_STATUS_PROBES", 0);
    let rounds = env_number("THALAMUS_SCALING_STATUS_ROUNDS", 1).max(1);
    let last_run = evidence.meta["prompts"]
        .as_array()
        .and_then(|prompts| prompts.last())
        .and_then(|prompt| prompt["run_id"].as_str())
        .map(str::to_owned);
    let reference = live.binding.session_ref().unwrap();
    let session = live.runner.session(&reference).ok().flatten();
    if let (true, Some(run_id), Some(session)) = (probes > 0, last_run, session) {
        // Module CPU per call, in microseconds, for each round: run.status as a caller
        // polls it, then its two parts on their own (the host's status read, and the
        // observe pass every read runs). Rounds alternate so host load drifts evenly.
        let host = session.host.clone();
        let mut status = Vec::new();
        let mut host_state = Vec::new();
        let mut observe = Vec::new();
        let per_call = |before: Option<u64>| {
            cpu_ms(std::process::id())
                .zip(before)
                .map(|(after, before)| after.saturating_sub(before) * 1000 / probes)
        };
        for _ in 0..rounds {
            let before = cpu_ms(std::process::id());
            for _ in 0..probes {
                let _ = call(
                    &live.runner,
                    &live.binding,
                    "run.status",
                    json!({"run_id": run_id}),
                    Instant::now() + limit(),
                )
                .await;
            }
            status.push(per_call(before));
            if let Some(host) = &host {
                let before = cpu_ms(std::process::id());
                for _ in 0..probes {
                    let _ = live
                        .runner
                        .host_for(&session)
                        .unwrap()
                        .state(&session.key, &host.id)
                        .await;
                }
                host_state.push(per_call(before));
            }
            let before = cpu_ms(std::process::id());
            for _ in 0..probes {
                live.runner.observe(&reference).await;
            }
            observe.push(per_call(before));
        }
        evidence.meta["status_probe"] = json!({"calls_per_round": probes,
            "run_status_us": status, "host_state_us": host_state, "observe_us": observe});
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
            "seed": params.seed, "history": params.history,
            "poll_ms": env_number("THALAMUS_SCALING_POLL_MS", 50), "turn_timeout_s": params.turn_timeout.as_secs(),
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
    // The host's own log (OpenCode's and the plugin's output), for a run that went wrong.
    if let Some(state_dir) = evidence.meta["adopt"]["state_dir"].as_str() {
        if let Ok(log) = std::fs::read(Path::new(state_dir).join("server.log")) {
            let tail = &log[log.len().saturating_sub(4 << 20)..];
            let _ = std::fs::write(evidence.dir.join("server.log"), tail);
        }
    }
    live.stop().await;

    // The rig's own failures, after the evidence is saved.
    assert_ne!(
        evidence.meta["outcome"], "first_warmup_failed",
        "the runner could not finish a turn on an empty session: {}",
        evidence.meta["cause"]
    );
    // The window runner may legitimately do no store work on a model step's own request
    // (finished messages arrive later, as batches), so a completed step with idle counters
    // is reported, not failed. Measured turns that recorded no runner work at all, though,
    // mean the recorder is not connected and every counter in the run is meaningless.
    let measured = evidence.meta["prompts"]
        .as_array()
        .map(|prompts| prompts.iter().filter(|p| p["state"] == "completed").count())
        .unwrap_or(0);
    assert!(
        measured == 0 || steps.iter().any(|step| !step.counters.is_idle()),
        "{measured} measured turns completed but the module recorded no runner work in {} \
         requests ({} with idle counters): the recorder is not on the step path",
        steps.len(),
        crate::step_cost::unwired(&steps).len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN and THALAMUS_SCALING_OUT; run through probes/opencode-scaling/drive.py"]
async fn real_opencode1_scaling_step_cost() {
    // The runner's warnings go to the test's output, which the driver keeps.
    // THALAMUS_SCALING_LOG=debug (or info) shows more of the runner, to diagnose a run.
    let level = match std::env::var("THALAMUS_SCALING_LOG").as_deref() {
        Ok("debug") => tracing::Level::DEBUG,
        Ok("info") => tracing::Level::INFO,
        _ => tracing::Level::WARN,
    };
    // A passing test's captured output is discarded, so a diagnostic level writes to the
    // process's stderr directly, where the driver's log keeps it.
    let _ = if level == tracing::Level::WARN {
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(level)
            .try_init()
    } else {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_max_level(level)
            .try_init()
    };
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // Read when the runner is built: the run waits for the idle host to be parked before
    // seeding it. Nothing else in this test process reads it.
    std::env::set_var("THALAMUS_OPENCODE_IDLE_MS", IDLE_MS);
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
        n: env_number("THALAMUS_SCALING_N", 1_000),
        w: env_number("THALAMUS_SCALING_W", 1_000),
        k: env_number("THALAMUS_SCALING_K", 8),
        turns: env_number("THALAMUS_SCALING_TURNS", 12),
        seed: env_number("THALAMUS_SCALING_SEED", 1),
        large_every: env_number("THALAMUS_SCALING_LARGE_EVERY", 1_000),
        history: std::env::var("THALAMUS_SCALING_HISTORY").unwrap_or_else(|_| "import".into()),
        turn_timeout: Duration::from_secs(env_number("THALAMUS_SCALING_TURN_TIMEOUT", 300)),
        // The 150,000-message import alone takes minutes; `drive.py` runs this test through
        // libtest, which has no time limit of its own, and stops it past this budget.
        budget: Duration::from_secs(env_number("THALAMUS_SCALING_BUDGET", 2_400)),
    };
    eprintln!("scaling runner run, N={}", params.n);
    run_one(&repo, &params).await;
    std::env::remove_var("THALAMUS_OPENCODE_IDLE_MS");
}
