use super::*;
use crate::bridge::shim_v4::{PI_OPEN, PROTOCOL_VERSION};
use crate::pi_head::open::{Endpoint, HealthLiveness};
use crate::pi_head::{OpenRequest, PiHeadHost};
use crate::pi_hosted::sessions::choose_paths;
use crate::pi_hosted::tests::{home_with, settings, Layout};
use crate::runner::host::Host;
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::StoreAssembly;
use futures_util::FutureExt;
use std::sync::atomic::Ordering;
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(20);
/// How long a launch here may take to attach. No test waits this out, and a busy build
/// machine needs more than the shipped ten seconds.
const ATTACH_UNHURRIED: Duration = Duration::from_secs(60);
/// The stand-in Pi puts its facts in place under their final name, so that a test never reads a
/// file that the shell has created and not yet written.
const PI: &str = r#"#!/bin/sh
printf '%s\n' "$THALAMUS_HEAD_LAUNCH" "$THALAMUS_MANAGED_HEAD" "$PI_CODING_AGENT_DIR" "$PWD" "$@" > "$PWD/starting-$$"
mv "$PWD/starting-$$" "$PWD/pi-$$"
while IFS= read -r line; do
    case "$line" in
        *set_model*)
            id=${line#*\"id\":\"}
            id=${id%%\"*}
            printf '{"type":"response","id":"%s","command":"set_model","success":false,"error":"model unavailable"}\n' "$id"
            ;;
    esac
done
"#;

#[path = "tests/sessions.rs"]
mod sessions;

#[tokio::test]
async fn pi_move_version_probe_rejects_more_than_64_kib() {
    let layout = Layout::new("demo");
    let settings = settings(&layout, &layout.root, None);
    let executable = settings.hosted.pi.clone();
    std::fs::create_dir_all(executable.parent().unwrap()).unwrap();
    let (_halt, halted) = watch::channel(Halt::Run);
    let supervisor = Supervisor::new(Arc::new(settings), Weak::new(), halted);
    for bytes in [65_536, 65_537] {
        let body = format!("#!/bin/sh\nprintf '%{}s%s' '' '1.7.0'\n", bytes - 5);
        thalamus_harness::test_support::write_executable(&executable, body.as_bytes()).unwrap();
        let result = supervisor.move_version().await;
        if bytes == 65_536 {
            assert_eq!(result.unwrap(), "1.7.0");
        } else {
            assert_eq!(
                result.unwrap_err(),
                "pi --version exceeded 64 KiB of stdout"
            );
        }
    }
}

struct NoListedPlan;

#[async_trait::async_trait]
impl HeadPlanSource for NoListedPlan {
    async fn plan(&self, _: &OpenRequest) -> Result<HeadPlan, crate::runner::Refusal> {
        panic!("an on-demand token entered a listed head's plan path");
    }
}

#[test]
fn on_demand_attach_bound_requires_test_support() {
    const CHILD: &str = "THALAMUS_TEST_PI_ATTACH_BOUND_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Test the environment hook in a child so it cannot change another test's deadline.
        let (_, module) = module_path!().split_once("::").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(format!(
                "{module}::on_demand_attach_bound_requires_test_support"
            ))
            .env(CHILD, "1")
            .env("THALAMUS_TEST_PI_ATTACH_SECS", "60")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed;"),
            "{stdout}"
        );
        return;
    }

    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let settings = settings(&layout, &home, Some("012345678"));
    let (_halt, halted) = watch::channel(Halt::Run);
    let supervisor = Supervisor::new(Arc::new(settings), Weak::new(), halted);
    let expected = if cfg!(feature = "test-support") {
        60
    } else {
        10
    };
    assert_eq!(supervisor.attach_within, Duration::from_secs(expected));
}

struct Rig {
    layout: Layout,
    _home: tempfile::TempDir,
    f: Fixture,
    host: Arc<PiHeadHost>,
    endpoint: Arc<Endpoint>,
    supervisor: Arc<Supervisor>,
    halt: watch::Sender<Halt>,
}

impl Rig {
    fn new(startup_ready: bool, attach_within: Duration) -> Self {
        crate::holder_launch::image().expect("holder image");
        let layout = Layout::new("demo");
        let (home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
        std::fs::create_dir_all(layout.root.join("bin")).unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        thalamus_harness::test_support::write_executable(&settings.hosted.pi, PI.as_bytes())
            .unwrap();
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        let f = fixture();
        let host = settings.host.clone();
        *f.host.room_host.lock().unwrap() =
            Some(host.clone() as Arc<dyn crate::runner::host::Host>);
        let endpoint = Endpoint::new(
            f.runner.clone(),
            host.clone(),
            Arc::new(NoListedPlan),
            Arc::new(HealthLiveness(Arc::default())),
        );
        settings.endpoint = Some(Arc::downgrade(&endpoint));
        let (halt, halted) = watch::channel(Halt::Run);
        let mut supervisor = Supervisor::new(Arc::new(settings), Arc::downgrade(&f.runner), halted);
        supervisor.attach_within = attach_within;
        if startup_ready {
            supervisor.startup_complete();
        }
        let supervisor = Arc::new(supervisor);
        host.set_session_supervisor(&supervisor);
        Self {
            layout,
            _home: home_dir,
            f,
            host,
            endpoint,
            supervisor,
            halt,
        }
    }

    fn request(&self, name: &str) -> SessionLaunch {
        let key = format!("runner:{name}:one");
        let paths = choose_paths(&self.layout.data, &key).unwrap();
        SessionLaunch {
            key,
            paths,
            launch: serde_json::from_value(json!({
                "session_ref": name, "project_root":self.layout.root.join("work"),
                "open_id":uuid::Uuid::new_v4(),
                "owner_session":name, "owner_principal":"test",
            }))
            .unwrap(),
            surface: OpenSurface {
                pre_tool_wait_ms: Default::default(),
                generation: 7,
                system_text: Some("the frozen text".into()),
                tools: vec![json!({"name":"one"}), json!({"name":"two"})],
            },
        }
    }

    async fn real_session(
        &self,
        name: &str,
        idle: bool,
        time: u64,
    ) -> (crate::runner::Binding, SessionLaunch, String) {
        let mut binding = owner();
        binding.identity.session = name.into();
        self.f.clock.store(time, Ordering::SeqCst);
        self.f
            .call(
                &binding,
                "session.send",
                json!({"prompt":"first", "send_id":"first"}),
            )
            .await
            .unwrap();
        let reference = binding.session_ref().unwrap();
        self.f.handover_finished(&reference).await;
        self.f.observe(&reference).await;
        let session = self.f.runner.session(&reference).unwrap().unwrap();
        let id = session.host.unwrap().id;
        if idle {
            self.f.host.answer(&id.0, "answer");
            self.f.observe(&reference).await;
        }
        let mut request = self.request(name);
        request.key = session.key;
        request.paths = choose_paths(&self.layout.data, &request.key).unwrap();
        request.launch.session_ref = reference;
        (binding, request, id.0)
    }

    async fn pending(&self, request: SessionLaunch, max: u32) -> PendingLaunch {
        pending(self.supervisor.start(request, || max).await)
    }

    async fn active(&self, request: SessionLaunch, id: &str, max: u32) -> Arc<Generation> {
        let pending = self.pending(request, max).await;
        let generation = pending.generation().clone();
        self.open(&generation, id, "credential").await;
        assert!(generation.report_order("credential", &order()));
        assert_eq!(pending.ready().await.unwrap().native_id, id);
        assert!(pending.commit(async {}));
        until(|| generation.is_active().then_some(())).await;
        generation
    }

    async fn open(&self, generation: &Generation, id: &str, credential: &str) {
        until(|| generation.rpc()).await;
        generation
            .opened(
                &generation.working_dir,
                &generation.request.paths.session_file,
                id,
                credential,
                &generation.request.surface,
                || Ok(()),
            )
            .unwrap();
    }

    async fn process(&self, generation: &Generation) -> (HolderRecord, u32, String) {
        let dir = thalamus_holder::holders_dir(&self.layout.data);
        let path = record::record_path(&dir, &generation.request.paths.host_id);
        until(|| {
            let record = record::read_record(&path).unwrap()?;
            if record.pi.as_ref()?.launch_token_hash != generation.id() {
                return None;
            }
            let pid = record.host.as_ref()?.identity.pid;
            let report =
                std::fs::read_to_string(generation.working_dir.join(format!("pi-{pid}"))).ok()?;
            let token = report.lines().next()?.to_owned();
            Some((record, pid, token))
        })
        .await
    }

    async fn exchange(
        &self,
        generation: &Generation,
        token: Option<&str>,
        cwd: &Path,
    ) -> (u16, Value) {
        let mut open = json!({
            "protocol_version": PROTOCOL_VERSION, "request_id": uuid::Uuid::new_v4(),
            "session_id": generation.native_id().unwrap_or_else(|| "native".into()), "session_file": generation.request.paths.session_file,
            "cwd": cwd, "pi_version":crate::pi_head::open::SUPPORTED_PI_VERSIONS[0], "outbox":1,
            "model":{"provider":"test", "id":"test", "context_window":10000, "max_output_tokens":1000},
        });
        if let Some(token) = token {
            open["launch"] = json!(token);
        }
        let (status, reply) = self
            .endpoint
            .exchange_held(generation.id(), PI_OPEN, open)
            .await;
        (status.as_u16(), reply)
    }

    async fn close(&self) {
        self.halt.send_replace(Halt::Stop);
        tokio::time::timeout(WAIT, self.supervisor.settled())
            .await
            .unwrap();
    }

    fn count(&self) -> usize {
        self.supervisor.room.lock().unwrap().slots.len()
    }
}

fn pending(result: Result<Started, Value>) -> PendingLaunch {
    match result {
        Ok(Started::Pending(pending)) => pending,
        Ok(_) => panic!("already started"),
        Err(error) => panic!("launch refused: {error}"),
    }
}

fn refused(result: Result<Started, Value>, code: &str) {
    assert!(
        matches!(result, Err(reply) if reply["error"] == code),
        "expected {code}"
    );
}

fn order() -> Value {
    json!({"generation":7,"names":["two","one"]})
}

fn alive(pid: u32) -> bool {
    thalamus_harness::process_identity::read_identity(pid)
        .unwrap()
        .is_some()
}

#[tokio::test(start_paused = true)]
async fn tracker_retention_pi_waits_again_if_the_tracker_appears_before_cleanup() {
    use crate::billing_roots::DELETE_AFTER_MS;
    use crate::runner::billing::TrackerInstallation::{Absent, Installed, Unknown};
    use std::sync::atomic::Ordering::SeqCst;

    let rig = Rig::new(true, WAIT);
    let billing = &rig.supervisor.billing;
    let catalog = rig.f.runner.watch_tracker_catalog_for_test();
    let done = rig.f.runner.now();
    let mut request = rig.request("for-billing");
    let folder = request.paths.session_file.parent().unwrap();
    let paths = crate::runner::host::PrivateHostPaths {
        holder_id: request.paths.host_id.clone(),
        session_dir: folder.to_path_buf(),
    };
    request.launch.private_host_paths = Some(paths.clone());
    billing.declare(&paths, &request.launch).unwrap();
    billing
        .bind(&request.launch, "pi-native-id", false)
        .unwrap();
    assert!(billing
        .mark_prompt(&request.launch, "pi-native-id")
        .unwrap());
    assert!(!billing.finish(&request.launch, done).unwrap());

    catalog.send_replace((0, Absent));
    rig.f.clock.store(done + DELETE_AFTER_MS - 1, SeqCst);
    rig.supervisor.maintain_billing();
    assert!(folder.is_dir(), "the normal retention delay still applies");

    rig.f.clock.store(done + DELETE_AFTER_MS, SeqCst);
    for installation in [Installed, Unknown] {
        catalog.send_replace((0, installation));
        rig.supervisor.maintain_billing();
        assert!(
            folder.is_dir(),
            "an installed or unknown Tracker still needs the folder"
        );
    }
    catalog.send_replace((0, Absent));
    rig.supervisor.maintain_billing();
    assert!(
        !folder.exists(),
        "a finished Pi folder needs no acknowledgement without a Tracker"
    );
}

async fn until<T>(mut observe: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(result) = observe() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition was not reached")
}

#[tokio::test]
async fn pi_session_startup_and_reservations_fence_competing_launches() {
    let rig = Rig::new(false, ATTACH_UNHURRIED);
    let first = rig.supervisor.start(rig.request("alpha"), || 1);
    tokio::pin!(first);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert_eq!(rig.count(), 0);
    rig.supervisor.startup_complete();
    let first = pending(first.await);
    let a = first.generation().clone();
    let same = rig.supervisor.start(rig.request("alpha"), || 1);
    tokio::pin!(same);
    assert!(futures_util::poll!(&mut same).is_pending());
    refused(
        rig.supervisor.start(rig.request("beta"), || 1).await,
        "pi_sessions_full",
    );
    let (record, pid, token) = rig.process(&a).await;
    assert_eq!(crate::pi_head::launch_hash(&token), a.id());
    assert_eq!(record.pi.unwrap().head, a.request.key);
    let facts = std::fs::read_to_string(a.working_dir.join(format!("pi-{pid}"))).unwrap();
    let facts = facts.lines().skip(1).collect::<Vec<_>>();
    assert_eq!(
        &facts[..3],
        [
            a.request.key.as_str(),
            a.agent_dir.to_str().unwrap(),
            a.working_dir.to_str().unwrap()
        ]
    );
    assert!(facts
        .windows(2)
        .any(|pair| pair == ["--session", a.request.paths.session_file.to_str().unwrap()]));
    let binding = a.request.launch.private_host_paths.as_ref().unwrap();
    // Launch's real vault secret write already succeeded for a full-length key hash.
    assert_eq!(
        crate::module_secrets::holder_name(&binding.holder_id).len(),
        58
    );
    assert_eq!(
        binding.session_dir,
        a.request.paths.session_file.parent().unwrap()
    );
    let stored = serde_json::to_value(&a.request.launch).unwrap();
    assert_eq!(
        serde_json::from_value::<Launch>(stored).unwrap(),
        a.request.launch
    );
    assert!(!a.request.paths.session_file.exists());
    assert!(a.request.paths.launch_dir.join("stderr.log").is_file());

    rig.open(&a, "native", "credential").await;
    assert!(!a.report_order("wrong", &order()));
    assert!(!a.report_order("credential", &json!({"generation":6,"names":["one","two"]})));
    assert!(!a.report_order("credential", &json!({"generation":7,"names":["one","one"]})));
    assert!(!a.report_order("credential", &json!({"generation":7,"names":["two"]})));
    assert!(futures_util::poll!(Box::pin(first.ready())).is_pending());
    assert!(a.report_order("credential", &order()));
    assert_eq!(first.ready().await.unwrap().tool_order, order());
    let (flush, flushed) = oneshot::channel();
    assert!(first.commit(async { flushed.await.unwrap() }));
    assert!(futures_util::poll!(&mut same).is_pending());
    refused(
        rig.supervisor.start(rig.request("beta"), || 1).await,
        "pi_sessions_full",
    );
    flush.send(()).unwrap();
    let Ok(Started::Existing(existing)) = same.await else {
        panic!("same key started another Pi")
    };
    assert_eq!(existing.id(), a.id());
    assert!(alive(pid));
    rig.close().await;
    assert!(!alive(pid));
}

#[tokio::test]
async fn pi_session_room_parks_oldest_idle_and_stops_its_holder() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (older, a, a_id) = rig.real_session("alpha", true, 1_000_000).await;
    let (_, b, b_id) = rig.real_session("beta", true, 1_000_500).await;
    let a = rig.active(a, &a_id, 2).await;
    let b = rig.active(b, &b_id, 2).await;
    let (a_record, a_pid, _) = rig.process(&a).await;
    let (_, b_pid, _) = rig.process(&b).await;
    let third = rig.pending(rig.request("gamma"), 2).await;
    assert_eq!(record::absence(&a_record), record::Absence::Gone);
    assert!(!alive(a_pid));
    assert!(alive(b_pid));
    assert!(
        rig.f
            .runner
            .session(&older.session_ref().unwrap())
            .unwrap()
            .unwrap()
            .parked
    );
    assert!(!rig
        .host
        .stop_generation(
            &a.request.key,
            &thalamus_harness::contract::SessionId(a_id),
            a.id()
        )
        .await
        .unwrap());
    drop(third);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_room_after_a_lower_limit_keeps_busy_holders() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (_, a, a_id) = rig.real_session("alpha", false, 1_000_000).await;
    let (_, b, b_id) = rig.real_session("beta", false, 1_000_500).await;
    let (_, c, c_id) = rig.real_session("gamma", true, 1_001_000).await;
    let a = rig.active(a, &a_id, 3).await;
    let b = rig.active(b, &b_id, 3).await;
    let c = rig.active(c, &c_id, 3).await;
    let (_, a_pid, _) = rig.process(&a).await;
    let (_, b_pid, _) = rig.process(&b).await;
    let (_, c_pid, _) = rig.process(&c).await;
    refused(
        rig.supervisor.start(rig.request("delta"), || 1).await,
        "pi_sessions_full",
    );
    assert!(alive(a_pid) && alive(b_pid));
    assert!(!alive(c_pid));
    assert_eq!(rig.count(), 2);
    assert!(rig
        .supervisor
        .room
        .lock()
        .unwrap()
        .slots
        .values()
        .all(|slot| !slot.claimed));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_room_uses_the_session_guard_when_a_send_wins() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (binding, request, id) = rig.real_session("alpha", true, 1_000_000).await;
    let a = rig.active(request, &id, 1).await;
    let (_, a_pid, token) = rig.process(&a).await;
    let reference = binding.session_ref().unwrap();
    let guard = rig.f.runner.hold_session_for_room_test(&reference).await;
    let next = rig.supervisor.start(rig.request("beta"), || 1);
    tokio::pin!(next);
    assert!(futures_util::poll!(&mut next).is_pending());
    assert!(rig.supervisor.room.lock().unwrap().slots[&a.request.key].claimed);
    // The victim is waiting for its guard, not holding the room lock. The
    // accept path doesn't need that lock even when it is held elsewhere.
    let book = rig.supervisor.room.lock().unwrap();
    assert_eq!(
        rig.exchange(&a, Some(&token), &a.working_dir)
            .now_or_never()
            .expect("open should not wait for room claims")
            .0,
        503
    );
    drop(book);
    let store = crate::runner::store::Store::open(rig.f.store.clone()).unwrap();
    let current = rig.f.runner.session(&reference).unwrap().unwrap();
    // Register the run while holding the guard the send already acquired.
    store
        .write(&reference, |tx| {
            tx.put_run(
                "new-run",
                &json!({
                    "run_id":"new-run", "lineage":current.lineage, "state":"running"
                }),
            )
        })
        .unwrap();
    drop(guard);
    refused(next.await, "pi_sessions_full");
    assert!(alive(a_pid));
    assert_eq!(rig.count(), 1);
    assert!(!rig.supervisor.room.lock().unwrap().slots[&a.request.key].claimed);
    assert!(!rig.f.runner.session(&reference).unwrap().unwrap().parked);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_room_uses_the_session_guard_when_parking_wins() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (binding, request, id) = rig.real_session("alpha", true, 1_000_000).await;
    let a = rig.active(request, &id, 1).await;
    let (_, a_pid, _) = rig.process(&a).await;
    let (enter, entered) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    *rig.f.host.pause_room_stop.lock().unwrap() = Some((enter, stopped));
    let next = rig.supervisor.start(rig.request("beta"), || 1);
    tokio::pin!(next);
    assert!(futures_util::poll!(&mut next).is_pending());
    tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
    let send = rig.f.call(
        &binding,
        "session.send",
        json!({"prompt":"after park", "send_id":"again"}),
    );
    tokio::pin!(send);
    assert!(futures_util::poll!(&mut send).is_pending());
    assert_eq!(rig.f.host.launches.lock().unwrap().len(), 1);
    stop.send(true).unwrap();
    drop(pending(next.await));
    assert!(!alive(a_pid));
    tokio::time::timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(rig.f.host.launches.lock().unwrap().len(), 2);
    let record = rig
        .f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(!record.parked);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_room_excludes_a_failed_park_and_keeps_it_counted() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (_, request, id) = rig.real_session("alpha", true, 1_000_000).await;
    let a = rig.active(request, &id, 1).await;
    let (_, a_pid, _) = rig.process(&a).await;
    let (enter, entered) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    *rig.f.host.pause_room_stop.lock().unwrap() = Some((enter, stopped));
    let next = rig.supervisor.start(rig.request("beta"), || 1);
    tokio::pin!(next);
    assert!(futures_util::poll!(&mut next).is_pending());
    tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
    stop.send(false).unwrap();
    refused(
        tokio::time::timeout(WAIT, next).await.unwrap(),
        "pi_sessions_full",
    );
    assert!(alive(a_pid));
    assert_eq!(rig.count(), 1);
    assert!(!rig.supervisor.room.lock().unwrap().slots[&a.request.key].claimed);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_timeout_and_rpc_failure_stop_uncommitted_holders() {
    let rig = Rig::new(true, Duration::from_secs(3));
    let stalled = rig.pending(rig.request("same"), 1).await;
    let (_, stalled_pid, _) = rig.process(stalled.generation()).await;
    match tokio::time::timeout(WAIT, stalled.ready()).await.unwrap() {
        Err(reply) => assert_eq!(reply["error"], "startup_timeout"),
        Ok(_) => panic!("the missing open did not time out"),
    }
    assert!(!alive(stalled_pid));
    assert_eq!(rig.count(), 0);

    let failed = rig.pending(rig.request("same"), 1).await;
    let (_, failed_pid, _) = rig.process(failed.generation()).await;
    rig.open(failed.generation(), "native", "credential").await;
    assert!(failed.generation().report_order("credential", &order()));
    let ready = failed.ready().await.unwrap();
    assert!(ready
        .rpc
        .set_model("provider", "missing")
        .await
        .unwrap_err()
        .to_string()
        .contains("model unavailable"));
    assert_eq!(
        failed.fail("model_unavailable", None).await["error"],
        "model_unavailable"
    );
    assert!(!alive(failed_pid));
    assert_eq!(rig.count(), 0);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_abandon_and_late_open_only_affect_their_generation() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let first = rig.pending(rig.request("same"), 1).await;
    let old = first.generation().clone();
    let (_, old_pid, old_token) = rig.process(&old).await;
    rig.open(&old, "native", "old-credential").await;
    drop(first);
    assert_eq!(
        old.state.borrow().failure.as_deref(),
        Some("launch_abandoned")
    );
    let retry = rig.pending(rig.request("same"), 1).await;
    assert!(!alive(old_pid));
    let new = retry.generation().clone();
    let (_, new_pid, new_token) = rig.process(&new).await;
    assert_ne!(old.id(), new.id());
    assert_ne!(old_token, new_token);
    let (_, late) = rig.exchange(&old, Some(&old_token), &old.working_dir).await;
    assert_eq!(late["reason"], "pi_head_not_hosted");
    let (_, unknown) = rig
        .exchange(&new, Some("not-a-launch-token"), &new.working_dir)
        .await;
    assert_eq!(unknown["error"], "pi_head_not_hosted");
    let (_, missing) = rig.exchange(&new, None, &new.working_dir).await;
    assert_eq!(missing["error"], "pi_head_not_hosted");
    until(|| new.rpc()).await;
    // Pi can name its folder in another spelling than the module's canonical one.
    let alias = rig.layout.root.join("the-same-folder");
    std::os::unix::fs::symlink(&new.working_dir, &alias).unwrap();
    let (status, opened) = rig.exchange(&new, Some(&new_token), &alias).await;
    assert_eq!(status, 200, "{opened}");
    let credential = opened["session_token"].as_str().unwrap();
    assert!(!old.report_order("old-credential", &order()));
    assert!(futures_util::poll!(Box::pin(retry.ready())).is_pending());
    assert!(alive(new_pid));
    assert!(!new.report_order("old-credential", &order()));
    assert!(new.report_order(credential, &order()));
    assert!(retry.commit(async {}));
    until(|| new.is_active().then_some(())).await;
    let (_, refused) = rig.exchange(&new, Some(&new_token), &rig.layout.data).await;
    assert_eq!(refused["reason"], "pi_session_mismatch");
    assert!(new.wait_stopped().await);
    assert!(!alive(new_pid));
    assert_eq!(rig.count(), 0);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_refused_first_open_stops_only_a_proven_holder() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let pending = rig.pending(rig.request("alpha"), 1).await;
    let a = pending.generation();
    let (mut recorded, pid, token) = rig.process(a).await;
    let wrong_identity = Generation::new(
        rig.request("other"),
        a.working_dir.clone(),
        a.agent_dir.clone(),
        "other-token".into(),
    );
    // Same PID but no longer the same process identity is not authority to stop.
    recorded.holder.identity.start.push('0');
    wrong_identity.holder.set(recorded).unwrap();
    wrong_identity.refuse("invalid_request");
    assert!(wrong_identity.state.borrow().failure.is_none());
    let (status, body) = rig
        .endpoint
        .exchange_held(a.id(), PI_OPEN, json!({"launch":token}))
        .await;
    assert_eq!(status.as_u16(), 400);
    assert_eq!(body["error"], "invalid_request");
    match pending.ready().await {
        Err(reply) => assert_eq!(reply["error"], "invalid_request"),
        Ok(_) => panic!("a refused open became ready"),
    }
    assert!(!alive(pid));
    assert_eq!(rig.count(), 0);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_a_ready_but_uncommitted_launch_is_not_a_room_victim() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let (_, request, id) = rig.real_session("alpha", true, 1_000_000).await;
    let pending = rig.pending(request, 1).await;
    let a = pending.generation();
    let (_, pid, _) = rig.process(a).await;
    rig.open(a, &id, "credential").await;
    assert!(a.report_order("credential", &order()));
    pending.ready().await.unwrap();
    // The stored session looks idle, but this launch's caller hasn't committed.
    rig.supervisor.park_idle(Duration::ZERO).await;
    refused(
        rig.supervisor.start(rig.request("beta"), || 1).await,
        "pi_sessions_full",
    );
    assert!(alive(pid));
    assert!(!a.is_active());
    drop(pending);
    rig.close().await;
}

#[tokio::test]
async fn pi_session_a_second_launch_accepts_only_the_google_vault_placeholder() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let first = rig.pending(rig.request("first"), 2).await;
    rig.process(first.generation()).await;

    // The Antigravity package's hosted startup writes this non-secret slot in the
    // shared agent folder. The next launch validates that same file again.
    let path = first.generation().agent_dir.join("auth.json");
    let mut auth: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let google = json!({"type": "api_key", "key": "antigravity-vault-custody"});
    auth["google"] = google.clone();
    std::fs::write(&path, auth.to_string()).unwrap();
    let second = rig.pending(rig.request("second"), 2).await;
    rig.process(second.generation()).await;
    assert_eq!(first.generation().agent_dir, second.generation().agent_dir);

    for (provider, entry) in [
        ("google", json!({"type": "api_key", "key": "a-local-key"})),
        (
            "google",
            json!({"type": "api_key", "key": "antigravity-vault-custody", "extra": true}),
        ),
        ("openai-codex", google),
    ] {
        let mut invalid = auth.clone();
        invalid[provider] = entry;
        std::fs::write(&path, invalid.to_string()).unwrap();
        refused(
            rig.supervisor.start(rig.request("third"), || 3).await,
            "pi_sessions_agent_invalid",
        );
    }
    drop((first, second));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_same_key_relaunch_keeps_only_its_replacement_secret() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let first = rig.pending(rig.request("same"), 1).await;
    let generation = first.generation().clone();
    rig.process(&generation).await;
    let secrets = &rig.supervisor.settings.secrets;
    let name = crate::module_secrets::holder_name(&generation.request.paths.host_id);
    let old = secrets.get(&name).await.unwrap().unwrap();
    drop(first);
    let next = rig.pending(rig.request("same"), 1).await;
    rig.process(next.generation()).await;
    let new = secrets
        .get(&name)
        .await
        .unwrap()
        .expect("replacement holder secret");
    assert_ne!(old.value.expose(), new.value.expose());
    assert!(
        *generation.cleaned.borrow(),
        "the retry crossed the same-key cleanup fence"
    );
    assert!(next.generation().holder.get().is_some());
    drop(next);
    rig.close().await;
    assert!(secrets.get(&name).await.unwrap().is_none());
}

#[tokio::test]
async fn pi_session_churn_does_not_accumulate_holder_secrets() {
    let rig = Rig::new(true, ATTACH_UNHURRIED);
    let max = 2;
    let mut names = Vec::new();
    let mut live = Vec::new();
    let secrets = &rig.supervisor.settings.secrets;
    for index in 0..(2 * max) {
        if live.len() == max as usize {
            drop(live.remove(0));
        }
        let request = rig.request(&format!("session-{index}"));
        names.push(crate::module_secrets::holder_name(&request.paths.host_id));
        let pending = rig.pending(request, max).await;
        rig.process(pending.generation()).await;
        let mut found = 0;
        for name in &names {
            found += usize::from(secrets.get(name).await.unwrap().is_some());
        }
        assert_eq!(found, (index + 1).min(max) as usize);
        live.push(pending);
        // A stopping process still holds room until its holder has gone.
        if index >= max - 1 && index < 2 * max - 1 {
            let first = live.remove(0);
            let generation = first.generation().clone();
            drop(first);
            assert!(generation.wait_stopped().await);
        }
    }
    drop(live);
    rig.close().await;
    for name in &names {
        assert!(secrets.get(name).await.unwrap().is_none());
    }
}
