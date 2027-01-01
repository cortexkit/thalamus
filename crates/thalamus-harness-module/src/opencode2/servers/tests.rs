use super::*;
use crate::runner::Runner;
use crate::RunnerAssembly;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

mod dispatch;

struct Rig {
    _dir: tempfile::TempDir,
    root: PathBuf,
    host: Arc<Opencode2Host>,
    runner: Arc<Runner>,
    db: Arc<cortexkit_store::SqliteStore>,
    ledger: SharedLedger,
}

impl Rig {
    fn new(worker_server: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let config: Config = serde_json::from_value(json!({
            "executable": root.join("opencode"),
            "plugin": root.join("plugin"),
            "worker_server": worker_server,
        }))
        .unwrap();
        Self::with_config(dir, root, config)
    }

    fn with_config(dir: tempfile::TempDir, root: PathBuf, config: Config) -> Self {
        let (db, ledger) = crate::tests::open(&root.join("store.db"));
        let (host, runner) = Self::open(&db, &ledger, &root, config);
        Self {
            _dir: dir,
            root,
            host,
            runner,
            db,
            ledger,
        }
    }

    fn open(
        db: &Arc<cortexkit_store::SqliteStore>,
        ledger: &SharedLedger,
        root: &Path,
        config: Config,
    ) -> (Arc<Opencode2Host>, Arc<Runner>) {
        let host = Arc::new(Opencode2Host::new(ledger.clone(), config, root));
        host.set_health(Arc::new(crate::health::Health::default()));
        let runner = Runner::with_hosts(
            db.clone(),
            crate::high_water::test_handle(db),
            ledger.clone(),
            BTreeMap::from([(HARNESS.into(), host.clone() as Arc<dyn Host>)]),
            None,
        )
        .unwrap();
        (host, runner)
    }

    fn workers(&self) -> &Arc<Opencode2Host> {
        &self.host.workers.as_ref().unwrap().server
    }

    fn session(&self, native: &str, server: &Opencode2Host, retired: bool) {
        let entry = json!({
            "harness": HARNESS,
            "host": {"id": native},
            "content": {"harness": HARNESS, "session": native, "server": server.server_key()},
            "expired_at": retired.then_some(20),
        });
        // Use the runner's Store so the native-session index sees the same write.
        self.runner
            .store_for_test()
            .write(native, |tx| tx.put_session(&entry, 10))
            .unwrap();
    }
}

fn count_launches(host: &Opencode2Host) -> Arc<AtomicUsize> {
    let launches = Arc::new(AtomicUsize::new(0));
    let count = launches.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || {
            count.fetch_add(1, SeqCst);
            Err(refusal("test_launch", "not a real server"))
        }))
        .is_ok());
    launches
}

#[tokio::test]
async fn workers_start_ignores_live_heads_without_a_worker_holder() {
    let rig = Rig::new(true);
    let workers = rig.workers();
    let worker_launches = count_launches(workers);
    rig.session("ses_heads", &rig.host, false);
    rig.session("ses_retired_worker", workers, true);

    let _running = super::start(&rig.runner, workers).await;
    assert!(!rig.runner.recovering_native(HARNESS, "ses_heads").unwrap());
    assert!(!workers.wanted.load(SeqCst));
    assert!(matches!(
        *workers.adoption.lock().unwrap(),
        Adoption::NotClassified
    ));
    assert_eq!(worker_launches.load(SeqCst), 0);
    assert!(!workers.record_path().exists());
    assert!(!workers.state_dir.exists());
    assert_eq!(rig.host.health_reason(), None);
}

#[tokio::test]
async fn heads_start_does_not_expect_recovery_for_workers_sessions() {
    let rig = Rig::new(true);
    count_launches(&rig.host);
    rig.session("ses_workers", rig.workers(), false);

    let _heads = super::start(&rig.runner, &rig.host).await;
    assert!(!rig
        .runner
        .recovering_native(HARNESS, "ses_workers")
        .unwrap());
    let _workers = super::start(&rig.runner, rig.workers()).await;
    assert!(rig
        .runner
        .recovering_native(HARNESS, "ses_workers")
        .unwrap());
    assert!(!rig.workers().wanted.load(SeqCst));
}

/// A new server can take many seconds to start. Whoever doesn't need it goes on meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_does_not_wait_for_a_new_server() {
    let rig = Rig::new(false);
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    let launches = Arc::new(AtomicUsize::new(0));
    let count = launches.clone();
    let launch = move || {
        count.fetch_add(1, SeqCst);
        let _ = held.lock().unwrap().recv();
        Err(refusal("test_launch", "not a real server"))
    };
    assert!(rig.host.seams.launch.set(Box::new(launch)).is_ok());
    let entry = json!({"harness": HARNESS, "session": "heads",
        "host": {"id": "ses_heads", "native_id": "ses_heads",
            "host": {"id": HARNESS, "harness": HARNESS}},
        "project_root": "/synthetic", "lineage": "line", "lineage_no": 1, "last_activity": 10,
        "owner": {"principal": {"kind": "reserved", "module_id": "prefrontal-core"}},
        "key": "heads", "launch": {"session_ref": "ses_heads", "project_root": "/synthetic",
            "open_id": uuid::Uuid::nil()},
        "baseline": {"items": [], "tool_names": [], "accepted_generation": 0,
            "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
        "admission_send_id": "",
        "content": {"harness": HARNESS, "session": "ses_heads", "server": rig.host.server_key()}});
    serde_json::from_value::<crate::runner::SessionRecord>(entry.clone()).unwrap();
    rig.runner
        .store_for_test()
        .write("ses_heads", |tx| tx.put_session(&entry, 10))
        .unwrap();

    let start = super::start(&rig.runner, &rig.host);
    let _running = tokio::time::timeout(std::time::Duration::from_secs(20), start)
        .await
        .expect("the start waited for the new server");
    rig.runner.recover().await.unwrap();
    assert!(rig.runner.recovering_native(HARNESS, "ses_heads").unwrap());
    assert!(
        launches.load(SeqCst) <= 1,
        "the chat asked for the server, too"
    );

    // Also a start that fails is over: the chat then asks its host itself.
    drop(release);
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while launches.load(SeqCst) < 2 {
            rig.runner.recover().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the chat wasn't recovered after the start");
}

#[tokio::test]
async fn worker_endpoint_driver_and_health_do_not_replace_heads_host_services() {
    let rig = Rig::new(true);
    let workers = rig.workers();
    count_launches(&rig.host);
    let worker_launches = count_launches(workers);
    record::private_dir(&workers.holders_dir).unwrap();
    std::fs::write(workers.record_path(), b"unreadable record").unwrap();
    let running = crate::opencode2::start(&rig.runner, rig.host.clone())
        .await
        .unwrap();
    let worker_running = running._workers.as_ref().unwrap();

    assert_ne!(
        running._heads._endpoint.token(),
        worker_running._endpoint.token()
    );
    assert!(!Arc::ptr_eq(
        &running._heads._driver,
        &worker_running._driver
    ));
    assert!(workers.unknown().is_some());
    assert!(rig.host.unknown().is_none());
    assert_eq!(worker_launches.load(SeqCst), 0);
    assert!(rig
        .host
        .health_reason()
        .unwrap()
        .starts_with("opencode2-workers:"));

    let client = Arc::new(
        Client::new(ServerEndpoint {
            base_url: "http://127.0.0.1:9/".into(),
            password: "unused".into(),
        })
        .unwrap(),
    );
    rig.host.publish_catalog(Some(client.clone()));
    workers.publish_catalog(Some(client.clone()));
    assert!(workers.catalog_client.borrow().is_none());
    assert!(Arc::ptr_eq(
        rig.host.catalog_client.borrow().as_ref().unwrap(),
        &client
    ));
    workers.shutdown_server().await;
    assert!(Arc::ptr_eq(
        rig.host.catalog_client.borrow().as_ref().unwrap(),
        &client
    ));
    assert_eq!(rig.host.health_reason(), None);
}

#[cfg(unix)]
#[tokio::test]
async fn each_server_prepares_its_own_holder_and_credentials() {
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let executable = root.join("opencode");
    thalamus_harness::test_support::write_executable(
        &executable,
        include_bytes!("../../../../thalamus-harness-opencode/src/host/fake_opencode.py")
            .as_slice(),
    )
    .unwrap();
    fs::write(
        root.join("options.json"),
        json!({"version": "2.4.2",
            "logins": {"fixture": {"unattended": "complete", "updated": "complete"}}})
        .to_string(),
    )
    .unwrap();
    // The methods of the logins that ran in a server's folder.
    let methods = |state: &Path| -> Vec<Value> {
        let requests = fs::read_to_string(state.join("login_requests")).unwrap();
        requests
            .lines()
            .map(|request| serde_json::from_str::<Value>(request).unwrap())
            .filter(|request| request["method"] == "POST")
            .map(|request| request["body"]["methodID"].clone())
            .collect()
    };
    let plugin = root.join("plugin");
    fs::create_dir(&plugin).unwrap();
    fs::write(plugin.join("index.ts"), b"export {}\n").unwrap();
    let config: Config = serde_json::from_value(json!({
        "executable": executable,
        "plugin": plugin,
        "worker_server": true,
        "hosts": {
            "auth": {"fixture": {"type": "api", "key": "fixture-key"}},
            "logins": [{"provider": "fixture", "method": "unattended"}],
        },
    }))
    .unwrap();
    let rig = Rig::with_config(dir, root, config);

    let mut digests = Vec::new();
    for (host, holder_id, handle_id) in [
        (&rig.host, "opencode2", "opencode2-server"),
        (
            rig.workers(),
            "opencode2-workers",
            "opencode2-worker-server",
        ),
    ] {
        let state = rig.root.join(handle_id);
        assert_eq!(host.state_dir, state);
        assert_eq!(host.role.handle_id(), handle_id);
        assert_eq!(
            host.record_path(),
            record::record_path(&host.holders_dir, holder_id)
        );
        assert_eq!(
            host.ending_path(),
            ending::path(&host.holders_dir, holder_id)
        );
        host.seams.launch_spec.set(Mutex::new(None)).unwrap();
        let starts = if host.role == ServerRole::Workers {
            2
        } else {
            1
        };
        for _ in 0..starts {
            let refusal = host.start_server().await.unwrap_err();
            assert_eq!(refusal["error"], "test_launch_captured", "{refusal}");
            let spec = host
                .seams
                .launch_spec
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .take()
                .unwrap();
            assert_eq!(spec.host_id, holder_id);
            assert_eq!(
                spec.env["XDG_DATA_HOME"],
                state.join("data").to_str().unwrap()
            );
            digests.push(spec.launch_digest);
        }
        let auth: Value =
            serde_json::from_slice(&fs::read(state.join("data/opencode/auth.json")).unwrap())
                .unwrap();
        assert_eq!(auth["fixture"], json!({"type":"api", "key":"fixture-key"}));
        assert_eq!(methods(&state), ["unattended"]);
    }
    assert_eq!(digests[0], digests[1]);
    assert_eq!(digests[1], digests[2]);

    // The launcher's receipt is keyed by provider and method. A changed method is
    // pending even though a previous start already signed in this provider.
    let mut changed = rig.host.config.clone();
    changed.hosts.logins[0].method = "updated".into();
    let workers = Opencode2Host::new_server(
        rig.ledger.clone(),
        changed,
        None,
        &rig.root,
        ServerRole::Workers,
        rig.host.module.clone(),
    );
    workers.seams.launch_spec.set(Mutex::new(None)).unwrap();
    let refusal = workers.start_server().await.unwrap_err();
    assert_eq!(refusal["error"], "test_launch_captured", "{refusal}");
    assert_eq!(methods(&workers.state_dir), ["unattended", "updated"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; private held servers"]
async fn real_opencode2_enabling_workers_keeps_the_held_heads_server() {
    use crate::holder_launch::compat::{Compat, Expectation};
    use crate::module_secrets::holder_name;
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let plugin = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../opencode2-plugin/thalamus");
    let executable = PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE2_BIN").expect("set THALAMUS_OPENCODE2_BIN"),
    );
    let config: Config =
        serde_json::from_value(json!({"executable": executable, "plugin": plugin})).unwrap();
    let rig = Rig::with_config(dir, root, config.clone());
    let secrets = rig.host.secrets().unwrap();
    let heads_secret = holder_name("opencode2");
    let workers_secret = holder_name("opencode2-workers");
    assert!(rig.host.workers.is_none());
    let off = crate::opencode2::start(&rig.runner, rig.host.clone())
        .await
        .unwrap();
    off.host().start_server().await.unwrap();
    let before = rig.host.holder_record().unwrap().unwrap();
    off.release().await;
    drop(off);

    let config = Config {
        worker_server: true,
        ..config
    };
    // Measure compatibility as production does; protocols alone would adopt even if the
    // setting changed the launch digest, defeating the point of the hand-over test.
    let mut expected: Expectation = launch_digests(&config, false).unwrap().into();
    expected.replace_changed_launch = true;
    let (host, runner) = Rig::open(&rig.db, &rig.ledger, &rig.root, config);
    let mut compat = Compat::this_build();
    compat.digests.insert("opencode2".into(), expected.clone());
    compat.digests.insert("opencode2-workers".into(), expected);
    host.set_compat(compat);
    host.set_secrets(secrets.clone());
    host.set_generation(2);
    let on = crate::opencode2::start(&runner, host.clone())
        .await
        .unwrap();
    let adopted = host.holder_record().unwrap().unwrap();
    assert_eq!(before.holder.identity, adopted.holder.identity);
    let heads_identity = adopted.host.unwrap().identity;
    assert_eq!(before.host.unwrap().identity, heads_identity);
    assert!(host.unknown().is_none());
    assert!(runner.host_drain_deadline("opencode2").is_none());

    let workers = &host.workers.as_ref().unwrap().server;
    assert!(workers.holder_record().unwrap().is_none());
    assert!(secrets.get(&workers_secret).await.unwrap().is_none());
    workers.start_server().await.unwrap();
    let workers_record = workers.holder_record().unwrap().unwrap();
    assert_ne!(workers_record.host.unwrap().identity, heads_identity);
    assert_ne!(workers_record.control_endpoint, adopted.control_endpoint);
    assert!(secrets.get(&workers_secret).await.unwrap().is_some());
    assert!(workers.catalog_client.borrow().is_none());

    let native = "ses_billingidle0001";
    let call = workers.fork_client().await.unwrap();
    call.create_session(native, rig.root.to_str().unwrap(), None)
        .await
        .unwrap();
    drop(call);
    let copy = crate::runner::store::scenario_copies::Copy {
        native: native.into(),
        session_ref: "idle-worker-copy".into(),
        imported_through_seq: 0,
        copied_at_ms: 1,
        caller_principal: subc_protocol::Principal::Direct,
        content: workers.scenario_copy_locator(native),
    };
    runner
        .store_for_test()
        .write(&copy.session_ref, |tx| tx.put_scenario_copy(&copy))
        .unwrap();
    runner.enable_billing(&rig.root, None).unwrap();
    let roots = rig.root.join("opencode-sessions/roots.json");
    let before_idle = fs::read_to_string(&roots).unwrap();
    assert!(before_idle.contains(native));

    let idle = std::time::Duration::from_millis(40);
    host.set_workers_idle_for_test(idle);
    let call = workers.fork_client().await.unwrap();
    tokio::time::sleep(2 * idle).await;
    workers.maybe_stop_idle().await;
    assert!(workers.running_client().await.is_some());
    drop(call);
    workers.maybe_stop_idle().await;
    assert!(workers.running_client().await.is_some());
    tokio::time::sleep(2 * idle).await;
    workers.maybe_stop_idle().await;
    let stopped = workers.holder_record().unwrap().unwrap();
    assert_eq!(record::absence(&stopped), record::Absence::Gone);
    assert_eq!(stopped.exit_reason, Some(record::ExitReason::Stopped));
    assert_eq!(stopped.holder.identity, workers_record.holder.identity);
    assert!(secrets.get(&workers_secret).await.unwrap().is_none());
    assert!(secrets.get(&heads_secret).await.unwrap().is_some());
    assert!(!workers.ending_path().exists());
    runner.enable_billing(&rig.root, None).unwrap();
    assert_eq!(fs::read_to_string(roots).unwrap(), before_idle);
    workers.start_server().await.unwrap();
    let restarted = workers.holder_record().unwrap().unwrap();
    assert_ne!(restarted.holder.identity, stopped.holder.identity);
    assert!(!workers.ending_path().exists());
    assert_eq!(workers.seams.waits.load(SeqCst), 0);

    on.release().await;
    drop(on);
    let (host, runner) = Rig::open(&rig.db, &rig.ledger, &rig.root, host.config.clone());
    host.set_secrets(secrets.clone());
    host.set_generation(3);
    let on = crate::opencode2::start(&runner, host.clone())
        .await
        .unwrap();
    let workers = &host.workers.as_ref().unwrap().server;
    assert!(workers.running_client().await.is_some());
    assert_eq!(
        workers.holder_record().unwrap().unwrap().holder,
        restarted.holder
    );

    runner.begin_host_drain(
        workers.role.holder_id(),
        workers.held_host(),
        "test launch update".into(),
        std::time::Duration::ZERO,
    );
    assert!(workers.maybe_replace_drained().await);
    assert!(workers.reclassify().await.unwrap().is_none());
    let drained = workers.holder_record().unwrap().unwrap();
    assert_eq!(record::absence(&drained), record::Absence::Gone);
    assert_eq!(drained.holder, restarted.holder);
    workers.start_server().await.unwrap();
    assert_ne!(
        workers.holder_record().unwrap().unwrap().holder,
        drained.holder
    );

    assert_eq!(
        host.holder_record()
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .identity,
        heads_identity
    );
    assert!(host
        .client()
        .await
        .unwrap()
        .get_bytes("/api/info")
        .await
        .is_ok());
    assert_eq!(host.health_reason(), None);
    on.shutdown().await;
}

/// A quiet chat isn't bound to its server after a module restart. While no server runs, its
/// next message has to start one. While one may still run, the message has to wait.
#[tokio::test]
async fn an_unbound_chat_reaches_a_stopped_workers_server_but_no_unproven_one() {
    use crate::runner::host::HeldClassification::{Attached, NotClassified, Unknown};
    let rig = Rig::new(true);
    let workers = rig.workers();
    let quiet = |host: &Opencode2Host| host.held_classification("quiet chat");
    assert_eq!(quiet(workers), NotClassified, "no record was read yet");

    // Reading that there is no record proves that nothing runs.
    workers.set_secrets(crate::module_secrets::Secrets::stand_in());
    assert!(workers.reclassify().await.unwrap().is_none());
    assert_eq!(quiet(workers), Attached);

    workers.stop_server(&mut *workers.server.lock().await);
    assert_eq!(quiet(workers), NotClassified, "its end isn't proven");
    record::private_dir(&workers.holders_dir).unwrap();
    std::fs::write(workers.record_path(), b"unreadable record").unwrap();
    assert!(workers.reclassify().await.is_err());
    assert_eq!(quiet(workers), Unknown);

    // The heads server is meant to run all the time: while it is away, its chats wait for it.
    rig.host.mark_dormant();
    assert_eq!(quiet(&rig.host), NotClassified);
}

/// A chat that ran on the workers' server of a lost computer comes back also where there is no
/// such server: on the one for agents, as new chats of workers do.
#[test]
fn a_returning_chat_of_a_worker_takes_the_server_that_is_here() {
    let name = |role: ServerRole| role.handle_id();
    let lost = |role| format!("/home/lost/thalamus-harness/{}", name(role));
    for (workers, expected) in [(true, ServerRole::Workers), (false, ServerRole::Heads)] {
        let rig = Rig::new(workers);
        let place = |server: &str| rig.host.same_server_here(server).unwrap();
        let folder = |role| rig.root.join(name(role)).to_string_lossy().into_owned();
        assert_eq!(place(&lost(ServerRole::Workers)), folder(expected));
        assert_eq!(place(&lost(ServerRole::Heads)), folder(ServerRole::Heads));
        // The lost computer had the same user name, so its path is right here, too.
        assert_eq!(place(&folder(ServerRole::Workers)), folder(expected));
        assert!(rig.host.same_server_here("/home/lost/elsewhere").is_err());
    }
}
