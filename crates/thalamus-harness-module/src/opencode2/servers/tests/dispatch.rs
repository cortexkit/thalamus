use super::*;
use crate::RunnerAssembly;
use crate::{
    opencode2::prompt_tests::{server_replying, Server},
    runner::{
        fork::ForkRecord,
        stand_in::owner,
        test_fakes::{FakeProvider, ProviderHandle},
        Binding, RunRecord, SessionRecord,
    },
};
use subc_protocol::scope::ScopeKind;

const MODEL: &str = "claude-opus-5";
const READ_MID: &str = "msg_dispatch_fixture";

mod billing;
mod on_demand;
mod proxy;

fn read_row(server: &str) -> Value {
    json!({"id":READ_MID, "type":"user", "content":server, "time":{"created":1}})
}

struct Publication(String);

impl Publication {
    fn new(host: &Opencode2Host, server: &Server) -> Self {
        let key = host.server_key();
        publish_test_endpoint(&key, Some(server.endpoint.clone()));
        Self(key)
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        publish_test_endpoint(&self.0, None);
    }
}

async fn serve(host: &Opencode2Host, model: &str) -> Server {
    serve_with(host, model, |_| {}).await
}

async fn serve_with(
    host: &Opencode2Host,
    model: &str,
    mut before: impl FnMut(&str) + Send + 'static,
) -> Server {
    serve_answering(host, model, move |request| {
        before(request);
        None
    })
    .await
}

async fn serve_answering(
    host: &Opencode2Host,
    model: &str,
    mut answer: impl FnMut(&str) -> Option<(u16, Value)> + Send + 'static,
) -> Server {
    std::fs::create_dir_all(&host.state_dir).unwrap();
    std::fs::write(host.state_dir.join("opencode.json"), br#"{"plugin":[]}"#).unwrap();
    let copy = format!("ses_copy_{}", host.role.handle_id());
    let database = stored_media::database(&host.server_key());
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    rusqlite::Connection::open(database)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TABLE session_message(session_id TEXT, seq INTEGER);
         INSERT INTO session_message VALUES ('{copy}', 1);"
        ))
        .unwrap();

    let model = model.to_owned();
    let label = host.role.handle_id();
    let server = server_replying(256, false, false, move |request| {
        if let Some(response) = answer(request) {
            return response;
        }
        let (method, target) = request.split_once(' ').unwrap();
        let path = target.split_ascii_whitespace().next().unwrap();
        match (method, path) {
            ("GET", path) if path.starts_with("/api/plugin?") => (200, json!({"data":[]})),
            ("GET", path) if path.starts_with("/api/model?") => (200, json!({"data":[{
                "providerID":"anthropic", "id":model, "limit":{"context":200000, "output":32000},
            }]})),
            ("GET", "/api/session/active") => (200, json!({"data":{}})),
            ("GET", path) if path.contains("/message?") => (200, json!({"data":[]})),
            ("GET", path) if path.ends_with(READ_MID) => (200, json!({"data":read_row(label)})),
            ("GET", path) if path.contains("/message/") => (404, Value::Null),
            ("GET", path) if path.starts_with("/api/session/ses_") => (200, json!({"data":{
                "agent": DEFAULT_AGENT, "model": {"providerID":"anthropic", "id":model}
            }})),
            ("POST", path) if path.ends_with("/fork") => (200, json!({"data":{"id":copy}})),
            ("POST", path) if path.ends_with("/interrupt") => (200, json!({"interrupted":true})),
            ("POST" | "PATCH" | "DELETE", _) => (200, json!({"data":{}})),
            _ => (404, Value::Null),
        }
    }).await;
    install(host, &server);
    server
}

fn install(host: &Opencode2Host, server: &Server) {
    let client = server.client.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .is_ok());
    host.mark_known();
}

fn runner(rig: &Rig) -> Arc<Runner> {
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "System".into());
    Runner::with_hosts(
        rig.db.clone(),
        crate::high_water::test_handle(&rig.db),
        rig.ledger.clone(),
        BTreeMap::from([(HARNESS.into(), rig.host.clone() as Arc<dyn Host>)]),
        Some(Arc::new(ProviderHandle(provider))),
    )
    .unwrap()
}

fn binding(rig: &Rig, id: &str, kind: ScopeKind) -> Binding {
    let mut binding = owner();
    binding.identity.session = id.to_owned();
    binding.set_folder(&rig.root);
    binding.stamp.as_mut().unwrap().kind = kind;
    binding
}

async fn call(
    rig: &Rig,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, crate::runner::Refusal> {
    let body = json!({"method":method, "params":params}).to_string();
    rig.runner
        .dispatch(binding, body.as_bytes())
        .await
        .map(|body| serde_json::from_str(&body).unwrap())
}

fn plan() -> Value {
    crate::pi_head::open::tests::head_plan(false, false, false)
}

async fn send(
    rig: &Rig,
    binding: &Binding,
    id: &str,
    first: bool,
) -> Result<Value, crate::runner::Refusal> {
    let mut params = json!({"prompt":id, "send_id":id});
    if first {
        params["plan"] = plan();
        params["model"] = json!({"provider":"anthropic", "model":MODEL});
    }
    let reply = call(rig, binding, "session.send", params).await?;
    rig.runner
        .handover_finished_for_test(&binding.session_ref().unwrap())
        .await;
    Ok(reply)
}

fn assert_server(rig: &Rig, binding: &Binding, server: &Opencode2Host) -> SessionRecord {
    let record = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let handle = record.host.as_ref().unwrap();
    assert_eq!(handle.host.id.0, server.role.handle_id());
    assert_eq!(
        record.content.as_ref(),
        Some(&ContentLocator::Opencode2 {
            session: handle.native_id.0.clone(),
            server: server.server_key(),
        })
    );
    record
}

fn asked(server: &Server) -> Vec<String> {
    std::mem::take(&mut *server.asked.lock().unwrap())
}

fn hit(trace: &[String], method: &str, native: &str, suffix: &str) -> bool {
    let prefix = format!("{method} /api/session/{native}{suffix}");
    trace.iter().any(|line| {
        line.strip_prefix(&prefix)
            .is_some_and(|rest| rest.starts_with([' ', '?']))
    })
}

#[tokio::test]
async fn opencode2_send_refuses_a_machine_configuration_before_launch() {
    let mut rig = Rig::new(false);
    rig.runner = runner(&rig);
    let system = rig.root.join("opencode");
    rig.host
        .seams
        .machine_config
        .set(machine_config::Paths::under(&rig.root))
        .ok()
        .unwrap();
    let server = serve(&rig.host, MODEL).await;
    std::fs::create_dir(&system).unwrap();
    std::fs::write(system.join("opencode.json"), b"not parsed").unwrap();

    let binding = binding(&rig, "ses_machine_config", ScopeKind::Head);
    let error = send(&rig, &binding, "first", true)
        .await
        .expect_err("session.send must refuse before contacting the OpenCode server");
    assert_eq!(error.code, "host_unavailable", "{error:?}");
    assert_eq!(
        error.detail,
        Some(json!({"reason":"machine_opencode_config", "path":system.to_string_lossy()}))
    );
    assert!(
        error
            .message
            .contains("Machine-wide OpenCode configuration is present"),
        "{error:?}"
    );
    assert!(
        error.message.contains("Thalamus won't run OpenCode chats"),
        "{error:?}"
    );
    assert!(
        error.message.contains(system.to_string_lossy().as_ref()),
        "{error:?}"
    );
    assert!(asked(&server).is_empty());

    let health = rig.host.module.health.get().unwrap();
    health.storage(None);
    health.connected(true);
    let (status, reason, _) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    assert_eq!(
        reason.unwrap(),
        format!("machine_opencode_config: {}", system.display())
    );
}

#[tokio::test]
#[cfg(unix)]
async fn opencode2_existing_send_is_recorded_and_its_run_names_machine_configuration() {
    let mut rig = Rig::new(false);
    rig.runner = runner(&rig);
    let system = rig.root.join("opencode");
    rig.host
        .seams
        .machine_config
        .set(machine_config::Paths::under(&rig.root))
        .ok()
        .unwrap();
    let server = serve(&rig.host, MODEL).await;
    let binding = binding(&rig, "ses_later_machine_config", ScopeKind::Head);
    std::fs::create_dir(&system).unwrap();
    call(
        &rig,
        &binding,
        "harness.host_start",
        json!({
            "send_id":"open", "plan":plan(), "model":{"provider":"anthropic", "model":MODEL}
        }),
    )
    .await
    .unwrap();
    asked(&server);
    // The stand-in doesn't retain a holder, so its next reach goes through the launch path.
    std::fs::write(system.join("opencode.json"), b"not parsed").unwrap();

    let sent = send(&rig, &binding, "later", false).await.unwrap();
    let reference = binding.session_ref().unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    let send_id = rig
        .runner
        .store_for_test()
        .read(&reference, |tx| {
            Ok(tx.run::<RunRecord>(run_id)?.unwrap().send_id)
        })
        .unwrap();
    // The existing host-unavailable wait still applies to already accepted sends. This one
    // is the chat's first, so what the host can't start for is the read of its history.
    let waits = || {
        let send: crate::runner::SendRecord = rig
            .runner
            .store_for_test()
            .read(&reference, |tx| tx.send(&send_id))
            .unwrap()
            .unwrap();
        send.host_wait.is_some()
    };
    for _ in 0..500 {
        if waits() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(waits(), "the message waits for its harness");
    rig.runner
        .age_host_wait_for_test(&reference, &send_id, 5 * 60 * 1000);
    let mut run = Value::Null;
    for _ in 0..200 {
        rig.runner.observe_for_test(&reference).await;
        run = call(
            &rig,
            &binding,
            "run.status",
            json!({"run_id":sent["run_id"]}),
        )
        .await
        .unwrap();
        if run["state"] != "pending" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(run["error"]["class"], "host_unavailable", "{run}");
    assert_eq!(
        run["error"]["detail"],
        json!({"reason":"machine_opencode_config", "path":system.to_string_lossy()})
    );
    assert_eq!(run["error"]["message"], format!("Machine-wide OpenCode configuration is present at {}. Thalamus won't run OpenCode chats while it is present.", system.display()));
    assert!(asked(&server).is_empty());
}

#[tokio::test]
async fn only_new_opencode2_sessions_refuse_a_missing_project_root() {
    let mut rig = Rig::new(false);
    rig.runner = runner(&rig);
    let server = serve_answering(&rig.host, MODEL, |request| {
        (request.starts_with("GET /api/session/ses_")
            && !request.starts_with("GET /api/session/ses_already_hosted "))
        .then_some((404, Value::Null))
    })
    .await;
    let project = rig.root.join("missing-project");

    for (id, host_start) in [("ses_new_head", true), ("ses_first_send", false)] {
        let mut binding = binding(&rig, id, ScopeKind::Head);
        binding.set_folder(&project);
        let refusal = if host_start {
            call(
                &rig,
                &binding,
                "harness.host_start",
                json!({"send_id":id, "model":{"provider":"anthropic", "model":MODEL}, "plan":plan()}),
            )
            .await
        } else {
            send(&rig, &binding, id, true).await
        }
        .expect_err("a new session needs an existing project folder");
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"scope", "problem":"workdir_missing", "path":project}))
        );
    }

    let mut existing = binding(&rig, "ses_already_hosted", ScopeKind::Head);
    existing.set_folder(&project);
    let started = call(
        &rig,
        &existing,
        "harness.host_start",
        json!({"send_id":"existing", "model":{"provider":"anthropic", "model":MODEL}, "plan":plan()}),
    )
    .await
    .unwrap();
    assert_eq!(started["started"], true, "{started}");
    assert!(!asked(&server)
        .iter()
        .any(|line| line.starts_with("POST /api/session ")));
}

#[tokio::test]
async fn worker_server_places_only_stamped_non_head_sends() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;

    for (id, kind, server) in [
        ("head-send", ScopeKind::Head, rig.host.as_ref()),
        ("worker-send", ScopeKind::Worker, rig.workers().as_ref()),
    ] {
        let binding = binding(&rig, id, kind);
        send(&rig, &binding, id, true).await.unwrap();
        let row = assert_server(&rig, &binding, server);
        let native = &row.host.unwrap().id.0;
        let (head_calls, worker_calls) = (asked(&heads), asked(&workers));
        let (own, other) = if server.role == ServerRole::Heads {
            (&head_calls, &worker_calls)
        } else {
            (&worker_calls, &head_calls)
        };
        assert!(hit(own, "GET", native, ""), "{own:?}");
        assert!(hit(own, "POST", native, "/prompt"), "{own:?}");
        assert!(!other.iter().any(|call| call.contains(native)), "{other:?}");
    }

    for (id, kind) in [
        ("ses_head-start", ScopeKind::Head),
        ("ses_worker-start", ScopeKind::Worker),
    ] {
        let binding = binding(&rig, id, kind);
        call(
            &rig,
            &binding,
            "harness.host_start",
            json!({
                "send_id":id, "model":{"provider":"anthropic", "model":MODEL}, "plan":plan()
            }),
        )
        .await
        .unwrap();
        assert_server(&rig, &binding, &rig.host);
        assert!(hit(&asked(&heads), "GET", id, ""));
        assert!(asked(&workers).is_empty());
    }

    // The runner requires a scoped workdir on the wire; a host launch without a
    // stamp must still use heads, even though worker placement is enabled.
    let mut unstamped: Launch = serde_json::from_value(json!({
        "project_root":rig.root, "open_id":uuid::Uuid::new_v4()
    }))
    .unwrap();
    let launched = Host::launch(rig.host.as_ref(), "unstamped", &unstamped, None)
        .await
        .unwrap();
    assert_eq!(launched.session.host.id.0, ServerRole::Heads.handle_id());
    assert!(hit(&asked(&heads), "GET", &launched.session.id.0, ""));
    assert!(asked(&workers).is_empty());

    unstamped.server = Some(rig.workers().server_key());
    let stamp = binding(&rig, "explicit", ScopeKind::Head).stamp.unwrap();
    let launched = Host::launch(rig.host.as_ref(), "explicit", &unstamped, Some(&stamp))
        .await
        .unwrap();
    assert_eq!(launched.session.host.id.0, ServerRole::Workers.handle_id());
    assert!(hit(&asked(&workers), "GET", &launched.session.id.0, ""));
    assert!(asked(&heads).is_empty());
}

#[tokio::test]
async fn worker_server_does_not_fall_back_for_a_model_only_heads_loaded() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), "another-model").await;
    let binding = binding(&rig, "unsupported", ScopeKind::Worker);
    let error = send(&rig, &binding, "unsupported", true).await.unwrap_err();
    assert_eq!(error.code, "model_unknown");
    assert!(rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    let worker_calls = asked(&workers);
    assert!(worker_calls
        .iter()
        .any(|call| call.starts_with("GET /api/model?")));
    for trace in [asked(&heads), worker_calls] {
        assert!(!trace
            .iter()
            .any(|call| call.starts_with("POST /api/session")));
    }
}

/// A prompt that changes no model runs under the one its session has on the server. A
/// relaunch that put the fleet's `google` there sent a paid Gemini chat's second question
/// to the Google login, which refuses the model.
#[tokio::test]
async fn a_relaunch_keeps_a_paid_gemini_chat_on_its_provider() {
    let rig = Rig::new(false);
    let _runner = runner(&rig);
    const GEMINI: &str = "gemini-3.5-flash-lite";
    let server = serve_answering(&rig.host, MODEL, |request| {
        request.starts_with("GET /api/session/ses_paid ").then(|| {
            (
                200,
                json!({"data":{"agent": DEFAULT_AGENT,
                    "model": {"providerID":"google-platform", "id":GEMINI}}}),
            )
        })
    })
    .await;
    let launch = |id: &str| -> Launch {
        serde_json::from_value(json!({"session_ref":"ref_paid", "project_root":rig.root,
            "model":{"provider":"google", "id":id}, "native_id":"ses_paid",
            "open_id":uuid::Uuid::nil()}))
        .unwrap()
    };
    rig.host
        .launch_session("paid", &launch(GEMINI))
        .await
        .unwrap();
    assert!(!hit(&asked(&server), "POST", "ses_paid", "/model"));
    // Another model is selected as before.
    rig.host
        .launch_session("paid", &launch("gemini-other"))
        .await
        .unwrap();
    assert!(hit(&asked(&server), "POST", "ses_paid", "/model"));
}

#[tokio::test]
async fn worker_server_forks_and_scenario_copies_stay_on_the_parent_server() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    rig.runner.enable_billing(&rig.root, None).unwrap();
    let registered = Host::fork_host(rig.host.as_ref()).unwrap();

    for (id, kind, server, own, other) in [
        (
            "head-parent",
            ScopeKind::Head,
            rig.host.as_ref(),
            &heads,
            &workers,
        ),
        (
            "worker-parent",
            ScopeKind::Worker,
            rig.workers().as_ref(),
            &workers,
            &heads,
        ),
    ] {
        let binding = binding(&rig, id, kind);
        send(&rig, &binding, id, true).await.unwrap();
        let parent = assert_server(&rig, &binding, server);
        let native = &parent.host.as_ref().unwrap().id.0;
        let fork: ForkRecord = serde_json::from_value(json!({
            "fork_id":id, "session_ref":binding.session_ref().unwrap(),
            "principal":"prefrontal-core", "head":native, "child":format!("ses_fork_{id}"),
            "owner_principal":"prefrontal-core",
            "model":{"providerID":"anthropic", "id":MODEL},
            "prepared_at_ms":1, "active_at_ms":1
        }))
        .unwrap();
        let reference = binding.session_ref().unwrap();
        rig.runner
            .store_for_test()
            .write(&reference, |tx| {
                tx.put_fork(&fork.fork_id, &fork.child, &fork)
            })
            .unwrap();
        asked(own);
        asked(other);
        registered
            .prepare(&rig.runner, &parent, &fork)
            .await
            .unwrap();
        assert_eq!(asked(own), ["POST /api/session HTTP/1.1"]);
        assert!(asked(other).is_empty());

        let copy = rig.runner.copy_scenario(native).await.unwrap();
        assert_eq!(
            copy,
            json!({"session_id":format!("ses_copy_{}", server.role.handle_id()), "messages":1})
        );
        assert!(hit(&asked(own), "POST", native, "/fork"));
        assert!(asked(other).is_empty());

        let roots = billing::roots(&rig.root);
        let entry = billing::entry(&roots, server.role);
        let other_entry = billing::entry(
            &roots,
            if kind == ScopeKind::Head {
                ServerRole::Workers
            } else {
                ServerRole::Heads
            },
        );
        let copy_id = copy["session_id"].as_str().unwrap();
        for (child, owner) in [
            (fork.child.as_str(), "prefrontal-core"),
            (copy_id, crate::MODULE_ID),
        ] {
            assert_eq!(billing::item(entry, child)["owner_principal"], owner);
            assert!(billing::item(other_entry, child).is_null());
        }
        let copy_binding = self::binding(&rig, copy_id, kind);
        let copy_ref = copy_binding.session_ref().unwrap();
        assert_eq!(
            rig.runner.recorded_content_locator(&copy_ref).unwrap(),
            server.scenario_copy_locator(copy_id)
        );
        if kind == ScopeKind::Worker {
            let plan = plan();
            call(&rig, &copy_binding, "harness.host_start", json!({"send_id":"open-copy", "plan":plan, "model":{"provider":"anthropic", "model":MODEL}})).await.unwrap();
            call(
                &rig,
                &copy_binding,
                "session.adopt",
                json!({"send_id":"adopt-copy", "plan":plan}),
            )
            .await
            .unwrap();
            assert_server(&rig, &copy_binding, server);
            let roots = billing::roots(&rig.root);
            let item = billing::item(billing::entry(&roots, server.role), copy_id);
            assert_eq!(item["session_ref"], copy_ref);
            assert_eq!(item["owner_principal"], "prefrontal-core");
            assert_eq!(item["imported_through_seq"], 1);
            assert!(hit(&asked(own), "GET", copy_id, ""));
            assert!(
                asked(other).is_empty(),
                "opening a workers copy contacted heads"
            );
        }
    }
}

#[tokio::test]
async fn worker_server_record_survives_scope_change_relaunch_and_disabling_placement() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    rig.runner.enable_billing(&rig.root, None).unwrap();
    let mut worker = binding(&rig, "kept-worker", ScopeKind::Worker);
    send(&rig, &worker, "first", true).await.unwrap();
    let original = assert_server(&rig, &worker, rig.workers());
    let native = &original.host.as_ref().unwrap().id.0;
    let reference = worker.session_ref().unwrap();
    let roots = billing::roots(&rig.root);
    let workers_before = billing::entry(&roots, ServerRole::Workers).clone();
    assert_eq!(
        billing::item(&workers_before, native)["session_ref"],
        reference
    );

    worker.stamp.as_mut().unwrap().kind = ScopeKind::Head;
    send(&rig, &worker, "now-a-head", false).await.unwrap();
    assert!(assert_server(&rig, &worker, rig.workers()).head_scope);
    let heads_before = asked(&heads);
    assert!(
        !heads_before.iter().any(|call| call.contains(native)),
        "{heads_before:?}"
    );
    asked(&workers);

    let changed = rig
        .runner
        .restart_unchanged_plan_for_test(&reference)
        .await
        .unwrap();
    assert_eq!(changed.content, original.content);
    assert!(hit(&asked(&workers), "GET", native, ""));
    assert!(asked(&heads).is_empty());
    assert!(serde_json::to_value(&changed.launch)
        .unwrap()
        .get("server")
        .is_none());

    let mut off = rig.host.config.clone();
    off.worker_server = false;
    rig.host = Arc::new(Opencode2Host::new(rig.ledger.clone(), off, &rig.root));
    install(&rig.host, &heads);
    install(rig.workers(), &workers);
    rig.runner = runner(&rig);
    rig.runner.enable_billing(&rig.root, None).unwrap();
    rig.runner.recover().await.unwrap();
    assert_server(&rig, &worker, rig.workers());
    assert!(hit(&asked(&workers), "GET", native, ""));
    assert!(asked(&heads).is_empty());

    // A steer can be handed over without waiting for the earlier sends to settle.
    let admitted = call(
        &rig,
        &worker,
        "session.send",
        json!({"prompt":"follow-up", "send_id":"setting-off", "delivery":"steer"}),
    )
    .await
    .unwrap();
    rig.runner.handover_finished_for_test(&reference).await;
    assert_server(&rig, &worker, rig.workers());
    assert!(asked(&heads).is_empty());
    let followup = asked(&workers);
    assert!(hit(&followup, "POST", native, "/prompt"), "{followup:?}");
    let run = admitted["run_id"].as_str().unwrap();
    // The stand-in acknowledges the prompt but never streams OpenCode's stored copy of
    // it, which is what marks the run active; mark it active by hand.
    rig.runner
        .store_for_test()
        .write(&reference, |tx| {
            let mut landed: RunRecord = tx.run(run)?.unwrap();
            landed.state = "active".into();
            landed.start_message = Some(READ_MID.into());
            tx.put_run_state(run, &landed)
        })
        .unwrap();
    assert_eq!(
        call(&rig, &worker, "run.cancel", json!({"run_id":run}))
            .await
            .unwrap(),
        "ack"
    );
    assert!(hit(&asked(&workers), "POST", native, "/interrupt"));
    assert!(asked(&heads).is_empty());

    let fresh = binding(&rig, "new-while-off", ScopeKind::Worker);
    send(&rig, &fresh, "new-while-off", true).await.unwrap();
    let fresh = assert_server(&rig, &fresh, &rig.host);
    let head_calls = asked(&heads);
    assert!(
        hit(&head_calls, "POST", &fresh.host.unwrap().id.0, "/prompt"),
        "{head_calls:?}"
    );
    assert_eq!(
        billing::entry(&billing::roots(&rig.root), ServerRole::Workers),
        &workers_before
    );
}

#[tokio::test]
async fn worker_server_read_and_history_use_the_recorded_server() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    let _heads = Publication::new(&rig.host, &heads);
    let _workers = Publication::new(rig.workers(), &workers);
    let binding = binding(&rig, "worker-read", ScopeKind::Worker);
    send(&rig, &binding, "worker-read", true).await.unwrap();
    let session = assert_server(&rig, &binding, rig.workers());
    let reference = binding.session_ref().unwrap();
    let native = &session.host.unwrap().id.0;
    let label = rig.workers().role.handle_id();
    let stored = driver::ingest(
        &rig.runner,
        &reference,
        &session.lineage,
        vec![read_row(label)],
        rig.runner.dispatch_mark(),
        None,
        |_, _| Ok(()),
    )
    .await
    .unwrap();
    assert!(stored.wrote);
    asked(&heads);
    asked(&workers);
    for method in ["session.read", "session.history"] {
        let page = call(&rig, &binding, method, json!({"from_ordinal":1}))
            .await
            .unwrap();
        assert!(page.to_string().contains(label), "{method}: {page}");
    }
    assert!(hit(
        &asked(&workers),
        "GET",
        native,
        &format!("/message/{READ_MID}")
    ));
    assert!(asked(&heads).is_empty());
}

#[tokio::test]
async fn worker_server_drain_interrupts_only_sessions_on_the_drained_server() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    let head = binding(&rig, "head-drain", ScopeKind::Head);
    let worker = binding(&rig, "worker-drain", ScopeKind::Worker);
    send(&rig, &head, "head-drain", true).await.unwrap();
    send(&rig, &worker, "worker-drain", true).await.unwrap();
    let record = assert_server(&rig, &worker, rig.workers());
    let native = &record.host.unwrap().id.0;
    asked(&heads);
    asked(&workers);
    let holder = ServerRole::Workers.holder_id();
    rig.runner.begin_host_drain(
        holder,
        rig.workers().held_host(),
        "fixture".into(),
        std::time::Duration::ZERO,
    );
    rig.runner.interrupt_host_drain(holder).await.unwrap();
    assert!(hit(&asked(&workers), "POST", native, "/interrupt"));
    assert!(asked(&heads).is_empty());
}

struct ReadEverything;

#[async_trait::async_trait]
impl crate::compaction::client::Transport for ReadEverything {
    async fn request(
        &self,
        _body: Vec<u8>,
        _budget: std::time::Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        Ok(serde_json::to_vec(&json!({"result":{"watermark_ms":u64::MAX}})).unwrap())
    }
}

#[derive(Default)]
struct Watermark(Mutex<Option<u64>>);

#[async_trait::async_trait]
impl crate::compaction::client::Transport for Watermark {
    async fn request(
        &self,
        body: Vec<u8>,
        _budget: std::time::Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"method":"watermark.get","params":{}})
        );
        Ok(
            serde_json::to_vec(&json!({"result":{"watermark_ms":*self.0.lock().unwrap()}}))
                .unwrap(),
        )
    }
}

#[tokio::test]
async fn worker_server_retention_deletes_from_the_recorded_server() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    let watermark = Arc::new(Watermark::default());
    rig.runner
        .enable_billing(&rig.root, Some(watermark.clone()))
        .unwrap();
    let binding = binding(&rig, "retire-worker", ScopeKind::Worker);
    send(&rig, &binding, "retire-worker", true).await.unwrap();
    let record = assert_server(&rig, &binding, rig.workers());
    let id = record.host.unwrap().id;
    let native = &id.0;
    let reference = binding.session_ref().unwrap();
    asked(&heads);
    asked(&workers);
    rig.runner
        .retire_and_clean_for_test(&reference)
        .await
        .unwrap();
    let declaration = || {
        billing::item(
            billing::entry(&billing::roots(&rig.root), ServerRole::Workers),
            native,
        )
        .clone()
    };
    let done = declaration();
    assert_eq!(done["state"], "done");
    let done_at = done["done_at_ms"].as_u64().unwrap();
    assert!(!hit(&asked(&workers), "DELETE", native, ""));

    *watermark.0.lock().unwrap() = Some(done_at + 59_999);
    rig.runner.billing_watermark_forget().await;
    assert!(!rig
        .workers()
        .retirement_reader_ready(&rig.runner, &reference, &record.key, &id)
        .await
        .unwrap());
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    assert!(!hit(&asked(&workers), "DELETE", native, ""));
    assert_eq!(
        declaration(),
        done,
        "republication changed the first done timestamp"
    );

    *watermark.0.lock().unwrap() = Some(done_at + 60_000);
    rig.runner.billing_watermark_forget().await;
    assert!(rig
        .workers()
        .retirement_reader_ready(&rig.runner, &reference, &record.key, &id)
        .await
        .unwrap());
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    assert!(hit(&asked(&workers), "DELETE", native, ""));
    assert!(asked(&heads).is_empty());
    assert!(declaration().is_null());
}

#[tokio::test]
async fn tracker_retention_opencode_rows_wait_only_if_the_tracker_might_exist() {
    use crate::runner::billing::TrackerInstallation::{Absent, Installed, Unknown};

    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    let catalog = rig.runner.watch_tracker_catalog_for_test();
    rig.runner
        .enable_billing(&rig.root, Some(Arc::new(Watermark::default())))
        .unwrap();
    let binding = binding(&rig, "retire-worker", ScopeKind::Worker);
    send(&rig, &binding, "retire-worker", true).await.unwrap();
    let record = assert_server(&rig, &binding, rig.workers());
    let native = record.host.unwrap().id.0;
    let reference = binding.session_ref().unwrap();
    asked(&heads);
    asked(&workers);

    catalog.send_replace((0, Unknown));
    rig.runner
        .retire_and_clean_for_test(&reference)
        .await
        .unwrap();
    assert!(!hit(&asked(&workers), "DELETE", &native, ""));
    catalog.send_replace((0, Installed));
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    assert!(!hit(&asked(&workers), "DELETE", &native, ""));

    catalog.send_replace((0, Absent));
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    assert!(
        hit(&asked(&workers), "DELETE", &native, ""),
        "an expired session needs no watermark without a Tracker"
    );
    assert!(asked(&heads).is_empty());
    assert!(billing::item(
        billing::entry(&billing::roots(&rig.root), ServerRole::Workers),
        &native,
    )
    .is_null());
}

#[tokio::test]
async fn tracker_retention_opencode_fork_cleanup_waits_only_if_the_tracker_might_exist() {
    use crate::runner::billing::TrackerInstallation::{Absent, Installed, Unknown};

    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let _heads = serve(&rig.host, MODEL).await;
    let _workers = serve(rig.workers(), MODEL).await;
    let catalog = rig.runner.watch_tracker_catalog_for_test();
    rig.runner
        .enable_billing(&rig.root, Some(Arc::new(Watermark::default())))
        .unwrap();
    let binding = binding(&rig, "fork-parent", ScopeKind::Worker);
    send(&rig, &binding, "parent", true).await.unwrap();
    let parent = assert_server(&rig, &binding, rig.workers());
    let reference = binding.session_ref().unwrap();
    let mut fork: ForkRecord = serde_json::from_value(json!({
        "fork_id":"fork-to-remove", "session_ref":reference,
        "principal":"prefrontal-core", "head":parent.host.as_ref().unwrap().id.0,
        "child":"ses_fork_to_remove", "owner_principal":"prefrontal-core",
        "model":{"providerID":"anthropic", "id":MODEL},
        "prepared_at_ms":1, "active_at_ms":1,
    }))
    .unwrap();
    let save = |fork: &ForkRecord| {
        rig.runner
            .store_for_test()
            .write(&reference, |tx| {
                tx.put_fork(&fork.fork_id, &fork.child, fork)
            })
            .unwrap();
    };
    save(&fork);
    let host = Host::fork_host(rig.host.as_ref()).unwrap();
    host.prepare(&rig.runner, &parent, &fork).await.unwrap();

    let permits = || rig.runner.billing_permits_fork_delete(&fork.fork_id);
    catalog.send_replace((0, Absent));
    assert!(!permits().await.unwrap(), "an active fork must be kept");
    fork.finished_at_ms = Some(rig.runner.now());
    save(&fork);
    for installation in [Installed, Unknown] {
        catalog.send_replace((0, installation));
        assert!(!permits().await.unwrap());
    }
    catalog.send_replace((0, Absent));
    assert!(
        permits().await.unwrap(),
        "a finished fork needs no watermark without a Tracker"
    );
}
