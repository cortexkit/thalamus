//! Chats that leave Antigravity and Pi, with the real programs on both sides. Their messages
//! in use travel in the package that the export writes.
use super::super::harness_move_agy::{antigravity_host, start_antigravity, upstream, MODEL};
use super::*;
use crate::runner::host::{Host, ANTIGRAVITY, OPENCODE2, PI};
use crate::runner::test_providers::{attach_to_runner, attach_with_moved_views, Mc};
use crate::{config::HostedHeadsConfig, pi_head::open::tests as pi, pi_hosted};

/// Apply a view that covers all but the newest two of the turns after message `after`, take the
/// turn `last` under it, and return the last message that the view covers.
pub(super) async fn cover_older_turns(
    runner: &Runner,
    binding: &Binding,
    version: u64,
    after: u64,
    last: &str,
) -> u64 {
    let own = entries(runner, binding, after).await;
    let asked = prompts(&own);
    let before = (asked[asked.len() - 2] - after) as usize - 2;
    let through = own[before]["mid"].as_str().unwrap().to_owned();
    apply(runner, binding, view(version, &through)).await;
    turn(runner, binding, last).await;
    number_of(runner, &binding.session_ref().unwrap(), &through)
}

/// The chat comes from OpenCode 2, takes turns in Antigravity, one of them with a tool call,
/// and goes on in Claude Code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, a move-proven Claude Code release, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_from_antigravity() {
    leaves_antigravity("move-from-agy", false).await;
}

/// The same when the agent was stopped because the chat stood idle for long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, a move-proven Claude Code release, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_from_a_stopped_antigravity() {
    leaves_antigravity("move-from-stopped-agy", true).await;
}

async fn leaves_antigravity(label: &str, stopped: bool) {
    let Source {
        mut rig,
        mc,
        binding: source,
        mut plan,
        covered,
    } = source_chat(label, false, false).await;
    plan.as_object_mut().unwrap().remove("model");
    // Larger than the agent keeps in a step, so its file is the only copy.
    let shown = {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let mut picture = STANDARD.decode(SMALL_PNG).unwrap();
        picture.resize(1_800_000, 0);
        STANDARD.encode(picture)
    };
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content":[{"type":"text","text":"MOVED-TOOL-ANSWER"},
            {"type":"image","mimeType":"image/png","data":shown}]}),
    );
    let out = rig.root.join("agy-upstream");
    let (_agy_upstream, addr) = upstream(&out);
    let agy = antigravity_host(
        &rig,
        std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").expect("set THALAMUS_ANTIGRAVITY_BIN"),
    );
    let config = claude_code::Config {
        executable: PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap()),
        version: crate::runner::tests_claude_code_real::real_claude_version().into(),
        plugin: Some(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../claude-code-plugin/thalamus"),
        ),
        fork_tools: false,
    };
    let claude = ClaudeCodeHost::new(rig.ledger.clone(), config, &rig.root);
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (OPENCODE2.into(), opencode.clone() as Arc<dyn Host>),
            (ANTIGRAVITY.into(), agy.clone() as Arc<dyn Host>),
            (claude_code::HARNESS.into(), claude.clone() as Arc<dyn Host>),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    let views = rig.root.join("translated-moved-views");
    attach_with_moved_views(&runner, &rig.store, &mc, Some(views));
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    runner.background_recovery().await;
    let _agy = start_antigravity(&runner, &rig, &agy, addr).await;
    claude.attach_runner(&runner);
    let capture = rig.root.join("claude-live");
    let (_claude_upstream, port) = standin(&capture, &json!({}));
    let _gateway = gateway(&runner, &claude, port).await;
    let tools = mcp::Server::new();
    let listener = mcp::listen(tools.clone()).await.unwrap();
    claude.set_tools(Tools {
        server: tools,
        url: listener.url.clone(),
        lane: mcp::ModuleLane::new(runner.clone(), rig.ledger.clone()),
    });
    let _watcher = runner.spawn_watcher();

    let google = json!({"provider":"google","model":MODEL});
    let there = switch(&runner, &source, ANTIGRAVITY, &google, &plan, covered).await;
    let photo = upload_photo(&runner, &there.binding).await;
    let look = json!({"send_id":"AGY-TURN-1","prompt":"AGY-TURN-1",
        "content":[{"type":"upload","upload_id":photo}]});
    finish(&runner, &there.binding, look).await;
    // The stand-in model calls a tool in this turn, and signs the call.
    turn(
        &runner,
        &there.binding,
        "ANTIGRAVITY-AFTER-MOVE/NEWEST-SYNTHETIC-ANSWER",
    )
    .await;
    turn(&runner, &there.binding, "AGY-TURN-3").await;
    let first = there.list.sealed_through.ordinal;
    let covered = cover_older_turns(&runner, &there.binding, 2, first, "AGY-TURN-4").await;
    if stopped {
        let reference = there.binding.session_ref().unwrap();
        runner.idle_for_long(&reference).await;
        assert!(agy.running_processes().is_empty());
    }

    let anthropic = json!({"provider":"anthropic","model":"claude-haiku-5-5"});
    let moved = switch(
        &runner,
        &there.binding,
        claude_code::HARNESS,
        &anthropic,
        &plan,
        covered,
    )
    .await;
    assert_eq!(moved.list.source_harness, ANTIGRAVITY);
    assert!(moved.list.sealed_through.ordinal > first);
    // Nothing of the chat needs the agent's own files any more.
    let mut folders = vec![rig.root.join(ANTIGRAVITY)];
    while let Some(folder) = folders.pop() {
        if folder.ends_with("brain") {
            std::fs::remove_dir_all(folder).unwrap();
            continue;
        }
        for entry in std::fs::read_dir(folder).unwrap().flatten() {
            if entry.file_type().unwrap().is_dir() {
                folders.push(entry.path());
            }
        }
    }
    goes_on(&runner, &moved, "CLAUDE", &|| claude_requests(&capture)).await;
    let sent = request_with(&claude_requests(&capture), "CLAUDE-TURN-1").join("\n");
    assert_eq!(sent.matches("MOVED-TOOL-ANSWER").count(), 1, "{sent}");
    assert_eq!(sent.matches(&shown).count(), 1, "the tool's picture");
    assert!(
        !sent.contains("file://"),
        "a path of the agent reached Claude"
    );
    let closed = moved.list.sealed_through.ordinal;
    let (_, old) = read_through(&runner, &moved.binding, closed).await;
    assert!(!json!(old).to_string().contains("file://"), "{old:?}");
    let read = photos(&runner, &moved.binding, &old).await;
    assert!(
        read.iter().any(|photo| photo["data"] == PNG),
        "the person's picture is gone"
    );
    assert!(
        !sent.contains("YWd5U2ln"),
        "one of Google's signatures reached Claude: {sent}"
    );
    rig.running.shutdown().await;
}

/// The stand-in model service for Pi, and its port.
fn pi_model() -> (Kill, u16) {
    use std::io::BufRead;
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../probes/pi/mock_provider.py"
    );
    let mut model = pi::pi_python()
        .arg(script)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(model.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    (Kill(model), port.trim().parse().unwrap())
}

/// Start the module's Pi sessions for `fixture` in `data`, on the model at `port`.
fn start_pi(fixture: &pi::Fixture, data: &Path, home: &Path, port: u16) -> pi_hosted::Hosted {
    let write = |path: PathBuf, value: Value| {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, value.to_string()).unwrap();
    };
    // Pi loads the person's sign-in package. This one does nothing.
    let name = "@cortexkit/pi-anthropic-auth";
    let person = home.join(".pi/agent");
    write(
        person.join("settings.json"),
        json!({"packages":[format!("./{name}")]}),
    );
    write(
        person.join(name).join("package.json"),
        json!({"name":name,"type":"module","pi":{"extensions":["./index.js"]}}),
    );
    std::fs::write(
        person.join(name).join("index.js"),
        "export default function noAuth() {}\n",
    )
    .unwrap();
    let agent = pi_hosted::sessions::prepare_agent(data, None).unwrap();
    write(
        agent.join("models.json"),
        json!({"providers":{"probe":{
            "baseUrl":format!("http://127.0.0.1:{port}/v1"),
            "api":"openai-completions","apiKey":"test",
            "models":[{"id":"probe","name":"Probe","contextWindow":32768,"maxTokens":1024,
                "input":["text","image"],"reasoning":false}]}}}),
    );
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let commit = pi_hosted::build_commit().unwrap_or_else(|| "012345678".to_owned());
    std::os::unix::fs::symlink(
        repo.join("pi-extension/thalamus").canonicalize().unwrap(),
        data.join(format!("pi-extension-{commit}")),
    )
    .unwrap();
    let node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .find(|folder| folder.join("node").is_file())
        .expect("node on PATH");
    let env = [
        ("PI_OFFLINE", "1"),
        ("PI_SKIP_VERSION_CHECK", "1"),
        ("PI_TELEMETRY", "0"),
    ];
    let config = HostedHeadsConfig {
        found: None,
        extension_choice: Default::default(),
        loader: None,
        pi: PathBuf::from(std::env::var_os("PI_BIN").expect("set PI_BIN"))
            .canonicalize()
            .unwrap(),
        node: node.canonicalize().unwrap(),
        cache_policy: Vec::new(),
        plugins: None,
        env: env.map(|(key, value)| (key.into(), value.into())).into(),
    };
    pi_hosted::start_for_import_test(
        fixture,
        data,
        home,
        commit,
        config,
        crate::module_secrets::Secrets::stand_in(),
        Arc::new(crate::health::Health::default()),
    )
}

/// Send `request` and wait for its run.
async fn finish(runner: &Runner, binding: &Binding, request: Value) {
    let sent = pi::went_out(runner, binding, &request).await;
    let finished = settle(runner, binding, &sent["run_id"], 60).await;
    assert_eq!(finished["state"], "completed", "{finished}");
}

async fn upload_photo(runner: &Runner, binding: &Binding) -> Value {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let bytes = STANDARD.decode(PNG).unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let begin = json!({"mime":"image/png","bytes":bytes.len(),"sha256":sha256});
    let id = call(runner, binding, "session.upload_begin", begin)
        .await
        .unwrap()["upload_id"]
        .clone();
    let append = json!({"upload_id":id,"offset":0,"data":PNG});
    call(runner, binding, "session.upload_append", append)
        .await
        .unwrap();
    call(
        runner,
        binding,
        "session.upload_commit",
        json!({"upload_id":id}),
    )
    .await
    .unwrap();
    id
}

/// A chat that began in Pi, with a tool call and a photo among its messages in use, goes on in
/// OpenCode 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2, Pi in PI_BIN, Node, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_from_pi() {
    from_private_pi(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2, Pi in PI_BIN, Node, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_from_pi_stops_the_running_process() {
    from_private_pi(false).await;
}

async fn from_private_pi(recover: bool) {
    let mc = Arc::new(Mc::default());
    // OpenCode 2's stand-in model and configuration. Its server starts again below, under the
    // runner that has both harnesses.
    let mut rig = Rig::start_with("move-from-pi", Some(mc.clone())).await;
    rig._watcher.abort();
    rig.running.release().await;
    let fixture = pi::fixture();
    let store = pi::sqlite(&fixture);
    pi::provider(&fixture).tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PI-TOOL-ANSWER"}]}),
    );
    let data = rig.root.join("pi-data");
    std::fs::create_dir_all(&data).unwrap();
    let (_pi_model, port) = pi_model();
    let hosted = start_pi(&fixture, &data, &rig.root.join("home"), port);

    let mut source = rig.binding("leaving-pi");
    source.identity = BindIdentity::new(PI, "leaving-pi");
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let folder = source.project_root().unwrap().canonicalize().unwrap();
    source.set_folder(folder.to_str().unwrap());
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});

    let first = pi::runner(&fixture);
    attach_to_runner(&first, &store, &mc);
    let start = json!({"send_id":"PI-TURN-0","prompt":"PI-TURN-0","plan":plan,"model":model()});
    finish(&first, &source, start).await;
    turn(&first, &source, "PI-TURN-1").await;
    turn(&first, &source, "PI-TURN-2-TOOL_TURN").await;
    let photo = upload_photo(&first, &source).await;
    let look = json!({"send_id":"PI-TURN-3","prompt":"PI-TURN-3",
        "content":[{"type":"upload","upload_id":photo}]});
    finish(&first, &source, look).await;
    only_the_harness_has_the_photo(&first, &source).await;
    let covered = cover_older_turns(&first, &source, 1, 0, "PI-TURN-4").await;

    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        pi::host(&fixture).ledger(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        pi::host(&fixture).ledger(),
        BTreeMap::from([
            (PI.into(), pi::host(&fixture) as Arc<dyn Host>),
            (OPENCODE2.into(), opencode.clone() as Arc<dyn Host>),
        ]),
        Some(Arc::new(ProviderHandle(pi::provider(&fixture)))),
    )
    .unwrap();
    let views = data.join("translated-moved-views");
    attach_with_moved_views(&runner, &store, &mc, Some(views));
    runner.set_harness_move_root(data.clone());
    seal_under(&runner, &data);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    let leaving = runner
        .session(&source.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let holder = runner.private_host_launches(PI).unwrap()[&leaving.key]
        .private_host_paths
        .as_ref()
        .unwrap()
        .holder_id
        .clone();
    let handle = leaving.host.unwrap();
    let generation = handle.host.id.0;
    let source_host = pi::host(&fixture);
    assert!(source_host.serves_generation(&leaving.key, &handle.id, &generation));
    // Startup recovery can park this Pi before the switch. Exercise that path
    // separately so it cannot hide a missed stop on a live switch.
    if recover {
        runner.background_recovery().await;
    }
    let moved = switch(&runner, &source, OPENCODE2, &model(), &plan, covered).await;
    assert_eq!(moved.list.source_harness, PI);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while source_host.session_generation(&generation).is_some() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the private Pi kept watching the chat that left");
    if !recover {
        // Version 0.1.4 would hold up every Pi chat at its start for this record.
        let supervisor = source_host.session_supervisor().unwrap();
        let record = thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(supervisor.data()),
            &holder,
        );
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while record.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the record of the stopped Pi stayed");
    }
    let requests = || -> Vec<Value> {
        let captures = rig.captures().into_iter();
        captures.map(|request| request["body"].clone()).collect()
    };
    goes_on(&runner, &moved, "OPENCODE", &requests).await;
    let sent = request_with(&requests(), "OPENCODE-TURN-1").join("\n");
    assert_eq!(sent.matches("PI-TOOL-ANSWER").count(), 1, "{sent}");
    assert_eq!(sent.matches(PNG).count(), 1, "the photo of {sent}");
    let closed = moved.list.sealed_through.ordinal;
    let (shape, old) = read_through(&runner, &moved.binding, closed).await;
    assert_eq!(shape.as_deref(), Some("broca"));
    assert!(json!(old).to_string().contains("PI-TURN-0"), "{old:?}");
    hosted.shutdown().await;
    rig.running.shutdown().await;
}
