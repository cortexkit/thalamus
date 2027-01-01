use std::{collections::BTreeMap, fs, time::Duration};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

use super::{DiscoverableHarness::ClaudeCode as CLAUDE, *};
use crate::{
    claude_code::host::ClaudeCodeHost,
    harness_install::ErrorCode,
    harness_ops::tests::Rig,
    runner::{
        host::{Host, CLAUDE_CODE},
        stand_in::{self, owner},
        Binding, Refusal, Runner,
    },
    runtime_trees::RuntimeTree,
    RunnerAssembly,
};

/// "Within a second", with room for a slow build server between two of its steps.
const SOON: Duration = Duration::from_secs(5);

fn programs(rig: &Rig) -> Arc<Programs> {
    Programs::new(rig.reader.clone())
}

fn says(version: &str) -> String {
    format!("echo '{version} (Claude Code)'")
}

fn missing(found: Result<Program, NotStarted>) -> NoProgram {
    match found {
        Err(NotStarted::Missing(missing)) => missing,
        Err(NotStarted::Unanswered(why)) => panic!("unanswered: {}", why.reason),
        Ok(program) => panic!("found {}", program.path.display()),
    }
}

#[tokio::test]
async fn a_launch_takes_the_persons_copy_then_thalamus_own_and_pins_only_that_one() {
    let rig = Rig::for_wire(None);
    let programs = programs(&rig);
    assert_eq!(
        missing(programs.launch(CLAUDE).await),
        NoProgram::NotInstalled
    );

    let own = rig.selected(&says("2.1.10"));
    let person = rig.script("bin/claude.exe", &says("3.0.0"));
    let program = programs.launch(CLAUDE).await.ok().unwrap();
    assert_eq!(
        (program.path, program.version.as_str()),
        (person.clone(), "3.0.0")
    );
    assert!(program.pin.is_none());
    rig.store().check_remove_busy(CLAUDE).unwrap();

    // The list calls 2.1.9 broken, so the next copy is taken.
    fs::remove_file(&person).unwrap();
    rig.script("bin/claude.exe", &says("2.1.9"));
    let program = programs.launch(CLAUDE).await.ok().unwrap();
    assert_eq!((&program.path, program.version.as_str()), (&own, "2.1.10"));
    let busy = rig.store().check_remove_busy(CLAUDE).unwrap_err();
    assert_eq!(busy.kind, ErrorCode::Busy);
    drop(program);
    rig.store().remove(CLAUDE).unwrap();

    let NoProgram::Broken(reason) = missing(programs.launch(CLAUDE).await) else {
        panic!("a known broken copy isn't absent");
    };
    let listed = programs.available(CLAUDE).await.unwrap_err();
    assert_eq!(listed, NoProgram::Broken(reason));
}

/// A version manager's wrapper starts another version without changing itself, so a kept
/// answer would name the wrong one.
#[tokio::test]
async fn a_launch_asks_an_unchanged_file_for_its_version_again() {
    let rig = Rig::for_wire(None);
    let programs = programs(&rig);
    let current = rig.path("current");
    fs::write(&current, "3.0.0 (Claude Code)").unwrap();
    rig.script("bin/claude.exe", &format!("cat '{}'", current.display()));
    assert_eq!(programs.available(CLAUDE).await.unwrap(), "3.0.0");
    fs::write(&current, "2.1.9 (Claude Code)").unwrap();
    assert!(matches!(
        missing(programs.launch(CLAUDE).await),
        NoProgram::Broken(_)
    ));
}

/// The harness list `role.describe` serves for Claude Code now.
fn served(runner: &Runner) -> Value {
    let mut description = json!({});
    runner
        .serves
        .describe(&json!({"serves": true}), &mut description);
    description["serves"].clone()
}

async fn soon(what: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

struct Module {
    fixture: stand_in::Fixture,
    host: Arc<ClaudeCodeHost>,
    runner: Arc<Runner>,
}

/// A runner whose Claude Code host looks for its program. No gateway runs, so nothing it
/// accepts starts a process.
fn module(programs: &Arc<Programs>) -> Module {
    let fixture = stand_in::fixture();
    let host = ClaudeCodeHost::installed(fixture.ledger.clone(), programs.clone());
    let runner = Runner::with_hosts(
        fixture.store.clone(),
        crate::high_water::test_handle(&fixture.store),
        fixture.ledger.clone(),
        BTreeMap::from([(CLAUDE_CODE.to_owned(), host.clone() as Arc<dyn Host>)]),
        Some(Arc::new(stand_in::ProviderHandle(fixture.provider.clone()))),
    )
    .unwrap();
    host.attach_runner(&runner);
    Module {
        fixture,
        host,
        runner,
    }
}

impl Module {
    fn binding(&self, session: &str) -> Binding {
        let mut binding = owner();
        binding.identity.harness = CLAUDE_CODE.into();
        binding.identity.session = session.into();
        binding.set_folder(self.fixture._dir.path());
        binding
    }

    async fn call(&self, binding: &Binding, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        Box::pin(self.runner.dispatch(binding, body.as_bytes()))
            .await
            .map(|reply| serde_json::from_str(&reply).unwrap())
    }

    /// `role.describe` without its models, which are what an install changes.
    async fn description(&self, binding: &Binding) -> Value {
        self.call(binding, "role.describe", json!({}))
            .await
            .unwrap()
    }

    /// Every row the runner's store holds, by table, to see that a refusal wrote none.
    fn rows(&self) -> Vec<(String, i64)> {
        self.fixture
            .store
            .with_read(|conn| {
                let tables: Vec<String> = conn
                    .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<_, _>>()?;
                tables
                    .into_iter()
                    .map(|table| {
                        let count = conn.query_row(
                            &format!("SELECT count(*) FROM \"{table}\""),
                            [],
                            |row| row.get(0),
                        )?;
                        Ok((table, count))
                    })
                    .collect()
            })
            .unwrap()
    }
}

fn model() -> Value {
    json!({"provider": "anthropic", "model": "claude-haiku-5-5"})
}

fn plan() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn work_that_starts_a_process_is_refused_before_anything_is_recorded() {
    let rig = Rig::for_wire(None);
    let module = module(&programs(&rig));
    let chat = module.binding("chat");
    let head = module.binding("head");
    let mut capture = Samples::default();
    let send = json!({"send_id": "one", "prompt": "hi", "model": model()});
    let start = json!({"send_id": "start", "plan": plan(), "model": model()});
    let described = module.description(&chat).await;
    let before = module.rows();
    for (code, copy) in [
        ("harness_not_installed", None),
        ("harness_broken", Some(says("2.1.9"))),
    ] {
        if let Some(copy) = copy {
            rig.script("bin/claude.exe", &copy);
        }
        for (binding, method, params) in [
            (&chat, "session.send", &send),
            (&head, crate::runner::HOST_START_EXTENSION, &start),
        ] {
            let refusal = module
                .call(binding, method, params.clone())
                .await
                .unwrap_err();
            assert_eq!(refusal.code, code, "{method}: {refusal:?}");
            assert_eq!(
                refusal.detail,
                Some(json!({"subject": {"harness": "claude-code"}}))
            );
            let causes = match (method, code) {
                ("session.send", "harness_not_installed") => {
                    Some(("program_not_there", "not_found"))
                }
                ("session.send", _) => Some(("program_broken", "other")),
                _ => None,
            }
            .map(|(code, group)| {
                json!([{"code":code,"group":group,"module":"llm-runner",
                "started":"no","values":{"program":{"id":"claude-code"}}}])
            });
            assert_eq!(json!(refusal).pointer("/detail/causes"), causes.as_ref());
            let case = method.rsplit('.').next().unwrap().replace('_', "-");
            let legacy = crate::runner::causes::without_causes_for_test(async {
                let refusal = module
                    .call(binding, method, params.clone())
                    .await
                    .unwrap_err();
                serde_json::to_value(refusal).unwrap()
            })
            .await;
            capture.body(&format!("{case}-{}", code.replace('_', "-")), &legacy);
        }
        assert_eq!(module.rows(), before, "{code} was recorded");
        assert_eq!(module.description(&chat).await, described);
    }

    // The same message goes through once a working copy is there.
    rig.script("bin/claude.exe", &says("3.0.0"));
    let reply = module.call(&chat, "session.send", send).await.unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    let reference = chat.session_ref().unwrap();
    module.fixture.handover_finished(&reference).await;

    // Without it again, the chat is read as before, and a side question is refused too.
    fs::remove_file(rig.path("bin/claude.exe")).unwrap();
    for read in ["session.head", "session.read", "session.history"] {
        module.call(&chat, read, json!({})).await.unwrap();
    }
    let again = json!({"send_id": "two", "prompt": "more"});
    let refusal = module.call(&chat, "session.send", again).await.unwrap_err();
    assert_eq!(refusal.code, "harness_not_installed");
    module
        .runner
        .store
        .write(&reference, |tx| {
            tx.put_fork_callers(&["prefrontal-core".to_owned()])
        })
        .unwrap();
    let refusal = module
        .runner
        .fork_call_for_test(&chat, "session.fork_prepare", json!({}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
    capture.finish(&["send-", "host-start-"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_served_models_follow_the_program_at_once() {
    let rig = Rig::for_wire_with_list(json!({"claude-code": {"default": "2.1.401", "versions": [
        {"version": "2.1.401", "label": "verified"},
        {"version": "2.1.400", "label": "known_broken", "reason": "test"},
    ]}}));
    let programs = programs(&rig);
    let module = module(&programs);
    let host = module.host.clone();
    let _serves = module.runner.serves.watch_vault(
        Arc::new(cortexkit_claustrum_client::UnavailableCredentialResolver),
        programs.changes(CLAUDE),
        {
            let host = host.clone();
            move || {
                let host = host.clone();
                async move { host.unserved_models().await }
            }
        },
        |_| {},
    );
    let _program = programs.follow(CLAUDE);
    let list = || served(&module.runner)["harnesses"][CLAUDE_CODE].clone();
    let all = json!([{"provider": "anthropic", "models": "all"}]);
    soon("no program, no models", || list() == json!([])).await;
    let why = || served(&module.runner)["absent"][CLAUDE_CODE].clone();
    assert_eq!(why(), json!("not_installed"));
    let mut capture = Samples::default();
    capture.body("serves-without-program", &served(&module.runner));

    // An install selects a version: no status is read and no minute passes.
    let archive = crate::harness_ops::tests::archive("2.1.10");
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let artifact = json!({"linux-x64": {
        "url": format!("http://{}/claude.tgz", server.local_addr().unwrap()),
        "entry": "package/claude", "kind": "tgz",
        "sha256": format!("{:x}", Sha256::digest(&archive)), "bytes": archive.len(),
    }});
    let installed =
        Rig::for_wire_with_list(crate::harness_ops::tests::listed("2.1.10", 1, artifact));
    {
        let programs = super::Programs::new(installed.reader.clone());
        let mut changes = programs.changes(CLAUDE);
        let _program = programs.follow(CLAUDE);
        changes.changed().await.unwrap();
        assert_eq!(
            *changes.borrow_and_update(),
            Some(Err(NoProgram::NotInstalled))
        );
        installed
            .reader
            .install(br#"{"harness":"claude-code"}"#)
            .await
            .unwrap();
        let download = crate::harness_ops::tests::receive_download(&server).await;
        crate::harness_ops::tests::respond(download, &archive).await;
        tokio::time::timeout(SOON, changes.changed())
            .await
            .expect("an install wakes the follower")
            .unwrap();
        assert_eq!(*changes.borrow_and_update(), Some(Ok("2.1.10".into())));
        installed
            .reader
            .remove(br#"{"harness":"claude-code"}"#)
            .await
            .unwrap();
        // The folder goes before the record of it, so a look in between finds a broken copy.
        let gone = |found: &_| *found == Some(Err(NoProgram::NotInstalled));
        tokio::time::timeout(SOON, changes.wait_for(gone))
            .await
            .expect("a removal wakes the follower")
            .unwrap();
    }

    // The person has a copy that is known to be broken, and someone looks at the settings page.
    rig.script("bin/claude.exe", &says("2.1.400"));
    rig.reader.status(b"{}").await.unwrap();
    soon("a copy that can't run is no reason to install", || {
        why() == json!("broken")
    })
    .await;
    assert_eq!(list(), json!([]));
    capture.body("serves-with-broken-program", &served(&module.runner));

    // They update it, and look again.
    let own = rig.script("bin/claude.exe", &says("3.0.0"));
    rig.reader.status(b"{}").await.unwrap();
    soon("a found copy serves", || list() == all).await;
    assert_eq!(why(), json!(null));
    capture.body("serves-with-program", &served(&module.runner));
    capture.finish(&["serves-"]);

    // Under a company's settings every start would be refused.
    let policy = rig.path("managed-settings.json");
    fs::write(&policy, r#"{"disableAllHooks":true}"#).unwrap();
    host.set_managed_settings_path(policy.clone());
    rig.script("bin/claude.exe", &says("3.0.1"));
    rig.reader.status(b"{}").await.unwrap();
    soon("a company's settings", || why() == json!("not_allowed")).await;
    assert_eq!(list(), json!([]));
    fs::remove_file(policy).unwrap();

    // It goes, and the next message meets that first.
    fs::remove_file(own).unwrap();
    let send = json!({"send_id": "one", "prompt": "hi", "model": model()});
    let chat = module.binding("chat");
    module.call(&chat, "session.send", send).await.unwrap_err();
    soon("a removed copy serves nothing", || list() == json!([])).await;

    // A newer list takes back that a version is broken.
    rig.script("bin/claude.exe", &says("2.1.400"));
    rig.reader.status(b"{}").await.unwrap();
    assert!(programs.available(CLAUDE).await.is_err());
    let newer = crate::harness_ops::tests::listed("2.1.10", 1, json!({}));
    let newer = crate::harness_versions::list_tests::signed_list(2, newer);
    rig.reader.list().take(&newer);
    soon("a new list wakes the follower", || list() != json!([])).await;
}

#[tokio::test(start_paused = true)]
async fn a_copy_nobody_asked_about_is_noticed_within_a_minute() {
    let rig = Rig::for_wire(None);
    let programs = programs(&rig);
    let mut changes = programs.changes(CLAUDE);
    let _program = programs.follow(CLAUDE);
    changes.changed().await.unwrap();
    changes.borrow_and_update();
    // No file at all, then a broken link: neither needs a probe, whose process would not
    // follow the paused clock.
    fs::create_dir_all(rig.path("bin")).unwrap();
    std::os::unix::fs::symlink("/not/there", rig.path("bin/claude.exe")).unwrap();
    let started = tokio::time::Instant::now();
    changes.changed().await.unwrap();
    assert!(matches!(*changes.borrow(), Some(Err(NoProgram::Broken(_)))));
    assert!(started.elapsed() <= LOOK_AGAIN + Duration::from_secs(1));
}

/// The plugin comes from this build, is repaired when a file of it changed, and other builds'
/// copies go only while no earlier Claude Code could be reading them.
#[tokio::test]
async fn the_plugin_is_written_from_the_program_and_other_builds_plugins_are_removed() {
    let rig = Rig::for_wire(None);
    let programs = programs(&rig);
    let module = module(&programs);
    let plugins = programs.root().join("host-plugins");
    let old = plugins.join("claude-code-0123456789ab");
    let foreign = plugins.join("claude-code-notes");
    fs::create_dir_all(&old).unwrap();
    fs::create_dir_all(&foreign).unwrap();
    let current = RuntimeTree::ClaudeCode.prepare(programs.root()).unwrap();
    assert_eq!(current.parent(), Some(plugins.as_path()));
    let name = current.file_name().unwrap().to_str().unwrap();
    assert_eq!(name.len(), "claude-code-".len() + 12, "{name}");

    let session = programs.root().join("claude-code/sessions/one");
    fs::create_dir_all(&session).unwrap();
    let running = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    crate::claude_code::process::record_launch(&session, &running).unwrap();
    module.host.remove_other_plugins();
    assert!(old.is_dir(), "a running process may read it");
    fs::remove_dir_all(&session).unwrap();
    module.host.remove_other_plugins();
    assert!(!old.exists());
    assert!(foreign.is_dir() && current.is_dir());
}

const VECTORS: &str = "test-vectors/thalamus-harness-not-installed-v1.4";
const OUTPUT: &str = "THALAMUS_HARNESS_NOT_INSTALLED_VECTOR_OUTPUT";

/// The bodies the apps see, compared with the recorded set, or written when `OUTPUT` names
/// a folder.
#[derive(Default)]
struct Samples(BTreeMap<String, String>);

impl Samples {
    fn body(&mut self, name: &str, body: &Value) {
        let bytes = serde_json::to_string_pretty(body).unwrap() + "\n";
        assert!(self.0.insert(format!("{name}.json"), bytes).is_none());
    }

    /// `kinds` are the name prefixes this test records.
    fn finish(self, kinds: &[&str]) {
        if let Some(output) = std::env::var_os(OUTPUT) {
            fs::create_dir_all(&output).unwrap();
            for (name, body) in self.0 {
                fs::write(Path::new(&output).join(name), body).unwrap();
            }
            return;
        }
        let pinned = Path::new(env!("CARGO_MANIFEST_DIR")).join(VECTORS);
        for (name, body) in &self.0 {
            let recorded = fs::read_to_string(pinned.join(name))
                .unwrap_or_else(|why| panic!("cannot read sample {name}: {why}"));
            assert_eq!(body, &recorded, "the body changed for {name}");
        }
        for file in fs::read_dir(pinned).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            if name.ends_with(".json") && kinds.iter().any(|kind| name.starts_with(kind)) {
                assert!(self.0.contains_key(&name), "unrecorded sample {name}");
            }
        }
    }
}

#[test]
fn the_settings_describe_matches_its_sample() {
    let mut capture = Samples::default();
    capture.body("settings-describe", &crate::settings::schema());
    capture.finish(&["settings-"]);
}

/// Bringing a chat over needs a host for its harness, asked before anything is staged. An
/// answer that is already recorded needs none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_is_refused_before_it_stages_anything_without_a_host() {
    use crate::runner::import::app;
    let rig = Rig::for_wire(None);
    let module = module(&programs(&rig));
    let staging = tempfile::tempdir().unwrap();
    module
        .runner
        .set_harness_move_root(staging.path().to_owned());
    let mut capture = Samples::default();
    let before = module.rows();
    for (method, harness) in [
        ("import.prepare", "opencode2"),
        ("import.install", "opencode2"),
        ("import.prepare", "pi"),
        ("import.install", "pi"),
    ] {
        let request = json!({"method": method, "params": {"request_key": format!("{method}-{harness}"),
            "import_id": "one", "source": {"harness": harness, "session": "ses_one"}, "tag_floor": 0}});
        let ask = || {
            let request = app::decode(request.to_string().as_bytes()).unwrap();
            app::serve(&module.runner, request, false)
        };
        let refusal = ask().await.unwrap_err();
        assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"subject": {"harness": harness}}))
        );
        assert_eq!(module.rows(), before, "{method} was recorded");
        assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0);
        if harness == "opencode2" {
            let case = method.replace('.', "-");
            capture.body(
                &format!("{case}-harness-not-installed"),
                &serde_json::to_value(&refusal).unwrap(),
            );
        }
    }
    capture.finish(&["import-"]);

    // A retry of an install that was already claimed waits for the host as well, keeps its
    // claim, and goes on once there is one.
    let request = json!({"method": "import.install", "params": {"request_key": "claimed",
        "import_id": "one", "source": {"harness": "pi", "session": "old"}, "tag_floor": 0}});
    let decoded = || app::decode(request.to_string().as_bytes()).unwrap();
    let install: app::Install = serde_json::from_value(request["params"].clone()).unwrap();
    let digest = app::request_digest(&install).unwrap();
    let with_pi = stand_in::fixture_for(crate::runner::host::PI);
    with_pi
        .runner
        .set_harness_move_root(staging.path().to_owned());
    for fixture in [&module.fixture, &with_pi] {
        fixture
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_import_claim
                     (harness, session, request_key, request_digest, session_ref_new, phase)
                     VALUES ('pi', 'old', 'claimed', ?1, 'ref', 'claimed')",
                    [&digest],
                )
            })
            .unwrap();
    }
    let claimed = module.rows();
    let refusal = app::serve(&module.runner, decoded(), false)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_not_installed");
    assert_eq!(module.rows(), claimed);
    let went_on = app::serve(&with_pi.runner, decoded(), false)
        .await
        .unwrap_err();
    assert_ne!(went_on.code, "harness_not_installed", "{went_on:?}");
}

/// A program that is just being replaced gives no version. That doesn't make it a broken one:
/// the models it had stay, and a message is told to come again.
#[tokio::test]
async fn a_program_that_only_gave_no_answer_is_not_called_broken() {
    let rig = Rig::for_wire(None);
    let programs = programs(&rig);
    rig.script("bin/claude.exe", &says("3.0.0"));
    let _program = programs.follow(CLAUDE);
    let last = || programs.last(CLAUDE);
    soon("the program is found", || {
        last() == Some(Ok("3.0.0".into()))
    })
    .await;

    // Its file changes while it is asked, as in an update.
    let itself = rig.path("bin/claude.exe");
    let changes = format!(
        "echo '# newer' >> '{}'\n{}",
        itself.display(),
        says("3.0.1")
    );
    rig.script("bin/claude.exe", &changes);
    let missing = programs.available(CLAUDE).await.unwrap_err();
    assert!(matches!(missing, NoProgram::NoAnswer(_)), "{missing:?}");
    let refusal = missing.refusal(CLAUDE_CODE);
    assert_eq!(refusal.code, "transient");
    let said = &refusal.message;
    assert!(
        said.starts_with("Claude Code didn't answer in time"),
        "{said}"
    );

    let mut looks = rig.reader.looked();
    rig.reader.status(b"{}").await.unwrap();
    looks.changed().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(last(), Some(Ok("3.0.0".into())));
}
