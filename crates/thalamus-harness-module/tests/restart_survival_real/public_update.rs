//! The update from the last public version. That version's own program writes the chats, the
//! settings and the store, and this build goes on with them. Then the public version goes on with
//! what this build left, as after `ck upgrade --undo`, and this build once more.
//! `THALAMUS_TEST_PUBLIC_MODULE` names the program as it was published, and
//! `THALAMUS_TEST_PUBLIC_TREE` a checkout of its tag, for the plugins it loads into its hosts.
use super::held_hosts::{active, hosted_pi, release_model};
use super::staging_cases::config;
use super::*;

/// How the new program takes the old one's place.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// As `ck upgrade` does it while the service runs: the module is stopped for its update,
    /// its program replaced, and the module switched on again.
    WhileTheServiceRuns,
    /// The service itself ends, and starts again with the new program.
    WithTheService,
}

/// The plugin of `tree`, loaded as an installed release loads it: through the loader in the
/// release's own folder.
fn name_plugins(configuration: &mut Value, tree: &Path) {
    let plugin = tree.join("opencode2-plugin/thalamus");
    configuration["opencode2"]["loader"] = json!(plugin.join("loader"));
    configuration["opencode2"]["plugin"] = json!(plugin);
    configuration["pi"]["hosted_heads"]["loader"] =
        json!(tree.join("pi-extension/thalamus/loader"));
}

const PROGRAM: &str = "the public release's ck-thalamus-harness";
const IDLE: &str = "public-update-idle";
const TREE: &str = "a checkout of the public release's tag";

fn extension_of(root: &Path, data: &Path, program: &Path, tree: &Path) {
    let version = version(program, &root.join("versions/program"));
    let commit = version.split("(commit ").nth(1).unwrap_or_default();
    let commit = commit.get(..9).unwrap_or_else(|| panic!("{version}"));
    let folder = data.join(format!("pi-extension-{commit}"));
    #[cfg(target_os = "linux")]
    std::os::unix::fs::symlink(tree.join("pi-extension/thalamus"), &folder).unwrap();
    #[cfg(target_os = "macos")]
    assert!(Command::new("/bin/cp")
        .args(["-R", "-X"])
        .arg(tree.join("pi-extension/thalamus"))
        .arg(&folder)
        .status()
        .unwrap()
        .success());
}

/// The run's status once it has ended, while the stand-in model's held replies are let go.
async fn finished(rig: &Rig, mock: &Mock, harness: &str, session: &str, run: &str) -> Value {
    let deadline = Instant::now() + 2 * MODULE_START;
    loop {
        let status = rig
            .session_call_for(harness, session, "run.status", json!({"run_id": run}))
            .await;
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "{harness}'s run stayed open: {status}\n{}",
            logs(&rig.root)
        );
        release_model(mock);
        sleep(Duration::from_millis(100)).await;
    }
}

/// What a reader sees of the chat: each message's number, its role and the program's own body.
async fn told(rig: &Rig, harness: &str, session: &str) -> Vec<Value> {
    let page = rig
        .session_call_for(harness, session, "session.read", json!({}))
        .await;
    let messages = page["messages"].as_array();
    let messages = messages.unwrap_or_else(|| panic!("{harness}: {page}"));
    let told = |message: &Value| json!([message["ordinal"], message["role"], message["message"]]);
    messages.iter().map(told).collect()
}

async fn turn(rig: &Rig, mock: &Mock, harness: &str, session: &str, name: &str) {
    let name = format!("{name}-{harness}");
    let run = active(rig, mock, harness, session, &name).await;
    let status = finished(rig, mock, harness, session, &run).await;
    assert_eq!(status["state"], "completed", "{harness} {name}: {status}");
}

fn copy(from: &Path, to: &Path) {
    let from = std::fs::File::open(from).unwrap();
    thalamus_harness::test_support::write_executable(to, from).unwrap();
}

/// Leaves in the stopped module's store a Pi chat that has gone to another harness: the record of
/// the Pi chat here under other names, frozen for good. Whatever a version changes in the chats at
/// its first start is refused for it, and every other chat has to start all the same.
fn leave_a_chat_that_has_left(data: &Path) {
    let db = rusqlite::Connection::open(data.join("store.db")).unwrap();
    db.execute_batch(
        "INSERT OR IGNORE INTO harness_runner_session
             SELECT 'left', json_set(record, '$.session', 'ses_left', '$.lineage', 'lin_left',
                                     '$.host', NULL, '$.content.session', 'journal_left',
                                     '$.content.file', '/gone/session.jsonl'), updated_at
             FROM harness_runner_session WHERE json_extract(record, '$.harness') = 'pi' LIMIT 1;
         INSERT OR IGNORE INTO runner_move_cut VALUES ('cut_left', '[]', 'none');
         INSERT OR IGNORE INTO runner_move_freeze
             VALUES ('left', 'cut_left', 'ses_left', 'journal_left');",
    )
    .unwrap();
    let left = "SELECT count(*) FROM harness_runner_session WHERE session_ref = 'left'";
    let left: i64 = db.query_row(left, [], |row| row.get(0)).unwrap();
    assert_eq!(left, 1);
}

/// Puts `program` in the module's place, with a configuration that names the plugins of `tree`.
async fn replace(rig: &mut Rig, way: Way, program: &Path, tree: &Path) {
    let data = rig.root.join("data/cortexkit/thalamus-harness");
    let place = |rig: &Rig| {
        leave_a_chat_that_has_left(&data);
        let next = rig.root.join("bin/next");
        copy(program, &next);
        std::fs::rename(&next, &rig.module_exe).unwrap();
        // The release's own configuration names the plugin that comes with it.
        let file = rig.root.join("harness.json");
        let mut harness: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        name_plugins(&mut harness, tree);
        std::fs::write(&file, harness.to_string()).unwrap();
    };
    match way {
        Way::WhileTheServiceRuns => {
            let module = rig.module().await;
            let mut control = rig.control().await;
            let stop = json!({"op": "supervisor.stop_for_update", "module_id": MODULE_ID,
                "within_ms": 1_800_000});
            request_within(&mut control, 1, stop, Duration::from_secs(300))
                .await
                .unwrap();
            let deadline = Instant::now() + MODULE_START;
            while !proven_gone(&module) {
                assert!(Instant::now() < deadline, "{}", logs(&rig.root));
                sleep(Duration::from_millis(50)).await;
            }
            place(rig);
            rig.set_enabled(true).await;
            rig.wait_for_module_hello().await;
        }
        Way::WithTheService => {
            rig.stop_daemon().await;
            place(rig);
            rig.restart_daemon().await;
        }
    }
}

async fn update(way: Way) {
    let public = staged("THALAMUS_TEST_PUBLIC_MODULE", PROGRAM);
    let tree = staged("THALAMUS_TEST_PUBLIC_TREE", TREE);
    let mock = Mock::start();
    // A short root, so that the vault relay can bind its socket below it.
    let root = tempfile::Builder::new()
        .prefix("th-public-")
        .tempdir_in("/tmp")
        .unwrap();
    let old = root.path().join("ckdev-thalamus-harness-public");
    copy(&public, &old);
    let mut configuration = config(&mock);
    configuration["pi"] = pi_config()["pi"].clone();
    name_plugins(&mut configuration, &tree);
    let new = staged_module_exe();
    // A module looks at its Pi extension once, at its start, so both are there before.
    let data = root.path().join("data/cortexkit/thalamus-harness");
    scratch::create_private_dir_all(&data).unwrap();
    extension_of(root.path(), &data, &old, &tree);
    extension_of(root.path(), &data, &new, &repo());
    let env = json!({});
    let mut rig = Rig::start_binary_at(root.path(), configuration, env, Some(old.clone())).await;
    assert_eq!(rig.module_data().await, data);

    let (_, _, pi) = hosted_pi(&rig, &mock, "demo").await;
    let chats = [("opencode2", "public-update"), ("pi", pi.as_str())];
    let mut before = Vec::new();
    for (harness, session) in chats {
        turn(&rig, &mock, harness, session, "answered-before").await;
        before.push(told(&rig, harness, session).await);
    }
    std::fs::create_dir_all(rig.root.join("projects").join(IDLE)).unwrap();
    turn(&rig, &mock, "opencode2", IDLE, "answered-before").await;
    // One turn is at work at each program, and a message waits behind it.
    let mut open = Vec::new();
    for (harness, session) in chats {
        let at_work = format!("at-work-{harness}");
        let run = active(&rig, &mock, harness, session, &at_work).await;
        let waiting = json!({"prompt": "waits for its turn", "send_id": "waiting",
            "delivery": "queue", "model": {"provider": "probe", "model": "probe"}});
        rig.session_call_for(harness, session, "session.send", waiting)
            .await;
        open.push(run);
    }

    replace(&mut rig, way, &new, &repo()).await;

    // This chat is alone in its folder: no hook call of a turn at work has told the new program
    // that the plugin is loaded there, so it has to find that out from the kept server.
    turn(&rig, &mock, "opencode2", IDLE, "idle-until-the-update").await;

    for ((harness, session), (run, before)) in chats.iter().zip(open.iter().zip(&before)) {
        let status = finished(&rig, &mock, harness, session, run).await;
        assert_eq!(status["state"], "completed", "{harness}: {status}");
        let deadline = Instant::now() + 2 * MODULE_START;
        let waited = loop {
            let asked = json!({"send_id": "waiting"});
            let sent = rig
                .session_call_for(harness, session, "session.send_status", asked)
                .await;
            if let Some(run) = sent["run_id"].as_str() {
                break finished(&rig, &mock, harness, session, run).await;
            }
            assert!(Instant::now() < deadline, "{sent}\n{}", logs(&rig.root));
            sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(waited["state"], "completed", "{harness}: {waited}");
        turn(&rig, &mock, harness, session, "asked-after").await;

        let after = told(&rig, harness, session).await;
        assert_eq!(
            after[..before.len()],
            before[..],
            "{harness}'s old messages"
        );
        let asked = after.iter().filter(|message| message[1] == "user");
        let words = json!(asked.collect::<Vec<_>>()).to_string();
        for once in ["at-work", "waits for its turn", "asked-after"] {
            assert_eq!(words.matches(once).count(), 1, "{harness} {once}: {words}");
        }
        eprintln!("PUBLIC_UPDATE {way:?} {harness}: {words}");
    }

    for (step, program, tree) in [("undone", &old, tree), ("updated-again", &new, repo())] {
        let mut left = Vec::new();
        for (harness, session) in chats {
            left.push(told(&rig, harness, session).await);
        }
        replace(&mut rig, way, program, &tree).await;
        for ((harness, session), left) in chats.iter().zip(left) {
            turn(&rig, &mock, harness, session, step).await;
            let now = told(&rig, harness, session).await;
            assert_eq!(
                now[..left.len()],
                left[..],
                "{harness}'s messages are {step}"
            );
            assert!(now.len() > left.len(), "{harness} {step}");
            eprintln!(
                "PUBLIC_UPDATE {way:?} {harness} {step}: {} messages",
                now.len()
            );
        }
    }
    let health = rig.health().await.unwrap();
    eprintln!("PUBLIC_UPDATE {way:?} health: {health}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon, real OpenCode 2, Claude Code and Pi, and the last public release (THALAMUS_TEST_PUBLIC_MODULE, THALAMUS_TEST_PUBLIC_TREE)"]
async fn chats_of_the_public_version_go_on_after_an_update_while_the_service_runs() {
    update(Way::WhileTheServiceRuns).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon, real OpenCode 2, Claude Code and Pi, and the last public release (THALAMUS_TEST_PUBLIC_MODULE, THALAMUS_TEST_PUBLIC_TREE)"]
async fn chats_of_the_public_version_go_on_after_an_update_with_the_service() {
    update(Way::WithTheService).await;
}
