//! Real process cuts around the command's durable reservation and first reply.
//! The provider's ingress log is outside SQLite and survives the killed runner.
use super::*;
#[cfg(feature = "runner-crash-hooks")]
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const ROOT_ENV: &str = "THALAMUS_COMMAND_CRASH_ROOT";
const MODE_ENV: &str = "THALAMUS_COMMAND_CRASH_MODE";
#[cfg(feature = "runner-crash-hooks")]
const PROBE: &str = "runner::tests::user_commands::crash::user_command_crash_probe";
#[cfg(feature = "runner-crash-hooks")]
const STORED: &str = "UserCommandReplyStored";

async fn call(runner: &Runner, method: &str, params: Value) -> Value {
    let body = json!({"method":method,"params":params}).to_string();
    serde_json::from_str(&runner.dispatch(&owner(), body.as_bytes()).await.unwrap()).unwrap()
}

#[tokio::test]
async fn user_command_crash_probe() {
    let Some(root) = std::env::var_os(ROOT_ENV) else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let mode = std::env::var(MODE_ENV).unwrap();
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let provider = FakeProvider::with_modules(&["magic-context"]);
    provider
        .commands
        .lock()
        .unwrap()
        .insert("magic-context".into(), json!([command()]));
    *provider.invocation_log.lock().unwrap() = Some(root.join("provider-invocations.jsonl"));
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let runner = runner_on(&store, &ledger, &host, &provider, &clock);
    if mode.starts_with("verify") {
        runner.recover().await.unwrap();
        let answer = call(&runner, ops::SESSION_USER_COMMAND, invoke("crash-command")).await;
        let status = call(
            &runner,
            ops::SESSION_USER_COMMAND_STATUS,
            super::status(&answer["call_key"]),
        )
        .await;
        if mode == "verify-unknown" {
            let reply: cortexkit_role_llm_runner::user_commands::UserCommandAnswer =
                serde_json::from_value(answer.clone()).unwrap();
            let status: cortexkit_role_llm_runner::user_commands::UserCommandStatus =
                serde_json::from_value(status).unwrap();
            assert!(reply.reply.is_outcome_unknown());
            assert!(status.is_outcome_unknown());
            assert!(reply.reply.text.contains("may have run"));
            assert_eq!(status.text, reply.reply.text);
        } else {
            let stored: Value =
                serde_json::from_slice(&std::fs::read(root.join("stored-reply.json")).unwrap())
                    .unwrap();
            assert_eq!(answer, stored);
            assert_eq!(status["state"], "done");
        }
        std::fs::write(root.join("replayed-reply.json"), answer.to_string()).unwrap();
    } else {
        let mut admission = send("crash command session", "crash-admit");
        admission["plan"] = plan(&["magic-context"], None);
        call(&runner, ops::SESSION_SEND, admission).await;
        let answer = call(&runner, ops::SESSION_USER_COMMAND, invoke("crash-command")).await;
        if mode == "stored" {
            use std::io::Write;
            let mut file = std::fs::File::create(root.join("stored-reply.json")).unwrap();
            file.write_all(answer.to_string().as_bytes()).unwrap();
            file.sync_all().unwrap();
            #[cfg(feature = "runner-crash-hooks")]
            crate::runner::crash_hook::reached(STORED);
        }
    }
}

#[cfg(feature = "runner-crash-hooks")]
fn spawn(root: &Path, mode: &str, armed: bool) -> Child {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", PROBE, "--nocapture", "--test-threads=1"])
        .env(ROOT_ENV, root)
        .env(MODE_ENV, mode)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if armed {
        command.env(crate::runner::crash_hook::CRASH_DIR_ENV, root.join("crash"));
    } else {
        command.env_remove(crate::runner::crash_hook::CRASH_DIR_ENV);
    }
    command.spawn().unwrap()
}

#[cfg(feature = "runner-crash-hooks")]
#[test]
fn user_command_sigkill_replays_unknown_or_the_reply_stored_before_crash() {
    use std::os::unix::{fs::PermissionsExt, process::ExitStatusExt};
    for stored in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let crash = root.path().join("crash");
        std::fs::create_dir(&crash).unwrap();
        std::fs::set_permissions(&crash, std::fs::Permissions::from_mode(0o700)).unwrap();
        let point = if stored {
            STORED
        } else {
            cortexkit_role_llm_runner::points::USER_COMMAND_FORWARDED
        };
        std::fs::write(crash.join("arm"), point).unwrap();
        let mut child = spawn(
            root.path(),
            if stored { "stored" } else { "forwarded" },
            true,
        );
        let deadline = Instant::now() + Duration::from_secs(60);
        while !crash.join("reached").exists() {
            if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                let output = child.wait_with_output().unwrap();
                panic!(
                    "{point} was not reached: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let reached: Value =
            serde_json::from_slice(&std::fs::read(crash.join("reached")).unwrap()).unwrap();
        let identity = crate::process_identity::read_identity(child.id())
            .unwrap()
            .expect("the stopped child still has a process identity");
        assert_eq!(
            reached,
            json!({"point": point, "pid": child.id(), "identity": identity})
        );
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        let mut verify = spawn(
            root.path(),
            if stored {
                "verify-stored"
            } else {
                "verify-unknown"
            },
            false,
        );
        let deadline = Instant::now() + Duration::from_secs(60);
        while verify.try_wait().unwrap().is_none() {
            if Instant::now() > deadline {
                let _ = verify.kill();
                verify.wait().unwrap();
                panic!("restart never finished");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = verify.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let log = std::fs::read_to_string(root.path().join("provider-invocations.jsonl")).unwrap();
        let calls: Vec<Value> = log
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(calls.len(), 1);
        let answer: Value = serde_json::from_slice(
            &std::fs::read(root.path().join("replayed-reply.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(calls[0]["call_key"], answer["call_key"]);
    }
}
