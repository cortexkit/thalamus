//! A Claude Code host that looks for its program: a chat refused without one goes on once
//! it is installed, and each process keeps the copy it was started from.
use super::*;
use crate::harness_discovery::DiscoverableHarness::ClaudeCode as CLAUDE;
use crate::harness_install::ErrorCode;
use crate::harness_ops::tests::{listed, receive_download, respond, until, Rig as Harnesses};
use crate::harness_programs::Programs;
use flate2::{write::GzEncoder, Compression};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

const INSTALL: &[u8] = br#"{"harness":"claude-code"}"#;

fn harness_refusal(refusal: crate::runner::Refusal, code: &str) {
    assert_eq!(refusal.code, code, "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"subject": {"harness": "claude-code"}}))
    );
}

async fn refused(
    rig: &Rig,
    binding: &crate::runner::Binding,
    send: Value,
) -> crate::runner::Refusal {
    let body = json!({"method": "session.send", "params": send}).to_string();
    Box::pin(rig.runner.dispatch(binding, body.as_bytes()))
        .await
        .unwrap_err()
}

/// Removal is allowed exactly while no process runs Thalamus's copy.
fn removable(harnesses: &Harnesses) -> bool {
    match harnesses.store().check_remove_busy(CLAUDE) {
        Ok(()) => true,
        Err(error) => {
            assert_eq!(error.kind, ErrorCode::Busy);
            false
        }
    }
}

/// A program that names itself in `log` and then reads its input until it is closed, as
/// Claude Code does between turns.
fn sleeper(log: &Path, version: &str) -> String {
    format!(
        "[ \"$1\" = --version ] && {{ echo '{version} (Claude Code)'; exit; }}\n\
         echo {version} >> '{}'; cat > /dev/null",
        log.display()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_process_keeps_its_copy_pinned_and_the_next_process_takes_the_newer_one() {
    let harnesses = Harnesses::for_wire(None);
    let log = harnesses.path("starts");
    let starts = || std::fs::read_to_string(&log).unwrap_or_default();
    harnesses.selected(&sleeper(&log, "2.1.10"));
    let rig = Rig::start_installed(Programs::new(harnesses.reader.clone())).await;

    let first = rig.binding("first");
    let send = |id: &str| json!({"send_id": id, "prompt": "hi", "plan": plan(), "model": model()});
    rig.call(&first, "session.send", send("one")).await;
    until(|| starts() == "2.1.10\n").await;
    assert!(!removable(&harnesses), "a running process lost its pin");

    // The person installs their own copy meanwhile.
    harnesses.script("bin/claude.exe", &sleeper(&log, "2.1.400"));
    let second = rig.binding("second");
    rig.call(&second, "session.send", send("two")).await;
    until(|| starts() == "2.1.10\n2.1.400\n").await;
    let reference = first.session_ref().unwrap();
    assert_eq!(rig.host.process_starts(&reference), 1);
    assert!(!removable(&harnesses), "the first process still runs");

    // Each of the hosts' processes ends when its input is closed.
    rig.host.shutdown().await;
    until(|| removable(&harnesses)).await;
}

/// The version a start asks for decides, not the one admission kept: a version manager can
/// move its wrapper on to another version in between. Waiting wouldn't help such a send, so
/// it ends with the code a new one is refused with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_program_found_broken_at_the_start_ends_the_accepted_send_with_its_code() {
    let harnesses = Harnesses::for_wire(None);
    let current = harnesses.path("current");
    std::fs::write(&current, "3.0.0 (Claude Code)").unwrap();
    harnesses.script("bin/claude.exe", &format!("cat '{}'", current.display()));
    let rig = Rig::start_installed(Programs::new(harnesses.reader.clone())).await;
    let binding = rig.binding("moved-on");
    let head = json!({"send_id": "head", "plan": plan(), "model": model()});
    rig.call(&binding, crate::runner::HOST_START_EXTENSION, head)
        .await;
    std::fs::write(&current, "2.1.9 (Claude Code)").unwrap();
    let run = rig
        .turn(&binding, json!({"send_id": "one", "prompt": "hi"}))
        .await;
    assert_eq!(run["state"], "error", "{run}");
    assert!(run["error"].to_string().contains("harness_broken"), "{run}");
    assert_eq!(rig.host.process_starts(&binding.session_ref().unwrap()), 0);
}

fn archive(program: &Path) -> Vec<u8> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let mut header = tar::Header::new_ustar();
    let mut program = std::fs::File::open(program).unwrap();
    header.set_mode(0o755);
    header.set_size(program.metadata().unwrap().len());
    header.set_cksum();
    tar.append_data(&mut header, "package/claude", &mut program)
        .unwrap();
    tar.into_inner().unwrap().finish().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_chat_goes_on_once_it_is_installed_updated_and_removed() {
    let real = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    let version = real_claude_version();
    let bytes = archive(&real.canonicalize().unwrap());
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/claude.tgz", server.local_addr().unwrap());
    let mut list = listed(
        version,
        1,
        json!({"linux-x64": {"url": url, "entry": "package/claude", "kind": "tgz",
            "sha256": format!("{:x}", Sha256::digest(&bytes)), "bytes": bytes.len()}}),
    );
    list["claude-code"]["versions"].as_array_mut().unwrap().push(
        json!({"version": "2.0.1", "label": "known_broken", "reason": "Loses the last message"}),
    );
    let harnesses = Harnesses::for_wire_with_list(list);
    let programs = Programs::new(harnesses.reader.clone());
    let rig = Rig::start_installed(programs.clone()).await;
    let binding = rig.binding("installed");
    let reference = binding.session_ref().unwrap();
    let first =
        json!({"send_id": "first", "prompt": "Say hello.", "plan": plan(), "model": model()});

    harness_refusal(
        refused(&rig, &binding, first.clone()).await,
        "harness_not_installed",
    );
    assert!(rig.runner.session(&reference).unwrap().is_none());
    let broken = harnesses.script("bin/claude.exe", "echo '2.0.1 (Claude Code)'");
    let refusal = refused(&rig, &binding, first.clone()).await;
    assert_eq!(refusal.message, "Loses the last message");
    harness_refusal(refusal, "harness_broken");
    std::fs::remove_file(broken).unwrap();

    harnesses.reader.install(INSTALL).await.unwrap();
    respond(receive_download(&server).await, &bytes).await;
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        while programs.available(CLAUDE).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the install finished");
    // The refused message itself, again: nothing remembers the refusal.
    let run = rig.turn(&binding, first).await;
    assert_eq!(run["state"], "completed", "{run}");
    assert_eq!(rig.host.process_starts(&reference), 1);
    assert_eq!(
        harnesses.reader.remove(INSTALL).await.unwrap_err().code,
        "busy"
    );

    // The person's own copy counts from the next process on, and wins over Thalamus's. It
    // names itself 2.9.9, which this build's list doesn't know.
    let log = harnesses.path("own-starts");
    harnesses.script(
        "bin/claude.exe",
        &format!(
            "[ \"$1\" = --version ] && {{ echo '2.9.9 (Claude Code)'; exit; }}\n\
             echo own >> '{}'; exec '{}' \"$@\"",
            log.display(),
            real.display()
        ),
    );
    let next = rig
        .turn(
            &binding,
            json!({"send_id": "second", "prompt": "Say hello again."}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    assert_eq!(
        rig.host.process_starts(&reference),
        1,
        "the running process was replaced"
    );
    assert!(!log.exists());
    let other = rig.binding("other");
    let run = rig
        .turn(
            &other,
            json!({"send_id": "third", "prompt": "Say hello.", "plan": plan(), "model": model()}),
        )
        .await;
    assert_eq!(run["state"], "completed", "{run}");
    assert_eq!(std::fs::read_to_string(&log).unwrap(), "own\n");

    // Everything goes: reads and the description stay, and new work is refused.
    let mut rig = rig;
    rig.host.shutdown().await;
    until(|| removable(&harnesses)).await;
    harnesses.reader.remove(INSTALL).await.unwrap();
    std::fs::remove_file(harnesses.path("bin/claude.exe")).unwrap();
    rig.restart().await;
    let history = rig.call(&binding, "session.history", json!({})).await;
    assert!(
        history.to_string().contains("Say hello again."),
        "{history}"
    );
    rig.call(&binding, "role.describe", json!({})).await;
    let send = json!({"send_id": "fourth", "prompt": "Still there?"});
    harness_refusal(refused(&rig, &binding, send).await, "harness_not_installed");
}
