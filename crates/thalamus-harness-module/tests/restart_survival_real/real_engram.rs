//! A chat's way back through the real Engram: the chat is backed up while it runs, the
//! module's whole data folder is lost, the store comes back from a copy, and the chat
//! returns by itself. Engram keeps its own data, so this needs no cloud: a run against a
//! cloud, with Engram's data lost too, takes a new computer.
//!
//! Builds only with the `real-engram` feature. `THALAMUS_ENGRAM_BIN` names Engram's module
//! program; everything else is what the other cases of this target need.
use super::held_hosts::settled;
use super::staging_cases::{config, no_tools_plan};
use super::*;

const SESSION: &str = "comes-back";

/// Engram's entry in the daemon's configuration.
pub(super) fn module(root: &Path) -> Value {
    let program = staged("THALAMUS_ENGRAM_BIN", "Engram's module program");
    json!({"program": program, "reserved": true, "args": [], "registration_channel": true,
        "env": {"HOME": root.join("home"), "XDG_CONFIG_HOME": root.join("config")}})
}

async fn turn(rig: &Rig, send: &str, params: Value) {
    let mut params = params;
    params["send_id"] = json!(send);
    params["prompt"] = json!(format!("Say hello, {send}."));
    let sent = rig.session_call(SESSION, "session.send", params).await;
    let run = sent["run_id"].as_str().expect("run started").to_owned();
    let ended = settled(rig, "opencode2", SESSION, &run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
}

/// Until every byte of the chat's stream is admitted and it stopped growing.
async fn backed_up(data: &Path) {
    let end = || -> Option<i64> {
        rusqlite::Connection::open_with_flags(
            data.join("store.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .ok()?
        .query_row(
            "SELECT stream_end FROM harness_runner_move_stream WHERE stream_end > 0",
            [],
            |row| row.get(0),
        )
        .ok()
    };
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut last = None;
    loop {
        // Longer than the producer rests between two looks for new messages.
        sleep(Duration::from_secs(35)).await;
        let now = end();
        if now.is_some() && now == last {
            return;
        }
        last = now;
        assert!(Instant::now() < deadline, "the chat was never backed up");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Engram's module program in THALAMUS_ENGRAM_BIN, the pinned daemon and real OpenCode 2, Pi and Claude Code"]
async fn a_chat_comes_back_from_the_real_engram() {
    let mock = Mock::start();
    let mut rig = Rig::start("real-engram", config(&mock)).await;
    let first = json!({"model": {"provider": "probe", "model": "probe"}, "plan": no_tools_plan(),
        "retention_policy": {"keep": "forever", "archive_after_days": 0, "backup": true,
            "request_dumps": false}});
    turn(&rig, "first", first).await;
    turn(&rig, "second", json!({})).await;
    let read = rig.session_call(SESSION, "session.read", json!({})).await;
    let data = rig.module_data().await;
    backed_up(&data).await;

    // The module and its hosts are gone, and all they kept. Only a copy of the store is left.
    rig.set_enabled(false).await;
    no_module(&rig, 120).await;
    let copy = rig.root.join("restored/store.db");
    scratch::create_private_dir_all(copy.parent().unwrap()).unwrap();
    rusqlite::Connection::open(data.join("store.db"))
        .unwrap()
        .execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
        .unwrap();
    std::fs::remove_dir_all(&data).unwrap();
    scratch::create_private_dir_all(&data).unwrap();
    let placed = Command::new(&rig.module_exe)
        .arg("restore-install")
        .arg(&copy)
        .arg("--into")
        .arg(&data)
        .arg("--from-backup")
        .env("HOME", rig.root.join("home"))
        .env("XDG_CONFIG_HOME", rig.root.join("config"))
        .env("XDG_DATA_HOME", rig.root.join("data"))
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&placed.stderr).into_owned();
    assert!(placed.status.success(), "{said}");

    rig.set_enabled(true).await;
    rig.module().await;
    let deadline = Instant::now() + Duration::from_secs(180);
    let back = loop {
        let answer = rig
            .session_attempt("opencode2", SESSION, "session.read", json!({}))
            .await;
        match answer {
            Ok(back) => break back,
            Err(refused) => {
                let code = refused["code"].as_str().unwrap_or_default();
                assert!(
                    ["transient", "module_warming", "session_restoring"].contains(&code),
                    "{refused}\n{}",
                    logs(&rig.root)
                );
            }
        }
        assert!(Instant::now() < deadline, "{}", logs(&rig.root));
        sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(back["messages"], read["messages"]);
    turn(&rig, "third", json!({})).await;
    // The stream goes on where it was.
    backed_up(&data).await;
    let health = rig.health().await.unwrap();
    let streams = &health["metrics"]["components"]["agent_streams"];
    assert_eq!(streams["ready"], true, "{streams}");
    drop(rig.daemon.take().map(|mut daemon| {
        let _ = signal_child(&mut daemon, TERM);
        daemon.wait()
    }));
}
