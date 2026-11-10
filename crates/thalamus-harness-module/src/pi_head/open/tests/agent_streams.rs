//! Agent streams on a real Pi 1.5.0 head: its session file streamed to a stand-in session
//! door while it runs turns with a shell call and an edit, then, with Pi stopped, deleted
//! and rebuilt from the stream for Pi to resume.
use super::*;
use crate::agent_streams::round_trip::{FileHosts, Listed, Streaming};

/// The body of every model request the stand-in on `port` received, as the JSON text it
/// recorded, with each object's keys in the order the request carried them.
fn sent(port: u16) -> Vec<String> {
    #[derive(serde::Deserialize)]
    struct Captured {
        captures: Vec<Capture>,
    }
    #[derive(serde::Deserialize)]
    struct Capture {
        body: Box<serde_json::value::RawValue>,
    }
    let body = std::process::Command::new("curl")
        .args(["-s", &format!("http://127.0.0.1:{port}/")])
        .output()
        .unwrap()
        .stdout;
    serde_json::from_slice::<Captured>(&body)
        .unwrap()
        .captures
        .into_iter()
        .map(|capture| capture.body.get().to_owned())
        .collect()
}

/// The newest request the stand-in on `port` received whose body holds `text`.
fn sent_with(port: u16, text: &str) -> String {
    sent(port)
        .into_iter()
        .rev()
        .find(|body| body.contains(text))
        .unwrap_or_else(|| panic!("no request held {text:?}"))
}

/// A real Pi 1.5.0 head streamed while it runs four turns, one with a shell call and one
/// with an edit. With Pi stopped, its session file is what the stream rebuilds, byte for
/// byte, and a copy of the module's store is kept as it stands there. Pi resumes the file
/// and takes a fifth turn. Then the disk is lost: the module starts again on the store's
/// copy, the file is deleted and rebuilt from the stream, byte for byte the file before the
/// fifth turn, and the rebuilt session's request for the same fifth send is byte for byte
/// the one sent before the loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_session_file_is_rebuilt_exactly_from_its_stream() {
    let f = fixture();
    for (tool, text) in [("bash", "PROBE_TOOL"), ("edit", "EDITED notes.txt")] {
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), tool.into()),
            json!({"content": [{"type": "text", "text": text}]}),
        );
    }
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let reference = core.session_ref().unwrap();
    core_turn(&runner, &core, &mut pi, "t1", "Say hello.").await;
    let listed = Listed::new(&runner, &[&reference]);
    let mut streaming = Streaming::start(listed.clone(), Arc::new(FileHosts("1.5.0".into())));
    streaming.settle().await;
    for (send, prompt) in [
        ("t2", "TOOL_TURN Run the probe."),
        ("t3", "EDIT_TURN Edit the notes."),
        ("t4", "Fourth turn."),
    ] {
        core_turn(&runner, &core, &mut pi, send, prompt).await;
        streaming.settle().await;
    }
    let ran: Vec<String> = f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, _)| module == "aft")
        .filter_map(|(_, body)| body["name"].as_str().map(str::to_owned))
        .filter(|name| name == "bash" || name == "edit")
        .collect();
    assert_eq!(ran, ["bash", "edit"], "the shell call and the edit ran");

    // Pi stops, as a hosted head does when its module stops; its file then holds the whole
    // session, and the stream all of it.
    let file = session_file(pi.root.path());
    let cwd = pi.root.path().join("work");
    let _ = pi.child.kill().await;
    streaming.settle().await;
    let original = std::fs::read(&file).unwrap();
    assert_eq!(streaming.replay(&reference).file, original);
    streaming.stop();
    // The module's store as it stands where the stream ends: a lost disk brings back a
    // copy of the whole store, and this one matches the stream's end.
    let saved = tempfile::tempdir().unwrap();
    rusqlite::Connection::open_with_flags(
        f._dir.path().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .execute(
        "VACUUM INTO ?1",
        [saved.path().join("store.db").to_str().unwrap()],
    )
    .unwrap();

    let resume = || vec!["--session".into(), file.clone().into_os_string()];
    let mut resumed = start_real_pi_in(&f, &resume(), Some(&cwd)).await;
    assert_eq!(resumed.session, session, "Pi resumed another session");
    core_turn(&runner, &core, &mut resumed, "t5", "Fifth turn.").await;
    let sent_before = sent_with(resumed.port, "Fifth turn.");
    let _ = resumed.child.kill().await;

    // The disk is lost: the module starts on the restored store, and the session file is
    // rebuilt from its stream.
    let restored = fixture_in(saved, |handle| Arc::new(handle));
    listed.set_runner(&restored.endpoint.runner);
    std::fs::remove_file(&file).unwrap();
    streaming.restore(&reference, None).await;
    assert!(
        std::fs::read(&file).unwrap() == original,
        "the rebuilt file differs from the one the stream ended on"
    );
    let mut rebuilt = start_real_pi_in(&restored, &resume(), Some(&cwd)).await;
    assert_eq!(rebuilt.session, session, "Pi resumed another session");
    let runner = restored.endpoint.runner.clone();
    core_turn(&runner, &core, &mut rebuilt, "t5", "Fifth turn.").await;
    assert_eq!(sent_with(rebuilt.port, "Fifth turn."), sent_before);
    drop(rebuilt);
    drop(pi);
}
