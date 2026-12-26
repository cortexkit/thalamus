use super::*;

async fn prompt(pi: &mut RealPi, text: &str) {
    let mark = pi.events.len();
    pi.rpc
        .call(
            json!({"type": "prompt", "message": text}),
            crate::pi_hosted::rpc::COMMAND_DEADLINE,
        )
        .await
        .unwrap();
    wait(
        &mut pi.events,
        &pi.rx,
        |event| event["type"] == "agent_settled",
        text,
        mark,
    );
    assert!(!pi.events[mark..]
        .iter()
        .any(|e| e["type"] == "extension_error"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.12.0 (PI_BIN), Pi 1.11.0 (PI_ROLLBACK_BIN), Node, python3 and the holder image"]
async fn real_pi_reopens_each_release_journal_without_changing_request_bytes() {
    let releases = [("1.11.0", "PI_ROLLBACK_BIN"), ("1.12.0", "PI_BIN")].map(|(version, key)| {
        let binary = std::fs::canonicalize(std::env::var_os(key).expect(key)).unwrap();
        let output = Command::new("node")
            .arg(&binary)
            .arg("--version")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), version);
        (version, binary)
    });
    let work = tempfile::tempdir().unwrap();
    for model in [("probe", "probe"), ("claude", "claude-opus-5-5")] {
        for (writer, binary) in &releases {
            let f = fixture();
            let mut pi =
                start_real_pi_binary(&f, binary, &[], Some(work.path()), model, true, |_| {}).await;
            prompt(&mut pi, "First release compatibility turn").await;
            let session = pi.session.clone();
            let state = pi.rpc.get_state().await.unwrap();
            let original =
                std::fs::read(state["sessionFile"].as_str().expect("Pi journal path")).unwrap();
            assert!(String::from_utf8_lossy(&original).contains("First release compatibility turn"));
            drop(pi);

            let mut requests = Vec::new();
            for (reader, binary) in &releases {
                // Both readers start with the same bytes and session ID, independent of
                // what either Pi appends to its copy.
                let path = work.path().join(format!("{writer}-to-{reader}.jsonl"));
                std::fs::write(&path, &original).unwrap();
                let extra = ["--session".into(), path.clone().into_os_string()];
                let f = fixture();
                let mut pi = start_real_pi_binary(
                    &f,
                    binary,
                    &extra,
                    Some(work.path()),
                    model,
                    true,
                    |_| {},
                )
                .await;
                assert_eq!(pi.session, session);
                prompt(&mut pi, "Second release compatibility turn").await;
                let captures = captures(pi.port);
                assert_eq!(captures.len(), 1, "{model:?}, {writer} to {reader}");
                let body = captures[0]["raw_body"]
                    .as_str()
                    .expect("raw request capture");
                assert!(body.contains("First release compatibility turn"), "{body}");
                assert!(body.contains("Second release compatibility turn"), "{body}");
                let appended = std::fs::read(path).unwrap();
                assert!(
                    appended.starts_with(&original),
                    "{writer} to {reader} rewrote the journal"
                );
                assert!(String::from_utf8_lossy(&appended[original.len()..])
                    .contains("Second release compatibility turn"));
                requests.push((captures[0]["path"].clone(), body.to_owned()));
            }
            assert_eq!(
                requests[0], requests[1],
                "{model:?}, {writer} journal: different provider requests"
            );
        }
    }
}
