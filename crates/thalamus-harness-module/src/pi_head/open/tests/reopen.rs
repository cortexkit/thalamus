//! A held Pi after a module restart: the new instance adopts the Pi from its holder and
//! recovers the session before the Pi's extension opens the session here again. A send
//! accepted in that interval can't be handed to Pi yet. It waits, untouched, for the
//! open, which hands it over; it is never recorded as lost.
use super::*;

/// The prompt Pi was given for each `prompt` or `steer` command so far, oldest first.
fn given_now(f: &Fixture) -> Vec<String> {
    f.pi.commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| command["type"] == "prompt" || command["type"] == "steer")
        .map(|command| command["message"].as_str().unwrap().to_owned())
        .collect()
}

/// A Pi head on a journal of its own, which core adopted. Answers core's binding, the
/// open the extension sent, and the hash of the Pi's launch token.
async fn adopted_on_journal(f: &Fixture) -> (crate::runner::Binding, Value, String) {
    let file = f._dir.path().join("pi-one.jsonl");
    let header = json!({"type": "session", "version": 3, "id": "pi-one",
        "timestamp": "2026-11-07T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    let token = launch_for_file(f, &file);
    let mut body = payload("pi-one");
    body["session_file"] = json!(file);
    body["launch"] = json!(token);
    reopen(f, body.clone()).await;
    let core = head_binding("pi-one", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    (core, body, crate::pi_head::launch_hash(&token))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn pi_plain_media_refs_keep_the_inline_tool_output() {
    use std::io::Write as _;

    let f = fixture();
    let (core, body, _) = adopted_on_journal(&f).await;
    let image = json!({"type": "image", "mimeType": "image/png", "data":
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII="});
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(body["session_file"].as_str().unwrap())
        .unwrap();
    for row in [
        json!({"type": "message", "id": "00000001", "parentId": null,
        "timestamp": "2026-11-07T10:00:01.000Z", "message": {"role": "user", "content": [
            {"type": "text", "text": "Look."}, image
        ]}}),
        json!({"type": "message", "id": "00000002", "parentId": "00000001",
        "timestamp": "2026-11-07T10:00:02.000Z", "message": {"role": "assistant", "content": [
            {"type": "toolCall", "id": "call_shot", "name": "shot", "arguments": {}}
        ]}}),
        json!({"type": "message", "id": "00000003", "parentId": "00000002",
        "timestamp": "2026-11-07T10:00:03.000Z", "message": {
            "role": "toolResult", "toolCallId": "call_shot", "toolName": "shot", "isError": false,
            "content": [{"type": "text", "text": "before"}, image, {"type": "text", "text": "after"}]
        }}),
    ] {
        writeln!(journal, "{row}").unwrap();
    }
    journal_updated(&f, "pi-one").await;

    let runner = &f.endpoint.runner;
    let read = |params| call_as(runner, &core, "session.read", params);
    let inline = read(json!({"from_ordinal": 1, "media": "inline"}))
        .await
        .unwrap();
    let plain = read(json!({"from_ordinal": 1, "media": "media_refs"}))
        .await
        .unwrap();
    let opted_in = read(json!({"from_ordinal": 1, "media": "media_refs", "tool_media": "refs"}))
        .await
        .unwrap();

    let message = |page: &Value, id: &str| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {page}"))["message"]["message"]
            .clone()
    };
    let photo = message(&plain, "00000001")["content"][1]["data"].clone();
    assert_eq!(photo["type"], "media_ref");
    let shown = message(&inline, "00000003")["content"].clone();
    assert!(shown[0]["text"]
        .as_str()
        .unwrap()
        .contains("reason=not_requested"));
    assert_eq!(
        message(&plain, "00000003")["content"].to_string(),
        shown.to_string()
    );
    assert_eq!(message(&opted_in, "00000003")["content"][1]["data"], photo);
}

/// [`adopted_on_journal`], whose module then restarted while the Pi ran on under its
/// holder: the new instance has adopted the Pi and finished the session's recovery, but
/// the extension hasn't opened the session here again. Answers core's binding and the
/// open the extension sends next.
async fn adopted_before_reopen(f: &mut Fixture) -> (crate::runner::Binding, Value) {
    let (core, body, hash) = adopted_on_journal(f).await;
    let file = PathBuf::from(body["session_file"].as_str().unwrap());
    // The old instance lets go of the Pi, which runs on under its holder.
    f.endpoint.host.let_go_pi_hashed(&hash);
    f.endpoint.close();
    f.endpoint = restarted(f);
    let (runner, host) = parts(&f.endpoint);
    // At its start the new instance knows the Pi from its holder's record and the
    // session's Pi file from the store, then adopts the Pi and recovers the session. The
    // extension hasn't opened the session again.
    host.recovering_pi(&hash, file.clone());
    runner.seed_pi_session_files(host.as_ref()).unwrap();
    runner.expect_recovery();
    let _attach = host.host_pi_hashed(&hash, file, f.pi.rpc.clone());
    runner.recover().await.unwrap();
    assert!(!host.bound_to("pi-one", &hash));
    (core, body)
}

/// Asserts that core's send `params`, answered `sent`, waits accepted and untouched: its
/// prompt went nowhere, the ledger holds no receipt for it, and neither its own record
/// nor its run says it was lost.
async fn assert_waiting(f: &Fixture, core: &crate::runner::Binding, params: &Value, sent: &Value) {
    let text = params["prompt"].as_str().unwrap();
    assert!(
        !given_now(f).iter().any(|given| given == text),
        "{text} reached Pi before its session was opened"
    );
    assert!(receipts_with(f, text).is_empty(), "{text} has a receipt");
    let again = call_as(&f.endpoint.runner, core, "session.send", params.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    for reply in [sent, &again] {
        assert_eq!(reply["state"], "pending", "{reply}");
        assert!(reply.get("delivered").is_none(), "{reply}");
    }
}

/// The extension opens its session again, as it does once a request is answered
/// `not_admitted`.
async fn reopen(f: &Fixture, body: Value) {
    let (status, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, body)
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_ne!(reply["accepted"], false, "{reply}");
}

/// Asserts that the run core's send `params` started is running, not ended.
async fn assert_running(f: &Fixture, core: &crate::runner::Binding, params: &Value) {
    let sent = went_out(&f.endpoint.runner, core, params).await;
    assert_eq!(sent["state"], "active", "{sent}");
    assert!(sent.get("delivered").is_none(), "{sent}");
    let status = call_as(
        &f.endpoint.runner,
        core,
        "run.status",
        json!({"run_id": sent["run_id"]}),
    )
    .await
    .unwrap();
    assert_eq!(status["state"], "active", "{status}");
}

/// A plain send accepted after the adoption and before the reopen waits for the reopen,
/// which hands it to Pi with nothing else asked of the caller, once.
#[tokio::test]
async fn a_send_before_an_adopted_pi_reopens_its_session_waits_and_reaches_pi_once() {
    let mut f = fixture();
    let (core, body) = adopted_before_reopen(&mut f).await;
    let params = json!({"send_id": "in-the-gap", "prompt": "sent before the reopen"});
    let sent = call_as(&f.endpoint.runner, &core, "session.send", params.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    assert_waiting(&f, &core, &params, &sent).await;

    reopen(&f, body).await;
    assert_eq!(
        given_to_pi(&f, 1).await,
        [("prompt".to_owned(), "sent before the reopen".to_owned())]
    );
    assert_running(&f, &core, &params).await;
    assert_eq!(given_now(&f), ["sent before the reopen"]);
}

/// Two sends accepted before the reopen reach Pi in the order they were accepted: the
/// second once Pi has stored the first and finished its turn.
#[tokio::test]
async fn sends_before_an_adopted_pi_reopens_its_session_reach_pi_in_order() {
    let mut f = fixture();
    let (core, body) = adopted_before_reopen(&mut f).await;
    let first = json!({"send_id": "gap-first", "prompt": "first in the gap"});
    let second = json!({"send_id": "gap-second", "prompt": "second in the gap"});
    for params in [&first, &second] {
        let sent = call_as(&f.endpoint.runner, &core, "session.send", params.clone())
            .await
            .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
        assert_waiting(&f, &core, params, &sent).await;
    }

    reopen(&f, body).await;
    assert_eq!(
        given_to_pi(&f, 1).await,
        [("prompt".to_owned(), "first in the gap".to_owned())]
    );
    assert_running(&f, &core, &first).await;
    store_entries(
        &f,
        &reference("pi-one"),
        &[
            pi_entry(
                "first-user",
                1,
                json!({"role":"user", "content":"first in the gap", "timestamp":1}),
            ),
            pi_step(
                "first-reply",
                2,
                "stop",
                json!([{"type":"text", "text":"first answer"}]),
            ),
        ],
    )
    .await;
    assert_eq!(
        given_to_pi(&f, 2).await,
        [
            ("prompt".to_owned(), "first in the gap".to_owned()),
            ("prompt".to_owned(), "second in the gap".to_owned()),
        ]
    );
    assert_running(&f, &core, &second).await;
    assert_eq!(given_now(&f), ["first in the gap", "second in the gap"]);
}
