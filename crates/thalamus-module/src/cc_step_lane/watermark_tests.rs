use super::super::turn::completion;
use super::*;
use thalamus_core::mid::cc_step_state::{
    Completion, CompletionOutcome, CompletionState, HeldActor,
};

const LATER: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"},{"role":"assistant","content":"reply"},{"role":"user","content":"later"}]"#;
const SIDE: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"side"}]"#;

async fn held(rig: &Rig) -> HeldActor {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    rig.inner.ledger.hold(scope).await.unwrap()
}

async fn rows(rig: &Rig) -> Vec<Completion> {
    held(rig).await.actor().completions().unwrap()
}

async fn watermark(rig: &Rig) -> Option<u64> {
    held(rig)
        .await
        .actor()
        .service()
        .unwrap()
        .served_through_ordinal
}

async fn latest_terminal(rig: &Rig) -> Completion {
    let row = rows(rig).await.pop().unwrap();
    completion::wait_for_terminal(&row.request_id).await;
    rows(rig).await.pop().unwrap()
}

fn calls_since(rig: &Rig, hooks: usize, steps: usize, bound: Option<u64>) {
    for call in rig.mc.hooks.lock().unwrap()[hooks..]
        .iter()
        .chain(rig.mc.statuses.lock().unwrap()[steps..].iter())
    {
        match bound {
            Some(bound) => assert_eq!(call["served_through_ordinal"], json!(bound), "{call}"),
            None => assert!(
                call.get("served_through_ordinal").is_none(),
                "absent is not zero: {call}"
            ),
        }
    }
    assert!(rig.mc.hooks.lock().unwrap().len() > hooks);
    assert!(rig.mc.statuses.lock().unwrap().len() > steps);
}

async fn gated_turn(rig: &Rig, messages: &str) -> (TcpStream, tokio::sync::oneshot::Sender<()>) {
    let (release, gate) = tokio::sync::oneshot::channel();
    *rig.provider.eof_gate.lock().unwrap() = Some(gate);
    let mut client = TcpStream::connect(("127.0.0.1", rig.port)).await.unwrap();
    let body = body(messages);
    client.write_all(format!(
        "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: step-session\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()
    ).as_bytes()).await.unwrap();
    client.write_all(&body).await.unwrap();
    let mut headers = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(client.read_u8().await.unwrap());
        }
    })
    .await
    .expect("provider headers reached the client");
    assert!(headers.starts_with(b"HTTP/1.1 200"));
    (client, release)
}

async fn release_turn(
    mut client: TcpStream,
    release: tokio::sync::oneshot::Sender<()>,
    request: &str,
) {
    release.send(()).unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), client.read_to_end(&mut response))
        .await
        .expect("provider body reached EOF")
        .unwrap();
    completion::wait_for_terminal(request).await;
}

#[tokio::test]
async fn watermark_hook_and_step_report_only_committed_clean_bound() {
    let rig = rig().await;
    let (client, release) = gated_turn(&rig, HELLO).await;
    let first = rows(&rig).await.pop().unwrap();
    assert_eq!(first.state, CompletionState::Opened);
    assert_eq!(watermark(&rig).await, None);
    calls_since(&rig, 0, 0, None);
    release_turn(client, release, &first.request_id).await;
    assert_eq!(watermark(&rig).await, Some(0));

    for (messages, bound, after) in [(HELLO_NEXT, 0, 2), (LATER, 2, 4)] {
        let hooks = rig.mc.hooks.lock().unwrap().len();
        let steps = rig.mc.statuses.lock().unwrap().len();
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        assert_eq!(latest_terminal(&rig).await.state, CompletionState::Clean);
        calls_since(&rig, hooks, steps, Some(bound));
        assert_eq!(watermark(&rig).await, Some(after));
    }
}

#[tokio::test]
async fn watermark_hook_pass_is_stable_and_step_refreshes_after_completion() {
    let rig = rig().await;
    let (client, release) = gated_turn(&rig, HELLO).await;
    let first = rows(&rig).await.pop().unwrap();
    let hooks = rig.mc.hooks.lock().unwrap().len();
    let steps = rig.mc.statuses.lock().unwrap().len();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_hook, hook_gate) = tokio::sync::oneshot::channel();
    *rig.mc.hook_gate.lock().unwrap() = Some(HookGate {
        entered: entered_tx,
        release: hook_gate,
    });
    let next = rig.turn(HELLO_NEXT);
    tokio::pin!(next);
    tokio::select! {
        result = &mut next => panic!("request finished before the hook barrier: {result}"),
        entered = tokio::time::timeout(Duration::from_secs(30), entered_rx) => {
            entered.expect("next request reached its hook").unwrap();
        }
    }
    release_turn(client, release, &first.request_id).await;
    release_hook.send(()).unwrap();
    assert!(next.await.starts_with("HTTP/1.1 200"));
    assert_eq!(latest_terminal(&rig).await.state, CompletionState::Clean);
    let calls = rig.mc.hooks.lock().unwrap();
    assert_eq!(calls.len() - hooks, 2);
    for call in &calls[hooks..] {
        assert!(call.get("served_through_ordinal").is_none(), "{call}");
    }
    drop(calls);
    let calls = rig.mc.statuses.lock().unwrap();
    assert!(calls.len() > steps);
    for call in &calls[steps..] {
        assert_eq!(call["served_through_ordinal"], json!(0));
    }
}

#[tokio::test]
async fn watermark_unclean_completion_keeps_previous_bound() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    rig.provider.statuses.lock().unwrap().push_back(500);
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 500"));
    let row = latest_terminal(&rig).await;
    assert_eq!(row.state, CompletionState::Unclean);
    assert_eq!(row.carried_through, 2);
    assert_eq!(watermark(&rig).await, Some(0));
    let hooks = rig.mc.hooks.lock().unwrap().len();
    let steps = rig.mc.statuses.lock().unwrap().len();
    assert!(rig.turn(LATER).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    calls_since(&rig, hooks, steps, Some(0));
}

#[tokio::test]
async fn watermark_overlapping_finishes_only_update_their_own_rows() {
    for (earlier, later, first_bound, second_bound) in
        [(HELLO, HELLO_NEXT, 0, 2), (HELLO_NEXT, SIDE, 2, 1)]
    {
        let rig = rig().await;
        let (client, release) = gated_turn(&rig, earlier).await;
        let a = rows(&rig).await.pop().unwrap();
        assert_eq!(a.carried_through, first_bound);
        assert_eq!(watermark(&rig).await, None);
        assert!(rig.turn(later).await.starts_with("HTTP/1.1 200"));
        let b = latest_terminal(&rig).await;
        assert_eq!(b.carried_through, second_bound);
        assert!(b.dispatch_seq > a.dispatch_seq);
        assert_eq!(b.state, CompletionState::Clean);
        assert_eq!(rows(&rig).await[0], a);
        assert_eq!(watermark(&rig).await, Some(second_bound));
        release_turn(client, release, &a.request_id).await;
        let finished = rows(&rig).await;
        assert_eq!(finished[0].state, CompletionState::Clean);
        assert_eq!(finished[0].request_id, a.request_id);
        assert_eq!(finished[1], b, "A's terminal writer must not touch B's row");
        let maximum = first_bound.max(second_bound);
        assert_eq!(watermark(&rig).await, Some(maximum));
        assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
        assert_eq!(latest_terminal(&rig).await.carried_through, 0);
        assert_eq!(
            watermark(&rig).await,
            Some(maximum),
            "a truncated resend cannot lower service"
        );
    }
}

async fn cut_request(rig: &Rig) {
    let cut = json!({
        "protocol_version": 2, "session_id": "step-session", "agent_id": null,
        "trigger": "manual",
        "messages": [
            {"role": "user", "text": "hello", "tool_use_ids": [], "tool_result_ids": [], "handle": "h0"},
            {"role": "assistant", "text": "hi", "tool_use_ids": [], "tool_result_ids": [], "handle": "h1"},
            {"role": "user", "text": "next", "tool_use_ids": [], "tool_result_ids": [], "handle": "h2"},
            {"role": "assistant", "text": "reply", "tool_use_ids": [], "tool_result_ids": [], "handle": "h3"}
        ]
    });
    let before = rig.mc.statuses.lock().unwrap().len();
    assert!(rig
        .post(
            "/thalamus/v1/compaction-cut",
            &serde_json::to_vec(&cut).unwrap()
        )
        .await
        .starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.mc.statuses.lock().unwrap().len(),
        before + 1,
        "hook cut reached compaction.step"
    );
}

#[tokio::test]
async fn watermark_cut_refreshes_the_stored_status_template() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    assert_eq!(watermark(&rig).await, Some(2));
    let template: Value = serde_json::from_str(
        &held(&rig)
            .await
            .actor()
            .lane()
            .unwrap()
            .status_template
            .unwrap(),
    )
    .unwrap();
    assert!(template.get("served_through_ordinal").is_none());
    cut_request(&rig).await;
    let calls = rig.mc.statuses.lock().unwrap();
    let call = calls.last().unwrap();
    assert_eq!(call["served_through_ordinal"], json!(2));
    assert!(call["messages"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn watermark_terminal_failure_preserves_evidence_for_the_next_request() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    rig.mids
        .shared_store()
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_terminal BEFORE UPDATE ON cc_step_completion
         BEGIN SELECT RAISE(ABORT, 'terminal unavailable'); END;",
            )
        })
        .unwrap();
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let failed = latest_terminal(&rig).await;
    assert_eq!(failed.state, CompletionState::Opened);
    assert!(!completion::live_request_ids().contains(&failed.request_id));
    assert_eq!(watermark(&rig).await, Some(0));
    rig.mids
        .shared_store()
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER reject_terminal;"))
        .unwrap();
    let hooks = rig.mc.hooks.lock().unwrap().len();
    let steps = rig.mc.statuses.lock().unwrap().len();
    assert!(rig.turn(LATER).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    calls_since(&rig, hooks, steps, Some(0));
    assert_eq!(
        rows(&rig)
            .await
            .iter()
            .find(|row| row.request_id == failed.request_id),
        Some(&failed)
    );
}

#[tokio::test]
async fn watermark_production_paths_preserve_unreconciled_evidence() {
    let mut rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&rig).await;
    let actor = held(&rig).await;
    actor
        .actor()
        .open_completion("preserve-current", completion::boot_id(), 0)
        .unwrap();
    actor
        .actor()
        .open_completion("preserve-prior", "prior-boot", 0)
        .unwrap();
    actor
        .actor()
        .open_completion("preserve-unclean", completion::boot_id(), 0)
        .unwrap();
    rig.inner
        .ledger
        .finish_completion(
            actor.scope(),
            "preserve-unclean",
            CompletionOutcome::Unclean {
                failed_before_headers: false,
            },
        )
        .unwrap();
    let expected: Vec<_> = actor
        .actor()
        .completions()
        .unwrap()
        .into_iter()
        .filter(|row| row.request_id.starts_with("preserve-"))
        .collect();
    drop(actor);

    for messages in [HELLO, SIDE, HELLO_NEXT] {
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        latest_terminal(&rig).await;
    }
    cut_request(&rig).await;
    let preserved: Vec<_> = rows(&rig)
        .await
        .into_iter()
        .filter(|row| row.request_id.starts_with("preserve-"))
        .collect();
    assert_eq!(
        preserved, expected,
        "reconciling or pruning now would lose unreported subjects"
    );

    let dir = rig.dir.clone();
    let mc = Arc::clone(&rig.mc);
    rig.proxy.abort();
    rig.provider.task.abort();
    let _ = (&mut rig.proxy).await;
    let _ = (&mut rig.provider.task).await;
    drop(rig);
    let restarted = rig_in_dir(dir, bundle(), mc).await;
    assert!(restarted.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    latest_terminal(&restarted).await;
    let preserved: Vec<_> = rows(&restarted)
        .await
        .into_iter()
        .filter(|row| row.request_id.starts_with("preserve-"))
        .collect();
    assert_eq!(
        preserved, expected,
        "a restart must leave abandoned rows available to the burn transaction"
    );
    assert_eq!(watermark(&restarted).await, Some(2));
}
