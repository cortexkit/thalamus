//! What the gateway keeps for forks, and a fork's request sent through it, against the
//! stand-in provider.
use super::*;

/// A plain answer that finishes its turn.
fn plain_reply(text: &str) -> Reply {
    let body = format!(
        concat!(
            "event: message_start\n",
            "data: {{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_head\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"stop_reason\":null,\"usage\":{{\"input_tokens\":10,\"output_tokens\":1}}}}}}\n\n",
            "data: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"text\",\"text\":\"\"}}}}\n\n",
            "data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":{text}}}}}\n\n",
            "data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n",
            "data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":5}}}}\n\n",
            "data: {{\"type\":\"message_stop\"}}\n\n",
        ),
        text = json!(text)
    );
    Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream".to_owned())],
        body: body.into_bytes(),
    }
}

fn now_ms() -> u64 {
    step_now_ms()
}

/// Each main-thread request the gateway forwards is kept as it went to the provider, eight
/// per session; a side request, refused, is never kept.
#[tokio::test]
async fn main_thread_requests_are_kept_as_sent_eight_per_session() {
    let rig = rig().await;
    let all = captured();
    let summary = all.iter().find(|c| c.kind == "compaction-summary").unwrap();
    let main = main_requests();
    let refused = rig.send_captured(summary, |_| {}).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    let subagent = rig
        .send_captured(&main[0], |headers| {
            headers.push((request::AGENT_HEADER.to_owned(), "agent-1".to_owned()));
        })
        .await;
    assert_eq!(subagent.status, StatusCode::BAD_REQUEST);
    let lane = rig.gateway.forks();
    assert!(lane.kept_sent_at(SESSION_REF).is_empty());
    for captured in main.iter().chain(&main[..4]) {
        let answer = rig.send_captured(captured, |_| {}).await;
        assert_eq!(answer.status, StatusCode::OK);
    }
    let sent = lane.kept_sent_at(SESSION_REF);
    assert_eq!(sent.len(), 8, "{sent:?}");
    assert!(sent.windows(2).all(|pair| pair[0] <= pair[1]));
    let base = lane.base(SESSION_REF, now_ms()).unwrap();
    let received = rig.provider.received.lock().unwrap();
    assert_eq!(received.len(), 10);
    assert_eq!(base.body(), received.last().unwrap().body.as_slice());
}

/// A fork's request is the head's forwarded request byte for byte up to the end of its
/// messages, then the head's finished answer, the branch and the question, then the rest of
/// the head's request byte for byte, sent with the headers the head's went with. A tool
/// call in the reply ends the answer with the text before it, and the reply's usage and the
/// login it went out on come back with it.
#[tokio::test]
async fn a_fork_does_not_base_on_an_older_request_while_headers_are_pending() {
    let rig = rig().await;
    let main = main_requests();
    assert_eq!(
        rig.send_captured(&main[0], |_| {}).await.status,
        StatusCode::OK
    );
    let lane = rig.gateway.forks();
    let released = Arc::new(tokio::sync::Notify::new());
    *rig.provider.headers_held.lock().unwrap() = Some(released.clone());
    let pending = rig.send_captured(&main[1], |_| {});
    tokio::pin!(pending);
    tokio::select! {
        _ = &mut pending => panic!("the provider did not hold the response headers"),
        _ = eventually(|| (rig.provider.received.lock().unwrap().len() == 2).then_some(())) => {}
    }
    let prepared = now_ms();
    let picked_early = lane.base(SESSION_REF, prepared).is_some();
    assert!(lane
        .wait_base(SESSION_REF, prepared, tokio::time::Instant::now())
        .await
        .is_none());
    let base = lane.wait_base(
        SESSION_REF,
        prepared,
        tokio::time::Instant::now() + Duration::from_secs(5),
    );
    tokio::pin!(base);
    assert!(futures_util::poll!(base.as_mut()).is_pending());
    released.notify_one();
    assert_eq!(pending.await.status, StatusCode::OK);
    assert!(
        !picked_early,
        "a newer eligible head request is still waiting for headers"
    );
    let base = base.await.unwrap();
    let received = rig.provider.received.lock().unwrap();
    assert_eq!(base.body(), received[1].body);
    assert!(
        !base.answer_joins(),
        "the reply was not complete at preparation"
    );
}

#[tokio::test]
async fn a_fork_can_go_upstream_during_a_run_with_a_replayed_400() {
    let rig = rig().await;
    let main = main_requests();
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Head answer."));
    assert_eq!(
        rig.send_captured(&main[0], |_| {}).await.status,
        StatusCode::OK
    );
    let lane = rig.gateway.forks();
    let base = eventually(|| {
        lane.base(SESSION_REF, now_ms())
            .filter(|base| base.answer_joins())
    })
    .await;

    rig.sessions.run.fetch_add(1, Ordering::SeqCst);
    let refusal = br#"{"error":{"message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([provider_400(refusal), plain_reply("Fork answer.")]);
    assert_eq!(
        rig.send_captured(&main[1], |_| {}).await.body.as_slice(),
        refusal
    );

    let stop = tokio::sync::watch::Sender::new(false);
    let sent = lane
        .ask(
            &base,
            ForkAsk {
                #[cfg(feature = "test-support")]
                test_fork_id: None,
                effort: None,
                branch: &[],
                question: "Can the fork still ask?",
                max_tokens: None,
                account: None,
                limit: Duration::from_secs(10),
                stop: &stop,
            },
        )
        .await
        .unwrap();
    assert_eq!(sent.status, Some(200));
    assert_eq!(sent.text, "Fork answer.");
    let replayed = rig.send_captured(&main[1], |_| {}).await;
    assert_eq!(replayed.status, StatusCode::BAD_REQUEST);
    assert_eq!(replayed.body.as_slice(), refusal);
    assert_eq!(rig.received(), 3);
}

#[tokio::test]
async fn a_forks_request_extends_the_heads_and_its_tool_call_ends_the_answer() {
    let rig = rig().await;
    let main = main_requests();
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Hello there."));
    let answer = rig.send_captured(&main[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    let lane = rig.gateway.forks();
    let base = eventually(|| {
        lane.base(SESSION_REF, now_ms())
            .filter(|base| base.answer_joins())
    })
    .await;
    let stop = tokio::sync::watch::Sender::new(false);
    let branch = [("First?".to_owned(), "One.".to_owned())];
    let sent = lane
        .ask(
            &base,
            ForkAsk {
                #[cfg(feature = "test-support")]
                test_fork_id: None,
                effort: None,
                branch: &branch,
                question: "Now?",
                max_tokens: None,
                account: None,
                limit: Duration::from_secs(10),
                stop: &stop,
            },
        )
        .await
        .unwrap();
    assert_eq!(sent.status, Some(200));
    assert_eq!(sent.finish, crate::runner::fork::ReplyFinish::ToolCall);
    assert_eq!(sent.text, "Calling echo and read_file.");
    assert_eq!(sent.outcome, crate::payer::report::names::COMPLETED);
    assert_eq!(sent.credential_id, ONE);
    assert_eq!(sent.account_id, "acct-1");
    assert_eq!(sent.request_id.as_deref(), Some("req_standin_1"));
    assert_eq!(sent.message_id.as_deref(), Some("msg_1"));
    assert_eq!(sent.usage.input, Some(1000));
    assert_eq!(sent.usage.cache_read, Some(800));
    assert_eq!(sent.usage.output, Some(50));

    let received = rig.provider.received.lock().unwrap();
    assert_eq!(received.len(), 2, "one request for the fork, nothing else");
    let (head, fork) = (&received[0], &received[1]);
    assert_eq!(fork.path, head.path);
    let mut head_headers: Vec<_> = head
        .headers
        .iter()
        .filter(|(name, _)| *name != "content-length")
        .collect();
    let mut fork_headers: Vec<_> = fork
        .headers
        .iter()
        .filter(|(name, _)| *name != "content-length")
        .collect();
    head_headers.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    fork_headers.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    assert_eq!(fork_headers, head_headers);
    assert!(!contains(&fork.body, rig.secret.expose().as_bytes()));
    let root = scan::root(&head.body).unwrap();
    let members = scan::object(&head.body, &root).unwrap();
    let messages = scan::member(&members, "messages").unwrap();
    let end = scan::array(&head.body, &messages.value)
        .unwrap()
        .last()
        .unwrap()
        .end;
    assert_eq!(&fork.body[..end], &head.body[..end]);
    let tail = &head.body[end..];
    assert!(fork.body.ends_with(tail));
    let middle = &fork.body[end..fork.body.len() - tail.len()];
    assert_eq!(middle[0], b',');
    let appended: Value = serde_json::from_slice(&[b"[", &middle[1..], b"]"].concat()).unwrap();
    assert_eq!(
        appended,
        json!([
            {"role": "assistant", "content": [{"type": "text", "text": "Hello there."}]},
            {"role": "user", "content": [{"type": "text", "text": "First?"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "One."}]},
            {"role": "user", "content": [{"type": "text", "text": "Now?"}]},
        ])
    );
}

/// The provider has a side question's request when the question is given up. It may have worked
/// on it, so its row must go out. One that is given up before it was sent costs nothing.
#[tokio::test]
async fn a_fork_given_up_before_its_answer_knows_whether_the_provider_got_it() {
    let rig = rig().await;
    rig.send_captured(&main_requests()[0], |_| {}).await;
    let lane = rig.gateway.forks();
    let base = eventually(|| lane.base(SESSION_REF, now_ms())).await;
    *rig.provider.headers_held.lock().unwrap() = Some(Arc::default());
    let stop = tokio::sync::watch::Sender::new(false);
    let ask = || ForkAsk {
        #[cfg(feature = "test-support")]
        test_fork_id: None,
        effort: None,
        branch: &[],
        question: "Now?",
        max_tokens: None,
        account: None,
        limit: Duration::from_secs(10),
        stop: &stop,
    };
    let given_up = async {
        eventually(|| (rig.received() == 2).then_some(())).await;
        stop.send_replace(true);
    };
    let (sent, ()) = tokio::join!(lane.ask(&base, ask()), given_up);
    let sent = sent.unwrap();
    assert_eq!((sent.status, sent.reached), (None, true));

    let sent = lane.ask(&base, ask()).await.unwrap();
    assert_eq!((sent.status, sent.reached), (None, false));
    assert_eq!(rig.received(), 2);
}

/// The head's answer that makes a tool call never joins, nor one that was still streaming
/// when the fork was prepared: the fork's request is then the head's request and the
/// question.
#[tokio::test]
async fn the_heads_answer_joins_only_when_finished_by_then_and_without_a_tool_call() {
    let rig = rig().await;
    let main = main_requests();
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(default_reply());
    rig.send_captured(&main[0], |_| {}).await;
    let lane = rig.gateway.forks();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let called = lane.base(SESSION_REF, now_ms()).unwrap();
    assert!(!called.answer_joins(), "a tool call never joins");

    *rig.provider.pace.lock().unwrap() = Some(Duration::from_millis(30));
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Slow."));
    let sending = {
        let captured = Captured {
            kind: main[1].kind.clone(),
            path: main[1].path.clone(),
            headers: main[1].headers.clone(),
            body: main[1].body.clone(),
        };
        let rig = &rig;
        async move { rig.send_captured(&captured, |_| {}).await }
    };
    let streaming = async {
        // Prepared while the answer streams.
        let at = eventually(|| {
            let sent = lane.kept_sent_at(SESSION_REF);
            (sent.len() == 2).then(|| sent[1])
        })
        .await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        (at, now_ms())
    };
    let (answer, (sent_at, prepared_at)) = tokio::join!(sending, streaming);
    assert_eq!(answer.status, StatusCode::OK);
    let base = lane.base(SESSION_REF, prepared_at).unwrap();
    assert_eq!(
        base.body(),
        rig.provider.received.lock().unwrap()[1].body.as_slice()
    );
    assert!(
        !base.answer_joins(),
        "the answer came after the preparation"
    );
    assert!(lane
        .base(SESSION_REF, now_ms())
        .is_some_and(|base| base.answer_joins()));
    assert!(sent_at <= prepared_at);

    let stop = tokio::sync::watch::Sender::new(false);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Fine."));
    *rig.provider.pace.lock().unwrap() = None;
    let sent = lane
        .ask(
            &called,
            ForkAsk {
                #[cfg(feature = "test-support")]
                test_fork_id: None,
                effort: None,
                branch: &[],
                question: "Q?",
                max_tokens: Some(100),
                account: None,
                limit: Duration::from_secs(10),
                stop: &stop,
            },
        )
        .await
        .unwrap();
    assert_eq!(sent.finish, crate::runner::fork::ReplyFinish::EndTurn);
    assert_eq!(sent.text, "Fine.");
    let received = rig.provider.received.lock().unwrap();
    let fork: Value = serde_json::from_slice(&received[2].body).unwrap();
    let head: Value = serde_json::from_slice(&received[0].body).unwrap();
    let mut expected = head["messages"].as_array().unwrap().clone();
    expected.push(json!({"role": "user", "content": [{"type": "text", "text": "Q?"}]}));
    assert_eq!(fork["messages"], Value::Array(expected));
    assert_eq!(fork["max_tokens"], json!(100));
}

/// A fork's request stopped before its answer begins comes back with no status, and fails.
#[tokio::test]
async fn a_stopped_request_fails_without_an_answer() {
    let rig = rig().await;
    rig.send_captured(&main_requests()[0], |_| {}).await;
    let lane = rig.gateway.forks();
    let base = lane.base(SESSION_REF, now_ms()).unwrap();
    *rig.provider.pace.lock().unwrap() = Some(Duration::from_millis(200));
    let stop = tokio::sync::watch::Sender::new(false);
    stop.send_replace(true);
    let sent = lane
        .ask(
            &base,
            ForkAsk {
                #[cfg(feature = "test-support")]
                test_fork_id: None,
                effort: None,
                branch: &[],
                question: "Q?",
                max_tokens: None,
                account: None,
                limit: Duration::from_secs(10),
                stop: &stop,
            },
        )
        .await;
    assert_eq!(
        sent.err().map(|why| why.to_string()).as_deref(),
        Some("the fork was stopped")
    );
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);
}

/// Only a 401 says the fork's token is bad: a 403 comes back with its status and no vault
/// report.
#[tokio::test]
async fn a_forks_permission_refusal_fails_without_reporting_the_token() {
    for (status, reports) in [(401, 1), (403, 0)] {
        let rig = rig().await;
        rig.send_captured(&main_requests()[0], |_| {}).await;
        let lane = rig.gateway.forks();
        let base = lane.base(SESSION_REF, now_ms()).unwrap();
        rig.provider.replies.lock().unwrap().push_back(Reply {
            status,
            headers: vec![("content-type", "application/json".to_owned())],
            body: br#"{"type":"error","error":{"type":"error","message":"refused"}}"#.to_vec(),
        });
        let stop = tokio::sync::watch::Sender::new(false);
        let sent = lane
            .ask(
                &base,
                ForkAsk {
                    #[cfg(feature = "test-support")]
                    test_fork_id: None,
                    effort: None,
                    branch: &[],
                    question: "Q?",
                    max_tokens: None,
                    account: None,
                    limit: Duration::from_secs(10),
                    stop: &stop,
                },
            )
            .await;
        let sent = sent.expect("a refused fork comes back with its status");
        assert_eq!(sent.status, Some(status));
        assert_eq!(rig.provider.received.lock().unwrap().len(), 2);
        assert_eq!(
            rig.vault.failures.lock().unwrap().len(),
            reports,
            "status {status}"
        );
    }
}
