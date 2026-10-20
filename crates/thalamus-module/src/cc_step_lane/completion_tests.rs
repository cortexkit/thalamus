use super::*;
use thalamus_core::{
    mid::cc_step_state::{Completion, CompletionState, HeldActor},
    TransformInput, TransformOutcome,
};

#[tokio::test]
async fn completion_legacy_plain_ok_is_unclean_without_advancing_watermark() {
    const LEGACY_PLAIN_OK: u16 = u16::MIN;
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let rows = completed(&rig).await;
    assert_eq!(rows[0].state, CompletionState::Clean);
    let watermark = held(&rig)
        .await
        .actor()
        .service()
        .unwrap()
        .served_through_ordinal;
    assert_eq!(watermark, Some(0));
    rig.provider
        .statuses
        .lock()
        .unwrap()
        .push_back(LEGACY_PLAIN_OK);
    let response = rig.turn(HELLO_NEXT).await;
    assert!(response.starts_with("HTTP/1.1 200"));
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(!headers.to_ascii_lowercase().contains("content-type:"));
    assert!(body == "ok" || body == "2\r\nok\r\n0\r\n\r\n", "{body:?}");
    let rows = completed(&rig).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].state, CompletionState::Unclean);
    assert!(!rows[1].failed_before_headers);
    assert_eq!(rows[1].carried_through, 2);
    assert_eq!(
        held(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        watermark
    );
}

pub(super) async fn held(rig: &Rig) -> HeldActor {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope(project(), &key).unwrap();
    rig.inner.ledger.hold(scope).await.unwrap()
}

async fn completions(rig: &Rig) -> Vec<Completion> {
    held(rig).await.actor().completions().unwrap()
}

pub(super) async fn completed(rig: &Rig) -> Vec<Completion> {
    let rows = completions(rig).await;
    for row in rows {
        super::super::turn::completion::wait_for_terminal(&row.request_id).await;
    }
    completions(rig).await
}

fn execute(rig: &Rig, sql: &str) {
    rig.mids
        .shared_store()
        .with_conn(|conn| conn.execute_batch(sql))
        .unwrap();
}

pub(super) fn input() -> TransformInput {
    TransformInput {
        mid_turn: false,
        body: body(HELLO),
        wire_message_count: 1,
        session_id: "step-session".into(),
        agent_id: None,
        project_root: Some(project().into()),
        guidance_hash16: "0".into(),
        tool_present: false,
        extended_cache_ttl_offered: false,
        request_stamp: None,
        instance_token: None,
        instance_map: None,
        channel2_ledger: None,
        geometry: thalamus_core::proxy::geometry_for_request(200_000, &[]),
    }
}

#[tokio::test]
async fn completion_main_row_precedes_freeze_and_finishes_clean() {
    let rig = rig().await;
    execute(&rig, "CREATE TRIGGER require_completion BEFORE INSERT ON cc_step_record
        WHEN NOT EXISTS (SELECT 1 FROM cc_step_completion WHERE lineage_id = NEW.lineage_id AND state = 'opened')
        BEGIN SELECT RAISE(ABORT, 'freeze without completion'); END;");
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let rows = completed(&rig).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, CompletionState::Clean);
    assert_eq!(rows[0].carried_through, 0);
    assert!(!rows[0].failed_before_headers);
    assert!(!super::super::turn::completion::live_request_ids().contains(&rows[0].request_id));
    assert_eq!(
        held(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(0)
    );
}

#[tokio::test]
async fn completion_side_request_uses_last_matched_source_ordinal() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let sources = rig.sources().await;
    let side = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"side"}]"#;
    assert!(rig.turn(side).await.starts_with("HTTP/1.1 200"));
    let rows = completed(&rig).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].carried_through, sources[1].ordinal);
    assert_eq!(rows[1].state, CompletionState::Clean);
    assert_eq!(rows[1].dispatch_seq, rows[0].dispatch_seq + 1);
    assert_eq!(
        held(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(2)
    );
}

#[tokio::test]
async fn completion_last_view_fallback_reuses_one_row() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    rig.mc.down.store(true, Ordering::SeqCst);
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let rows = completed(&rig).await;
    assert_eq!(
        rows.len(),
        2,
        "one completion per request, not per attempted view"
    );
    assert!(rows.iter().all(|row| row.state == CompletionState::Clean));
    assert_eq!(rows[1].carried_through, 2);
}

#[tokio::test]
async fn completion_recorded_setup_without_view_still_finishes_during_outage() {
    let rig = rig().await;
    rig.usage.record_with_counted_bytes(
        "step-session",
        thalamus_core::TransformUsage {
            current_total_input_tokens: 2_000,
            context_limit_tokens: 200_000,
        },
        1,
        1,
        true,
        Some(8_000),
    );
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    rig.mc.down.store(true, Ordering::SeqCst);
    let rows = completed(&rig).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, CompletionState::Clean);
    // First admit an assistant reply, then replace only that last message in a side
    // request. Both responses must still finish their durable completion record
    // even though neither request makes another compaction-provider call.
    let main = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"}]"#;
    assert!(rig.turn(main).await.starts_with("HTTP/1.1 200"));
    let side = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"side"}]"#;
    assert!(rig.turn(side).await.starts_with("HTTP/1.1 200"));
    let rows = completed(&rig).await;
    assert_eq!(
        rows.len(),
        3,
        "a side request does not prune the main session's completion history"
    );
    let side = rows.last().unwrap();
    assert_eq!(
        side.dispatch_seq, 3,
        "retention cannot reuse a dispatch sequence"
    );
    assert_eq!(side.carried_through, 0);
    assert_eq!(side.state, CompletionState::Clean);
}

#[tokio::test]
async fn completion_insert_failure_refuses_main_before_setup_or_send() {
    let rig = rig().await;
    execute(
        &rig,
        "CREATE TRIGGER reject_completion BEFORE INSERT ON cc_step_completion
        BEGIN SELECT RAISE(ABORT, 'completion unavailable'); END;",
    );
    let response = rig.turn(HELLO).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(response.contains("Retry later."));
    assert!(rig.forwarded().is_empty());
    assert!(rig.mc.calls.lock().unwrap().is_empty());
    assert!(completed(&rig).await.is_empty());
}

#[tokio::test]
async fn completion_insert_failure_refuses_side_before_send() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    execute(
        &rig,
        "CREATE TRIGGER reject_completion BEFORE INSERT ON cc_step_completion
        BEGIN SELECT RAISE(ABORT, 'completion unavailable'); END;",
    );
    let side = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"side"}]"#;
    let response = rig.turn(side).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(rig.forwarded().len(), 1);
}

#[tokio::test]
async fn completion_without_stamp_finishes_and_drop_records_header_boundary() {
    let rig = rig().await;
    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    assert!(matches!(result.outcome, TransformOutcome::Rewritten(_)));
    assert!(result.lineage_request.is_none());
    let observer = result.dispatch_observer.take().unwrap();
    let mut sink = observer.0.into_completion().expect("stamp is not required");
    sink.0.after_headers(200, &[]);
    assert_eq!(
        completions(&rig).await[0].state,
        CompletionState::Opened,
        "headers are memory-only"
    );
    let opened = completions(&rig).await;
    assert!(super::super::turn::completion::live_request_ids().contains(&opened[0].request_id));
    sink.0.finish(true);
    sink.0.finish(false);
    drop(sink);
    assert_eq!(completed(&rig).await[0].state, CompletionState::Clean);

    drop(super::super::turn::apply(&rig.inner, &input()).await);
    let row = completed(&rig).await.pop().unwrap();
    assert_eq!(row.state, CompletionState::Unclean);
    assert!(row.failed_before_headers);

    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    let mut sink = result
        .dispatch_observer
        .take()
        .unwrap()
        .0
        .into_completion()
        .unwrap();
    sink.0.after_headers(200, &[]);
    drop(sink);
    let row = completed(&rig).await.pop().unwrap();
    assert_eq!(row.state, CompletionState::Unclean);
    assert!(
        !row.failed_before_headers,
        "body cancellation is not a pre-header failure"
    );
}

#[tokio::test]
async fn completion_terminal_failure_releases_live_membership_for_reconciliation() {
    let rig = rig().await;
    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    let mut sink = result
        .dispatch_observer
        .take()
        .unwrap()
        .0
        .into_completion()
        .unwrap();
    sink.0.after_headers(200, &[]);
    execute(
        &rig,
        "CREATE TRIGGER reject_terminal BEFORE UPDATE ON cc_step_completion
        BEGIN SELECT RAISE(ABORT, 'terminal unavailable'); END;",
    );
    sink.0.finish(true);
    let rows = completed(&rig).await;
    assert_eq!(rows[0].state, CompletionState::Opened);
    let live = super::super::turn::completion::live_request_ids();
    assert!(!live.contains(&rows[0].request_id));
    execute(&rig, "DROP TRIGGER reject_terminal;");
    drop(sink);
    assert_eq!(
        completed(&rig).await[0].state,
        CompletionState::Opened,
        "drop must not retry a failed terminal write"
    );
    let held = held(&rig).await;
    assert_eq!(held.actor().service().unwrap().served_through_ordinal, None);
    let recovered = held
        .actor()
        .reconcile_completions(super::super::turn::completion::boot_id(), &live)
        .unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].state, CompletionState::Unclean);
}

#[tokio::test]
async fn completion_provider_rejection_is_unclean_but_not_before_headers() {
    for status in [400, 500] {
        let rig = rig().await;
        rig.provider.statuses.lock().unwrap().push_back(status);
        let response = rig.turn(HELLO).await;
        assert!(
            response.starts_with(if status == 400 {
                "HTTP/1.1 503"
            } else {
                "HTTP/1.1 500"
            }),
            "{response}"
        );
        let rows = completed(&rig).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, CompletionState::Unclean);
        assert!(!rows[0].failed_before_headers);
        assert_eq!(
            held(&rig)
                .await
                .actor()
                .service()
                .unwrap()
                .served_through_ordinal,
            None
        );
    }
}

#[tokio::test]
async fn completion_send_failure_is_unclean_before_headers() {
    let rig = rig().await;
    // Keep the port reserved so another parallel provider cannot receive this turn.
    // Closing each accepted connection fails the send before any response headers.
    rig.provider
        .reject_connections
        .store(true, Ordering::SeqCst);
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 502"));
    let rows = completed(&rig).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, CompletionState::Unclean);
    assert!(rows[0].failed_before_headers);
}

#[tokio::test]
async fn completion_non_200_sink_never_advances_watermark() {
    let rig = rig().await;
    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    let mut sink = result
        .dispatch_observer
        .take()
        .unwrap()
        .0
        .into_completion()
        .unwrap();
    sink.0.after_headers(500, &[]);
    sink.0.finish(true);
    assert_eq!(completed(&rig).await[0].state, CompletionState::Unclean);
    assert_eq!(
        held(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        None
    );
}

#[tokio::test]
async fn completion_sink_status_guard_rejects_non_200_clean_finish() {
    let rig = rig().await;
    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    let mut sink = result
        .dispatch_observer
        .take()
        .unwrap()
        .0
        .into_completion()
        .unwrap();
    sink.0.after_headers(500, &[]);
    // Supply a successful completion directly to the sink, without the proxy's classifier.
    sink.0.finish_with(Ok(()));
    assert_eq!(completed(&rig).await[0].state, CompletionState::Unclean);
    assert_eq!(
        held(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        None
    );
}

#[tokio::test]
async fn completion_plain_thread_drop_writes_inline_without_runtime() {
    let rig = rig().await;
    let mut result = super::super::turn::apply(&rig.inner, &input()).await;
    let sink = result
        .dispatch_observer
        .take()
        .unwrap()
        .0
        .into_completion()
        .unwrap();
    std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        drop(sink);
    })
    .join()
    .unwrap();
    let rows = completions(&rig).await;
    assert_eq!(rows[0].state, CompletionState::Unclean);
    assert!(rows[0].failed_before_headers);
    assert!(!super::super::turn::completion::live_request_ids().contains(&rows[0].request_id));
}

#[tokio::test]
async fn completion_response_eof_does_not_wait_for_busy_store() {
    let rig = rig().await;
    let (allow_eof, eof_gate) = tokio::sync::oneshot::channel();
    *rig.provider.eof_gate.lock().unwrap() = Some(eof_gate);
    // Use a raw client rather than Rig::turn, which waits for the completion writer.
    let mut client = TcpStream::connect(("127.0.0.1", rig.port)).await.unwrap();
    let body = body(HELLO);
    client
        .write_all(
            format!(
                "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\
         X-Claude-Code-Session-Id: step-session\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    client.write_all(&body).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !response.ends_with(b"\r\n\r\n") {
            response.push(client.read_u8().await.unwrap());
        }
    })
    .await
    .expect("proxy delivered headers while provider EOF was gated");
    assert!(response.starts_with(b"HTTP/1.1 200"));
    let row = completions(&rig).await.pop().unwrap();
    let request = row.request_id;
    let writer_request = request.clone();
    let store = rig.mids.shared_store();
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let (client_eof_tx, client_eof_rx) = std::sync::mpsc::sync_channel(1);
    let (released_tx, released_rx) = tokio::sync::oneshot::channel();
    let holder = std::thread::spawn(move || {
        let observations = store
            .with_conn(|conn| {
                locked_tx.send(()).unwrap();
                // The timeout only releases the connection if a broken inline writer
                // prevents the client from receiving EOF; the assertion checks ordering.
                let eof_before_release =
                    client_eof_rx.recv_timeout(Duration::from_secs(30)).is_ok();
                let state: String = conn.query_row(
                    "SELECT state FROM cc_step_completion WHERE request_id = ?1",
                    [&writer_request],
                    |row| row.get(0),
                )?;
                let live =
                    super::super::turn::completion::live_request_ids().contains(&writer_request);
                Ok((eof_before_release, state, live))
            })
            .unwrap();
        released_tx.send(observations).unwrap();
    });
    locked_rx.await.unwrap();
    allow_eof.send(()).unwrap();
    let delivered =
        tokio::time::timeout(Duration::from_secs(30), client.read_to_end(&mut response)).await;
    let _ = client_eof_tx.send(());
    let (eof_before_release, state_before_release, live_before_release) =
        released_rx.await.unwrap();
    holder.join().unwrap();
    assert!(
        eof_before_release,
        "client must receive the final HTTP body frame before the store connection is released"
    );
    delivered.expect("client received response EOF").unwrap();
    assert!(
        response.ends_with(b"0\r\n\r\n"),
        "the final chunk reached the client"
    );
    assert_eq!(
        state_before_release, "opened",
        "terminal write could not commit while the connection was held"
    );
    assert!(live_before_release);
    super::super::turn::completion::wait_for_terminal(&request).await;
    let row = completions(&rig).await.pop().unwrap();
    assert_eq!(row.state, CompletionState::Clean);
    assert!(!super::super::turn::completion::live_request_ids().contains(&request));
}
