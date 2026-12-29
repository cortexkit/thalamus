use super::*;
use std::io::Write;
use thalamus_harness::contract::DeliveryId;
use thalamus_harness::ledger::{Receipt, ReceiptState};

/// A second prompt answered by Pi after an earlier, attributed turn. The earlier
/// reply is the stored journal cursor; the second prompt has not reached intake.
async fn handed_after_history(f: &Fixture, text: &str) -> Handed {
    let first = handed_send(f).await;
    store_entries(
        f,
        &first.key,
        &[
            pi_entry(
                "old-user",
                1,
                json!({"role":"user", "content":"hello", "timestamp":1}),
            ),
            pi_step(
                "old-reply",
                2,
                "stop",
                json!([{"type":"text", "text":"earlier answer"}]),
            ),
        ],
    )
    .await;
    let send = json!({"send_id":"surviving-send", "prompt":text});
    call_as(
        &f.endpoint.runner,
        &first.core,
        "session.send",
        send.clone(),
    )
    .await
    .unwrap();
    let given = given_to_pi(f, 2).await;
    assert_eq!(
        given[1],
        ("prompt".into(), crate::pi_head::to_pi(text).into_owned())
    );
    let key = f.endpoint.runner.session(&first.key).unwrap().unwrap().key;
    let handed = f.endpoint.host.attached.lock().unwrap()[&key]
        .handing
        .clone();
    let _answered = handed.turn(None, "").await;
    let sent = went_out(&f.endpoint.runner, &first.core, &send).await;
    Handed {
        token: first.token,
        key: first.key,
        core: first.core,
        delivery: receipts_with(f, text)[0].request.delivery_id.0.clone(),
        run: sent["run_id"].as_str().unwrap().to_owned(),
    }
}

fn receipt(f: &Fixture, handed: &Handed) -> Receipt {
    f.endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .record(&DeliveryId(handed.delivery.clone()))
        .unwrap()
        .unwrap()
}

fn file(f: &Fixture) -> PathBuf {
    f._dir.path().join("pi-one.jsonl")
}

fn append(f: &Fixture, id: &str, parent: &str, text: &str) -> Value {
    let mut entry = pi_entry(id, 3, json!({"role":"user", "content":text, "timestamp":3}));
    entry["parentId"] = json!(parent);
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(file(f))
        .unwrap();
    writeln!(journal, "{entry}").unwrap();
    entry
}

/// Replace every host/runner/endpoint object, keeping only the durable store and
/// stand-in Pi's RPC pipe. The old host releases, rather than abandons, its receipts.
fn replace_endpoint(f: &mut Fixture, key: &str) -> Value {
    let key = f.endpoint.runner.session(key).unwrap().unwrap().key;
    let hash = f.endpoint.host.attached.lock().unwrap()[&key]
        .rpc
        .as_ref()
        .unwrap()
        .0
        .clone();
    f.endpoint.host.let_go_pi_hashed(&hash);
    f.endpoint.close();
    f.endpoint = restarted(f);
    let mut body = payload("pi-one");
    body["session_file"] = json!(file(f));
    body["launch"] = json!(launch_for_file(f, &file(f)));
    body
}

/// Attach again as the extension does: it asks once more while the module says that it is still
/// recovering, which it also does when it read the chat itself in the same moment.
async fn adopt(f: &mut Fixture, key: &str) -> (StatusCode, Value) {
    let body = replace_endpoint(f, key);
    let mut asked = 0;
    loop {
        let (status, answer) = f
            .endpoint
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, body.clone())
            .await;
        asked += 1;
        if status != StatusCode::SERVICE_UNAVAILABLE || asked == 5 {
            return (status, answer);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// The extension's turn-end call: the module takes in what Pi wrote to its journal, where
/// `entries` already are.
async fn intake(f: &Fixture, opened: &Value, entries: &[Value]) {
    let journal = std::fs::read_to_string(file(f)).unwrap();
    for entry in entries {
        assert!(
            journal.contains(&entry.to_string()),
            "{entry} isn't in Pi's journal"
        );
    }
    let (status, answer) = f
        .endpoint
        .exchange(
            opened["session_token"].as_str().unwrap(),
            shim_v4::PI_WROTE,
            json!({"protocol_version":4, "request_id":uuid::Uuid::new_v4(),
            "session_id":"pi-one"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_ne!(answer["accepted"], false, "{answer}");
}

#[tokio::test]
async fn a_surviving_pi_lands_an_answered_prompt_before_intake_and_attributes_its_run() {
    let mut f = fixture();
    let text = "/a literal prompt, not a Pi command";
    let handed = handed_after_history(&f, text).await;
    let entry = append(
        &f,
        "survived-user",
        "old-reply",
        &crate::pi_head::to_pi(text),
    );
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    let landed = receipt(&f, &handed);
    assert!(
        matches!(landed.state, ReceiptState::Landed { .. }),
        "{landed:?}"
    );
    assert_eq!(landed.host_metadata.unwrap().message_id.0, "survived-user");
    intake(&f, &opened, &[entry]).await;
    assert_eq!(
        runs_of(&f, &handed.key, &["survived-user"]),
        [Some(handed.run)]
    );
    assert_eq!(
        given_to_pi(&f, 2).await.len(),
        2,
        "an adopted prompt must never be redelivered"
    );
}

#[tokio::test]
async fn a_surviving_pi_idle_with_an_empty_queue_marks_an_unstored_prompt_unknown() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "never stored").await;
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    assert_eq!(receipt(&f, &handed).state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        given_to_pi(&f, 2).await.len(),
        2,
        "an unknown prompt must never be redelivered"
    );
}

#[tokio::test]
async fn adopted_handoffs_never_land_on_a_text_match_out_of_journal_order() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "first pending").await;
    let mut second = receipt(&f, &handed).request;
    second.delivery_id = DeliveryId("second-pending".into());
    second.text = "second pending".into();
    {
        let shared = f.endpoint.host.ledger();
        let mut ledger = shared.lock().unwrap();
        ledger.accept(second.clone(), crate::now()).unwrap();
        ledger
            .transition(
                &second.delivery_id,
                ReceiptState::HandedToHost,
                crate::now(),
            )
            .unwrap();
    }
    append(&f, "wrong-first", "old-reply", "second pending");
    append(&f, "wrong-second", "wrong-first", "first pending");
    f.pi.state.lock().unwrap().streaming = true;
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    let first = receipt(&f, &handed);
    let second = f
        .endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .record(&second.delivery_id)
        .unwrap()
        .unwrap();
    assert_eq!(first.state, ReceiptState::HandedToHost);
    assert_eq!(second.state, ReceiptState::HandedToHost);
    assert!(first.host_metadata.is_none() && second.host_metadata.is_none());
}

#[tokio::test]
async fn an_adopted_handoff_waits_while_pi_still_lists_a_queued_message() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "queued before restart").await;
    f.pi.state
        .lock()
        .unwrap()
        .queued
        .push("queued before restart".into());
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    f.pi.state.lock().unwrap().queued.clear();
    f.endpoint
        .runner
        .recover_pi_handoffs(&f.endpoint.host, &handed.key)
        .await
        .unwrap();
    assert_eq!(receipt(&f, &handed).state, ReceiptState::OutcomeUnknown);
    assert_eq!(given_to_pi(&f, 2).await.len(), 2);
}

/// While an adopted prompt stays pending (Pi still lists a queued message), each look at
/// its handoffs reads only the receipts of the journal tail's user messages: as many as
/// before when the session's history holds hundreds more landed receipts.
#[tokio::test]
async fn a_pending_adopted_handoff_reads_only_the_tails_receipts() {
    use crate::pi_head::tests::RECEIPTS_READ;
    use thalamus_harness::contract::MessageId;
    use thalamus_harness::ledger::HostDeliveryMetadata;
    let mut f = fixture();
    let handed = handed_after_history(&f, "queued before restart").await;
    f.pi.state
        .lock()
        .unwrap()
        .queued
        .push("queued before restart".into());
    append(&f, "typed-user", "old-reply", "typed by someone");
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    // A look can be given up when something else changed the head meanwhile (a look the
    // adoption started may still be running): it is asked again, and the receipts the
    // look that went through read are counted.
    async fn looked(f: &Fixture, key: &str) -> usize {
        let mut last = String::new();
        for _ in 0..50 {
            RECEIPTS_READ.with(|read| read.set(0));
            match f
                .endpoint
                .runner
                .recover_pi_handoffs(&f.endpoint.host, key)
                .await
            {
                Ok(()) => return RECEIPTS_READ.with(|read| read.get()),
                Err(error) => last = error,
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("the adopted handoffs were never looked at: {last}");
    }
    let before = looked(&f, &handed.key).await;
    let template = receipt(&f, &handed).request;
    {
        let shared = f.endpoint.host.ledger();
        let mut ledger = shared.lock().unwrap();
        for n in 0..300 {
            let mut old = template.clone();
            old.delivery_id = DeliveryId(format!("history-{n}"));
            ledger.accept(old.clone(), crate::now()).unwrap();
            ledger
                .transition(&old.delivery_id, ReceiptState::HandedToHost, crate::now())
                .unwrap();
            let metadata = HostDeliveryMetadata {
                encoding: crate::pi_head::PI_ENTRY_ENCODING.into(),
                message_id: MessageId(format!("history-entry-{n}")),
                part_id: String::new(),
            };
            ledger
                .land_named(&old.delivery_id, metadata, crate::now())
                .unwrap();
        }
    }
    let after = looked(&f, &handed.key).await;
    let landed = f
        .endpoint
        .host
        .ledger()
        .lock()
        .unwrap()
        .receipts()
        .landed_messages(
            &template.session,
            crate::pi_head::PI_ENTRY_ENCODING,
            &["history-entry-7".into(), "typed-user".into()],
        )
        .unwrap();
    assert_eq!(
        landed.into_iter().collect::<Vec<_>>(),
        ["history-entry-7"],
        "the landed lookup names exactly the landed entries asked about"
    );
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    assert!(
        after == before && after <= 1,
        "a look read {before} receipts, then {after} with 300 more in the session's history"
    );
}

#[tokio::test]
async fn an_unreadable_adopted_tail_keeps_the_receipt_handed_and_refuses_adoption() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "do not guess").await;
    append(&f, "changed-branch", "missing-parent", "do not guess");
    let (status, refused) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(refused["error"], "recovering", "{refused}");
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    assert_eq!(given_to_pi(&f, 2).await.len(), 2);
}

/// Pi's active path moved to another branch while the module was away: the handed prompt
/// is a new child of an entry both branches share, and the line's newest entry is on the
/// branch left behind. The prompt lands from the entries after the shared one, and intake
/// then moves the line onto the new branch.
#[tokio::test]
async fn an_adopted_handoff_lands_on_a_branch_that_left_the_stored_entry() {
    let mut f = fixture();
    let text = "handed on another branch";
    let handed = handed_after_history(&f, text).await;
    let entry = append(&f, "branch-user", "old-user", &crate::pi_head::to_pi(text));
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    let landed = receipt(&f, &handed);
    assert!(
        matches!(landed.state, ReceiptState::Landed { .. }),
        "{landed:?}"
    );
    assert_eq!(landed.host_metadata.unwrap().message_id.0, "branch-user");
    intake(&f, &opened, &[entry]).await;
    assert_eq!(
        runs_of(&f, &handed.key, &["branch-user"]),
        [Some(handed.run)]
    );
    assert_eq!(given_to_pi(&f, 2).await.len(), 2);
}

#[tokio::test]
async fn a_delayed_journal_read_after_release_cannot_consume_the_adopters_evidence() {
    let mut f = fixture();
    let text = "handed on another branch";
    let handed = handed_after_history(&f, text).await;
    let old = f.endpoint.clone();
    let body = replace_endpoint(&mut f, &handed.key);
    let entry = append(&f, "branch-user", "old-user", &crate::pi_head::to_pi(text));
    // A state change scheduled a delayed read in the previous module. Run it
    // after Pi wrote the prompt but before the new module examines the tail.
    let late = old.take_in(&handed.key, false).await;
    let (status, opened) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, body)
        .await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    let landed = receipt(&f, &handed);
    assert!(
        matches!(landed.state, ReceiptState::Landed { .. }),
        "{landed:?}, old read: {late:?}"
    );
    assert_eq!(landed.host_metadata.unwrap().message_id.0, "branch-user");
    intake(&f, &opened, &[entry]).await;
    assert_eq!(
        runs_of(&f, &handed.key, &["branch-user"]),
        [Some(handed.run)]
    );
    assert_eq!(given_to_pi(&f, 2).await.len(), 2);
}

#[tokio::test]
async fn adoption_reads_only_the_journal_tail_after_the_stored_entry() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "tail only").await;
    let old = std::fs::read_to_string(file(&f)).unwrap();
    let mut lines = old.lines();
    let header = lines.next().unwrap();
    let anchor = lines.last().unwrap();
    // A deliberately unreadable, large prefix makes a full-path parse fail. The
    // stored anchor and its descendants remain readable without touching that prefix.
    std::fs::write(
        file(&f),
        format!("{header}\n{}\n{anchor}\n", "?".repeat(2 << 20)),
    )
    .unwrap();
    append(&f, "tail-user", "old-reply", "tail only");
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    assert_eq!(
        receipt(&f, &handed).host_metadata.unwrap().message_id.0,
        "tail-user"
    );
}

#[tokio::test]
async fn an_adopted_state_read_does_not_lock_the_runners_session() {
    let mut f = fixture();
    let handed = handed_after_history(&f, "answer before intake").await;
    append(&f, "unlocked-user", "old-reply", "answer before intake");
    let body = replace_endpoint(&mut f, &handed.key);
    f.pi.state.lock().unwrap().hold = Some("get_state");
    let before = f.pi.commands.lock().unwrap().len();
    let endpoint = f.endpoint.clone();
    let opening = tokio::spawn(async move {
        endpoint
            .exchange(&endpoint.boot, shim_v4::PI_OPEN, body)
            .await
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !f.pi.commands.lock().unwrap()[before..]
        .iter()
        .any(|command| command["type"] == "get_state")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "adoption never asked Pi for state"
        );
        tokio::task::yield_now().await;
    }
    let responsive = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        call_as(
            &f.endpoint.runner,
            &handed.core,
            "run.status",
            json!({"run_id":handed.run}),
        ),
    )
    .await;
    f.pi.release_held().await;
    let (status, answer) = opening.await.unwrap();
    assert!(
        responsive.is_ok(),
        "adoption held the runner session lock while reading Pi"
    );
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(matches!(
        receipt(&f, &handed).state,
        ReceiptState::Landed { .. }
    ));
}

#[tokio::test]
async fn a_surviving_first_prompt_without_a_cursor_lands_through_intake() {
    let mut f = fixture();
    let handed = handed_send(&f).await;
    let key = f.endpoint.runner.session(&handed.key).unwrap().unwrap().key;
    let handing = f.endpoint.host.attached.lock().unwrap()[&key]
        .handing
        .clone();
    let answered = handing.turn(None, "").await;
    drop(answered);
    let entry = append(&f, "first-user", "", "hello");
    let mut entry = entry;
    entry["parentId"] = Value::Null;
    let header = std::fs::read_to_string(file(&f))
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .to_owned();
    std::fs::write(file(&f), format!("{header}\n{entry}\n")).unwrap();
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the open must not wait for a cursor: {opened}"
    );
    assert_eq!(
        receipt(&f, &handed).state,
        ReceiptState::HandedToHost,
        "no cursor permits neither a whole-journal read nor an idle-empty settlement"
    );
    intake(&f, &opened, &[entry]).await;
    assert!(matches!(
        receipt(&f, &handed).state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(
        runs_of(&f, &handed.key, &["first-user"]),
        [Some(handed.run)]
    );
    assert_eq!(given_to_pi(&f, 1).await.len(), 1);
}

#[tokio::test]
async fn a_surviving_first_prompt_waits_for_a_cursor_before_idle_empty_settlement() {
    let mut f = fixture();
    let handed = handed_send(&f).await;
    let key = f.endpoint.runner.session(&handed.key).unwrap().unwrap().key;
    let handing = f.endpoint.host.attached.lock().unwrap()[&key]
        .handing
        .clone();
    let answered = handing.turn(None, "").await;
    drop(answered);
    let (status, opened) = adopt(&mut f, &handed.key).await;
    assert_eq!(status, StatusCode::OK, "{opened}");
    assert_eq!(receipt(&f, &handed).state, ReceiptState::HandedToHost);
    let mut entry = pi_step(
        "first-indexed",
        1,
        "stop",
        json!([{"type":"text", "text":"not the missing prompt"}]),
    );
    entry["parentId"] = Value::Null;
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(file(&f))
        .unwrap();
    writeln!(journal, "{entry}").unwrap();
    drop(journal);
    intake(&f, &opened, &[entry]).await;
    assert_eq!(receipt(&f, &handed).state, ReceiptState::OutcomeUnknown);
    assert_eq!(given_to_pi(&f, 1).await.len(), 1);
}
