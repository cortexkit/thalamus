//! A tool provider's notices, sent through the runner as sends from that provider (the
//! tool lane's [`crate::native_tools::NoticeTarget::Runner`]): a notice joins its session
//! only when the session's plan names the provider as a sender, it carries the `notice`
//! mark and the provider as its sender, and it starts a run on an idle session only when
//! it is one that may wake a session and the provider's grant lets it start runs.
use super::stand_in::{binding_as, fixture, owner, Fixture};
use super::*;
use crate::native_tools::{NoticeSender, NoticeTarget, ProviderNotice};

/// A finished background command's notice, as AFT's template words it.
const COMPLETED: &str = "<system-reminder>\n[BACKGROUND BASH COMPLETED]\n- task bgb-1 (exit 0)\n    ok\n</system-reminder>";
/// A watched line's notice.
const MATCHED: &str = "<system-reminder>\n[BG BASH NOTIFY]\n- task bgb-2 matched \"ready\" (offset 7):\n      > ready\n</system-reminder>";
/// A still-running command's notice.
const RUNNING: &str = "<system-reminder>\n[BACKGROUND BASH STILL RUNNING]\n- bgb-3 still running after 5m 0s: npm run dev\nUse bash_status({ taskId: \"...\" }) to inspect output or bash_kill({ taskId: \"...\" }) to terminate.\n</system-reminder>";

/// The send path the tool lane gives a provider's notices for the fixture's session.
fn notices(f: &Fixture) -> Arc<dyn NoticeSender> {
    let tools = crate::head_tools::HeadTools::new(
        f.runner.clone(),
        Arc::new(crate::bridge::shim_v4::Transport::default()),
        f.ledger.clone(),
        None,
    );
    match tools.notice_target(&owner().session_ref().unwrap()) {
        NoticeTarget::Runner(sender) => sender,
        NoticeTarget::Host(..) => panic!("the tool lane sends notices to the host"),
    }
}

fn notice(send_id: &str, text: &str, wakes: bool) -> ProviderNotice {
    ProviderNotice {
        send_id: send_id.into(),
        text: text.into(),
        wakes,
    }
}

/// The fixture's session after its first turn ended, with `senders` as its plan's
/// named senders.
async fn idle_session(f: &Fixture, senders: Value) -> String {
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first", "send_id": "a",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders = serde_json::from_value(senders).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.observe(&reference).await;
    assert!(!f.host.session(|s| s.busy), "the first turn still runs");
    reference
}

/// The session's sends from `sender`.
fn sends_from(f: &Fixture, reference: &str, sender: &str) -> Vec<Value> {
    let sends: Vec<Value> = f.runner.store.read(reference, |tx| tx.sends()).unwrap();
    sends
        .into_iter()
        .filter(|send| send["sender"] == sender)
        .collect()
}

/// The host's stored messages, each as its JSON text.
fn rows(f: &Fixture) -> Vec<String> {
    f.host
        .session(|s| s.rows.iter().map(Value::to_string).collect())
}

/// A waking notice (a finished command) wakes an idle session: it starts a run with the
/// notice's text, word for word, as its user message, and is kept as `aft`'s send with
/// the `notice` mark, served beside the message. The same notice sent again is the same
/// send. The runner wakes for any notice marked waking, whatever its kind.
#[tokio::test]
async fn a_waking_notice_starts_a_run_on_an_idle_session_as_the_providers_notice() {
    for (send_id, text) in [
        ("bash_completed:bgb-1", COMPLETED),
        ("bash_pattern_match:bgb-2/w2@7", MATCHED),
    ] {
        let f = fixture();
        let reference = idle_session(&f, json!([{"module": "aft", "idle_start": true}])).await;
        let sender = notices(&f);
        assert!(sender.send("aft", &notice(send_id, text, true)).await);
        f.handover_finished(&reference).await;
        assert!(f.host.session(|s| s.busy), "{send_id}: no run started");
        let sent = sends_from(&f, &reference, "aft");
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["send_id"], json!(["aft", send_id]).to_string());
        assert_eq!(sent[0]["marks"], json!({"notice": true}));
        assert_eq!(
            sent[0]["ordered"]["modes"],
            json!(["tool_result", "steer", "idle_start"])
        );
        assert!(
            rows(&f)
                .iter()
                .any(|row| row.contains(&serde_json::to_string(text).unwrap())),
            "{send_id}: the host holds no message with the notice's text: {:?}",
            rows(&f)
        );
        assert!(sender.send("aft", &notice(send_id, text, true)).await);
        assert_eq!(sends_from(&f, &reference, "aft").len(), 1, "sent twice");
        f.host.answer(&f.host.only(), "seen");
        f.observe(&reference).await;
        let page = f
            .call(
                &owner(),
                "session.read",
                json!({"from_ordinal": 1, "include_display_facts": true}),
            )
            .await
            .unwrap();
        let entry = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["message"]["text"] == text)
            .unwrap_or_else(|| panic!("{send_id}: no entry holds the notice: {page}"));
        assert_eq!(entry["sender"], "aft", "{entry}");
        assert_eq!(entry["notice"], true, "{entry}");
    }
}

/// A still-running command's notice is status only: on an idle session it starts no
/// run and waits, as a send listing only `tool_result` and `steer`, for the next one.
#[tokio::test]
async fn a_still_running_notice_starts_no_run() {
    let f = fixture();
    let reference = idle_session(&f, json!([{"module": "aft", "idle_start": true}])).await;
    let before = rows(&f);
    assert!(
        notices(&f)
            .send(
                "aft",
                &notice("bash_long_running:bgb-3@300000", RUNNING, false)
            )
            .await
    );
    assert!(!f.host.session(|s| s.busy), "a status notice started a run");
    assert_eq!(rows(&f), before);
    let sent = sends_from(&f, &reference, "aft");
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["ordered"]["modes"], json!(["tool_result", "steer"]));
    assert_eq!(sent[0]["marks"], json!({"notice": true}));
}

/// A provider whose grant doesn't let it start runs sends even a waking notice without
/// `idle_start`: it waits for the session's next run.
#[tokio::test]
async fn a_grant_without_idle_start_never_starts_a_run() {
    let f = fixture();
    let reference = idle_session(&f, json!([{"module": "aft"}])).await;
    assert!(
        notices(&f)
            .send("aft", &notice("bash_completed:bgb-1", COMPLETED, true))
            .await
    );
    assert!(!f.host.session(|s| s.busy), "the notice started a run");
    let sent = sends_from(&f, &reference, "aft");
    assert_eq!(sent[0]["ordered"]["modes"], json!(["tool_result", "steer"]));
}

/// A provider the session's plan doesn't name as a sender sends nothing: no send, no
/// event and no host message, and no raw push in its place. Its notice goes nowhere even
/// after waiting the whole time a notice waits for a plan naming its provider.
#[tokio::test(start_paused = true)]
async fn a_provider_the_plan_doesnt_name_sends_nothing() {
    let f = fixture();
    let reference = idle_session(&f, json!([{"module": "magic-context"}])).await;
    let written = |f: &Fixture| {
        let sends: Vec<Value> = f.runner.store.read(&reference, |tx| tx.sends()).unwrap();
        let events = f
            .runner
            .store
            .events_after(&reference, None, 100_000)
            .unwrap()
            .len();
        (sends, events, rows(f))
    };
    let before = written(&f);
    let sender = notices(&f);
    for _ in 0..2 {
        assert!(
            !sender
                .send("aft", &notice("bash_completed:bgb-1", COMPLETED, true))
                .await
        );
    }
    assert_eq!(written(&f), before);
    assert!(!f.host.session(|s| s.busy));
    // The send the notice would have been is refused to `aft` too.
    let refused = f
        .call(
            &binding_as("aft"),
            "session.send",
            json!({"prompt": COMPLETED, "send_id": "bash_completed:bgb-1",
                "delivery": ["tool_result", "steer"], "notice": true}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH, "{refused:?}");
}

/// A notice for a session that ended goes nowhere: it never starts a new session.
#[tokio::test]
async fn a_notice_for_an_ended_session_goes_nowhere() {
    let f = fixture();
    let reference = idle_session(&f, json!([{"module": "aft", "idle_start": true}])).await;
    f.runner.end_session_for_test(&reference);
    assert!(
        !notices(&f)
            .send("aft", &notice("bash_completed:bgb-1", COMPLETED, true))
            .await
    );
    assert!(sends_from(&f, &reference, "aft").is_empty());
    assert!(!f.host.session(|s| s.busy));
}
