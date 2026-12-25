use super::{FailingChat, KEPT};
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::{Binding, RunRecord, SessionRecord};
use serde_json::{json, Value};
use subc_protocol::scope::{ScopeAttributes, ScopeKind};

/// Session `session` under a scope of its own that names `agent`.
fn binding(session: &str, kind: ScopeKind, agent: Option<&str>) -> Binding {
    let mut binding = owner();
    binding.identity.session = session.into();
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.scope_ref = format!("scope-{session}");
    stamp.kind = kind;
    stamp.owner_authorized = true;
    stamp.attributes = ScopeAttributes::new().with_agent_id(agent.map(str::to_owned));
    binding
}

struct Chat {
    reference: String,
    /// The run the chat's one send started. It stays active; the endings are copies of it.
    active: String,
}

impl Chat {
    async fn open(f: &Fixture, binding: &Binding) -> Self {
        let reference = binding.session_ref().unwrap();
        let sent = f
            .call(
                binding,
                "session.send",
                json!({"prompt": "hi", "send_id": "first"}),
            )
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        Self {
            reference,
            active: sent["run_id"].as_str().unwrap().to_owned(),
        }
    }

    async fn head(f: &Fixture) -> Self {
        Self::open(f, &binding("chat", ScopeKind::Head, Some("agent-a"))).await
    }

    /// Store a run of this chat that ended in `state` at `at`.
    fn end(&self, f: &Fixture, run_id: &str, state: &str, error: Value, at: u64) {
        f.runner
            .store
            .write(&self.reference, |tx| {
                let mut run: RunRecord = tx.run(&self.active)?.unwrap();
                run.calls.clear();
                run.run_id = run_id.into();
                run.state = state.into();
                run.error = Some(error).filter(|error| !error.is_null());
                run.ended_at = Some(at);
                tx.put_run_state(run_id, &run)
            })
            .unwrap();
    }

    fn fail(&self, f: &Fixture, run_id: &str, at: u64) {
        self.end(f, run_id, "error", failure("provider_error"), at);
    }

    fn change(&self, f: &Fixture, change: impl FnOnce(&mut SessionRecord)) {
        let mut session = f.runner.session(&self.reference).unwrap().unwrap();
        change(&mut session);
        f.runner
            .store
            .write(&self.reference, |tx| {
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
    }
}

fn failure(code: &str) -> Value {
    json!({"class": "provider", "message": "private words", "provider_code": code})
}

/// The failing chats now, which must be the same after a restart.
fn failing(f: &mut Fixture) -> Vec<FailingChat> {
    let live = f.runner.failing_chats();
    f.restart();
    assert_eq!(
        f.runner.failing_chats(),
        live,
        "a restart changed the answer"
    );
    live
}

fn runs(chat: &FailingChat) -> Vec<&str> {
    chat.newest
        .iter()
        .map(|turn| turn.run_id.as_str())
        .collect()
}

#[tokio::test]
async fn two_failed_turns_in_a_row_make_a_failing_chat_and_one_does_not() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "one", 10);
    assert_eq!(failing(&mut f), []);
    chat.end(
        &f,
        "two",
        "error",
        json!({"class": "handover_failed", "message": "private words",
            "provider_code": "provider_error", "cause": "attachment_unreadable"}),
        20,
    );
    let found = failing(&mut f);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].session_ref, chat.reference);
    assert_eq!(found[0].agent, "agent-a");
    assert_eq!(found[0].harness, "opencode2");
    assert_eq!((found[0].count, found[0].first_ended_at_ms), (2, 10));
    assert_eq!(runs(&found[0]), ["two", "one"]);
    let newest = &found[0].newest[0];
    assert_eq!(newest.ended_at_ms, 20);
    assert_eq!(newest.provider_code.as_deref(), Some("provider_error"));
    assert_eq!(newest.cause.as_deref(), Some("attachment_unreadable"));
    assert!(!newest.never_sent);
}

#[tokio::test]
async fn a_completed_turn_clears_the_row() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "one", 10);
    chat.end(&f, "good", "completed", Value::Null, 20);
    chat.fail(&f, "two", 30);
    assert_eq!(failing(&mut f), [], "one failure since the completed turn");
    chat.fail(&f, "three", 40);
    let found = failing(&mut f);
    assert_eq!((found[0].count, found[0].first_ended_at_ms), (2, 30));
    chat.end(&f, "good again", "completed", Value::Null, 50);
    assert_eq!(failing(&mut f), []);
}

#[tokio::test]
async fn a_stopped_turn_neither_counts_nor_clears() {
    for state in ["cancelled", "interrupted", "context_ceiling", "max_steps"] {
        let mut f = fixture();
        let chat = Chat::head(&f).await;
        chat.fail(&f, "one", 10);
        chat.end(&f, "stopped", state, Value::Null, 20);
        assert_eq!(failing(&mut f), [], "{state} counted");
        chat.fail(&f, "two", 30);
        let found = failing(&mut f);
        assert_eq!(found.len(), 1, "{state} cleared the row");
        assert_eq!(runs(&found[0]), ["two", "one"], "{state}");
    }
}

#[tokio::test]
async fn a_limit_of_the_persons_account_or_money_neither_counts_nor_clears() {
    for error in [
        failure("account_limit_exhausted"),
        failure("billing_exhausted"),
        failure("insufficient_quota"),
        failure("spend_limit_reached"),
        json!({"provider_code": "account_selection_final", "routing_code": "spend_limit_reached"}),
        json!({"provider_code": "provider_error", "status": 429,
            "provider_detail_code": "usage_limit_reached"}),
        json!({"provider_code": "account_selection_final", "limit_window": "credit"}),
    ] {
        let mut f = fixture();
        let chat = Chat::head(&f).await;
        chat.fail(&f, "one", 10);
        chat.end(&f, "limit", "error", error.clone(), 20);
        assert_eq!(failing(&mut f), [], "counted {error}");
        chat.fail(&f, "two", 30);
        let found = failing(&mut f);
        assert_eq!(found.len(), 1, "cleared by {error}");
        assert_eq!(runs(&found[0]), ["two", "one"], "{error}");
    }
    // Failures that waiting for the account or paying doesn't cure.
    for code in [
        "provider_error",
        "auth_required",
        "concurrency_full",
        "account_selection_refused",
        "account_selection_final",
    ] {
        let mut f = fixture();
        let chat = Chat::head(&f).await;
        chat.fail(&f, "one", 10);
        chat.end(&f, "two", "error", failure(code), 20);
        assert_eq!(failing(&mut f).len(), 1, "{code} didn't count");
    }
}

#[tokio::test]
async fn only_an_agents_own_chat_is_reported() {
    let mut f = fixture();
    for binding in [
        binding("worker", ScopeKind::Worker, Some("agent-a")),
        binding("nobodys", ScopeKind::Head, None),
        binding("pi-fork-1", ScopeKind::Head, Some("agent-a")),
        binding("cc-fork-1", ScopeKind::Head, Some("agent-a")),
    ] {
        let chat = Chat::open(&f, &binding).await;
        chat.fail(&f, "one", 10);
        chat.fail(&f, "two", 20);
        assert_eq!(failing(&mut f), [], "{}", binding.identity.session);
    }
}

#[tokio::test]
async fn a_chat_that_ended_or_was_erased_is_not_reported() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "one", 10);
    chat.fail(&f, "two", 20);
    assert_eq!(failing(&mut f).len(), 1);
    chat.change(&f, |session| session.ended_reason = Some("released".into()));
    assert_eq!(failing(&mut f), []);
    chat.change(&f, |session| session.ended_reason = None);
    assert_eq!(failing(&mut f).len(), 1);
    chat.change(&f, |session| session.expired_at = Some(30));
    assert_eq!(failing(&mut f), []);
    chat.change(&f, |session| session.expired_at = None);
    let mut session = f.runner.session(&chat.reference).unwrap().unwrap();
    f.runner
        .retire(&chat.reference, &mut session, f.runner.now())
        .unwrap();
    assert_eq!(failing(&mut f), []);
}

#[tokio::test]
async fn a_step_this_module_refused_is_told_from_a_providers_error() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    let codes = [
        ("compaction_unavailable", true),
        ("provider_error", false),
        ("catalog_withdrawn", true),
    ];
    for (n, (code, _)) in codes.iter().enumerate() {
        chat.end(&f, code, "error", failure(code), 10 + n as u64);
    }
    let found = failing(&mut f);
    let refused: Vec<_> = found[0]
        .newest
        .iter()
        .rev()
        .map(|turn| (turn.run_id.as_str(), turn.never_sent))
        .collect();
    assert_eq!(refused, codes);
}

#[tokio::test]
async fn a_long_row_keeps_its_count_and_start_through_a_restart_in_the_middle() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    for n in 0..4 {
        chat.fail(&f, &format!("run-{n}"), 10 + n);
    }
    assert_eq!(failing(&mut f)[0].count, 4);
    for n in 4..8 {
        chat.fail(&f, &format!("run-{n}"), 10 + n);
    }
    let found = failing(&mut f);
    assert_eq!((found[0].count, found[0].first_ended_at_ms), (8, 10));
    assert_eq!(found[0].newest.len(), KEPT);
    assert_eq!(
        runs(&found[0]),
        ["run-7", "run-6", "run-5", "run-4", "run-3"]
    );
}

/// The order is the endings' own times, also when they are written in another order.
#[tokio::test]
async fn an_ending_recorded_late_takes_its_own_place() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "first", 10);
    chat.fail(&f, "third", 30);
    chat.fail(&f, "fourth", 40);
    chat.end(&f, "second", "completed", Value::Null, 20);
    let found = failing(&mut f);
    assert_eq!((found[0].count, found[0].first_ended_at_ms), (2, 30));
    // In the same millisecond the later created run is the later ending.
    chat.end(&f, "same time", "completed", Value::Null, 40);
    assert_eq!(failing(&mut f), []);
}

/// Routing hears of a run's end with the host's own error, while the run is stored with the
/// account limit that explains it. The stored error decides.
#[tokio::test]
async fn a_stored_limit_decides_when_routing_hears_the_hosts_error() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "one", 10);
    f.runner
        .store
        .write(&chat.reference, |tx| {
            let mut run: RunRecord = tx.run(&chat.active)?.unwrap();
            run.calls.clear();
            run.run_id = "limit".into();
            run.state = "error".into();
            run.error = Some(failure("account_limit_exhausted"));
            run.ended_at = Some(20);
            tx.put_run_state("limit", &run)?;
            tx.end_for_routing("limit", failure("provider_error"));
            Ok(())
        })
        .unwrap();
    assert_eq!(failing(&mut f), []);
}

/// A write that changes how an already ended run ended, or whose chat it is, changes the
/// answer at once, not at the next start.
#[tokio::test]
async fn a_changed_ending_or_owner_is_read_again() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.fail(&f, "one", 10);
    chat.fail(&f, "two", 20);
    chat.end(&f, "one", "error", failure("billing_exhausted"), 10);
    assert_eq!(failing(&mut f), []);
    chat.fail(&f, "one", 10);
    assert_eq!(failing(&mut f).len(), 1);
    chat.change(&f, |session| session.launch.agent = Some("agent-b".into()));
    assert_eq!(failing(&mut f)[0].agent, "agent-b");
    chat.change(&f, |session| session.head_scope = false);
    assert_eq!(failing(&mut f), []);
}

/// A host can fill the open code strings with its own words. Those are left out.
#[tokio::test]
async fn words_in_place_of_a_code_are_left_out() {
    let mut f = fixture();
    let chat = Chat::head(&f).await;
    chat.end(
        &f,
        "one",
        "error",
        json!({"provider_code": "the person asked: why?", "cause": "x".repeat(65)}),
        10,
    );
    chat.end(&f, "two", "error", json!("a bare string"), 20);
    let found = failing(&mut f);
    for turn in &found[0].newest {
        assert_eq!((&turn.provider_code, &turn.cause), (&None, &None));
    }
}
