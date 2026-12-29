use super::*;
use crate::claude_code::gateway::ReplyUsage;
use crate::runner::fork::{billed_by_rows, claude_code::is_fork_session};

fn fork() -> ForkRecord {
    serde_json::from_value(json!({
        "fork_id": "fork_1", "session_ref": "s", "principal": "caller", "head": "cc-head",
        "child": "cc-fork-1", "prepared_at_ms": 1, "active_at_ms": 1,
        "model": {"providerID": "anthropic", "id": "claude-haiku-5-5"},
    }))
    .unwrap()
}

fn sent(finish: ReplyFinish, usage: ReplyUsage) -> ForkSent {
    ForkSent {
        stopped: None,
        effort_applied: None,
        status: Some(200),
        reached: true,
        text: "Plainly.".into(),
        finish,
        blocks: Vec::new(),
        usage,
        model: "claude-haiku-5-5".into(),
        credential_id: "oauth:anthropic:one".into(),
        account_id: "acct-1".into(),
        paid_credits: false,
        sign_in: None,
        request_id: Some("req_1".into()),
        message_id: Some("msg_1".into()),
        outcome: crate::payer::report::names::COMPLETED,
    }
}

fn usage() -> ReplyUsage {
    ReplyUsage {
        input: Some(12),
        output: Some(7),
        cache_read: Some(900),
        cache_write: Some(30),
        cache_write_5m: Some(10),
        cache_write_1h: Some(20),
    }
}

/// A fork's request is billed as a `fork_answer` row of its own usage (no transcript row
/// stands for it) under the fork's own session,
/// with the login it went out on and the reply's counts for its model,
/// the cache writes split by lifetime as the reply split them. It states no charge basis.
#[test]
fn a_request_is_billed_under_the_forks_session_with_its_cache_writes_split() {
    let mut attempt = sent(ReplyFinish::EndTurn, usage());
    attempt.sign_in = cortexkit_role_routing::sign_in::AttemptSignIn::known(
        Some("anthropic".into()),
        Some("oauth".into()),
    );
    let row = payer_row(&fork(), "fork_run_1", &attempt);
    assert_eq!(row.sign_in, attempt.sign_in);
    assert_eq!(row.request_kind, "fork_answer");
    assert_eq!(row.harness, "claude-code");
    assert_eq!(row.session, "cc-fork-1");
    assert_eq!(row.attempt_id, "fork_run_1");
    assert_eq!(row.auth_selection, "oauth:anthropic:one");
    assert_eq!(row.account_ref.as_deref(), Some("acct-1"));
    assert_eq!(row.charge_basis, None);
    assert_eq!(row.outcome.as_deref(), Some("completed"));
    assert_eq!(row.provider_request_id.as_deref(), Some("req_1"));
    assert_eq!(row.provider_response_id.as_deref(), Some("msg_1"));
    assert_eq!(row.step_ref, None);
    let usage: Value = serde_json::from_str(row.usage_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        usage,
        json!({"usage_by_model": [{"model_used": "claude-haiku-5-5", "usage": {
            "input_tokens": 12, "cached_input_tokens": 900, "cache_write_tokens": 30,
            "output_tokens": 7}, "cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20}]})
    );
}

/// A reply that reported no counts is billed as one whose usage is unknown, as every
/// request without a transcript row is.
#[test]
fn a_request_without_counts_is_billed_as_failed_before_row() {
    let mut failed = sent(ReplyFinish::ModelError, ReplyUsage::default());
    failed.outcome = crate::payer::report::names::FAILED;
    let row = payer_row(&fork(), "fork_run_2", &failed);
    assert_eq!(row.request_kind, "failed_before_row");
    assert_eq!(row.usage_json.as_deref(), Some(r#"{"usage":{}}"#));
}

/// The reply's finish and text become the fork's answer, and its counts the answer's
/// usage; a failed reply answers no text, with what usage it reported.
#[test]
fn a_reply_is_the_forks_answer() {
    let called = sent_reply(&sent(ReplyFinish::ToolCall, usage()));
    assert_eq!(called.finish, ReplyFinish::ToolCall);
    assert_eq!(called.text, "Plainly.");
    assert_eq!(called.usage.input_tokens, Some(12));
    assert_eq!(called.usage.cached_input_tokens, Some(900));
    let failed = sent_reply(&sent(ReplyFinish::ModelError, ReplyUsage::default()));
    assert_eq!(failed.finish, ReplyFinish::ModelError);
    assert_eq!(failed.text, "");
    assert_eq!(failed.usage.steps, 0);
}

/// A Claude Code fork's session is told apart by its prefix, which keeps it out of the
/// billing roots file of OpenCode 2 sessions.
#[test]
fn a_claude_code_fork_session_is_known_by_its_prefix() {
    assert!(is_fork_session("cc-fork-0123"));
    assert!(billed_by_rows("cc-fork-0123"));
    assert!(billed_by_rows("pi-fork-0123"));
    assert!(!billed_by_rows("ses_fork0123"));
}
