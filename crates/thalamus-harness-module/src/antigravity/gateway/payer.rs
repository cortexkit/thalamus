use std::sync::Arc;

use cortexkit_role_llm_runner::finish::{normalize, Finish};
use hyper::HeaderMap;
use serde_json::{json, Map, Value};
use thalamus_harness_runner::payer::report::{kinds, names, Row, NO_COUNTS};

use super::{services::AttemptTimes, Account, PayerSink, RequestClass, Session};

pub(super) struct Attempt {
    payer: Arc<dyn PayerSink>,
    row: Row,
    usage: Map<String, Value>,
    not_sent: bool,
    planner: bool,
    started_at_ms: u64,
    finished_at_ms: Option<u64>,
    /// Google's reason for the end of the answer, as it names it.
    finish_reason: Option<String>,
    /// The answer made a tool call.
    called: bool,
}

/// Google's `reason` for the end of an answer in the AI SDK's words, which the runner reads a
/// step's finish in. Google says `STOP` whether or not the answer `called` a tool.
pub(super) fn finish_word(reason: Option<&str>, called: bool) -> Option<&'static str> {
    let finish = normalize("google.code_assist", reason, called).ok()??;
    Some(match finish {
        Finish::Stop => "stop",
        Finish::Length => "length",
        Finish::ContentFilter => "content-filter",
        Finish::ToolCalls => "tool-calls",
        Finish::Error => "error",
        _ => "other",
    })
}

impl Attempt {
    pub(super) fn new(
        payer: Arc<dyn PayerSink>,
        session: &Session,
        account: &Account,
        class: RequestClass,
        admission_id: Option<String>,
    ) -> Self {
        let run = &session.run;
        let kind = match class {
            RequestClass::Planner => kinds::MAIN,
            RequestClass::Title => kinds::TITLE,
            RequestClass::Checkpoint => kinds::COMPACTION_HOOK,
        };
        Self {
            payer,
            usage: Map::new(),
            not_sent: false,
            planner: class == RequestClass::Planner,
            started_at_ms: crate::now().0,
            finished_at_ms: None,
            finish_reason: None,
            called: false,
            row: Row {
                attempt_id: uuid::Uuid::new_v4().to_string(),
                paid_credits: account.paid_credits,
                harness: "antigravity".into(),
                session: session.session_ref.clone(),
                request_kind: kind.into(),
                step_ref: None,
                provider: "google".into(),
                model: run.model.clone(),
                charge_basis: None,
                auth_selection: account.credential_id.clone(),
                sign_in: None,
                account_ref: Some(account.account_id.clone()),
                admission_id: admission_id.or_else(|| run.spend_admission_id.clone()),
                run_id: Some(run.run_id.clone()),
                turn_id: Some(run.turn_id.clone()),
                outcome: Some(names::FAILED.into()),
                provider_request_id: None,
                provider_response_id: None,
                usage_json: Some(NO_COUNTS.into()),
            },
        }
    }

    pub(super) fn not_sent(mut self) {
        self.not_sent = true;
    }

    pub(super) fn accept(&mut self, headers: &HeaderMap) {
        self.row.outcome = Some(names::CUT.into());
        self.row.provider_request_id = headers
            .get("request-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
    }

    pub(super) fn observe(&mut self, value: &Value, finish: bool) {
        if let Some(id) = value["responseId"].as_str() {
            self.row.provider_response_id = Some(id.to_owned());
        }
        // These are cumulative snapshots, not deltas. A later event may omit a count
        // that appeared earlier, so replace only the counts present on that event.
        for (from, to) in [
            ("promptTokenCount", "input_tokens"),
            ("candidatesTokenCount", "output_tokens"),
            ("cachedContentTokenCount", "cached_input_tokens"),
            ("thoughtsTokenCount", "reasoning_tokens"),
        ] {
            if let Some(count) = value["usageMetadata"][from].as_u64() {
                self.usage.insert(to.into(), count.into());
            }
        }
        for candidate in value["candidates"].as_array().into_iter().flatten() {
            if let Some(reason) = candidate["finishReason"].as_str() {
                self.finish_reason = Some(reason.to_owned());
            }
            self.called |= candidate["content"]["parts"]
                .as_array()
                .is_some_and(|parts| parts.iter().any(|part| part["functionCall"].is_object()));
        }
        if finish {
            self.row.outcome = Some(names::COMPLETED.into());
            self.finished_at_ms = Some(crate::now().0);
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if self.not_sent {
            return;
        }
        // Prompt totals include cache reads. Billing reports uncached input and cache
        // reads separately so the same tokens are not charged twice.
        if let Some(total) = self
            .usage
            .remove("input_tokens")
            .and_then(|value| value.as_u64())
        {
            let cached = self
                .usage
                .get("cached_input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if let Some(uncached) = total.checked_sub(cached) {
                self.usage.insert("input_tokens".into(), uncached.into());
            }
        }
        if !self.usage.is_empty() {
            let mut usage = json!({"usage": std::mem::take(&mut self.usage)});
            // The upstream reports thoughts separately from candidate output tokens.
            if usage["usage"].get("reasoning_tokens").is_some() {
                usage["reasoning_included_in_output"] = false.into();
            }
            self.row.usage_json = Some(usage.to_string());
        }
        if let Some(observed_at_ms) = self.finished_at_ms.filter(|_| self.planner) {
            let times = AttemptTimes {
                started_at_ms: self.started_at_ms,
                observed_at_ms,
            };
            let finish = finish_word(self.finish_reason.as_deref(), self.called);
            self.payer.answered(&self.row, times, finish);
        }
        self.payer.record(self.row.clone());
    }
}

#[cfg(test)]
#[test]
fn a_finish_says_why_the_answer_ended_and_whether_it_called_a_tool() {
    for (reason, called, word) in [
        (Some("STOP"), false, Some("stop")),
        (Some("STOP"), true, Some("tool-calls")),
        (Some("MAX_TOKENS"), false, Some("length")),
        (Some("MAX_TOKENS"), true, Some("length")),
        (Some("SAFETY"), false, Some("content-filter")),
        (Some("MALFORMED_FUNCTION_CALL"), false, Some("error")),
        (Some("SOMETHING_NEW"), false, Some("other")),
        (None, true, None),
    ] {
        assert_eq!(finish_word(reason, called), word, "{reason:?} {called}");
    }
}
