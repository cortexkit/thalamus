use std::sync::Arc;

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
            row: Row {
                attempt_id: uuid::Uuid::new_v4().to_string(),
                harness: "antigravity".into(),
                session: session.session_ref.clone(),
                request_kind: kind.into(),
                step_ref: None,
                provider: "google".into(),
                model: run.model.clone(),
                charge_basis: None,
                auth_selection: account.credential_id.clone(),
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
            self.payer.answered(&self.row, times);
        }
        self.payer.record(self.row.clone());
    }
}
