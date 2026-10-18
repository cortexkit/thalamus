//! Hand-encoded management requests: routing keeps its Rust wire types private.
//! The complete serialized envelopes are pinned in the module's wire-vector tests.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use thalamus_core::upstream_credential::{
    AccountBinding, AccountCandidate, AttemptClassification, AttemptReport, ReportKind,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub id: String,
    pub generation: u64,
}

pub struct Admission<'a> {
    pub conversation_key: &'a str,
    pub model: &'a str,
    pub admission_id: &'a str,
    pub mode: &'a str,
    pub expected_pin: Option<&'a Pin>,
    pub initial_input_bytes: u64,
    pub view: &'a str,
    pub candidates: &'a [AccountCandidate],
}
pub fn account_for(request: Admission<'_>) -> Vec<u8> {
    let accounts: Vec<Value> = request
        .candidates
        .iter()
        .map(|row| json!({"account_id":row.account_id,"credential_id":row.credential_id}))
        .collect();
    let mut params = json!({
        "provider":"anthropic", "model":request.model, "affinity_model":request.model,
        "conversation_key":request.conversation_key, "caller":{"runner":"thalamus","harness":"claude-code"},
        "admission_id":request.admission_id, "mode":request.mode,
        "initial_input_bytes":request.initial_input_bytes, "initial_input_estimated":true,
        "candidates":{"view_digest":request.view,"accounts":accounts}
    });
    if let Some(pin) = request.expected_pin {
        params["expected_pin"] = json!(pin);
    }
    serde_json::to_vec(&json!({"method":"route.account_for","params":params}))
        .expect("management envelope serializes")
}
pub fn account_observe(
    report: &AttemptReport,
    headers: &BTreeMap<String, String>,
    upstream: bool,
) -> Vec<u8> {
    let kind = match report.kind {
        ReportKind::AdmissionStarted => "admission_started",
        ReportKind::Attempt => "attempt",
        ReportKind::AccountLimitExhausted => "account_limit_exhausted",
        ReportKind::RunFinished => "run_finished",
    };
    let mut params = json!({"event_id":report.event_id,"caller":{"runner":"thalamus","harness":"claude-code"},"kind":kind,
        "admission_id":report.admission_id,"served_account_id":report.binding.account_id,"credential_id":report.binding.credential_id,"observed_at_ms":report.observed_at_ms});
    if upstream {
        params["upstream_origin"] = json!("upstream");
    }
    if !headers.is_empty() {
        params["headers"] = json!(headers);
    }
    if matches!(
        report.kind,
        ReportKind::AdmissionStarted | ReportKind::RunFinished
    ) {
        params["run_id"] = json!(report.admission_id);
    }
    if report.kind == ReportKind::RunFinished {
        params["terminal_reason"] = json!(match report.classification {
            AttemptClassification::Success => "success",
            AttemptClassification::AccountLimit { .. } => "account_limit_exhausted",
            AttemptClassification::AuthenticationFailure => "authentication_failure",
            AttemptClassification::TransportFailure => "transport_failure",
            _ => "failed",
        });
    }
    if let AttemptClassification::AccountLimit {
        reset_at_ms: Some(reset),
    } = report.classification
    {
        if report.kind == ReportKind::AccountLimitExhausted {
            params["resets_at_ms"] = json!(reset);
            if headers.iter().any(|(name, value)| {
                name.ends_with("-reset")
                    && value
                        .parse::<u64>()
                        .is_ok_and(|seconds| seconds.saturating_mul(1000) == reset)
            }) {
                params["resets_at_source"] = json!("header");
            }
        }
    }
    serde_json::to_vec(&json!({"method":"route.account_observe","params":params}))
        .expect("management envelope serializes")
}
pub fn selected(value: &Value, candidates: &[AccountCandidate]) -> Option<(AccountCandidate, Pin)> {
    let result = value.get("result")?;
    let account = result.get("account")?;
    let id = account.get("account_id")?.as_str()?;
    let credential = account.get("credential_id")?.as_str()?;
    let row = candidates
        .iter()
        .find(|c| c.account_id.as_deref() == Some(id) && c.credential_id == credential)?;
    if result.pointer("/admission/state")?.as_str()? != "reserved" {
        return None;
    }
    let pin = Pin {
        id: result.pointer("/pin/id")?.as_str()?.to_owned(),
        generation: result.pointer("/pin/generation")?.as_u64()?,
    };
    if pin.id.is_empty() {
        return None;
    }
    Some((row.clone(), pin))
}
pub fn binding(session: &str, row: &AccountCandidate, generation: u64) -> AccountBinding {
    AccountBinding {
        native_session_id: session.to_owned(),
        account_id: row.account_id.clone().unwrap_or_default(),
        credential_id: row.credential_id.clone(),
        auth_kind: row.auth_kind,
        generation,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexBinding {
    pub conversation_key: String,
    pub account_id: String,
    pub credential_id: String,
    pub generation: u64,
    pub admission_id: String,
}
pub struct CodexAdmission<'a> {
    pub conversation_key: &'a str,
    pub model: &'a str,
    pub admission_id: &'a str,
    pub mode: &'a str,
    pub expected_pin: Option<&'a Pin>,
    pub initial_input_bytes: u64,
    pub view: &'a str,
    pub candidates: &'a [thalamus_core::upstream_credential::CodexCandidate],
}
pub fn codex_account_for(request: CodexAdmission<'_>) -> Vec<u8> {
    let accounts: Vec<_> = request
        .candidates
        .iter()
        .map(|row| json!({"account_id":row.account_id,"credential_id":row.credential_id}))
        .collect();
    let mut params = json!({
        "provider":"openai", "model":request.model, "affinity_model":request.model,
        "conversation_key":request.conversation_key,"caller":{"runner":"thalamus","harness":"codex"},
        "admission_id":request.admission_id,"mode":request.mode,
        "initial_input_bytes":request.initial_input_bytes,"initial_input_estimated":true,
        "candidates":{"view_digest":request.view,"accounts":accounts}
    });
    if let Some(pin) = request.expected_pin {
        params["expected_pin"] = json!(pin);
    }
    serde_json::to_vec(&json!({"method":"route.account_for","params":params}))
        .expect("management envelope serializes")
}
pub fn codex_account_observe(
    binding: &CodexBinding,
    event_id: &str,
    now: u64,
    kind: &str,
    quota: &BTreeMap<String, String>,
    classification: cortexkit_chatgpt_policy::Classification,
) -> Vec<u8> {
    use cortexkit_chatgpt_policy::Classification as C;
    let mut params = json!({"event_id":event_id,"caller":{"runner":"thalamus","harness":"codex"},"kind":kind,
        "admission_id":binding.admission_id,"served_account_id":binding.account_id,"credential_id":binding.credential_id,"observed_at_ms":now});
    if kind == "admission_started" || kind == "run_finished" {
        params["run_id"] = json!(binding.admission_id);
    }
    if kind != "admission_started" {
        params["upstream_origin"] = json!("upstream");
    }
    if !quota.is_empty() {
        params["headers"] = json!(quota);
    }
    if let C::AccountLimitExhausted {
        resets_at_ms: Some(reset),
        resets_at_source,
    } = classification
    {
        params["resets_at_ms"] = json!(reset);
        if let Some(source) = resets_at_source {
            params["resets_at_source"] = json!(source.as_str());
        }
    }
    if kind == "run_finished" {
        params["terminal_reason"] = json!(match classification {
            C::AccountLimitExhausted { .. } | C::UsageNotIncluded => "account_limit_exhausted",
            C::AuthFailure => "authentication_failure",
            C::Other => "success",
            _ => "failed",
        });
    }
    serde_json::to_vec(&json!({"method":"route.account_observe","params":params}))
        .expect("management envelope serializes")
}
