//! Pre-send spend checks for Claude Code main-thread requests.
use crate::{routing::Admission, runner::Runner};
use cortexkit_role_budget::SpendLimitReached;
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Hash the incoming request's `messages` array, before rendering or injecting anything.
/// Account selection and the spend check must use the same digest.
pub fn messages_digest(messages: &Value) -> String {
    let bytes = serde_json::to_vec(messages).expect("JSON messages serialize");
    format!("{:x}", Sha256::digest(bytes))
}

/// The main-thread routing answer and, if chosen, the admission behind it.
#[derive(Debug)]
pub struct MainAdmission {
    pub admission: Admission,
    pub admission_id: Option<String>,
}

/// The exact account whose lease the gateway would use to forward this request.
#[derive(Clone, Copy, Debug)]
pub struct Lease<'a> {
    pub credential_id: &'a str,
    pub account_id: &'a str,
}

/// Only `Allow` and `Proceed` permit forwarding a request that has a lease.
#[derive(Debug, PartialEq)]
pub enum Answer {
    Allow { step_token: Option<String> },
    Proceed { step_token: Option<String> },
    Pause { spend_limit: SpendLimitReached },
    Stop,
}

/// Check the request after lease selection, including on refusal with no lease. `run_id`
/// is the run captured before selection, not the live run looked up anew on refusal.
pub async fn spend_gate(
    runner: &Runner,
    session: &str,
    run_id: &str,
    messages_digest: &str,
    lease: Option<Lease<'_>>,
) -> Answer {
    runner
        .check_claude_spend(session, run_id, messages_digest, lease)
        .await
}
