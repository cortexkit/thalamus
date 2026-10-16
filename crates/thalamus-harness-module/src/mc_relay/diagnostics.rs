use super::Code;
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Mutex;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub(super) wire: Code,
    reason: &'static str,
    upstream_code: Option<String>,
}
impl From<Code> for Failure {
    fn from(code: Code) -> Self {
        Self::local(
            match code {
                Code::RelayUnavailable => "relay_unavailable",
                Code::SessionScopeMissing => "session_scope_missing",
                Code::Deadline => "request_deadline",
                Code::Aborted => "request_aborted",
            },
            code,
        )
    }
}

impl Failure {
    pub(crate) fn new(reason: &'static str) -> Self {
        Self::local(reason, Code::RelayUnavailable)
    }
    pub(super) fn local(reason: &'static str, wire: Code) -> Self {
        Self {
            wire,
            reason,
            upstream_code: None,
        }
    }
    pub(super) fn upstream(reason: &'static str, bytes: &[u8]) -> Self {
        let body: Value = serde_json::from_slice(bytes).unwrap_or(Value::Null);
        let code = body
            .get("code")
            .or_else(|| body.get("error").and_then(|e| e.get("code")));
        let upstream_code = code.map(|code| {
            code.as_str()
                .filter(|code| {
                    !code.is_empty()
                        && code.len() <= 96
                        && code
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                })
                .unwrap_or("invalid_upstream_code")
                .to_owned()
        });
        Self {
            upstream_code,
            ..Self::new(reason)
        }
    }
    fn warning(&self) -> Value {
        json!({"level":"warn", "reason":self.reason, "code":self.upstream_code})
    }
}

#[derive(Clone, Default, Serialize)]
struct Snapshot {
    failure_count: u64,
    last_failure: Option<LastFailure>,
}
#[derive(Clone, Serialize)]
struct LastFailure {
    reason: &'static str,
    upstream_code: Option<String>,
    timestamp_ms: u64,
}

pub struct Diagnostics {
    state: Mutex<Snapshot>,
    warning: Box<dyn Fn(Value) + Send + Sync>,
}
impl Default for Diagnostics {
    fn default() -> Self {
        Self {
            state: Mutex::new(Snapshot::default()),
            // `eprintln!` writes to stderr like a direct write, but the test harness
            // captures it per test, so a record never splits a test's status line.
            warning: Box::new(|record| eprintln!("{record}")),
        }
    }
}
impl Diagnostics {
    pub(crate) fn record(&self, failure: Failure) -> Code {
        let timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.failure_count = state.failure_count.saturating_add(1);
        state.last_failure = Some(LastFailure {
            reason: failure.reason,
            upstream_code: failure.upstream_code.clone(),
            timestamp_ms,
        });
        drop(state);
        // One request boundary records the failure; lower transport layers carry only typed causes.
        (self.warning)(failure.warning());
        failure.wire
    }
    pub fn snapshot(&self) -> Value {
        serde_json::to_value(self.state.lock().unwrap_or_else(|p| p.into_inner()).clone())
            .expect("relay diagnostics")
    }
    #[cfg(test)]
    pub(super) fn with_warning(warning: impl Fn(Value) + Send + Sync + 'static) -> Self {
        Self {
            warning: Box::new(warning),
            ..Self::default()
        }
    }
}
