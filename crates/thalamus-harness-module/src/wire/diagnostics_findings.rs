//! `diagnostics.findings`: what is wrong in this module now, for a flow that asks every few
//! minutes and wakes its owner. The contract is the fleet's `diagnostics-findings-v1`.
//!
//! An answer reads memory only: the chats that keep failing are kept by the store
//! (`runner::store::failing_turns`), and the module's health is the report `health.check`
//! answers with. Another agent's flow may read it, so a turn is named by ids, times and
//! codes, never by a message or an error's text.
#[cfg(test)]
mod tests;

use crate::{
    health::Health,
    runner::{store::failing_turns::FailingChat, Runner},
};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    session::{HealthReport, HealthStatus},
    Principal,
};

pub(super) const OPERATION: &str = "diagnostics.findings";
/// Six hours.
const DEFAULT_WINDOW_MS: u64 = 21_600_000;
/// Seven days.
const MAX_WINDOW_MS: u64 = 604_800_000;
/// The whole response body stays below this.
const MAX_BODY_BYTES: usize = 64 * 1024;
/// How many characters of the health report's reason a finding carries.
const MAX_DETAIL_CHARS: usize = 400;

type Refusal = (&'static str, String);

pub(super) fn is_request(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: Option<std::borrow::Cow<'a, str>>,
    }
    serde_json::from_slice::<Method<'_>>(body)
        .is_ok_and(|body| body.method.as_deref() == Some(OPERATION))
}

/// Admit an agent's own head route and a running flow's route, by what the daemon stamped on
/// the route. With `owner_authorized` the daemon says that the scope's owner may name flows, so
/// a flow's scope can belong to any module. A flow needs no agent, because a flow for everyone
/// has none, and whatever a flow starts carries the flow's name. A worker or a run of an agent
/// alone is neither.
pub(super) fn admit(
    principal: Option<&Principal>,
    stamp: Option<&ScopeStamp>,
) -> Result<(), Refusal> {
    let filled = |id: &Option<String>| id.as_ref().is_some_and(|id| !id.is_empty());
    let admitted = matches!(principal, Some(Principal::Reserved { .. }))
        && stamp.is_some_and(|stamp| {
            let who = &stamp.attributes;
            stamp.owner_authorized
                && match &who.flow_id {
                    Some(_) => filled(&who.flow_id),
                    None => {
                        crate::module_identity::is_prefrontal(&stamp.owner)
                            && stamp.kind == ScopeKind::Head
                            && filled(&who.agent_id)
                            && who.run_id.is_none()
                    }
                }
        });
    admitted.then_some(()).ok_or_else(|| {
        (
            "caller_forbidden",
            format!("{OPERATION} answers an agent's own route or a running flow's"),
        )
    })
}

/// The look-back the request names, or the default. A value out of range is refused.
pub(super) fn window_ms(body: &[u8]) -> Result<u64, Refusal> {
    #[derive(Default, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Params {
        window_ms: Option<u64>,
    }
    #[derive(serde::Deserialize)]
    struct Request {
        params: Option<Params>,
    }
    let invalid = |why: String| ("invalid_request", format!("{OPERATION}: {why}"));
    let request: Request =
        serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))?;
    let window_ms = request
        .params
        .unwrap_or_default()
        .window_ms
        .unwrap_or(DEFAULT_WINDOW_MS);
    if !(1..=MAX_WINDOW_MS).contains(&window_ms) {
        return Err(invalid(format!(
            "window_ms must be from 1 to {MAX_WINDOW_MS}"
        )));
    }
    Ok(window_ms)
}

/// The response body. A start that refused, or a store that didn't open, leaves no runner to
/// ask for chats. Its health says so and is answered alone; if health names nothing wrong,
/// the read fails with the runner's reason rather than answer that all is well.
pub(super) async fn answer(
    runner: Result<Arc<Runner>, String>,
    health: Arc<Health>,
    window_ms: u64,
) -> Result<Value, String> {
    let report = super::current_health(health)
        .await
        .map_err(|error| error.to_string())?;
    let (chats, now) = match runner {
        // The lock on the tally is held while a store write commits.
        Ok(runner) => tokio::task::spawn_blocking(move || (runner.failing_chats(), runner.now()))
            .await
            .map_err(|error| error.to_string())?,
        Err(why) if report.status == HealthStatus::Ok => return Err(why),
        Err(_) => (Vec::new(), crate::now().0),
    };
    Ok(body(&report, &chats, now, window_ms))
}

/// Findings in the order they are served: errors first, then the module's health, then the
/// chats with the most failed turns. Whole findings are kept in that order while the body
/// stays below [`MAX_BODY_BYTES`]; the rest are left out, as the contract's bounded reply
/// allows.
fn body(report: &HealthReport, chats: &[FailingChat], now: u64, window_ms: u64) -> Value {
    let mut chats: Vec<_> = chats
        .iter()
        .filter(|chat| chat.newest[0].ended_at_ms >= now.saturating_sub(window_ms))
        .collect();
    chats.sort_by(|a, b| {
        (b.newest[0].never_sent.cmp(&a.newest[0].never_sent))
            .then(b.count.cmp(&a.count))
            .then(a.session_ref.cmp(&b.session_ref))
    });
    let errors = chats.partition_point(|chat| chat.newest[0].never_sent);
    let mut findings: Vec<Value> = chats.into_iter().map(turns_failing).collect();
    if report.status != HealthStatus::Ok {
        findings.insert(errors, health_degraded(report, now));
    }
    let mut reply =
        json!({"result": {"findings": [], "generated_at_ms": now, "window_ms": window_ms}});
    let mut bytes = reply.to_string().len();
    let mut kept = Vec::new();
    for finding in findings {
        // One byte for the comma between two findings.
        bytes += finding.to_string().len() + 1;
        if bytes >= MAX_BODY_BYTES {
            break;
        }
        kept.push(finding);
    }
    reply["result"]["findings"] = json!(kept);
    reply
}

fn turns_failing(chat: &FailingChat) -> Value {
    let newest = &chat.newest[0];
    let code = newest.provider_code.as_deref().unwrap_or("unknown");
    let samples: Vec<Value> = chat
        .newest
        .iter()
        .map(|turn| {
            json!({"run_id": turn.run_id, "ended_at_ms": turn.ended_at_ms,
                "provider_code": turn.provider_code, "cause": turn.cause})
        })
        .collect();
    json!({
        "check": "turns_failing",
        "key": chat.session_ref,
        "severity": if newest.never_sent { "error" } else { "warn" },
        "count": chat.count,
        "first_seen_ms": chat.first_ended_at_ms,
        "last_seen_ms": newest.ended_at_ms,
        "summary": format!(
            "The chat of agent {} on {} has had {} failed turns in a row since {}, the newest with {code}.",
            chat.agent, chat.harness, chat.count, utc(chat.first_ended_at_ms)),
        "samples": samples,
        "hint": format!("Search the thalamus-harness log for the session reference {}.", chat.session_ref),
    })
}

fn health_degraded(report: &HealthReport, now: u64) -> Value {
    let detail: Option<String> = report
        .detail
        .as_ref()
        .map(|detail| detail.chars().take(MAX_DETAIL_CHARS).collect());
    json!({
        "check": "health_degraded",
        "key": "health_degraded",
        "severity": "warn",
        "count": 1,
        "first_seen_ms": now,
        "last_seen_ms": now,
        "summary": match &report.summary {
            Some(why) => format!("Third-Party Harnesses reports its own health as degraded: {why}."),
            None => "Third-Party Harnesses reports its own health as degraded.".to_owned(),
        },
        "samples": [{"detail": detail}],
        "hint": "Read this module's health report: the component that isn't ready has the reason.",
    })
}

/// `ms` as `2024-12-22 10:04:05 UTC`.
fn utc(ms: u64) -> String {
    match async_nats::datetime::from_nanos(i128::from(ms) * 1_000_000) {
        Ok(at) => format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC",
            at.year(),
            u8::from(at.month()),
            at.day(),
            at.hour(),
            at.minute(),
            at.second()
        ),
        Err(_) => format!("{ms} ms after the Unix epoch"),
    }
}
