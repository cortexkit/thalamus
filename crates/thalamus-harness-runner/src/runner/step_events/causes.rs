//! Recorded request-time rewrite facts take precedence over the unasked-step fallback.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use cortexkit_role_llm_runner::step_events::StepFinished;
use serde_json::Value;

use super::super::store::entries;
use super::super::{Runner, SessionRecord};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Facts {
    pub account_ref: Option<String>,
    pub view_version: Option<u64>,
    pub tools_digest: Option<String>,
    pub system_digest: Option<String>,
    pub signed_floor: Option<String>,
}

impl Facts {
    pub(super) fn apply(self, hint: &mut StepFinished) {
        hint.account_ref = self.account_ref;
        hint.view_version = self.view_version;
        hint.tools_digest = self.tools_digest;
        hint.system_digest = self.system_digest;
        hint.signed_floor = self.signed_floor;
    }
}

struct Request {
    run: String,
    lineage: String,
    after: Option<u64>,
    facts: Facts,
}

/// As with compaction's rendered steps, keep only the latest eight requests per session.
/// A snapshot can explain later steps in the same run and history line, never another run.
#[derive(Default)]
pub struct Requests(Mutex<HashMap<String, VecDeque<Request>>>);

impl Requests {
    pub(crate) fn record(
        &self,
        session: &str,
        run: &str,
        lineage: &str,
        after: Option<u64>,
        facts: Facts,
    ) {
        let mut sessions = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let requests = sessions.entry(session.to_owned()).or_default();
        if requests
            .back()
            .is_some_and(|last| last.run == run && last.lineage == lineage && last.after == after)
        {
            requests.pop_back();
        }
        requests.push_back(Request {
            run: run.to_owned(),
            lineage: lineage.to_owned(),
            after,
            facts,
        });
        while requests.len() > crate::neutral::session::prompt_view::KEPT {
            requests.pop_front();
        }
    }

    pub fn of(&self, session: &str, run: &str, lineage: &str, ordinal: u64) -> Option<Facts> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .and_then(|requests| {
                requests.iter().rev().find(|request| {
                    request.run == run
                        && request.lineage == lineage
                        && request.after.is_none_or(|after| after < ordinal)
                })
            })
            .map(|request| request.facts.clone())
    }

    pub fn forget(&self, session: &str) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session);
    }
}

/// Hash the ordered definitions the plugins install, not registration metadata or
/// the signed-floor tool-set identity (which deliberately ignores order). Selecting
/// the definition members excludes cache markers without stripping schema properties.
pub fn digests(system: &str, tools: &Value) -> (String, String) {
    let definitions: Vec<Value> = tools
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| {
            serde_json::json!({
                "name": tool["name"],
                "description": tool["description"],
                "input_schema": tool["input_schema"],
            })
        })
        .collect();
    (
        super::super::store::transcript::digest(&Value::Array(definitions)),
        cortexkit_role_llm_runner::content_digest::sha256_hex(system.as_bytes()),
    )
}

impl Runner {
    /// Record facts at the boundary that knows a request as sent. `after` is the newest
    /// transcript ordinal before the request, or `None` for an empty history line.
    pub(crate) fn record_step_causes(
        &self,
        reference: &str,
        run: &str,
        lineage: &str,
        after: Option<u64>,
        facts: super::super::StepCauseFacts,
    ) {
        self.store
            .step_causes
            .record(reference, run, lineage, after, facts);
    }

    pub fn remember_step_causes(
        &self,
        reference: &str,
        session: &SessionRecord,
        surface: Option<(&str, &Value)>,
        view: Option<u64>,
        floor: Option<String>,
    ) {
        // Only Claude Code's gateway sees every request as sent. Its request facts
        // must be recorded there ([`Self::remember_sent_request`]), never inferred from
        // this frozen-plan boundary: a step it plans may still be held, and requests it
        // never plans (one left as Claude Code wrote it) would go unrecorded.
        if session.harness == crate::runner::host::CLAUDE_CODE {
            return;
        }
        self.record_request_causes(reference, session, surface, view, |_| Ok(floor));
    }

    /// Record the cause facts of a request Claude Code's gateway is forwarding now,
    /// rendered under the plan surface `system` and `tools` and compaction view `view`.
    /// `None` means no view applies yet, recorded as view 0, as the other hosts record a
    /// session without one. The signed floor names the newest reply whose signed reasoning
    /// the gateway leaves out of requests, read as it forwards.
    pub fn remember_sent_request(
        &self,
        reference: &str,
        system: &str,
        tools: &Value,
        view: Option<u64>,
    ) {
        let Ok(Some(session)) = self.session(reference) else {
            self.store.step_causes.forget(reference);
            return;
        };
        self.record_request_causes(reference, &session, Some((system, tools)), view, |tx| {
            Ok(tx.signed_floor()?.map(|floor| floor.through_mid))
        });
    }

    fn record_request_causes(
        &self,
        reference: &str,
        session: &SessionRecord,
        surface: Option<(&str, &Value)>,
        view: Option<u64>,
        floor: impl FnOnce(&super::super::store::Tx<'_>) -> rusqlite::Result<Option<String>>,
    ) {
        // A run's first request can go out before the runner has seen its prompt land.
        let Some(run) = self.active_run_id(reference).or_else(|| {
            let run = self.admitted_run(reference).ok().flatten()?;
            Some(run.run_id)
        }) else {
            return;
        };
        let Ok((after, floor)) = self.store.snapshot(reference, |tx| {
            let after = match tx.entry_catalog(&session.lineage) {
                Ok(catalog) => catalog.last_mid.and_then(|_| catalog.end.checked_sub(1)),
                // A chat's first request can go out before its prompt is stored.
                Err(error) if entries::unknown_lineage(&error) => None,
                Err(error) => return Err(error),
            };
            Ok((after, floor(tx)?))
        }) else {
            self.store.step_causes.forget(reference);
            return;
        };
        let digests = surface.map(|(system, tools)| digests(system, tools));
        self.record_step_causes(
            reference,
            &run,
            &session.lineage,
            after,
            Facts {
                view_version: Some(view.unwrap_or(0)),
                tools_digest: digests.as_ref().map(|(tools, _)| tools.clone()),
                system_digest: digests.map(|(_, system)| system),
                signed_floor: floor,
                ..Facts::default()
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cause_digests_track_content_not_generation_cache_markers_or_tool_set_identity() {
        let tools = json!([
            {"name": "one", "description": "first", "input_schema": {"type": "object"}},
            {"name": "two", "description": "second", "input_schema": {"type": "object"}}
        ]);
        let before = digests("system\n", &tools);
        assert_eq!(
            before.1,
            cortexkit_role_llm_runner::content_digest::sha256_hex(b"system\n")
        );
        let mut marked = tools.clone();
        marked[0]["cache_control"] = json!({"type": "ephemeral"});
        marked[0]["provider"] = json!("registration-only");
        assert_eq!(digests("system\n", &marked), before);
        let reversed = json!([tools[1], tools[0]]);
        assert_ne!(digests("system\n", &reversed).0, before.0);
        assert_eq!(digests("system\n", &reversed).1, before.1);
        assert_ne!(digests("system", &tools).1, before.1);
        assert_eq!(digests("system", &tools).0, before.0);
        marked[0]["input_schema"]["properties"]["cache_control"] = json!({"type": "string"});
        assert_ne!(digests("system\n", &marked).0, before.0);
    }

    fn facts(view: u64) -> Facts {
        Facts {
            view_version: Some(view),
            signed_floor: Some(format!("floor-{view}")),
            ..Facts::default()
        }
    }

    #[test]
    fn cause_snapshots_use_the_requests_run_lineage_and_position_and_bound_memory() {
        let requests = Requests::default();
        requests.record("s", "r", "l", None, facts(0));
        requests.record("s", "r", "l", Some(4), facts(5));
        requests.record("s", "r", "l", Some(5), facts(6));
        assert_eq!(requests.of("s", "r", "l", 0), Some(facts(0)));
        assert_eq!(requests.of("s", "r", "l", 5), Some(facts(5)));
        assert_eq!(requests.of("s", "r", "l", 6), Some(facts(6)));
        assert_eq!(requests.of("s", "other", "l", 6), None);
        assert_eq!(requests.of("s", "r", "other", 6), None);
        requests.record("s", "r", "l", Some(5), facts(7));
        assert_eq!(
            requests.of("s", "r", "l", 6),
            Some(facts(7)),
            "a replanned request replaces its first render"
        );
        for after in 6..14 {
            requests.record("s", "r", "l", Some(after), facts(after));
        }
        assert_eq!(
            requests.of("s", "r", "l", 6),
            None,
            "rolled-out requests are unknown"
        );
        requests.forget("s");
        assert_eq!(requests.of("s", "r", "l", 20), None);
        assert_eq!(
            Requests::default().of("s", "r", "l", 20),
            None,
            "restart retains no snapshots"
        );
    }
}
