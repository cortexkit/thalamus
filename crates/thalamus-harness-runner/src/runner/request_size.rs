//! How large a run's next model request is, as far as it can be told before the request goes
//! out. The router prices the run's first step by it, so a long chat isn't let through near a
//! spending limit as if it were a new one.

use super::{read::RunMeta, session_change::HOST_TOOLS, store, RunRecord, Runner, SessionRecord};
use crate::routing::PricedRequest;
use crate::sqlite_integer::read_u64;
use rusqlite::params;
use thalamus_harness::ledger::RunModel;

/// Bytes that count as one token where nobody has measured them.
const BYTES_PER_TOKEN: u64 = 4;
/// How many of the chat's newest runs are searched for a measured request.
const RUNS_SEARCHED: i64 = 8;

/// An estimate of one request, in tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RequestSize {
    /// All of it: system text, tools, history and the new message.
    pub tokens: u64,
    /// How many of them the provider still has in its cache. `None` when the runner can't tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached: Option<u64>,
}

impl RequestSize {
    /// Name the size of `run_id`'s next request in `question`, a question about an account for
    /// it. Only for a router with the group [`cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP`].
    pub(crate) fn name(self, question: &mut serde_json::Value, run_id: &str) {
        question["request_input_tokens"] = self.tokens.into();
        if let Some(cached) = self.cached {
            question["expected_cache_read_tokens"] = cached.into();
        }
        question["run_id"] = run_id.into();
    }

    /// The tokens that [`Self::name`] wrote into `question`.
    pub(crate) fn tokens_named_in(question: &serde_json::Value) -> Option<u64> {
        question["request_input_tokens"].as_u64()
    }
}

/// The newest request of a chat that a provider measured.
struct Measured {
    run: String,
    tokens: u64,
    model: Option<RunModel>,
}

fn tokens_of(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX) / BYTES_PER_TOKEN
}

/// The part of a send's record that tells its size. The message itself is gone by the time its
/// run makes a request.
#[derive(serde::Deserialize)]
struct Said {
    #[serde(default)]
    prompt_bytes: u64,
}

fn same_model(one: &RunModel, provider: &str, model: &str) -> bool {
    one.provider == provider && one.model == model
}

impl store::Tx<'_> {
    fn newest_measured_request(&self, lineage: &str) -> rusqlite::Result<Option<Measured>> {
        let runs = self
            .tx
            .prepare_cached(
                "SELECT run_id FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq DESC LIMIT ?2",
            )?
            .query_map(params![self.session_ref, RUNS_SEARCHED], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for run in runs {
            let prompt = self
                .run_facts(lineage, &run)?
                .and_then(|facts| facts.last_main_prompt);
            if let Some(tokens) = prompt.and_then(|prompt| prompt.tokens()) {
                let model = self.run_summary::<RunMeta>(&run)?.and_then(|run| run.model);
                return Ok(Some(Measured { run, tokens, model }));
            }
        }
        Ok(None)
    }

    /// The bytes of the messages that `run_id` holds beside `send_id`, which started it.
    fn joined_bytes(&self, run_id: &str, send_id: &str) -> rusqlite::Result<u64> {
        self.tx
            .prepare_cached(
                "SELECT COALESCE(SUM(json_extract(record,'$.prompt_bytes')),0)
                 FROM harness_runner_send
                 WHERE session_ref=?1 AND json_extract(record,'$.run_id')=?2 AND send_id<>?3",
            )?
            .query_row(params![self.session_ref, run_id, send_id], |row| {
                read_u64(row, 0)
            })
    }
}

impl Runner {
    /// The size of the next request that `run_id`, started by `send_id`, makes to `provider`'s
    /// `model`: what the provider measured for the chat's last request, plus the run's messages
    /// when that request didn't have them yet. In a chat without an answer it is the plan's text,
    /// its tools and those messages. `None` when the store can't tell.
    pub(super) fn request_size(
        &self,
        session_ref: &str,
        (run_id, send_id): (&str, &str),
        provider: &str,
        model: &str,
    ) -> Option<RequestSize> {
        let read = self.store.snapshot(session_ref, |tx| {
            let Some((lineage, _)) =
                tx.session_projection::<(String, serde::de::IgnoredAny)>(&[
                    "$.lineage",
                    "$.harness",
                ])?
            else {
                return Ok(None);
            };
            let said = tx.send::<Said>(send_id)?;
            let said = said.map_or(0, |send| send.prompt_bytes);
            let said = (said + tx.joined_bytes(run_id, send_id)?) / BYTES_PER_TOKEN;
            if let Some(measured) = tx.newest_measured_request(&lineage)? {
                return Ok(Some((said, Some(measured), 0)));
            }
            let surface = tx.session::<SessionRecord>()?.map_or(0, |session| {
                let tools = session.frozen.get(HOST_TOOLS);
                let tools = tools.filter(|_| !session.launch.no_tools);
                let offered = tools
                    .and_then(|tools| tools.as_array())
                    .into_iter()
                    .flatten();
                let tools: usize = offered
                    .map(|tool| crate::neutral::session::offered(tool).to_string().len())
                    .sum();
                let system = session.launch.bootstrap.system.as_ref();
                tokens_of(system.map_or(0, String::len) + tools)
            });
            Ok(Some((said, None, surface)))
        });
        let (said, measured, surface) = match read {
            Ok(read) => read?,
            Err(error) => {
                tracing::warn!(target: "routing", session_ref, %error,
                    "the size of a run's first request can't be read");
                return None;
            }
        };
        let Some(measured) = measured else {
            return Some(RequestSize {
                tokens: surface.saturating_add(said).max(1),
                cached: Some(0),
            });
        };
        let kept = measured
            .model
            .as_ref()
            .is_some_and(|last| same_model(last, provider, model))
            .then(|| self.cache_alive(session_ref, provider, model));
        let said = if measured.run == run_id { 0 } else { said };
        Some(RequestSize {
            tokens: measured.tokens.saturating_add(said).max(1),
            // Another model reads nothing of this chat from a cache.
            cached: match kept {
                None | Some(Some(false)) => Some(0),
                Some(Some(true)) => Some(measured.tokens),
                Some(None) => None,
            },
        })
    }

    /// The tokens that `run`'s first request gained since routing `priced` it, when messages
    /// that came afterwards more than doubled it. The hold wasn't meant for such a request, so
    /// the budget owner is asked about it as about a later step.
    pub(super) fn first_request_outgrew(
        &self,
        session_ref: &str,
        run: &RunRecord,
        priced: PricedRequest,
    ) -> Option<u64> {
        let model = run.model.as_ref()?;
        let of = (run.run_id.as_str(), run.send_id.as_str());
        let size = self.request_size(session_ref, of, &model.provider, &model.model)?;
        let added = size.tokens.saturating_sub(priced.tokens);
        (added > priced.tokens).then_some(added)
    }

    /// Whether the provider still has the chat's last request to `model` in its cache. `None`
    /// when nothing said how long it keeps it.
    fn cache_alive(&self, session_ref: &str, provider: &str, model: &str) -> Option<bool> {
        let touch = self.cache_facts(session_ref)?.touch?;
        if !same_model(touch.model.as_ref()?, provider, model) {
            return None;
        }
        Some(self.now() <= touch.expires_at()?)
    }
}

#[cfg(test)]
mod tests;
