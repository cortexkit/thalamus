//! Neutral tool-call pages backed by the runner's ingested host records.
use super::*;
use cortexkit_role_llm_runner::tool_calls::{
    outcomes, RunToolCall, ToolCallsPage, ToolCallsRequest,
};

fn tool_parts(row: &super::read::Row) -> Vec<Value> {
    let value: Value = serde_json::from_str(row.raw.get()).unwrap_or(Value::Null);
    value["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "tool")
        .cloned()
        .collect()
}

/// The module a tool part's call went to: the session's native-tool registration
/// that serves the part's tool name. The module's native-tool lane routes every call
/// of a registered name to that registration's module (`NativeTools::execute`); a
/// name no registration serves is one of OpenCode's own tools, dispatched to no module.
fn dispatched_to(part: &Value, registrations: &[Registration]) -> Option<String> {
    let name = part["tool"].as_str()?;
    registrations
        .iter()
        .find(|r| r.names.iter().any(|n| n == name))
        .map(|r| r.module_id.clone())
}

/// Whether OpenCode handed the part's call to its tool. A `pending` part is still
/// being written by the model (its input may still change); `running`, `completed`
/// and `error` parts were dispatched, except a call blocked at the run's step limit,
/// which never reached its tool.
fn dispatched(part: &Value) -> bool {
    matches!(
        part["state"]["status"].as_str(),
        Some("running" | "completed" | "error")
    ) && !never_executed(part)
}

/// Whether the part carries the never-executed result the plugin gives a call it
/// blocked before execution because the run had reached its step limit
/// ([`super::run_params::NOT_EXECUTED`]). OpenCode stores a blocked call as an `error`
/// part whose error text is the plugin's refusal; the call never reached its tool.
fn never_executed(part: &Value) -> bool {
    part["state"]["status"] == "error"
        && part["state"]["error"]
            .as_str()
            .is_some_and(|e| e.contains(super::run_params::NOT_EXECUTED))
}

fn call(part: &Value, outcome: &str, ordinal: u64) -> RunToolCall {
    let mut call = RunToolCall::new(
        part["callID"].as_str().unwrap_or_default(),
        part["tool"].as_str().unwrap_or_default(),
        part["state"].get("input").cloned().unwrap_or(Value::Null),
        outcome,
        ordinal,
    );
    call.call_key = super::call_identity::key(part).map(str::to_owned);
    call
}

/// The calls of a finished row the runner has ingested, at transcript `ordinal`.
pub(super) fn calls(
    row: &super::read::Row,
    ordinal: u64,
    registrations: &[Registration],
) -> Vec<RunToolCall> {
    tool_parts(row)
        .iter()
        .enumerate()
        .map(|(position, part)| {
            let state = &part["state"];
            let (outcome, result) = match state["status"].as_str() {
                _ if never_executed(part) => (outcomes::NOT_EXECUTED, state.get("error")),
                Some("completed") => ("succeeded", state.get("output")),
                Some("error") => ("failed", state.get("error")),
                // OpenCode does not expose a durable dispatch intent. An unfinished
                // native call is unknown, not proof that a provider executed it.
                _ => ("pending", None),
            };
            let mut call = call(part, outcome, ordinal).with_position(position as u32);
            call.result_bytes =
                result.map(|v| serde_json::to_vec(v).expect("stored result is JSON").len() as u64);
            if result.is_some() {
                call.result_ordinal = Some(ordinal);
            }
            if dispatched(part) {
                call.dispatched_to = dispatched_to(part, registrations);
            }
            call
        })
        .collect()
}

/// The calls the host has dispatched from the assistant row it is still writing, which
/// becomes transcript `ordinal` once it finishes. The runner has not ingested that row,
/// so none of its results is in the runner's record yet: each call is `indeterminate`
/// with no stored result, even one whose result the host already holds, and turns
/// `succeeded` or `failed` once the finished row is ingested at the same place.
///
/// Only the leading dispatched parts are listed: a part the model is still writing
/// may change its arguments, and a listed call's place and arguments never change, so
/// nothing after it is listed until it is dispatched.
pub(super) fn unfinished_calls(
    row: &super::read::Row,
    ordinal: u64,
    registrations: &[Registration],
) -> Vec<RunToolCall> {
    tool_parts(row)
        .iter()
        .take_while(|part| dispatched(part))
        .enumerate()
        .map(|(position, part)| {
            let mut call =
                call(part, outcomes::INDETERMINATE, ordinal).with_position(position as u32);
            call.dispatched_to = dispatched_to(part, registrations);
            call
        })
        .collect()
}

impl Runner {
    pub(super) async fn tool_calls(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: ToolCallsRequest = decode_strict(params, &["run_id", "after", "limit"])?;
        request.check().map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        let mut _guard = Some(self.lock(&session_ref).await);
        self.observe_locked(&session_ref, &mut _guard).await;
        self.observed(&session_ref)?;
        let session = self.session(&session_ref)?.ok_or_else(|| {
            Refusal::new(errors::UNKNOWN_RUN, "the session has no such run", None)
        })?;
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(&session_ref, &session))
        {
            return Err(Refusal::expired(at));
        }
        let mut run: RunRecord = self
            .store
            .read(&session_ref, |tx| tx.run(&request.run_id))?
            .filter(|r: &RunRecord| r.lineage == session.lineage)
            .ok_or_else(|| {
                Refusal::new(errors::UNKNOWN_RUN, "the run is not in this lineage", None)
            })?;
        if run.calls_lineage_changed {
            return Err(Refusal::new(
                errors::HISTORY_CHANGED,
                "the stored tool-call positions cannot be mapped into the rewritten history",
                None,
            ));
        }
        let start = match &request.after {
            None => 0,
            Some(after) => *run
                .call_cursors
                .get(after)
                .ok_or_else(|| Refusal::invalid("after"))?,
        };
        let limit = request
            .limit
            .unwrap_or(super::read::DEFAULT_LIMIT)
            .min(super::read::MAX_LIMIT) as usize;
        // A call in a numbered message keeps no arguments in its record: they are rebuilt
        // from that message in the harness's store, under the same digest check as a read
        // of it, by the call's position among the message's tool calls, never by the
        // model's call id, which another step may reuse. If any such message is gone or
        // changed, the whole page is refused `served_bytes_changed`, naming the first one
        // in page order: never a partial page, never a call with missing arguments. A
        // record from an older build that has no part id gets it the same way.
        let places = self
            .store
            .snapshot(&session_ref, |tx| tx.call_places(&run.run_id))?;
        let page = start..(start + limit).min(run.calls.len());
        let wanted: Vec<&str> = page
            .clone()
            .filter(|&i| run.calls[i].args.is_null() || run.calls[i].call_key.is_none())
            .filter_map(|i| places.get(i).map(|(mid, _)| mid.as_str()))
            .collect();
        let messages = if wanted.is_empty() {
            std::collections::HashMap::new()
        } else {
            // The messages' index rows first, then their bodies from the harness, all in
            // one read made with no store connection held. A message the harness no
            // longer holds, or holds changed, rebuilds to nothing, refused below.
            let (found, read) = self.store.snapshot(&session_ref, |tx| {
                let mut found = tx.entry_indexes_by_mid(&session.lineage, &wanted)?;
                let read = tx.body_read(&mut found)?;
                Ok((found, read))
            })?;
            let mids: Vec<String> = found.iter().map(|entry| entry.mid.clone()).collect();
            let filled = store::entries::fill_each_later(found, read)
                .await
                .map_err(|error| Refusal::from(Box::new(error) as Error))?;
            let mut messages = std::collections::HashMap::new();
            for (mid, entry) in mids.into_iter().zip(filled) {
                let message = entry
                    .map(|entry| serde_json::from_str::<Value>(&entry.raw))
                    .transpose()
                    .map_err(|_| Refusal::transient("a stored message is not JSON"))?;
                messages.insert(mid, message);
            }
            messages
        };
        let codec = store::entry_codec::for_session(&session)
            .map_err(|_| Refusal::transient("the session's harness has no entry codec"))?;
        let mut picked = Vec::new();
        let mut bytes = 0;
        for (index, call) in page.map(|i| (i, &run.calls[i])) {
            let mut call = call.clone();
            if call.args.is_null() || call.call_key.is_none() {
                let held = places.get(index).and_then(|(mid, position)| {
                    messages
                        .get(mid)
                        .and_then(Option::as_ref)
                        .and_then(|message| codec.tool_call_at(message, *position as usize))
                });
                match held {
                    Some(held) => {
                        if call.args.is_null() {
                            call.args = held.input;
                        }
                        if call.call_key.is_none() {
                            call.call_key = held.call_key;
                        }
                    }
                    None if call.args.is_null() => {
                        let mid = places.get(index).map(|(mid, _)| mid.clone());
                        tracing::warn!(target: "runner", session = %session_ref, mid = ?mid,
                            "a call's message is gone or changed in the harness's store; refusing its run's calls");
                        return Err(Refusal::new(
                            "served_bytes_changed",
                            "the harness no longer holds the message as served",
                            Some(json!({"mid": mid})),
                        ));
                    }
                    None => {}
                }
            }
            let size = serde_json::to_vec(&call).expect("call is JSON").len();
            if !picked.is_empty() && bytes + size > MAX_BYTES_DEFAULT as usize {
                break;
            }
            bytes += size;
            picked.push(call);
        }
        // The page is measured as the frame carries it: wrapped in the reply envelope,
        // encoded again, with the frame header. A page over the frame drops its last call
        // until it fits; a single call that still does not fit is refused.
        let (value, next) = loop {
            let end = start + picked.len();
            let next = (end < run.calls.len()).then(|| {
                let cursor = run
                    .call_cursors
                    .iter()
                    .find(|(_, offset)| **offset == end)
                    .map(|(cursor, _)| cursor.clone())
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                (cursor, end)
            });
            let mut page = ToolCallsPage::new(&run.run_id, picked.clone());
            page.next = next.as_ref().map(|(cursor, _)| cursor.clone());
            let value = serde_json::to_value(&page).expect("tool page is JSON");
            let framed = crate::wire::runner_reply_body(&value.to_string())
                .expect("tool page is JSON")
                .len() as u64
                + super::read::FRAME_HEADER;
            if framed <= super::read::FRAME_LIMIT {
                break (value, next);
            }
            if picked.len() <= 1 {
                let call = &page.calls[0];
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the tool call does not fit one transport frame",
                    Some(
                        json!({"bytes": framed, "limit": super::read::FRAME_LIMIT, "subject": {"kind": "tool_call", "run_id": run.run_id, "tool_call_id": call.tool_call_id, "call_key": call.call_key}}),
                    ),
                ));
            }
            picked.pop();
        };
        if let Some((cursor, end)) = next {
            run.call_cursors.insert(cursor, end);
        }
        self.store
            .write(&session_ref, |tx| tx.put_run(&run.run_id, &run))?;
        Ok(value)
    }
}
