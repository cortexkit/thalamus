//! Neutral tool-call pages backed by the runner's ingested host records.
use super::store::entry_codec::{CallState, EntryCodec, StoredCall};
use super::*;
use cortexkit_role_llm_runner::tool_calls::{
    outcomes, RunToolCall, ToolCallsPage, ToolCallsRequest,
};

/// The module a tool call went to: the session's native-tool registration that serves
/// the call's tool name. The module's native-tool lane routes every call of a
/// registered name to that registration's module (`NativeTools::execute`); a name no
/// registration serves is one of the host's own tools, dispatched to no module.
fn dispatched_to(name: &str, registrations: &[Registration]) -> Option<String> {
    registrations
        .iter()
        .find(|r| r.names.iter().any(|n| n == name))
        .map(|r| r.module_id.clone())
}

/// Whether the host handed the call to its tool. A call the model is still writing may
/// still change its input; a running, answered, failed or cut-off call was handed over,
/// except one the runner blocked at the run's step limit, which never reached its tool.
fn dispatched(call: &StoredCall) -> bool {
    matches!(
        call.state,
        CallState::Running | CallState::Completed | CallState::Failed | CallState::CutOff
    )
}

fn call(stored: &StoredCall, outcome: &str, ordinal: u64) -> RunToolCall {
    let mut call = RunToolCall::new(
        stored.tool_call_id.as_str(),
        stored.name.as_str(),
        stored.input.clone(),
        outcome,
        ordinal,
    );
    call.call_key = stored.call_key.clone();
    call
}

/// The calls of a finished message the runner has ingested, at transcript `ordinal`,
/// read through the session's entry codec, which knows where its harness keeps a
/// message's tool calls.
pub(super) fn calls(
    codec: &dyn EntryCodec,
    message: &Value,
    ordinal: u64,
    registrations: &[Registration],
) -> Vec<RunToolCall> {
    codec
        .tool_calls(message)
        .iter()
        .enumerate()
        .map(|(position, stored)| {
            let (outcome, result) = match stored.state {
                CallState::NotExecuted => (outcomes::NOT_EXECUTED, stored.result.as_ref()),
                CallState::Completed => (outcomes::SUCCEEDED, stored.result.as_ref()),
                CallState::Failed => (outcomes::FAILED, stored.result.as_ref()),
                // Cut off with a final message: it may or may not have run, and it will
                // never answer.
                CallState::CutOff => (outcomes::INDETERMINATE, None),
                // The host does not expose a durable dispatch intent. An unfinished
                // native call is unknown, not proof that a provider executed it.
                CallState::Writing | CallState::Running => ("pending", None),
            };
            let mut call = call(stored, outcome, ordinal).with_position(position as u32);
            call.result_bytes =
                result.map(|v| serde_json::to_vec(v).expect("stored result is JSON").len() as u64);
            if result.is_some() {
                call.result_ordinal = Some(ordinal);
            }
            if dispatched(stored) {
                call.dispatched_to = dispatched_to(&stored.name, registrations);
            }
            call
        })
        .collect()
}

/// The calls the host has dispatched from the assistant message it is still writing,
/// which becomes transcript `ordinal` once it finishes. The runner has not ingested that
/// message, so none of its results is in the runner's record yet: each call is
/// `indeterminate` with no stored result, even one whose result the host already holds,
/// and turns `succeeded` or `failed` once the finished message is ingested at the same
/// place.
///
/// Only the leading dispatched calls are listed: a call the model is still writing may
/// change its arguments, and a listed call's place and arguments never change, so
/// nothing after it is listed until it is dispatched.
pub(super) fn unfinished_calls(
    codec: &dyn EntryCodec,
    message: &Value,
    ordinal: u64,
    registrations: &[Registration],
) -> Vec<RunToolCall> {
    codec
        .tool_calls(message)
        .iter()
        .take_while(|stored| dispatched(stored))
        .enumerate()
        .map(|(position, stored)| {
            let mut call =
                call(stored, outcomes::INDETERMINATE, ordinal).with_position(position as u32);
            call.dispatched_to = dispatched_to(&stored.name, registrations);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// An OpenCode 2 reply keeps its tool calls as `content` items, not in an OpenCode 1
    /// `parts` list. Its finished reply's calls are the run's, each with its outcome and
    /// its stored result's size, under the key the plugin runs them by. Without them the
    /// run lists no calls, and ingesting the reply records no call result.
    #[test]
    fn a_finished_opencode2_replys_tool_items_are_its_runs_calls() {
        let codec = store::entry_codec::for_harness(crate::opencode2::HARNESS).unwrap();
        let reply = json!({"id": "msg_a", "type": "assistant", "finish": "tool-calls",
            "time": {"created": 1, "completed": 2}, "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call_1", "name": "bash",
             "state": {"status": "completed", "input": {"command": "true"},
                 "content": [{"type": "text", "text": "ok"}]}},
            {"type": "tool", "id": "call_2", "name": "read",
             "state": {"status": "error", "input": {}, "error": {"message": "missing"}}},
        ]});
        let registrations = [Registration {
            module_id: "aft".into(),
            preset: None,
            names: vec!["bash".into()],
            dropped: vec![],
        }];
        let found = calls(codec, &reply, 7, &registrations);
        let summary: Vec<_> = found
            .iter()
            .map(|call| {
                (
                    call.tool_call_id.as_str(),
                    call.outcome.as_str(),
                    call.position,
                    call.call_key.as_deref(),
                    call.dispatched_to.as_deref(),
                    call.result_ordinal,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (
                    "call_1",
                    "succeeded",
                    Some(0),
                    Some("msg_a/call_1"),
                    Some("aft"),
                    Some(7)
                ),
                (
                    "call_2",
                    "failed",
                    Some(1),
                    Some("msg_a/call_2"),
                    None,
                    Some(7)
                ),
            ]
        );
        assert_eq!(
            found[0].result_bytes,
            Some(json!([{"type": "text", "text": "ok"}]).to_string().len() as u64)
        );
        // The reply OpenCode 2 is still writing shows no row to the runner, and a user
        // row holds no calls.
        let user = json!({"id": "msg_u", "type": "user", "text": "hi", "time": {"created": 1}});
        assert!(calls(codec, &user, 8, &registrations).is_empty());
    }
}
