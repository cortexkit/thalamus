//! The `tool_result` delivery mode (llm-runner `delivery_order`) on a host whose plugin
//! renders each model request itself and asks the module for the request's surface
//! first (OpenCode 2).
//!
//! A send whose list puts `tool_result` first waits, queued, for a model request that
//! sends a tool result for the first time. When the plugin asks for a request's surface,
//! the host's newest finished messages are already stored, so the newest assistant
//! message is the one whose results this request carries. If it asked for tool results
//! (`finish: "tool-calls"`) and no earlier request carried them, each waiting send lands
//! on its last completed tool call. The landing is recorded durably before the surface
//! answers, together with the send's own transcript entry, a user message the runner
//! holds and the host doesn't. Every request from then on carries the same `rides`,
//! which the plugin appends to that call's result, so a request's bytes never change.
//! The host's stored tool result is never changed.
use super::tool_result::{entry_mid, landings, Landing, SEPARATOR};
use super::*;
use cortexkit_role_llm_runner::{
    delivery_order::{Boundary, EntryDelivery, Mode},
    send::delivered_as,
};

/// The metadata key that marks an entry the runner holds and the host doesn't: the
/// codec reads it back as the entry's `runner` origin.
pub(crate) const RUNNER_ENTRY_KEY: &str = "cortexkit_runner_entry";

/// The tool call a request's fresh tool results can carry a send on: in `message`, a
/// stored assistant row that asked for tool results, its last completed tool call. Its
/// id, its position in the row's content and its call key (`<message id>/<call id>`).
fn carrier(message: &Value) -> Option<(String, u32, String)> {
    if message["type"] != "assistant" || message["finish"] != "tool-calls" {
        return None;
    }
    let mid = message["id"].as_str()?.to_owned();
    let (index, item) = message["content"]
        .as_array()?
        .iter()
        .enumerate()
        .rev()
        .find(|(_, item)| item["type"] == "tool" && item["state"]["status"] == "completed")?;
    let call = item["id"].as_str()?;
    let call_key = format!("{mid}/{call}");
    Some((mid, u32::try_from(index).ok()?, call_key))
}

/// The send's own transcript entry, in the host's row shape: a user message holding its
/// text, marked as the runner's and as delivered with the tool result `call_key`.
fn entry(mid: &str, call_key: &str, text: &str, at: u64) -> Value {
    let delivered = EntryDelivery::new(Mode::ToolResult).with_call_key(call_key);
    json!({
        "id": mid,
        "type": "user",
        "time": {"created": at},
        "text": text,
        "metadata": {
            crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: delivered,
            RUNNER_ENTRY_KEY: true,
        },
    })
}

impl Runner {
    /// Land the `tool_result` sends waiting for this model request, then answer every
    /// send the session's current history carries on a tool result: `[{call_key, text}]`,
    /// `text` being exactly what the plugin appends to that call's result.
    pub(crate) async fn request_rides(&self, session_ref: &str) -> Result<Vec<Value>, Error> {
        let _guard = self.lock(session_ref).await;
        self.land_request_tool_results(session_ref)?;
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(Vec::new());
        };
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        Ok(landings(&sends, &session.lineage)
            .into_iter()
            .map(|(_, landing)| json!({"call_key": landing.call_key, "text": landing.rendered}))
            .collect())
    }

    /// Lands the waiting `tool_result` sends the request's fresh tool results can carry.
    /// Callers hold the session's lock.
    fn land_request_tool_results(&self, session_ref: &str) -> Result<(), Error> {
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(());
        };
        if session.expired_at.is_some() {
            return Ok(());
        }
        let newest = self
            .store
            .snapshot(session_ref, |tx| tx.newest_assistant(&session.lineage))?;
        let Some((mid, part, call_key)) = newest
            .and_then(|entry| serde_json::from_str::<Value>(&entry.raw).ok())
            .and_then(|message| carrier(&message))
        else {
            return Ok(());
        };
        // An earlier request already carried these results: a later one sends them
        // again, not for the first time.
        if session.tool_result_step.as_deref() == Some(mid.as_str()) {
            return Ok(());
        }
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        let runs: Vec<super::read::RunMeta> =
            self.store.read(session_ref, |tx| tx.run_summaries())?;
        // The run whose request carries the sends: the lineage's newest run in progress.
        let carrying = runs.iter().rev().find(|r| {
            r.lineage == session.lineage && matches!(r.state.as_str(), "active" | "pending")
        });
        let now = self.now();
        // A model request is going out, so a run is in progress: a list naming `steer`
        // before `tool_result` was already steered at an earlier boundary.
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        let describe = super::delivery_describe(self.mode, &session.harness);
        let mut changed = Vec::new();
        let mut landed: Vec<(Landing, Value)> = Vec::new();
        let mut joined: BTreeMap<String, RunRecord> = BTreeMap::new();
        for (index, send) in sends.iter_mut().enumerate() {
            if send.lineage != session.lineage
                || send.state != SendState::Accepted
                || !send.delivery.is_empty()
            {
                continue;
            }
            let Some(ordered) = send.ordered.as_mut() else {
                continue;
            };
            if ordered.withdraw_requested
                || ordered.expires_at_ms.is_some_and(|at| now >= at)
                || cortexkit_role_llm_runner::delivery_order::choose(
                    &super::delivery::declared_modes(&ordered.modes, &describe),
                    &boundary,
                ) != Some(Mode::ToolResult)
            {
                continue;
            }
            let Some(text) = send.prompt.take() else {
                continue;
            };
            let entry_mid = entry_mid(&send.send_id);
            let landing = Landing {
                mid: mid.clone(),
                part,
                call_key: call_key.clone(),
                rendered: format!("{SEPARATOR}{text}"),
                entry: entry(&entry_mid, &call_key, &text, now).to_string(),
                entry_mid,
                at: now,
            };
            ordered.landed_as = Some(Mode::ToolResult);
            ordered.tool_result = Some(landing.clone());
            send.delivery = Mode::ToolResult.as_str().into();
            let delivered = Delivered::new(delivered_as::STEP).with_ref(&call_key);
            send.delivered = Some(delivered.clone());
            // It joins the run whose request carries it, as a steer does.
            if let Some(run) = carrying {
                if !joined.contains_key(&run.run_id) {
                    if let Some(record) = self
                        .store
                        .read(session_ref, |tx| tx.run::<RunRecord>(&run.run_id))?
                    {
                        joined.insert(run.run_id.clone(), record);
                    }
                }
                if let Some(record) = joined.get_mut(&run.run_id) {
                    send.run_id = record.run_id.clone();
                    record.steers.push(send.send_id.clone());
                }
            }
            landed.push((
                landing,
                json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as, "ref": delivered.r#ref}),
            ));
            changed.push(index);
        }
        session.tool_result_step = Some(mid);
        session.last_activity = now;
        let delivered_as =
            serde_json::to_string(&EntryDelivery::new(Mode::ToolResult).with_call_key(&call_key))
                .expect("an entry delivery is JSON");
        let tag_rendered: Vec<bool> = changed
            .iter()
            .map(|index| {
                runs.iter()
                    .find(|r| r.run_id == sends[*index].run_id)
                    .is_some_and(|r| r.tag_rendered)
            })
            .collect();
        // Recorded before the surface answers: the request that sends it, and every
        // later one, replay it from here.
        self.store.write(session_ref, |tx| {
            let entries: Vec<super::store::transcript::NewEntry<'_>> = landed
                .iter()
                .zip(&changed)
                .zip(&tag_rendered)
                .map(|(((landing, _), index), tag_rendered)| {
                    super::store::transcript::NewEntry {
                        raw: &landing.entry,
                        written_at: landing.at,
                        run_id: Some(&sends[*index].run_id),
                        delivered_as: Some(&delivered_as),
                        tag_rendered: *tag_rendered,
                    }
                })
                .collect();
            let start = if entries.is_empty() {
                0
            } else {
                tx.append_transcript(&session, &entries)?
            };
            tx.put_session(&session, now)?;
            for index in &changed {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
            }
            for run in joined.values() {
                tx.put_run(&run.run_id, run)?;
            }
            for (offset, (landing, delivered)) in landed.iter().enumerate() {
                tx.event(json!({"event": "message", "ordinal": start + offset as u64, "mid": landing.entry_mid, "role": "user"}));
                tx.event(delivered.clone());
            }
            Ok(())
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::store::entry_codec::EntryCodec;

    #[test]
    fn the_carrier_is_the_last_completed_call_of_a_reply_that_asked_for_results() {
        let reply = json!({"id": "msg_a", "type": "assistant", "finish": "tool-calls", "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call_1", "state": {"status": "completed"}},
            {"type": "tool", "id": "call_2", "state": {"status": "completed"}},
            {"type": "tool", "id": "call_3", "state": {"status": "error"}},
        ]});
        assert_eq!(
            carrier(&reply),
            Some(("msg_a".into(), 2, "msg_a/call_2".into()))
        );
        let mut done = reply.clone();
        done["finish"] = json!("stop");
        assert_eq!(carrier(&done), None, "a reply that asked for no results");
        let user = json!({"id": "msg_u", "type": "user", "text": "hi"});
        assert_eq!(carrier(&user), None);
    }

    #[test]
    fn a_landed_send_is_a_runner_entry_delivered_with_its_call() {
        let entry = entry("thalamus-send-1", "msg_a/call_2", "reminder", 7);
        assert_eq!(entry["type"], "user");
        assert_eq!(entry["text"], "reminder");
        assert_eq!(entry["metadata"][RUNNER_ENTRY_KEY], true);
        let decoded = crate::runner::store::entry_codec::opencode2::OpenCode2.decode(&entry);
        assert_eq!(decoded.origin, "runner");
        assert_eq!(
            decoded.delivered_as.as_deref(),
            Some(r#"{"mode":"tool_result","call_key":"msg_a/call_2"}"#)
        );
    }
}
