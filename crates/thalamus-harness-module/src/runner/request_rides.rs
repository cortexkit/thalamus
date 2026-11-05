//! The `tool_result` delivery mode (llm-runner `delivery_order`) on a host whose plugin
//! renders each model request itself and asks the module first (OpenCode 2, Pi).
//!
//! A send whose list puts `tool_result` first waits, queued, for a model request that
//! sends a tool result for the first time. When the plugin asks for a request's surface,
//! the host's newest finished messages are already stored, so the newest assistant
//! message is the one whose results this request carries. If it asked for tool results
//! (`finish: "tool-calls"`) and no earlier request carried them, each waiting send lands
//! on its last completed tool call. The landing is recorded durably before the surface
//! answers, and is the send's whole record: the send has no transcript entry of its own,
//! and readers are served it as a notice on the message holding that result (`notices`).
//! Every request from then on carries the same `rides`,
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
/// stored assistant row that asked for tool results, its last tool call that has its
/// result. Its message id, its position in the row's content and its call key: on
/// OpenCode 2 `<message id>/<call id>`, its last completed tool item; on Pi the call's
/// own id, its last `toolCall` block (Pi sends a request only once every call of the
/// step has its result entry).
fn carrier(harness: &str, message: &Value) -> Option<(String, u32, String)> {
    let mid = message["id"].as_str()?.to_owned();
    let (index, call_key) = if harness == "pi" {
        let reply = &message["message"];
        if message["type"] != "message"
            || reply["role"] != "assistant"
            || reply["stopReason"] != "toolUse"
        {
            return None;
        }
        let (index, block) = reply["content"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, block)| block["type"] == "toolCall")?;
        (index, block["id"].as_str()?.to_owned())
    } else {
        if message["type"] != "assistant" || message["finish"] != "tool-calls" {
            return None;
        }
        let (index, item) = message["content"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, item)| item["type"] == "tool" && item["state"]["status"] == "completed")?;
        (index, format!("{mid}/{}", item["id"].as_str()?))
    };
    Some((mid, u32::try_from(index).ok()?, call_key))
}

/// The send's own transcript entry, in the host's row shape: a user message holding its
/// text, marked as the runner's and as delivered with the tool result `call_key`. On Pi,
/// which has no metadata member, the marks sit on the entry itself.
fn entry(harness: &str, mid: &str, call_key: &str, text: &str, at: u64) -> Value {
    let delivered = EntryDelivery::new(Mode::ToolResult).with_call_key(call_key);
    if harness == "pi" {
        return json!({
            "type": "message",
            "id": mid,
            "parentId": null,
            "timestamp": crate::runner::store::entry_codec::pi::timestamp(at),
            "message": {"role": "user", "content": [{"type": "text", "text": text}], "timestamp": at},
            crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: delivered,
            RUNNER_ENTRY_KEY: true,
        });
    }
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
    /// `text` being exactly what the plugin appends to that call's result. A landing
    /// changes the carrying entry (its tool part's `delivered` list), so the session's
    /// compaction provider hears of it in a notice.
    pub(crate) async fn request_rides(
        self: &Arc<Self>,
        session_ref: &str,
    ) -> Result<Vec<Value>, Error> {
        let landed = {
            let _guard = self.lock(session_ref).await;
            self.land_request_tool_results(session_ref)?
        };
        if landed {
            self.compaction_wrote(session_ref);
        }
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(Vec::new());
        };
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.tool_result_sends())?;
        Ok(landings(&sends, &session.lineage)
            .into_iter()
            .map(|(_, landing)| json!({"call_key": landing.call_key, "text": landing.rendered}))
            .collect())
    }

    /// Lands the waiting `tool_result` sends the request's fresh tool results can carry,
    /// and says whether any landed. Callers hold the session's lock.
    fn land_request_tool_results(&self, session_ref: &str) -> Result<bool, Error> {
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(false);
        };
        if session.expired_at.is_some() {
            return Ok(false);
        }
        let newest = self
            .store
            .snapshot_reading_bodies(session_ref, |tx| tx.newest_assistant(&session.lineage))?;
        let Some(message) = newest.and_then(|entry| serde_json::from_str::<Value>(&entry.raw).ok())
        else {
            return Ok(false);
        };
        let Some((mid, part, call_key)) = carrier(&session.harness, &message) else {
            return Ok(false);
        };
        // An earlier request already carried these results: a later one sends them
        // again, not for the first time.
        if session.tool_result_step.as_deref() == Some(mid.as_str()) {
            return Ok(false);
        }
        // Only sends still waiting can land, and only a run in progress carries them:
        // both are read through their own indexes.
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        let runs: Vec<super::read::RunMeta> = self.store.read(session_ref, |tx| tx.live_runs())?;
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
                entry: entry(&session.harness, &entry_mid, &call_key, &text, now).to_string(),
                entry_mid,
                at: now,
            };
            ordered.landed_as = Some(Mode::ToolResult);
            ordered.tool_result = Some(landing.clone());
            send.delivery = Mode::ToolResult.as_str().into();
            // The receipt names the carrying call by the key the call is served under.
            let delivered = Delivered::new(delivered_as::STEP)
                .with_ref(&call_key)
                .with_call_key(super::notices::served_call_key(&session.harness, &landing));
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
        session.tool_result_step = Some(mid.clone());
        session.last_activity = now;
        // Readers hear of each landed send as a notice on the message holding the result
        // it rode (see `notices`): on OpenCode 2 the assistant message whose tool item
        // carried it, on Pi the `toolResult` entry Pi stored for that call, already
        // recorded, since the extension asks only once the session's entries are in.
        let carrying = if changed.is_empty() {
            None
        } else if session.harness == "pi" {
            let calls = super::call_identity::pi_calls(&message).count();
            let found =
                self.pi_result_entry(session_ref, &session.lineage, &mid, &call_key, calls)?;
            if found.is_none() {
                tracing::warn!(target: "runner", session = %session_ref, %mid,
                    "a tool result carrying a notice is not recorded yet; no live notice event");
            }
            found.map(|result| (result, 0))
        } else {
            Some((mid.clone(), part))
        };
        let notices: Vec<Value> = match &carrying {
            Some((at, part)) => changed
                .iter()
                .filter_map(|index| {
                    let send = &sends[*index];
                    let landing = send.ordered.as_ref()?.tool_result.as_ref()?;
                    let key = super::notices::served_call_key(&session.harness, landing);
                    let fact = super::notices::fact(send, landing, *part, &key);
                    Some(super::notices::delivered_event(&fact, at))
                })
                .collect(),
            None => Vec::new(),
        };
        // Recorded before the surface answers: the request that sends it, and every
        // later one, replay it from here. The send's landing is its whole record: its
        // text lives in the tool result it rode, as the model saw it, never in a
        // message of its own, so nothing is added to the transcript.
        self.store.write(session_ref, |tx| {
            tx.put_session(&session, now)?;
            for index in &changed {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
            }
            for run in joined.values() {
                tx.put_run(&run.run_id, run)?;
            }
            for (_, delivered) in &landed {
                tx.event(delivered.clone());
            }
            for notice in &notices {
                tx.event(notice.clone());
            }
            Ok(())
        })?;
        Ok(!changed.is_empty())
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
            carrier("opencode2", &reply),
            Some(("msg_a".into(), 2, "msg_a/call_2".into()))
        );
        let mut done = reply.clone();
        done["finish"] = json!("stop");
        assert_eq!(
            carrier("opencode2", &done),
            None,
            "a reply that asked for no results"
        );
        let user = json!({"id": "msg_u", "type": "user", "text": "hi"});
        assert_eq!(carrier("opencode2", &user), None);
    }

    #[test]
    fn a_pi_carrier_is_the_last_call_of_a_reply_that_stopped_for_tools() {
        let reply = json!({"type": "message", "id": "e1", "message": {"role": "assistant",
        "stopReason": "toolUse", "content": [
            {"type": "text", "text": "reading"},
            {"type": "toolCall", "id": "toolu_1", "name": "read", "arguments": {}},
            {"type": "toolCall", "id": "toolu_2", "name": "read", "arguments": {}},
        ]}});
        assert_eq!(
            carrier("pi", &reply),
            Some(("e1".into(), 2, "toolu_2".into()))
        );
        let mut done = reply.clone();
        done["message"]["stopReason"] = json!("stop");
        assert_eq!(
            carrier("pi", &done),
            None,
            "a reply that asked for no results"
        );
    }

    #[test]
    fn a_pi_timestamp_reads_back_as_the_same_time() {
        let at = 1_793_788_541_765;
        let stamp = crate::runner::store::entry_codec::pi::timestamp(at);
        assert_eq!(stamp, "2026-11-04T10:35:41.765Z");
        let parsed = async_nats::datetime::parse_rfc3339(&stamp).unwrap();
        assert_eq!(parsed.unix_timestamp_nanos() / 1_000_000, i128::from(at));
        assert_eq!(
            crate::runner::store::entry_codec::pi::timestamp(951_782_400_000),
            "2000-02-29T00:00:00.000Z"
        );
    }

    #[test]
    fn a_landed_pi_send_is_a_runner_entry_delivered_with_its_call() {
        let entry = entry(
            "pi",
            "thalamus-send-1",
            "toolu_2",
            "reminder",
            1_790_000_000_000,
        );
        let decoded = crate::runner::store::entry_codec::for_profile("pi")
            .unwrap()
            .decode(&entry);
        assert_eq!(decoded.origin, "runner");
        assert_eq!(decoded.role, Some("user"));
        assert_eq!(decoded.mid, Some("thalamus-send-1"));
        assert_eq!(
            decoded.delivered_as.as_deref(),
            Some(r#"{"mode":"tool_result","call_key":"toolu_2"}"#)
        );
    }

    #[test]
    fn a_landed_send_is_a_runner_entry_delivered_with_its_call() {
        let entry = entry(
            "opencode2",
            "thalamus-send-1",
            "msg_a/call_2",
            "reminder",
            7,
        );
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
