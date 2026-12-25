//! Notices (llm-runner `notices`): a send that rode a tool result (`tool_result`
//! delivery) has no message of its own. Readers learn of it from a fact on the message
//! holding the carrying tool result, served beside that message's body, and from a live
//! `notice_delivered` event when it lands. Both come from the ride record the runner
//! keeps on the send (its landing), read through the index of sends by the message the
//! landing names, so a page costs one lookup per message it serves and never a walk over
//! the session's rides. Neither the fact nor the event changes a stored message or its
//! numbering.
//!
//! Where the fact sits differs by host. OpenCode 2 keeps a call and its result in one
//! tool item of the assistant message, so the notice sits on that message, at the item's
//! index, which is exactly what the ride record holds. Pi stores a call's result as an
//! entry of its own (role `toolResult`) after the assistant entry holding the `toolCall`
//! block; the ride record still names the assistant entry and that block, which identify
//! the call, and the notice is served on the result entry, at its first part (the one
//! part its display row shows). Claude Code sends a call's result as a `tool_result`
//! block of the user message after the reply holding the call; the ride record names
//! that reply (its provider message id) and the call's key, and the notice is served on
//! the user message, at the result block's position. Antigravity stores a call's result as
//! a tool step after the reply holding the call; the ride record names that reply and the
//! call, and the notice is served on the tool step, at its one part.
use super::tool_result::{landings, Landing, SEPARATOR};
use super::*;
use cortexkit_role_llm_runner::read::NoticeFact;

/// The id the caller gave a send. Records name a send by its attested sender and that
/// id together, so two senders' ids never collide; records from before that hold the
/// caller's id alone.
pub(super) fn wire_send_id(send: &SendRecord) -> String {
    caller_send_id(&send.send_id)
}

/// [`wire_send_id`] from a send record's key as stored (`["sender","id"]`, or the bare
/// id on records from before sender namespaces), for readers that have only that key.
pub(super) fn caller_send_id(record_key: &str) -> String {
    serde_json::from_str::<Vec<String>>(record_key)
        .ok()
        .and_then(|key| key.get(1).cloned())
        .unwrap_or_else(|| record_key.to_owned())
}

/// The key, and the carrier when another runner minted it, that a ride's carrying call is
/// served under: what display rows and live events give that call. An OpenCode 2 ride
/// record holds this module's key for it whole (`<message id>/<call id>`). A Pi ride
/// record holds the call id alone, which is what Pi's extension matches a tool result by
/// when it appends the ride, and the assistant entry holding the call, which together
/// name the call ([`super::call_identity::CallKeys::pi_named`]).
pub(super) fn served_call(
    keys: &super::call_identity::CallKeys,
    index: super::call_identity::Index<'_>,
    harness: &str,
    landing: &Landing,
) -> rusqlite::Result<super::call_identity::Keyed> {
    served_named(keys, index, harness, &landing.mid, &landing.call_key)
}

/// [`served_call`], for the carrying call a ride record would name by `mid` and
/// `call_key`.
pub(super) fn served_named(
    keys: &super::call_identity::CallKeys,
    index: super::call_identity::Index<'_>,
    harness: &str,
    mid: &str,
    call_key: &str,
) -> rusqlite::Result<super::call_identity::Keyed> {
    if harness == crate::runner::host::PI {
        keys.pi_named(index, mid, call_key)
    } else {
        keys.derived(index, mid, call_key.to_owned())
    }
}

/// The text a ride carried: exactly what the sender sent, without the separator that
/// sets it apart from the tool's own output.
fn ride_text(landing: &Landing) -> &str {
    landing
        .rendered
        .strip_prefix(SEPARATOR)
        .unwrap_or(&landing.rendered)
}

/// The fact a ride is served as, on the message and part holding its carrying result.
pub(super) fn fact(
    send: &SendRecord,
    landing: &Landing,
    part: u32,
    call: &super::call_identity::Keyed,
) -> NoticeFact {
    let sender = send
        .ordered
        .as_ref()
        .map(|order| order.sender.clone())
        .or_else(|| send.sender.clone())
        .unwrap_or_default();
    let mut fact = NoticeFact::new(part, wire_send_id(send), sender, ride_text(landing))
        .with_call_key(&call.key);
    // A notice names the carrier of the call it rode, not its sender.
    if let Some(carrier) = &call.carrier {
        fact = fact.with_call_carrier(carrier);
    }
    // A turn note shows where a ride shows, on its call, but says how it went out: under
    // the mode it landed as (`turn_system_cleared`, or `turn_system` for a note landed while
    // the runner named its notes so), recorded once at delivery and never changed.
    if let Some(mode) = super::turn_notes::note_mode(send) {
        fact.delivered_as = mode.as_str().into();
    }
    if let Some(speaks_for) = send.marks.speaks_for.clone() {
        fact = fact.with_speaks_for(speaks_for);
    }
    fact
}

/// The `delivered` control event of a send that just landed on a tool result, as its receipt
/// has it: it names the message holding the result only when that is stored already.
pub(super) fn receipt_event(send: &SendRecord) -> Value {
    let mut event = json!({"event": "delivered", "send_id": send.send_id});
    if let Some(delivered) = &send.delivered {
        event["as"] = json!(delivered.r#as);
        if let Some(mid) = &delivered.r#ref {
            event["ref"] = json!(mid);
        }
    }
    event
}

/// The `notice_delivered` control event of a ride that just landed, as the event table
/// stores typed events: the message and part holding its carrying result, never an entry
/// of its own.
pub(super) fn delivered_event(fact: &NoticeFact, mid: &str) -> Value {
    let mut event = cortexkit_role_llm_runner::live::NoticeDelivered::new(
        mid,
        fact.part,
        &fact.call_key,
        &fact.send_id,
        &fact.sender,
    )
    .with_text(&fact.text);
    if let Some(speaks_for) = fact.speaks_for.clone() {
        event = event.with_speaks_for(speaks_for);
    }
    if let Some(carrier) = &fact.call_carrier {
        event = event.with_call_carrier(carrier);
    }
    // The event says how the send went out exactly where its read fact says something
    // other than a ride's `tool_result` (a turn note's `turn_system` or
    // `turn_system_cleared`), so a live reader can tell a note that clears after the next
    // user message from an ordinary notice without waiting for a read. A ride's event
    // leaves the member out, which means `tool_result`.
    if fact.delivered_as != cortexkit_role_llm_runner::delivery_order::modes::TOOL_RESULT {
        event = event.with_delivered_as(&fact.delivered_as);
    }
    let mut event = serde_json::to_value(event).expect("a notice event is JSON");
    event["type"] = json!(cortexkit_role_llm_runner::live::event_types::NOTICE_DELIVERED);
    json!({ "event": event })
}

impl Runner {
    /// The notices riding the tool results of the entry at `ordinal`, `message`, in the
    /// order they were delivered. Only a message that can hold a carrying result is
    /// looked up: an OpenCode 2 assistant message, a Pi `toolResult` entry, or a Claude
    /// Code user message holding `tool_result` blocks.
    pub fn notices_on(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        message: &Value,
    ) -> Result<Vec<NoticeFact>, Refusal> {
        if session.harness == crate::runner::host::CLAUDE_CODE {
            return self.claude_code_notices(session_ref, session, ordinal, message);
        }
        if session.harness == crate::runner::host::ANTIGRAVITY {
            return self.antigravity_notices(session_ref, session, ordinal, message);
        }
        if super::call_identity::is_pi_entry(message) {
            let reply = &message["message"];
            let Some(call) = reply["toolCallId"]
                .as_str()
                .filter(|_| reply["role"] == "toolResult")
            else {
                return Ok(Vec::new());
            };
            // The assistant entry that made the call is the newest one before its result:
            // Pi stores a reply's results right after it, before anything else.
            let keys = super::call_identity::CallKeys::of(session);
            let found = self.store.snapshot(session_ref, |tx| {
                let Some(assistant) = tx.assistant_before(&session.lineage, ordinal)? else {
                    return Ok(None);
                };
                let sends: Vec<SendRecord> = tx.tool_result_sends_on(&[assistant.as_str()])?;
                let index = super::call_identity::index_of(tx);
                let mut facts = Vec::new();
                for (send, landing) in landings(&sends, &session.lineage) {
                    if landing.mid == assistant && landing.call_key == call {
                        let served = served_call(&keys, &index, &session.harness, landing)?;
                        facts.push(fact(send, landing, 0, &served));
                    }
                }
                Ok(Some(facts))
            })?;
            return Ok(found.unwrap_or_default());
        }
        if message["type"] != "assistant" {
            return Ok(Vec::new());
        }
        let Some(mid) = message["id"].as_str() else {
            return Ok(Vec::new());
        };
        let keys = super::call_identity::CallKeys::of(session);
        Ok(self.store.snapshot(session_ref, |tx| {
            let sends: Vec<SendRecord> = tx.tool_result_sends_on(&[mid])?;
            let index = super::call_identity::index_of(tx);
            let mut facts = Vec::new();
            for (send, landing) in landings(&sends, &session.lineage) {
                if landing.mid == mid {
                    let served = served_call(&keys, &index, &session.harness, landing)?;
                    facts.push(fact(send, landing, landing.part, &served));
                }
            }
            Ok(facts)
        })?)
    }

    /// [`Self::notices_on`] for a Claude Code entry, `message` in the Messages API form
    /// reads serve: a user message's `tool_result` blocks answer the calls of the reply
    /// stored right before it, and each ride on one of those calls is served at its
    /// result block's position.
    fn claude_code_notices(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        message: &Value,
    ) -> Result<Vec<NoticeFact>, Refusal> {
        if message["role"] != "user" {
            return Ok(Vec::new());
        }
        let results: Vec<(u32, &str)> = message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, block)| block["type"] == "tool_result")
            .filter_map(|(at, block)| {
                Some((u32::try_from(at).ok()?, block["tool_use_id"].as_str()?))
            })
            .collect();
        if results.is_empty() {
            return Ok(Vec::new());
        }
        let keys = super::call_identity::CallKeys::of(session);
        let found = self.store.snapshot(session_ref, |tx| {
            let Some(reply) = tx.assistant_before(&session.lineage, ordinal)? else {
                return Ok(None);
            };
            let sends: Vec<SendRecord> = tx.tool_result_sends_on(&[reply.as_str()])?;
            let index = super::call_identity::index_of(tx);
            let mut facts = Vec::new();
            for (send, landing) in landings(&sends, &session.lineage) {
                let at = results.iter().find(|(_, tool_use)| {
                    landing.mid == reply && landing.call_key == format!("{reply}/{tool_use}")
                });
                if let Some((part, _)) = at {
                    let served = served_call(&keys, &index, &session.harness, landing)?;
                    facts.push(fact(send, landing, *part, &served));
                }
            }
            Ok(Some(facts))
        })?;
        Ok(found.unwrap_or_default())
    }

    /// [`Self::notices_on`] for an Antigravity tool step, which answers a call of the reply
    /// stored before it.
    fn antigravity_notices(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        message: &Value,
    ) -> Result<Vec<NoticeFact>, Refusal> {
        let Some(call) = message["toolCallId"]
            .as_str()
            .filter(|_| message["kind"] == "tool")
        else {
            return Ok(Vec::new());
        };
        let keys = super::call_identity::CallKeys::of(session);
        Ok(self.store.snapshot(session_ref, |tx| {
            let Some(reply) = tx.assistant_before(&session.lineage, ordinal)? else {
                return Ok(Vec::new());
            };
            let sends: Vec<SendRecord> = tx.tool_result_sends_on(&[reply.as_str()])?;
            let own = format!("{reply}/{call}");
            let mut facts = Vec::new();
            for (send, landing) in landings(&sends, &session.lineage) {
                if landing.call_key == own {
                    let served = keys.step_call(tx, &reply, call)?;
                    facts.push(fact(send, landing, 0, &served));
                }
            }
            Ok(facts)
        })?)
    }

    /// The id of the Pi `toolResult` entry answering call `call` of the assistant entry
    /// `assistant`, among the entries stored right after it.
    pub(super) fn pi_result_entry(
        &self,
        session_ref: &str,
        lineage: &str,
        assistant: &str,
        call: &str,
        calls: usize,
    ) -> Result<Option<String>, Error> {
        let Some(ordinal) = self
            .store
            .read(session_ref, |tx| tx.entry_ordinal(lineage, assistant))?
        else {
            return Ok(None);
        };
        let page = self.store.entry_page_unlocked(
            session_ref,
            lineage,
            ordinal + 1,
            calls.max(1),
            super::store::entries::MAX_ENTRY_BYTES,
        )?;
        Ok(page
            .entries
            .into_iter()
            .filter(|entry| entry.role == "toolResult")
            .find(|entry| {
                serde_json::from_str::<Value>(&entry.raw)
                    .is_ok_and(|value| value["message"]["toolCallId"] == call)
            })
            .map(|entry| entry.mid))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(key: &str) -> super::super::call_identity::Keyed {
        super::super::call_identity::Keyed::own(key.into())
    }

    fn landing(mid: &str, part: u32, call_key: &str, text: &str) -> Landing {
        Landing {
            mid: mid.into(),
            part,
            call_key: call_key.into(),
            rendered: format!("{SEPARATOR}{text}"),
            entry_mid: String::new(),
            entry: String::new(),
            at: 1,
            forms: None,
        }
    }

    #[test]
    fn a_pi_ride_is_served_under_its_calls_key_and_an_opencode2_ride_as_recorded() {
        let keys = super::super::call_identity::CallKeys::native("ses");
        let served = |harness: &str, landing: &Landing| {
            served_call(&keys, &|_| Ok(None), harness, landing).unwrap()
        };
        let pi = served("pi", &landing("e1", 2, "toolu_2", "reminder"));
        assert_eq!((pi.key.as_str(), pi.carrier), ("ses/e1/toolu_2", None));
        let opencode2 = served(
            "opencode2",
            &landing("msg_a", 1, "msg_a/call_2", "reminder"),
        );
        assert_eq!(
            (opencode2.key.as_str(), opencode2.carrier),
            ("msg_a/call_2", None)
        );
    }

    #[test]
    fn a_fact_names_the_callers_send_id_its_sender_the_sent_text_and_who_it_speaks_for() {
        let mut send: SendRecord = serde_json::from_value(json!({
            "send_id": json!(["notifier", "send-1"]).to_string(),
            "sender": "notifier", "lineage": "l", "fields": {}, "delivery": "tool_result",
            "ordered": {"modes": ["tool_result"], "sender": "notifier", "dedupe_key": null,
                "expires_at_ms": null, "landed_as": "tool_result"},
            "run_id": "r", "delivery_id": "d", "state": "accepted", "first": false,
            "accepted_at": 1,
        }))
        .unwrap();
        let ride = landing("msg_a", 3, "msg_a/call_2", "status\nline");
        let plain = fact(&send, &ride, 3, &own("msg_a/call_2"));
        assert_eq!(
            plain,
            NoticeFact::new(3, "send-1", "notifier", "status\nline").with_call_key("msg_a/call_2")
        );
        send.marks.speaks_for = Some(cortexkit_role_llm_runner::message_marks::SpeaksFor::new(
            "agent-a",
        ));
        let marked = fact(&send, &ride, 3, &own("msg_a/call_2"));
        assert_eq!(marked.speaks_for.unwrap().agent_id, "agent-a");
        let event = delivered_event(&fact(&send, &ride, 3, &own("msg_a/call_2")), "msg_a");
        let decoded =
            cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&event["event"]).unwrap();
        let cortexkit_role_llm_runner::live::LiveEvent::NoticeDelivered(delivered) = decoded else {
            panic!("not a notice event: {event}");
        };
        assert_eq!(
            (
                delivered.mid.as_str(),
                delivered.part,
                delivered.call_key.as_str()
            ),
            ("msg_a", 3, "msg_a/call_2")
        );
        assert_eq!(delivered.text, "status\nline");
        assert_eq!(delivered.speaks_for.unwrap().agent_id, "agent-a");
        // A ride's event leaves its form out, which means `tool_result`.
        assert_eq!(delivered.delivered_as, None, "{event}");
    }

    /// A send record's key holds the sender and the sender's own key; readers are served
    /// the sender's key alone, and a record from before sender namespaces holds that key
    /// bare, served as it is.
    #[test]
    fn a_records_key_is_served_as_the_senders_own_key() {
        assert_eq!(
            caller_send_id(&json!(["aft", "wake-7"]).to_string()),
            "wake-7"
        );
        assert_eq!(caller_send_id("legacy-key"), "legacy-key");
    }

    /// A send that rode a tool result, as the ride record keeps it.
    fn ride(send_id: &str, lineage: &str, landing: Option<Landing>) -> SendRecord {
        let mut send: SendRecord = serde_json::from_value(json!({
            "send_id": json!(["notifier", send_id]).to_string(),
            "sender": "notifier", "lineage": lineage, "fields": {}, "delivery": "tool_result",
            "ordered": {"modes": ["tool_result"], "sender": "notifier", "dedupe_key": null,
                "expires_at_ms": null, "landed_as": "tool_result"},
            "run_id": "r", "delivery_id": send_id, "state": "accepted", "first": false,
            "accepted_at": 1,
        }))
        .unwrap();
        send.ordered.as_mut().unwrap().tool_result = landing;
        send
    }

    /// On OpenCode 2 the notice sits on the assistant message whose tool item carried
    /// the send, at that item's index, and only the sends that rode that message's
    /// results in the session's current history line are served there.
    #[tokio::test]
    async fn an_opencode2_ride_is_a_notice_on_the_message_holding_its_tool_item() {
        let f = crate::runner::stand_in::fixture();
        let owner = crate::runner::stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"hello","send_id":"a",
                "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.harness = crate::runner::host::OPENCODE2.into();
        let lineage = session.lineage.clone();
        let sends = [
            ride(
                "first",
                &lineage,
                Some(landing("msg_a", 1, "msg_a/call_2", "first")),
            ),
            ride(
                "second",
                &lineage,
                Some(landing("msg_a", 1, "msg_a/call_2", "second")),
            ),
            ride(
                "elsewhere",
                &lineage,
                Some(landing("msg_b", 0, "msg_b/call_9", "elsewhere")),
            ),
            ride(
                "old-line",
                "another-lineage",
                Some(landing("msg_a", 1, "msg_a/call_2", "old")),
            ),
            ride("waiting", &lineage, None),
        ];
        f.runner
            .store
            .write(&reference, |tx| {
                for send in &sends {
                    tx.put_send(&send.send_id, send)?;
                }
                Ok(())
            })
            .unwrap();
        let message = json!({"id":"msg_a","type":"assistant","finish":"tool-calls","content":[
            {"type":"text","text":"reading"},
            {"type":"tool","id":"call_2","name":"read","state":{"status":"completed","input":{}}}]});
        let facts = f
            .runner
            .notices_on(&reference, &session, 3, &message)
            .unwrap();
        assert_eq!(
            facts,
            [
                NoticeFact::new(1, "first", "notifier", "first").with_call_key("msg_a/call_2"),
                NoticeFact::new(1, "second", "notifier", "second").with_call_key("msg_a/call_2"),
            ]
        );
        let user = json!({"id":"msg_a","type":"user","text":"hi"});
        assert!(f
            .runner
            .notices_on(&reference, &session, 3, &user)
            .unwrap()
            .is_empty());
    }
}
