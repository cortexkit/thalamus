//! The answer to a send that an app repeats after its chat came into this session.

use super::*;

/// The members that make a send's text. The rest of a request can differ when an app repeats a
/// message: a file has another reference on another runner.
const TEXT_FIELDS: [&str; 2] = ["prompt", "template"];

impl Runner {
    /// The answer to a send that repeats a message from before the chat came into this session,
    /// because the caller got no answer there: it is delivered, under the id it has here, and
    /// starts nothing. `None` for every other send.
    ///
    /// It reads only the store, so a chat whose host is away or recovering answers it too. The
    /// text is compared as the first request had it where this runner recorded that. Otherwise
    /// only the digest of what the host got is left, and a `pre_user` hook can have changed the
    /// text before: there a difference proves nothing.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn repeated_message(
        &self,
        binding: &Binding,
        session_ref: &str,
        session: &SessionRecord,
        wire_send_id: &str,
        object: &Map<String, Value>,
        request: &cortexkit_role_llm_runner::send::SendRequest,
        fields: &BTreeMap<String, String>,
    ) -> Result<Option<Value>, Refusal> {
        use cortexkit_role_llm_runner::send::{states, Delivered, CLIENT_MESSAGE_ID_FIELD};

        let client = client_message_id(object)?;
        // A send to an expired session starts it afresh, without its old messages.
        if session.expired_at.is_some() || self.expiry(session_ref, session).is_some() {
            return Ok(None);
        }
        let caller = delivery::sender(binding)?;
        let senders: Vec<&str> = std::iter::once(caller.as_str())
            .chain(other_spelling(&caller))
            .collect();
        let found = self.store.message_named(
            session_ref,
            &session.lineage,
            &senders,
            wire_send_id,
            client.as_deref(),
        )?;
        let Some(message) = found else {
            return Ok(None);
        };
        let text = delivery::text_without_host(binding, session, request)?;
        let digest = text.map(|text| thalamus_harness::ledger::delivery_text_sha256(&text));
        let same = match (&message.text_sha256, &digest, &message.fields) {
            (Some(sent), Some(digest), _) if sent == digest => true,
            (_, _, Some(sent)) => TEXT_FIELDS
                .iter()
                .all(|name| sent.get(*name) == fields.get(*name)),
            // Hooks can have changed the words before the host stored them, so its text needn't
            // be the send's: when the plan has such a hook now, or when a module that may be
            // gone from the plan by now changed this message.
            (Some(_), Some(_), None) => {
                super::step_transform::rewrites_prompts(session.accepted_items())
                    || self.was_changed(session_ref, &message.mid)?
            }
            _ => true,
        };
        if !same {
            // Without an app's id only the `send_id` is reused, and the text is what differs.
            let field = match client {
                Some(_) => CLIENT_MESSAGE_ID_FIELD,
                None => TEXT_FIELDS
                    .into_iter()
                    .find(|name| fields.contains_key(*name))
                    .unwrap_or(TEXT_FIELDS[0]),
            };
            return Err(Refusal::new(
                errors::SEND_ID_REUSE,
                "the id was used for a message with another text",
                Some(json!({ "field": field })),
            ));
        }
        let delivered = Delivered::new(delivered_as::STEP).with_ref(message.mid);
        Ok(Some(
            json!({"state": states::FINISHED, "delivered": delivered}),
        ))
    }

    /// Whether a module replaced text of message `mid` before it was stored.
    fn was_changed(&self, session_ref: &str, mid: &str) -> Result<bool, Refusal> {
        Ok(self.store.snapshot(session_ref, |tx| {
            let moved = tx.moved_messages(&[mid])?;
            let moved = moved.get(mid).and_then(|message| message.beside.as_ref());
            Ok(match moved {
                Some(beside) => !beside.changed_by.is_empty(),
                None => !tx.message_send_facts(mid)?.changed_by.is_empty(),
            })
        })?)
    }
}
