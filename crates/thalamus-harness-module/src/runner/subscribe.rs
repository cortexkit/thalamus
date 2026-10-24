//! Durable session controls and the best-effort display lane share a subscription.
use super::events::RECOVERY_WAIT;
use super::*;
use cortexkit_role_llm_runner::subscribe::{kinds, SubscribeFrom};

const SUBSCRIBE_BATCH: usize = 256;

/// One open subscription, its durable position, and its change signal.
#[derive(Clone, Debug)]
pub struct Subscription {
    pub session_ref: String,
    pub after: Option<Cursor>,
    changes: tokio::sync::watch::Receiver<u64>,
}

impl Runner {
    /// Attach at the start, the live head, or a previously issued durable cursor.
    pub async fn subscribe(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Subscription, Refusal> {
        self.admit_session(binding, ops::SESSION_SUBSCRIBE)?;
        if let Some(name) = params
            .as_object()
            .and_then(|p| p.keys().find(|k| k.as_str() != "from"))
        {
            return Err(Refusal::invalid(name.clone()));
        }
        let from = match params.get("from") {
            None | Some(Value::Null) => SubscribeFrom::Live,
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("from"))?
            }
        };
        let session_ref = binding.session_ref()?;
        self.wait_for_recovery(&session_ref, tokio::time::Instant::now() + RECOVERY_WAIT)
            .await?;
        if let Some(session) = self.session(&session_ref)? {
            if let Some(at) = session.expired_at {
                return Err(Refusal::expired(at));
            }
        }
        // Register before reading the position so an intervening commit still wakes us.
        let changes = self.store.changes(&session_ref);
        let last = self.store.last_cursor(&session_ref)?;
        let after = match from {
            SubscribeFrom::Start => None,
            SubscribeFrom::Live => last,
            SubscribeFrom::After(head) => {
                let cursor: Cursor = serde_json::from_value(Value::Object(head))
                    .map_err(|_| Refusal::invalid("from"))?;
                if cursor.epoch != self.store.epoch() || last.is_none_or(|last| cursor > last) {
                    return Err(Refusal::invalid("from"));
                }
                Some(cursor)
            }
        };
        Ok(Subscription {
            session_ref,
            after,
            changes,
        })
    }

    /// Follow commits without polling an idle session on a timer.
    pub async fn next_events(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        loop {
            subscription.changes.borrow_and_update();
            let events = self.poll(subscription)?;
            if !events.is_empty() {
                return Ok(events);
            }
            if subscription.changes.changed().await.is_err() {
                return Err("the session's change signal closed".into());
            }
        }
    }

    /// Read count used to prove an idle subscription costs nothing.
    #[cfg(test)]
    pub(crate) fn event_reads(&self) -> u64 {
        self.store.event_reads()
    }

    /// Read the next bounded page and advance the durable position.
    pub fn poll(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        let events = self.store.events_after(
            &subscription.session_ref,
            subscription.after.clone(),
            SUBSCRIBE_BATCH,
        )?;
        Ok(events
            .into_iter()
            .map(|(cursor, mut event)| {
                subscription.after = Some(cursor.clone());
                if let Some(object) = event.as_object_mut() {
                    object.insert("kind".into(), json!(kinds::CONTROL));
                    object.insert("cursor".into(), Value::Object(cursor.to_head()));
                }
                event
            })
            .collect())
    }
}
