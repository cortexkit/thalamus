//! The planner requests this gateway forwarded for each chat, kept in memory so a fork of
//! the chat can be based on one (`fork.rs`): each body as it was rendered and sent, and
//! what came back for it.
//!
//! The requests the agent makes for itself (a chat's title, its own checkpoint) are never
//! kept, and neither is one that never reached Google.
use super::{fork::Reply, Account, Session, State};
use crate::catalog_trust::Held;
use crate::kept_requests::{Keepable, KeptBody, Ring};
use bytes::Bytes;
use hyper::header::HeaderValue;
use serde_json::Value;
use std::sync::{Arc, Mutex};

pub(super) struct KeptRequest {
    /// The JSON text of the rendered body the request went out with.
    pub(super) body: KeptBody,
    pub(super) user_agent: Option<HeaderValue>,
    /// The model as routing and billing name it, and the route of Google's it goes to.
    pub(super) model: String,
    pub(super) route_id: String,
    pub(super) sent_at_ms: u64,
    pub(super) account: Account,
    /// The version of the chat's plan whose system text and tools rendered this request.
    /// Without it, a fork can't tell which tool a call means.
    pub(super) generation: Option<u64>,
    /// The chat had a compaction provider, and so its requests go out without the model's
    /// earlier thinking ([`super::history::omit_thinking`]).
    pub(super) has_provider: bool,
    /// What the request's run held from the model catalog.
    pub(super) catalog: Held,
    /// What came back for it and when it ended, once it came whole.
    reply: Mutex<Option<(Reply, u64)>>,
}

impl Keepable for KeptRequest {
    fn sent_at_ms(&self) -> u64 {
        self.sent_at_ms
    }

    fn model(&self) -> &str {
        &self.model
    }

    fn body(&self) -> &KeptBody {
        &self.body
    }

    fn body_mut(&mut self) -> &mut KeptBody {
        &mut self.body
    }
}

pub(super) type Kept = Ring<KeptRequest>;

impl KeptRequest {
    pub(super) fn new(
        session: &Session,
        body: &Value,
        user_agent: Option<&HeaderValue>,
        account: &Account,
        generation: Option<u64>,
        has_provider: bool,
        sent_at_ms: u64,
    ) -> Self {
        let body = serde_json::to_vec(body).expect("a JSON value writes to Vec");
        Self {
            body: Bytes::from(body).into(),
            user_agent: user_agent.cloned(),
            model: session.run.model.clone(),
            route_id: session.run.route_id.clone(),
            sent_at_ms,
            account: account.clone(),
            generation,
            has_provider,
            catalog: Held::Data(None),
            reply: Mutex::new(None),
        }
    }

    pub(super) fn with_catalog(mut self, held: Held) -> Self {
        self.catalog = held;
        self
    }

    /// The whole reply to this request, which ended at `ended_at_ms`.
    pub(super) fn finished(&self, reply: Reply, ended_at_ms: u64) {
        self.reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert((reply, ended_at_ms));
    }

    /// The chat's answer to this request as the agent writes it into its next one, when the whole
    /// answer had come by `at_ms`, ended its turn and asks for no tool. Google refuses a
    /// call without its result.
    pub(super) fn answer_by(&self, at_ms: u64) -> Option<Value> {
        let reply = self.reply.lock().unwrap_or_else(|p| p.into_inner());
        let (reply, _) = reply.as_ref().filter(|(_, ended)| *ended <= at_ms)?;
        reply.ends_turn().then(|| reply.item()).flatten()
    }
}

/// Reads the reply to a kept request as it is relayed to the agent. A relay that ends early
/// drops this, and the request stays one without an answer.
pub(super) struct Answering {
    request: Arc<KeptRequest>,
    reply: Reply,
}

impl Answering {
    pub(super) fn new(request: Arc<KeptRequest>) -> Self {
        Self {
            request,
            reply: Reply::default(),
        }
    }

    pub(super) fn observe(&mut self, event: &Value, finish: bool) {
        self.reply.event(event);
        if finish {
            self.request
                .finished(std::mem::take(&mut self.reply), crate::now().0);
        }
    }
}

/// Keeps one planner request through its sends: registered before the first, kept once
/// Google has answered one.
pub(super) struct Keeping {
    has_provider: bool,
    sending: Option<(crate::kept_requests::Sending<KeptRequest>, u64)>,
    kept: Option<Arc<KeptRequest>>,
}

impl Keeping {
    pub(super) fn new(has_provider: bool) -> Self {
        Self {
            has_provider,
            sending: None,
            kept: None,
        }
    }

    pub(super) fn sending(&mut self, state: &State, session: &Session, at_ms: u64) {
        if self.sending.is_none() && self.kept.is_none() {
            // The host forgets a chat's requests when it closes the chat.
            let sending = state.kept.sending(|_| true, &session.session_ref, at_ms);
            self.sending = Some((sending, at_ms));
        }
    }

    pub(super) fn answered(
        &mut self,
        state: &State,
        session: &Session,
        body: &Arc<Value>,
        user_agent: Option<&HeaderValue>,
        account: &Account,
        generation: Option<u64>,
    ) {
        if let Some((sending, at_ms)) = self.sending.take() {
            let request = KeptRequest::new(
                session,
                body,
                user_agent,
                account,
                generation,
                self.has_provider,
                at_ms,
            );
            let held = state.deps.catalog.held(session);
            self.kept = Some(sending.keep(request.with_catalog(held)));
        }
    }

    pub(super) fn answering(&mut self) -> Option<Answering> {
        self.kept.take().map(Answering::new)
    }
}
