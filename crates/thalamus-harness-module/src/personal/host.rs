//! A person's own app, as the second runner sees it. The module can start, stop or send
//! nothing there. It knows what the app keeps on disk and what its plugin says.
use super::live::Live;
use crate::runner::{
    host::{Host, HostState, Launch, Launched},
    store::harness_content::Row,
};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::scope::ScopeStamp;
use thalamus_harness::{
    contract::{DeliverError, InterruptError, SessionId},
    ledger::{DeliveryRequest, Receipt},
    read_surface::{ReadError, Usage},
};
use tokio::time::Instant;

pub(crate) const AWAY: &str = "personal_app_away";
pub(crate) const AWAY_MESSAGE: &str = "The app for this personal chat isn't connected.";

/// How long after a start a chat that no app has opened may still belong to a running one. An
/// app connects again within seconds of the service's return.
const RETURNING: Duration = Duration::from_secs(90);

/// The chats that an app has open now, by the runner's name for them.
pub(super) struct Person {
    chats: Mutex<HashMap<String, Arc<Live>>>,
    /// Whether the app compacts a chat by itself when it gets full, as it said when it opened
    /// the chat. That is the person's own setting, and off for whoever used the earlier Magic
    /// Context plugin.
    compacts: Mutex<HashMap<String, bool>>,
    started: Instant,
}

pub(super) fn hosts(person: &Arc<Person>) -> BTreeMap<String, Arc<dyn Host>> {
    [crate::opencode2::HARNESS, crate::pi_head::HARNESS]
        .into_iter()
        .map(|name| (name.into(), person.clone() as Arc<dyn Host>))
        .collect()
}

impl Person {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            chats: Mutex::default(),
            compacts: Mutex::default(),
            started: Instant::now(),
        })
    }

    fn chats(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Live>>> {
        self.chats.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn chat(&self, session: &str) -> Option<Arc<Live>> {
        self.chats().get(session).cloned()
    }

    /// The chat `session`, open from now on. What is known of it stays when it's open already.
    pub(super) fn opened(
        &self,
        session: &str,
        open: impl FnOnce() -> Result<Live, crate::Error>,
    ) -> Result<Arc<Live>, crate::Error> {
        if let Some(live) = self.chat(session) {
            return Ok(live);
        }
        let live = Arc::new(open()?);
        Ok(self
            .chats()
            .entry(session.to_owned())
            .or_insert(live)
            .clone())
    }

    pub(super) fn note_opening(&self, session: &str, compacts: bool) {
        self.compacts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned(), compacts);
    }

    /// Whether the app compacts the chat by itself, as far as it said. Its last request knows
    /// better than the opening, because the person can have changed it since.
    pub(super) fn compacts(&self, session: &str) -> Option<bool> {
        let last = self.chat(session).and_then(|live| live.compacts());
        last.or_else(|| {
            let opened = self.compacts.lock().unwrap_or_else(|p| p.into_inner());
            opened.get(session).copied()
        })
    }

    /// No app has the chat open any more, or its data moved.
    pub(super) fn closed(&self, session: &str) {
        self.chats().remove(session);
    }
}

#[async_trait::async_trait]
impl Host for Person {
    fn starts_sessions(&self) -> bool {
        false
    }

    fn renders_compaction(&self) -> bool {
        true
    }

    /// Always when the person asks for it. What the app does by itself is another question
    /// ([`Self::compacts`]).
    fn can_compact(&self, _: &SessionId) -> bool {
        true
    }

    fn waits_for_a_person(&self, session: &SessionId) -> bool {
        self.chat(&session.0).is_none()
    }

    fn unavailable_cause(&self, _: &str, _: &SessionId) -> Option<&'static str> {
        Some(AWAY)
    }

    /// As the app named them with its last request on that model.
    async fn model_limits(
        &self,
        _: &str,
        session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(self.chat(&session.0).and_then(|live| live.limits(model)))
    }

    fn written_markers(&self, rows: &[Row]) -> Vec<String> {
        super::live::markers(rows, "completed")
    }

    fn failed_markers(&self, rows: &[Row]) -> Vec<String> {
        super::live::markers(rows, "failed")
    }

    fn standing_marker(&self, rows: &[Row], through: &str, checkpoint: u64) -> Option<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction")
            .find(|row| {
                // Pi has no unfinished ones.
                let stated = match row["status"].as_str() {
                    None => &row["details"]["cortexkit_checkpoint"],
                    Some("completed") => &row["metadata"]["cortexkit_checkpoint"],
                    Some(_) => return false,
                };
                stated["through"] == through && stated["checkpoint"] == checkpoint
            })
            .and_then(|row| row["id"].as_str().map(str::to_owned))
    }

    fn marker_id(&self) -> String {
        crate::opencode2::message_id()
    }

    /// The app writes a marker only when its plugin asks for one, so it waits for the plugin's
    /// next report.
    async fn place_marker(&self, _: &str, session: &SessionId, id: &str) -> Result<(), String> {
        let live = self.chat(&session.0).ok_or(AWAY_MESSAGE)?;
        live.want_marker(id);
        Ok(())
    }

    /// What the chat's newest stored message says. A chat that no app has open does nothing.
    async fn state(
        &self,
        _: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let Some(live) = self.chat(&session.0) else {
            let state = if self.started.elapsed() < RETURNING {
                HostState::Unknown
            } else {
                HostState::Ended
            };
            return Ok((state, None));
        };
        Ok((live.state().await, None))
    }

    async fn launch(&self, _: &str, _: &Launch, _: Option<&ScopeStamp>) -> Result<Launched, Value> {
        Err(json!({"error":AWAY,"message":AWAY_MESSAGE}))
    }

    async fn deliver(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }

    async fn prepare_ids(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }

    async fn restart_turn(
        &self,
        _: &str,
        _: &SessionId,
        _: &str,
        _: Option<&str>,
    ) -> Result<bool, &'static str> {
        Err(AWAY)
    }

    async fn interrupt(&self, _: &str, _: &SessionId) -> Result<(), InterruptError> {
        Err(InterruptError::TransportUnavailable)
    }

    // The runner reads the messages from the app's store itself, whether or not it's open.
    async fn message(
        &self,
        _: &str,
        _: &SessionId,
        _: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn newest(&self, _: &str, _: &SessionId) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn delete(&self, _: &str, _: &SessionId) -> bool {
        false
    }

    async fn stop(&self, _: &str, _: &SessionId) -> Result<(), crate::Error> {
        Ok(())
    }
}
