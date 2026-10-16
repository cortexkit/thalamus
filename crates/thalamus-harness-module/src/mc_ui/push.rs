//! Replay and presentation receipts. Receipt of socket bytes is intentionally a
//! different operation from confirming native presentation or durable retention.
use super::*;
use std::collections::HashSet;

pub const SETUP: Duration = Duration::from_secs(2);
pub const HEARTBEAT: Duration = Duration::from_secs(15);
pub const STALE: Duration = Duration::from_secs(45);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    Shown,
    Persisted,
    Suppressed,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub event_id: String,
    pub sequence: u64,
    #[serde(rename = "outcome")]
    pub disposition: Disposition,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Push {
    Event(Event),
    Suppressed(Ack),
    Heartbeat,
    Stale,
    Resync {
        announcement: String,
        canonical: Vec<ResponseEnvelope>,
    },
    Error(UiError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    Present,
    Pending,
    Acknowledge(Ack),
}

/// Host-side delivery state. A host persists completed event IDs together with
/// its native result and passes them back on reconnect. Pending socket delivery
/// alone never authorizes an acknowledgement.
pub struct Presentation {
    target: Target,
    completed: HashSet<String>,
    pending: HashSet<String>,
}
impl Presentation {
    pub fn new(target: Target, completed: impl IntoIterator<Item = String>) -> Self {
        Self {
            target,
            completed: completed.into_iter().collect(),
            pending: HashSet::new(),
        }
    }
    pub fn receive(&mut self, event: &Event) -> Delivery {
        if event.target != self.target {
            return Delivery::Acknowledge(Self::receipt(event, Disposition::Suppressed));
        }
        if self.completed.contains(&event.event_id) {
            return Delivery::Acknowledge(Self::receipt(event, Disposition::Persisted));
        }
        if self.pending.insert(event.event_id.clone()) {
            Delivery::Present
        } else {
            Delivery::Pending
        }
    }
    pub fn presented(&mut self, event: &Event, disposition: Disposition) -> Option<Ack> {
        if !self.pending.remove(&event.event_id) {
            return None;
        }
        self.completed.insert(event.event_id.clone());
        Some(Self::receipt(event, disposition))
    }
    fn receipt(event: &Event, disposition: Disposition) -> Ack {
        Ack {
            event_id: event.event_id.clone(),
            sequence: event.sequence,
            disposition,
        }
    }
}

pub struct StreamHealth {
    last_seen: Instant,
    connected: bool,
}
impl Default for StreamHealth {
    fn default() -> Self {
        Self {
            last_seen: Instant::now(),
            connected: true,
        }
    }
}
impl StreamHealth {
    pub fn received(&mut self) {
        self.last_seen = Instant::now();
        self.connected = true;
    }
    pub fn disconnect(&mut self) {
        self.connected = false;
    }
    pub fn stale(&self) -> bool {
        !self.connected || Instant::now().duration_since(self.last_seen) >= STALE
    }
}

impl Session {
    pub async fn ingest(&self, batch: EventBatch) -> Result<u64, UiError> {
        let key = self.binding.key();
        if batch.after_sequence != self.workers.outbox.cursor(&key)? {
            return Err(failure(RelayCode::CorrelationMismatch));
        }
        let cursor = self.workers.outbox.spool(&key, &batch.events, batch.gap)?;
        // MC's ack means the module has durable custody, not that a person saw it.
        self.internal_call(
            Operation::UiEvents,
            json!({"ack_sequence":cursor,"after_sequence":cursor}),
            SETUP,
        )
        .await?;
        Ok(cursor)
    }

    pub async fn replay(&self) -> Result<Vec<Push>, UiError> {
        let mut output = Vec::new();
        for event in self.workers.outbox.pending(&self.binding.key())? {
            let current = if event.target != self.binding.target
                || *self.closed.borrow()
                || event.kind == EventKind::Withdrawn
            {
                false
            } else {
                let params = match &event.currentness {
                    Currentness::CheckSender { notice_id }
                    | Currentness::CurrentUntilWithdrawn { notice_id } => {
                        json!({"notice_id":notice_id})
                    }
                    Currentness::SupersededByRebuild { generation } => {
                        json!({"rebuild_generation":generation})
                    }
                };
                matches!(
                    self.internal_call(
                        Operation::NoticeCurrentness,
                        params,
                        Duration::from_secs(5)
                    )
                    .await?
                    .response,
                    Response::Currentness(NoticeCurrentness::Current)
                )
            };
            if current {
                output.push(Push::Event(event));
            } else {
                let ack = Presentation::receipt(&event, Disposition::Suppressed);
                self.acknowledge(&ack)?;
                output.push(Push::Suppressed(ack));
            }
        }
        Ok(output)
    }

    pub fn acknowledge(&self, ack: &Ack) -> Result<(), UiError> {
        self.workers
            .outbox
            .acknowledge(&self.binding.key(), &ack.event_id, ack.sequence)
    }

    pub(crate) async fn subscribe(&self) -> Result<Vec<Push>, UiError> {
        let route = tokio::time::timeout(SETUP, self.route.ui_route(&self.binding.target.session))
            .await
            .map_err(|_| failure(RelayCode::DeadlineBeforeSend))?
            .map_err(|e| transport(e, false))?;
        let cursor = self.workers.outbox.cursor(&self.binding.key())?;
        if cursor > 0 {
            self.internal_call(
                Operation::UiEvents,
                json!({"ack_sequence":cursor,"after_sequence":cursor}),
                SETUP,
            )
            .await?;
        }
        let request = self.internal(
            Operation::UiEvents,
            json!({"after_sequence":cursor}),
            STALE.as_millis() as u64,
        );
        let response = self.send(&route, &request, Instant::now() + STALE).await?;
        let Response::Events(batch) = response.response else {
            return Err(failure(RelayCode::MalformedReply));
        };
        if batch.events.is_empty() {
            return Err(UiError::relay(
                RelayCode::ProviderUnavailable,
                "MC subscription ended without a resumable event",
            ));
        }
        self.ingest(batch).await?;
        self.restore().await
    }

    pub(crate) async fn restore(&self) -> Result<Vec<Push>, UiError> {
        let mut output = Vec::new();
        if self.workers.outbox.gap(&self.binding.key())? {
            let mut canonical = Vec::new();
            for operation in [
                Operation::ReadSidebar,
                Operation::ReadStatus,
                Operation::ReadEmbed,
                Operation::ReadTodos,
                Operation::ReadCompartmentCount,
            ] {
                canonical.push(
                    self.internal_call(operation, json!({}), Duration::from_secs(5))
                        .await?,
                );
            }
            let mut commands: std::collections::BTreeSet<_> = self
                .workers
                .outbox
                .commands(&self.binding.key())?
                .into_iter()
                .collect();
            commands.extend(
                self.workers
                    .outbox
                    .pending(&self.binding.key())?
                    .into_iter()
                    .filter_map(|event| event.command_id),
            );
            for command_id in commands {
                canonical.push(
                    self.internal_call(
                        Operation::JobRead,
                        json!({"command_id":command_id}),
                        Duration::from_secs(5),
                    )
                    .await?,
                );
            }
            output.push(Push::Resync { announcement: "MC event history has a gap; canonical UI data resynchronized, missing job outcomes remain unknown".into(), canonical });
        }
        output.extend(self.replay().await?);
        Ok(output)
    }
}
