use super::{Bus, Notice};
use async_trait::async_trait;
use cortexkit_bus_client::{BusClient, BusClientOptions};
use cortexkit_bus_nats::NatsConnection;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{ConsumerOptions, SubcConsumer};
use tokio::sync::{watch, Mutex};

/// Inline routing facts use the SDK's acknowledged publication and digest codec.
pub(crate) struct FactBus {
    bus: Arc<LiveBus>,
}
impl FactBus {
    pub(crate) fn new(bus: Arc<LiveBus>) -> Self {
        Self { bus }
    }
}
#[async_trait]
impl Bus for FactBus {
    async fn maintain(&self) -> Result<(), &'static str> {
        self.bus.client().await.map(|_| ())
    }
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if notice.event_name != super::ROUTE_FACT {
            return Err("not_a_routing_fact");
        }
        let client = self.bus.client().await?;
        tokio::time::timeout(
            Duration::from_secs(2),
            client.publish_event(
                super::ROUTE_FACT,
                1,
                None,
                &notice.event_key,
                notice.body.clone(),
            ),
        )
        .await
        .map_err(|_| "bus_publish_timeout")?
        .map(|_| ())
        .map_err(|_| "bus_publish")
    }
}

struct Connected {
    client: Arc<BusClient>,
    changes: watch::Receiver<u64>,
    connection: NatsConnection,
}
pub struct LiveBus {
    connection_file: PathBuf,
    // Cache the consumer, not an availability verdict: failed initialization retries.
    consumer: Mutex<Option<Arc<SubcConsumer>>>,
    connected: Mutex<Option<Connected>>,
    reachability: Arc<crate::health::bus::Reachability>,
    /// The module whose events this bus publishes: their subjects carry its id.
    module_id: &'static str,
}
impl LiveBus {
    pub fn new(connection_file: PathBuf, module_id: &'static str) -> Self {
        Self::with_reachability(connection_file, module_id, Arc::default())
    }

    pub(crate) fn with_reachability(
        connection_file: PathBuf,
        module_id: &'static str,
        reachability: Arc<crate::health::bus::Reachability>,
    ) -> Self {
        Self {
            connection_file,
            consumer: Mutex::new(None),
            connected: Mutex::new(None),
            reachability,
            module_id,
        }
    }
    async fn consumer(&self) -> Result<Arc<SubcConsumer>, &'static str> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = &*slot {
            return Ok(consumer.clone());
        }
        if subc_os::launch_nonce().map_err(|_| "nonce_read")?.is_none()
            && !subc_os::registration_channel::supervised()
        {
            return Err("nonce_missing");
        }
        let consumer = Arc::new(
            SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|_| "credential_connect")?,
        );
        *slot = Some(consumer.clone());
        Ok(consumer)
    }
    // All publishers and readers share one SDK client. Issuing credentials outside
    // its manager would revoke the credential used by the other bus connections.
    pub(crate) async fn client(&self) -> Result<Arc<BusClient>, &'static str> {
        self.maintain().await?;
        self.connected
            .lock()
            .await
            .as_ref()
            .map(|connected| connected.client.clone())
            .ok_or("bus_connect")
    }

    async fn connect(&self) -> Result<Connected, &'static str> {
        let opts = BusClientOptions::new(self.module_id).map_err(|_| "bus_module")?;
        let client = Arc::new(
            BusClient::connect(self.consumer().await?, opts)
                .await
                .map_err(|_| "bus_connect")?,
        );
        self.reachability.connected(client.connection_state());
        let mut changes = client.connection_changes();
        changes.borrow_and_update();
        let connection = client.connection();
        Ok(Connected {
            client,
            changes,
            connection,
        })
    }
}

#[async_trait]
trait Connection: Send + Sync {
    async fn publish(&self, subject: String, notice: &Notice) -> Result<(), &'static str>;
    /// Send headers without a body, never stored, for listeners without a stream.
    async fn hint(&self, subject: String, notice: &Notice) -> Result<(), &'static str>;
}
#[async_trait]
impl Bus for LiveBus {
    async fn maintain(&self) -> Result<(), &'static str> {
        let mut slot = self.connected.lock().await;
        if let Some(connected) = slot.as_mut() {
            match connected.changes.has_changed() {
                Ok(true) => {
                    connected.changes.borrow_and_update();
                    connected.connection = connected.client.connection();
                }
                Ok(false) => {}
                // A closed stream means credential maintenance stopped. Never keep
                // publishing on that client's stale connection snapshot.
                Err(_) => {
                    self.reachability.detach_client();
                    *slot = None;
                }
            }
        }
        if slot.is_none() {
            self.reachability.dial_started();
            *slot = Some(self.connect().await?);
        }
        Ok(())
    }
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        self.maintain().await?;
        let mut slot = self.connected.lock().await;
        let connected = slot.as_ref().ok_or("bus_connect")?;
        let result = match notice.subject_for(connected.client.acct(), self.module_id) {
            Ok(subject) => tokio::time::timeout(
                Duration::from_secs(2),
                connected.connection.publish(subject, notice),
            )
            .await
            .unwrap_or(Err("bus_publish_timeout")),
            Err(_) => Err("bus_subject"),
        };
        if result.is_err() {
            // The SDK owns reconnects; a failed notice must not replace the shared
            // client while a durable reader is still using it.
            slot.as_mut().expect("connected bus").connection = connected.client.connection();
            return result;
        }
        // A turn's start and end also go out as live hints, for listeners that follow
        // turns without a stream. A hint is best-effort: the stored event already went
        // out, and a lost hint is not sent again.
        if super::TURN_EVENTS.contains(&notice.event_name.as_str()) {
            let hint = match notice.live_subject_for(connected.client.acct(), self.module_id) {
                Ok(subject) => tokio::time::timeout(
                    Duration::from_secs(2),
                    connected.connection.hint(subject, notice),
                )
                .await
                .unwrap_or(Err("bus_publish_timeout")),
                Err(_) => Err("bus_subject"),
            };
            if let Err(reason) = hint {
                tracing::warn!(target: "session_events", reason, event = %notice.event_key, "a turn's live hint was not sent");
            }
        }
        result
    }
}

#[async_trait]
impl Connection for NatsConnection {
    async fn publish(&self, subject: String, notice: &Notice) -> Result<(), &'static str> {
        let (headers, payload) = wire(notice);
        if notice.event_name == super::STEP_FINISHED {
            // Content-free step hints are plain live bodies, never JetStream notices.
            self.client()
                .publish(subject, payload)
                .await
                .map_err(|_| "bus_publish")?;
            return self.client().flush().await.map_err(|_| "bus_publish");
        }
        {
            let context = async_nats::jetstream::new(self.client());
            context
                .publish_with_headers(subject, headers, payload)
                .await
                .map_err(|_| "bus_publish")?
                .await
                .map_err(|_| "bus_ack")?;
            Ok(())
        }
    }
    async fn hint(&self, subject: String, notice: &Notice) -> Result<(), &'static str> {
        let (headers, payload) = wire(notice);
        self.client()
            .publish_with_headers(subject, headers, payload)
            .await
            .map_err(|_| "bus_publish")?;
        self.client().flush().await.map_err(|_| "bus_publish")
    }
}

/// Step hints and send-state notices carry their JSON bodies.
/// A lifecycle event goes on the bus as a notice: headers and an empty payload. Its body
/// stays behind `events_get`'s access check, since every subscriber in the account can
/// read the bus, and consumers refuse a lifecycle notice that carries one. Its headers name the
/// event key (`Nats-Msg-Id`), the digest of the body `events_get` serves
/// (`Ck-Content-Digest`), and the labels flows filter on.
fn wire(notice: &Notice) -> (async_nats::HeaderMap, bytes::Bytes) {
    if notice.event_name == super::STEP_FINISHED {
        return (async_nats::HeaderMap::new(), notice.body.clone().into());
    }
    let mut headers = async_nats::HeaderMap::new();
    for (key, value) in notice.headers() {
        headers.insert(key.as_str(), value.as_str());
    }
    let payload = if crate::runner::send_events::sender(&notice.event_name).is_some() {
        notice.body.clone().into()
    } else {
        bytes::Bytes::new()
    };
    (headers, payload)
}

#[cfg(test)]
mod tests {
    mod sdk_fact;
    #[test]
    fn send_state_wire_is_the_raw_json_notice_with_a_dedup_id() {
        for sender in ["phone-sender", "tool-provider", "readerless-module"] {
            let kind = format!("send_state.{sender}");
            let body = r#"{"v":1,"session_ref":"s","send_id":"id","seq":1,"state":"pending"}"#;
            let notice = super::Notice::fact(&kind, "s:id:1".into(), body.into());
            let (headers, payload) = super::wire(&notice);
            assert_eq!(payload.as_ref(), body.as_bytes());
            assert_eq!(headers.get("Nats-Msg-Id").unwrap().as_str(), "s:id:1");
            assert_eq!(headers.get("kind").unwrap().as_str(), "send_state");
            assert_eq!(headers.get("session_ref").unwrap().as_str(), "s");
            assert_eq!(headers.get("send_id").unwrap().as_str(), "id");
            assert_eq!(headers.get("seq").unwrap().as_str(), "1");
            assert_eq!(headers.len(), 6);
            assert_eq!(
                notice.subject("account").unwrap(),
                format!("ck.account.event.thalamus-harness.send_state.v1.{sender}")
            );
        }
    }

    use super::*;

    /// The notice carries no body, only the key, the body's digest and the labels.
    #[test]
    fn a_published_notice_carries_headers_and_no_body() {
        use sha2::{Digest, Sha256};
        let mut notice = crate::session_events::tests::notice();
        notice.agent = Some("agent_1".into());
        assert!(!notice.body.is_empty());
        let (headers, payload) = wire(&notice);
        assert!(payload.is_empty(), "{payload:?}");
        let header = |name: &str| headers.get(name).map(|value| value.as_str().to_owned());
        assert_eq!(header("Nats-Msg-Id"), Some(notice.event_key.clone()));
        assert_eq!(
            header(crate::session_events::DIGEST_HEADER),
            Some(format!("{:x}", Sha256::digest(notice.body.as_bytes())))
        );
        assert_eq!(header("session_ref"), Some(notice.session_ref.clone()));
        assert_eq!(header("agent"), Some("agent_1".into()));
    }
}
