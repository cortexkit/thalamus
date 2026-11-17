use super::{Bus, Notice};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex;

/// Routing facts keep their body, stable id and digest together. bus-client's
/// `publish_event` omits Ck-Content-Digest, while `publish_claim_check` empties the
/// body, so this path still uses the acknowledged raw NATS publisher.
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
        self.bus.maintain().await
    }
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if !notice.is_fact() {
            return Err("not_a_routing_fact");
        }
        self.bus.publish(notice).await
    }
}

#[async_trait]
trait CredentialRpc: Send + Sync {
    async fn call(&self, op: &str, params: Value) -> Result<Value, &'static str>;
}
struct Credentials {
    consumer: Arc<SubcConsumer>,
    module_id: &'static str,
}
#[async_trait]
impl CredentialRpc for Credentials {
    async fn call(&self, op: &str, params: Value) -> Result<Value, &'static str> {
        let bytes = self
            .consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: "ckbus".into(),
                },
                BindIdentity::new(self.module_id, "session-events"),
                serde_json::to_vec(&json!({"method":op,"params":params}))
                    .map_err(|_| "credential_encode")?,
                CallOptions {
                    timeout: Duration::from_secs(2),
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|_| "credential_call")?;
        // SubcConsumer returns the response body; ck-bus puts the payload in result.
        let response: Value = serde_json::from_slice(&bytes).map_err(|_| "credential_decode")?;
        response.get("result").cloned().ok_or("credential_decode")
    }
}
#[derive(Deserialize)]
struct Credential {
    jwt: String,
    exp: u64,
    acct: String,
    server_url: String,
    inbox_prefix: String,
    credential_public: String,
}
struct Connected {
    credential: Credential,
    connection: Arc<dyn Connection>,
}
pub struct LiveBus {
    factory: Arc<dyn Factory>,
    // This caches a consumer handle, not an availability verdict: failed initialization retries.
    credentials: Mutex<Option<Arc<dyn CredentialRpc>>>,
    // This handle renews before expiry and clears on every failed publish so the next use reconnects.
    connected: Mutex<Option<Connected>>,
    /// The module whose events this bus publishes: their subjects carry its id.
    module_id: &'static str,
}
impl LiveBus {
    pub fn new(connection_file: PathBuf, module_id: &'static str) -> Self {
        Self {
            factory: Arc::new(SubcNats {
                connection_file,
                module_id,
            }),
            credentials: Mutex::new(None),
            connected: Mutex::new(None),
            module_id,
        }
    }
    async fn credentials(&self) -> Result<Arc<dyn CredentialRpc>, &'static str> {
        let mut slot = self.credentials.lock().await;
        if let Some(credentials) = &*slot {
            return Ok(credentials.clone());
        }
        let credentials = self.factory.initialize().await?;
        *slot = Some(credentials.clone());
        Ok(credentials)
    }
    async fn connect(&self, previous: Option<&Credential>) -> Result<Connected, &'static str> {
        let client = self.credentials().await?;
        let credential = if let Some(previous) = previous {
            match client
                .call(
                    "ckbus.credential_renew",
                    json!({"credential_public":previous.credential_public}),
                )
                .await
            {
                Ok(value) => Credential {
                    jwt: value["jwt"].as_str().ok_or("credential_decode")?.into(),
                    exp: value["exp"].as_u64().ok_or("credential_decode")?,
                    acct: previous.acct.clone(),
                    server_url: previous.server_url.clone(),
                    inbox_prefix: previous.inbox_prefix.clone(),
                    credential_public: previous.credential_public.clone(),
                },
                Err(_) => serde_json::from_value(client.call("ckbus.credential", json!({})).await?)
                    .map_err(|_| "credential_decode")?,
            }
        } else {
            serde_json::from_value(client.call("ckbus.credential", json!({})).await?)
                .map_err(|_| "credential_decode")?
        };
        let connection = self.factory.connect(&credential, client).await?;
        Ok(Connected {
            credential,
            connection,
        })
    }
}

#[async_trait]
trait Connection: Send + Sync {
    async fn publish(&self, subject: String, notice: &Notice) -> Result<(), &'static str>;
    /// Send `notice` as a plain live hint on `subject`: the notice's headers and no body,
    /// never stored. A listener holding no stream follows turns this way.
    async fn hint(&self, subject: String, notice: &Notice) -> Result<(), &'static str>;
    async fn next_late_result(
        &self,
        _account: &str,
    ) -> Result<Option<crate::native_tools::late_events::Delivery>, &'static str> {
        Err("bus_reader_unavailable")
    }
    /// The connection has stopped trying to reach the bus: ck-bus revoked its credential
    /// or refused it until the reconnect attempts ran out. Nothing sent on it arrives.
    fn closed(&self) -> bool {
        false
    }
}
#[async_trait]
trait Factory: Send + Sync {
    async fn initialize(&self) -> Result<Arc<dyn CredentialRpc>, &'static str>;
    async fn connect(
        &self,
        credential: &Credential,
        client: Arc<dyn CredentialRpc>,
    ) -> Result<Arc<dyn Connection>, &'static str>;
}
struct SubcNats {
    connection_file: PathBuf,
    module_id: &'static str,
}
#[async_trait]
impl Factory for SubcNats {
    async fn initialize(&self) -> Result<Arc<dyn CredentialRpc>, &'static str> {
        if subc_os::launch_nonce().map_err(|_| "nonce_read")?.is_none()
            && !subc_os::registration_channel::supervised()
        {
            return Err("nonce_missing");
        }
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|_| "credential_connect")?;
        Ok(Arc::new(Credentials {
            consumer: Arc::new(consumer),
            module_id: self.module_id,
        }))
    }
    async fn connect(
        &self,
        credential: &Credential,
        client: Arc<dyn CredentialRpc>,
    ) -> Result<Arc<dyn Connection>, &'static str> {
        let config =
            ConnectConfig::new(&credential.credential_public).map_err(|_| "credential_inbox")?;
        if config.inbox_prefix() != credential.inbox_prefix {
            return Err("credential_inbox");
        }
        if credential.exp <= crate::now().0 / 1000 {
            return Err("credential_expired");
        }
        let options = connect_options(credential, client);
        let connection = NatsConnection::connect(credential.server_url.as_str(), options, config)
            .await
            .map_err(|_| "bus_connect")?;
        Ok(Arc::new(connection))
    }
}

/// How many times a dropped connection retries before it closes, about a minute at the
/// client's 4-second reconnect delay: enough to ride out a ck-bus restart.
const RECONNECT_ATTEMPTS: usize = 15;

/// Sign-in with the credential's JWT, signing each server nonce through ck-bus.
///
/// A credential ck-bus has revoked can never sign in again, and dropping a client that
/// is between reconnects does not stop its retries, so the retries are bounded: once
/// they run out the client closes, and the next use of the bus fetches a fresh
/// credential (`LiveBus::maintain`). Unbounded, a revoked client retried every 4 s
/// until the module restarted.
fn connect_options(
    credential: &Credential,
    client: Arc<dyn CredentialRpc>,
) -> async_nats::ConnectOptions {
    let public = credential.credential_public.clone();
    async_nats::ConnectOptions::with_jwt(credential.jwt.clone(), move |nonce| {
        sign_nonce(client.clone(), public.clone(), nonce)
    })
    .max_reconnects(RECONNECT_ATTEMPTS)
}

fn sign_nonce(
    client: Arc<dyn CredentialRpc>,
    public: String,
    nonce: Vec<u8>,
) -> impl std::future::Future<Output = Result<Vec<u8>, async_nats::AuthError>> + Send + Sync {
    // async-nats requires a Sync callback future; the RPC's boxed future is Send only.
    let task = tokio::spawn(async move {
        let value = client
            .call(
                "ckbus.nonce_sign",
                json!({"credential_public":public,"nonce_b64":STANDARD.encode(nonce)}),
            )
            .await
            .map_err(async_nats::AuthError::new)?;
        STANDARD
            .decode(
                value["signature_b64"]
                    .as_str()
                    .ok_or_else(|| async_nats::AuthError::new("nonce_sign_decode"))?,
            )
            .map_err(|_| async_nats::AuthError::new("nonce_sign_decode"))
    });
    async move {
        task.await
            .map_err(|_| async_nats::AuthError::new("nonce_sign_task"))?
    }
}
#[async_trait]
impl Bus for LiveBus {
    async fn maintain(&self) -> Result<(), &'static str> {
        let mut slot = self.connected.lock().await;
        // A closed connection's credential may have been revoked, so it is replaced by a
        // fresh one, never renewed.
        if slot.as_ref().is_some_and(|c| c.connection.closed()) {
            *slot = None;
        }
        if slot
            .as_ref()
            .is_none_or(|c| c.credential.exp.saturating_sub(300) <= crate::now().0 / 1000)
        {
            let next = self.connect(slot.as_ref().map(|c| &c.credential)).await;
            *slot = Some(next?);
        }
        Ok(())
    }
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if let Err(reason) = self.maintain().await {
            *self.connected.lock().await = None;
            return Err(reason);
        }
        let mut slot = self.connected.lock().await;
        let connected = slot.as_ref().ok_or("bus_connect")?;
        let result = match notice.subject_for(&connected.credential.acct, self.module_id) {
            Ok(subject) => tokio::time::timeout(
                Duration::from_secs(2),
                connected.connection.publish(subject, notice),
            )
            .await
            .unwrap_or(Err("bus_publish_timeout")),
            Err(_) => Err("bus_subject"),
        };
        if result.is_err() {
            *slot = None;
            return result;
        }
        // A turn's start and end also go out as live hints, for listeners that follow
        // turns without a stream. A hint is best-effort: the stored event already went
        // out, and a lost hint is not sent again.
        if super::TURN_EVENTS.contains(&notice.event_name.as_str()) {
            let hint = match notice.live_subject_for(&connected.credential.acct, self.module_id) {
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
    async fn next_late_result(
        &self,
        account: &str,
    ) -> Result<Option<crate::native_tools::late_events::Delivery>, &'static str> {
        use futures_util::StreamExt;
        let names =
            cortexkit_bus_naming::AccountNames::derive(account).map_err(|_| "bus_account")?;
        let context = async_nats::jetstream::new(self.client());
        // The bus service owns the durable and its filters; binding must never create
        // or replace it.
        let consumer = context
            .get_consumer_from_stream::<async_nats::jetstream::consumer::pull::Config, _, _>(
                crate::native_tools::late_events::DURABLE,
                &names.streams().event,
            )
            .await
            .map_err(|_| "bus_consumer")?;
        let mut messages = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(20))
            .messages()
            .await
            .map_err(|_| "bus_pull")?;
        let Some(message) = messages.next().await else {
            return Ok(None);
        };
        let message = message.map_err(|_| "bus_pull")?;
        let subject =
            crate::native_tools::late_events::relative_subject(account, &message.subject)?
                .to_owned();
        Ok(Some(crate::native_tools::late_events::Delivery {
            subject,
            body: message.payload.to_vec(),
            receipt: Box::new(LateReceipt(message)),
        }))
    }
    fn closed(&self) -> bool {
        self.client().connection_state() == async_nats::connection::State::Disconnected
    }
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

struct LateReceipt(async_nats::jetstream::Message);
#[async_trait]
impl crate::native_tools::late_events::Receipt for LateReceipt {
    async fn ack(&self) -> Result<(), &'static str> {
        self.0.double_ack().await.map_err(|_| "bus_ack")
    }
    async fn retry(&self) -> Result<(), &'static str> {
        self.0
            .ack_with(async_nats::jetstream::AckKind::Nak(Some(
                Duration::from_secs(5),
            )))
            .await
            .map_err(|_| "bus_nak")
    }
}

#[async_trait]
impl crate::native_tools::late_events::Bus for LiveBus {
    async fn next_late_result(
        &self,
    ) -> Result<Option<crate::native_tools::late_events::Delivery>, &'static str> {
        self.maintain().await?;
        let (connection, account) = {
            let slot = self.connected.lock().await;
            let connected = slot.as_ref().ok_or("bus_connect")?;
            (
                connected.connection.clone(),
                connected.credential.acct.clone(),
            )
        };
        let result = connection.next_late_result(&account).await;
        if result.is_err() {
            *self.connected.lock().await = None;
        }
        result
    }
}

/// Step hints, routing facts and send-state notices carry their JSON bodies.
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
    let payload = if notice.is_fact() {
        notice.body.clone().into()
    } else {
        bytes::Bytes::new()
    };
    (headers, payload)
}

#[cfg(test)]
mod tests {
    mod raw_fact;
    #[test]
    fn send_state_wire_is_the_raw_json_notice_with_a_dedup_id() {
        for sender in ["occipital", "aft", "readerless-module"] {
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

    #[test]
    fn durable_fact_wire_carries_exact_body_and_only_id_digest_headers() {
        use sha2::{Digest, Sha256};
        let notice = super::Notice::fact(
            super::super::ROUTE_FACT,
            "event-1".into(),
            r#"{"count":1}"#.into(),
        );
        let (headers, body) = super::wire(&notice);
        assert_eq!(body.as_ref(), br#"{"count":1}"#);
        assert_eq!(headers.len(), 2);
        assert_eq!(headers.get("Nats-Msg-Id").unwrap().as_str(), "event-1");
        assert_eq!(
            headers.get("Ck-Content-Digest").unwrap().as_str(),
            format!("{:x}", Sha256::digest(body))
        );
    }
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex as StdMutex,
    };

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

    #[derive(Default)]
    struct State {
        fail_initialize: AtomicBool,
        fail_publish: AtomicBool,
        fail_renew: AtomicBool,
        closed: AtomicBool,
        fail_sign: AtomicBool,
        initialized: AtomicUsize,
        connections: AtomicUsize,
        ops: StdMutex<Vec<(String, Value)>>,
        subjects: StdMutex<Vec<String>>,
    }
    #[derive(Clone, Default)]
    struct Fake(Arc<State>);
    #[async_trait]
    impl CredentialRpc for Fake {
        async fn call(&self, op: &str, params: Value) -> Result<Value, &'static str> {
            self.0.ops.lock().unwrap().push((op.into(), params));
            match op {
                "ckbus.credential" => Ok(
                    json!({"jwt":"fake-jwt","exp":crate::now().0 / 1000 + 900,"acct":"credential_account","server_url":"nats://unused","inbox_prefix":"_INBOX.fake-public","credential_public":"fake-public"}),
                ),
                "ckbus.credential_renew" if self.0.fail_renew.load(Ordering::Relaxed) => {
                    Err("credential_revoked")
                }
                "ckbus.credential_renew" => {
                    Ok(json!({"jwt":"renewed-jwt","exp":crate::now().0 / 1000 + 900}))
                }
                "ckbus.nonce_sign" if self.0.fail_sign.load(Ordering::Relaxed) => {
                    Err("ckbus_credential_superseded")
                }
                "ckbus.nonce_sign" => Ok(json!({"signature_b64":STANDARD.encode([7u8; 64])})),
                _ => panic!("unexpected credential op"),
            }
        }
    }
    #[async_trait]
    impl Factory for Fake {
        async fn initialize(&self) -> Result<Arc<dyn CredentialRpc>, &'static str> {
            self.0.initialized.fetch_add(1, Ordering::Relaxed);
            if self.0.fail_initialize.swap(false, Ordering::Relaxed) {
                return Err("credential_connect");
            }
            Ok(Arc::new(self.clone()))
        }
        async fn connect(
            &self,
            credential: &Credential,
            _: Arc<dyn CredentialRpc>,
        ) -> Result<Arc<dyn Connection>, &'static str> {
            assert_eq!(credential.acct, "credential_account");
            assert!(!credential.jwt.is_empty());
            self.0.connections.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::new(self.clone()))
        }
    }
    #[async_trait]
    impl Connection for Fake {
        fn closed(&self) -> bool {
            self.0.closed.load(Ordering::Relaxed)
        }
        async fn publish(&self, subject: String, _: &Notice) -> Result<(), &'static str> {
            if self.0.fail_publish.load(Ordering::Relaxed) {
                return Err("bus_publish");
            }
            self.0.subjects.lock().unwrap().push(subject);
            Ok(())
        }
        async fn hint(&self, subject: String, _: &Notice) -> Result<(), &'static str> {
            self.0.subjects.lock().unwrap().push(subject);
            Ok(())
        }
    }
    fn bus(fake: &Fake) -> LiveBus {
        LiveBus {
            factory: Arc::new(fake.clone()),
            credentials: Mutex::new(None),
            connected: Mutex::new(None),
            module_id: crate::MODULE_ID,
        }
    }

    #[tokio::test]
    async fn failed_credential_initialization_is_retried_and_recovers() {
        let fake = Fake::default();
        fake.0.fail_initialize.store(true, Ordering::Relaxed);
        let bus = bus(&fake);
        assert_eq!(bus.maintain().await, Err("credential_connect"));
        assert!(bus.credentials.lock().await.is_none());
        assert!(bus.connected.lock().await.is_none());
        bus.maintain().await.unwrap();
        assert!(bus.credentials.lock().await.is_some());
        assert!(bus.connected.lock().await.is_some());
        bus.maintain().await.unwrap();
        assert_eq!(fake.0.initialized.load(Ordering::Relaxed), 2);
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn publish_failure_clears_connection_and_next_publish_reconnects() {
        let fake = Fake::default();
        fake.0.fail_publish.store(true, Ordering::Relaxed);
        let bus = bus(&fake);
        let notice = crate::session_events::tests::notice();
        assert_eq!(bus.publish(&notice).await, Err("bus_publish"));
        assert!(bus.connected.lock().await.is_none());
        fake.0.fail_publish.store(false, Ordering::Relaxed);
        bus.publish(&notice).await.unwrap();
        assert_eq!(fake.0.initialized.load(Ordering::Relaxed), 1);
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 2);
        assert_eq!(
            fake.0.subjects.lock().unwrap().as_slice(),
            ["ck.credential_account.event.thalamus-harness.idle.v1"]
        );
    }

    /// A turn's start or end goes out stored and then as a live hint; other events only
    /// stored.
    #[tokio::test]
    async fn a_turn_event_also_goes_out_as_a_live_hint() {
        let fake = Fake::default();
        let bus = bus(&fake);
        let idle = crate::session_events::tests::notice();
        let mut ended = idle.clone();
        ended.event_name = "turn_ended".into();
        bus.publish(&idle).await.unwrap();
        bus.publish(&ended).await.unwrap();
        assert_eq!(
            fake.0.subjects.lock().unwrap().as_slice(),
            [
                "ck.credential_account.event.thalamus-harness.idle.v1",
                "ck.credential_account.event.thalamus-harness.turn_ended.v1",
                "ck.credential_account.live.thalamus-harness.turn_ended.v1",
            ]
        );
    }

    #[tokio::test]
    async fn idle_maintenance_renews_before_expiry_and_refetches_after_refusal() {
        let fake = Fake::default();
        let bus = bus(&fake);
        bus.maintain().await.unwrap();
        for refuse in [false, true] {
            bus.connected.lock().await.as_mut().unwrap().credential.exp =
                crate::now().0 / 1000 + 299;
            fake.0.fail_renew.store(refuse, Ordering::Relaxed);
            bus.maintain().await.unwrap();
            assert!(
                bus.connected.lock().await.as_ref().unwrap().credential.exp
                    > crate::now().0 / 1000 + 300
            );
        }
        let ops = fake.0.ops.lock().unwrap();
        assert_eq!(
            ops.iter().map(|(op, _)| op.as_str()).collect::<Vec<_>>(),
            [
                "ckbus.credential",
                "ckbus.credential_renew",
                "ckbus.credential_renew",
                "ckbus.credential"
            ]
        );
        assert_eq!(ops[1].1, json!({"credential_public":"fake-public"}));
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn nonce_callback_uses_remote_standard_base64_signing() {
        let fake = Fake::default();
        assert_eq!(
            sign_nonce(
                Arc::new(fake.clone()),
                "fake-public".into(),
                b"server-nonce".to_vec()
            )
            .await
            .unwrap(),
            vec![7u8; 64]
        );
        assert_eq!(
            fake.0.ops.lock().unwrap().as_slice(),
            [(
                "ckbus.nonce_sign".into(),
                json!({"credential_public":"fake-public","nonce_b64":"c2VydmVyLW5vbmNl"})
            )]
        );
    }

    /// ck-bus revoked the credential and the client gave up reconnecting: the next use
    /// of the bus replaces the connection with a fresh credential, without trying to
    /// renew the revoked one.
    #[tokio::test]
    async fn a_closed_connection_is_replaced_with_a_fresh_credential() {
        let fake = Fake::default();
        let bus = bus(&fake);
        bus.publish(&crate::session_events::tests::notice())
            .await
            .unwrap();
        fake.0.closed.store(true, Ordering::Relaxed);
        bus.maintain().await.unwrap();
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 2);
        let ops: Vec<String> = fake
            .0
            .ops
            .lock()
            .unwrap()
            .iter()
            .map(|(op, _)| op.clone())
            .collect();
        assert_eq!(ops, ["ckbus.credential", "ckbus.credential"]);
    }

    /// A NATS server stand-in: the first connection signs in, then is cut as revoked;
    /// every later one offers a nonce the revoked credential can no longer sign. It
    /// counts connections, so the test sees how often the client keeps trying.
    async fn revoking_server() -> (String, Arc<AtomicUsize>, tokio::sync::oneshot::Sender<()>) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("nats://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicUsize::new(0));
        let (revoke, revoked) = tokio::sync::oneshot::channel::<()>();
        let count = accepted.clone();
        tokio::spawn(async move {
            let mut revoked = Some(revoked);
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let first = count.fetch_add(1, Ordering::SeqCst) == 0;
                let revoked = if first { revoked.take() } else { None };
                tokio::spawn(async move {
                    let (read, mut write) = socket.into_split();
                    let info = "INFO {\"server_id\":\"fake\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"auth_required\":true,\"nonce\":\"server-nonce\"}\r\n";
                    if write.write_all(info.as_bytes()).await.is_err() {
                        return;
                    }
                    let mut lines = BufReader::new(read).lines();
                    let Some(revoked) = revoked else {
                        // The client can't sign this nonce; wait for it to hang up.
                        while let Ok(Some(_)) = lines.next_line().await {}
                        return;
                    };
                    let mut revoked = revoked;
                    loop {
                        tokio::select! {
                            line = lines.next_line() => match line {
                                Ok(Some(line)) if line.starts_with("PING") => {
                                    let _ = write.write_all(b"PONG\r\n").await;
                                }
                                Ok(Some(_)) => {}
                                _ => return,
                            },
                            _ = &mut revoked => {
                                let _ = write.write_all(b"-ERR 'User Authentication Revoked'\r\n").await;
                                return;
                            }
                        }
                    }
                });
            }
        });
        (address, accepted, revoke)
    }

    /// Against a real NATS client: once ck-bus revokes the credential, the client's
    /// retries stop after a bounded number of attempts, and it reports itself closed.
    #[tokio::test]
    async fn a_revoked_credential_stops_retrying_and_reports_the_connection_closed() {
        let (address, accepted, revoke) = revoking_server().await;
        let fake = Fake::default();
        let credential: Credential =
            serde_json::from_value(fake.call("ckbus.credential", json!({})).await.unwrap())
                .unwrap();
        let options = connect_options(&credential, Arc::new(fake.clone()))
            .reconnect_delay_callback(|_| Duration::from_millis(5));
        let client = options.connect(address.as_str()).await.unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        fake.0.fail_sign.store(true, Ordering::Relaxed);
        revoke.send(()).unwrap();
        // Let the retries run until the count stops moving.
        let mut last = 0;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = accepted.load(Ordering::SeqCst);
            if now == last && now > 1 {
                break;
            }
            last = now;
        }
        let attempts = accepted.load(Ordering::SeqCst) - 1;
        assert!(
            attempts <= RECONNECT_ATTEMPTS + 1,
            "the client kept retrying a revoked credential: {attempts} attempts"
        );
        assert_eq!(
            client.connection_state(),
            async_nats::connection::State::Disconnected
        );
    }
}
