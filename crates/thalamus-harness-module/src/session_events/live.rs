use super::{Bus, Notice};
use crate::compaction::{
    consumer::{Consumer, Delivery},
    contract::notice::{AdvanceNotice, ViewReady},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex;

#[async_trait]
trait CredentialRpc: Send + Sync {
    async fn call(&self, op: &str, params: Value) -> Result<Value, &'static str>;
}
struct Credentials {
    consumer: Arc<SubcConsumer>,
    root: PathBuf,
    nonce: String,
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
                BindIdentity::new(self.root.clone(), crate::MODULE_ID, "session-events"),
                serde_json::to_vec(&json!({"method":op,"params":params}))
                    .map_err(|_| "credential_encode")?,
                CallOptions {
                    consumer_identity: Some(ConsumerIdentity {
                        module_id: crate::MODULE_ID.into(),
                        launch_nonce: self.nonce.clone(),
                    }),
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
}
impl LiveBus {
    pub fn new(connection_file: PathBuf, root: PathBuf) -> Self {
        Self {
            factory: Arc::new(SubcNats {
                connection_file,
                root,
            }),
            credentials: Mutex::new(None),
            connected: Mutex::new(None),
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
    async fn publish_claim(
        &self,
        _subject: String,
        _headers: BTreeMap<String, String>,
    ) -> Result<(), &'static str> {
        Err("compaction_publish_unsupported")
    }
    async fn next_view(&self, _account: &str) -> Result<Option<Box<dyn Delivery>>, &'static str> {
        Err("compaction_consumer_unsupported")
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
    root: PathBuf,
}
#[async_trait]
impl Factory for SubcNats {
    async fn initialize(&self) -> Result<Arc<dyn CredentialRpc>, &'static str> {
        let nonce = subc_os::launch_nonce()
            .map_err(|_| "nonce_read")?
            .ok_or("nonce_missing")?;
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|_| "credential_connect")?;
        Ok(Arc::new(Credentials {
            consumer: Arc::new(consumer),
            root: self.root.clone(),
            nonce: nonce.value().into(),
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
        let result = match notice.subject(&connected.credential.acct) {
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
        }
        result
    }
}

#[async_trait]
impl Connection for NatsConnection {
    async fn publish_claim(
        &self,
        subject: String,
        values: BTreeMap<String, String>,
    ) -> Result<(), &'static str> {
        let mut headers = async_nats::HeaderMap::new();
        for (key, value) in values {
            headers.insert(key.as_str(), value.as_str());
        }
        async_nats::jetstream::new(self.client())
            .publish_with_headers(subject, headers, bytes::Bytes::new())
            .await
            .map_err(|_| "bus_publish")?
            .await
            .map_err(|_| "bus_ack")?;
        Ok(())
    }
    async fn next_view(&self, account: &str) -> Result<Option<Box<dyn Delivery>>, &'static str> {
        let names =
            cortexkit_bus_naming::AccountNames::derive(account).map_err(|_| "bus_account")?;
        let context = async_nats::jetstream::new(self.client());
        // Bootstrap alone creates the durable; module credentials may only bind it.
        let consumer: async_nats::jetstream::consumer::PullConsumer = context
            .get_consumer_from_stream("m_thalamus-harness", &names.streams().event)
            .await
            .map_err(|_| "bus_consumer_bind")?;
        let mut messages = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_millis(100))
            .messages()
            .await
            .map_err(|_| "bus_consumer_fetch")?;
        let Some(message) = messages.next().await else {
            return Ok(None);
        };
        let message = message.map_err(|_| "bus_consumer_message")?;
        // Any provider's view_ready arrives here; the runner accepts one only from the
        // session's own compaction provider.
        let prefix = format!("ck.{account}.event.");
        let suffix = format!(
            ".{}.v1",
            crate::compaction::contract::notice::VIEW_READY_EVENT
        );
        let provider = message
            .subject
            .as_str()
            .strip_prefix(prefix.as_str())
            .and_then(|rest| rest.strip_suffix(suffix.as_str()))
            .filter(|module| !module.is_empty() && !module.contains('.'))
            .map(str::to_owned);
        let ready = provider
            .is_some()
            .then(|| {
                let headers = message.headers.as_ref()?;
                let values = ["session_ref", "view_version", "covers_through", "digest"]
                    .into_iter()
                    .map(|key| Some((key.to_owned(), headers.get(key)?.as_str().to_owned())))
                    .collect::<Option<BTreeMap<_, _>>>()?;
                ViewReady::from_headers(&values).ok()
            })
            .flatten();
        if let (Some(ready), Some(provider)) = (ready, provider) {
            Ok(Some(Box::new(NatsDelivery {
                message,
                ready,
                provider,
            })))
        } else {
            message.double_ack().await.map_err(|_| "bus_consumer_ack")?;
            Ok(None)
        }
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
}

/// Content-free step hints carry their JSON body on the live subject. A lifecycle
/// event goes on the bus as a notice: headers and an empty payload. The body
/// stays behind `events_get`'s access check, since every subscriber in the account can
/// read the bus, and consumers refuse a notice that carries one. The headers name the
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
    (headers, bytes::Bytes::new())
}

struct NatsDelivery {
    message: async_nats::jetstream::Message,
    ready: ViewReady,
    provider: String,
}
#[async_trait]
impl Delivery for NatsDelivery {
    fn ready(&self) -> &ViewReady {
        &self.ready
    }
    fn provider(&self) -> &str {
        &self.provider
    }
    async fn ack(&self) -> Result<(), &'static str> {
        self.message
            .double_ack()
            .await
            .map_err(|_| "bus_consumer_ack")
    }
}

#[async_trait]
impl crate::compaction::publisher::Bus for LiveBus {
    async fn publish_advance(&self, notice: &AdvanceNotice) -> Result<(), &'static str> {
        self.maintain().await?;
        let mut slot = self.connected.lock().await;
        let connected = slot.as_ref().ok_or("bus_connect")?;
        let subject = crate::compaction::contract::notice::event_subject(
            &connected.credential.acct,
            crate::MODULE_ID,
            crate::compaction::contract::notice::ADVANCED_EVENT,
        );
        let mut headers = notice.to_headers();
        headers.insert("Nats-Msg-Id".into(), notice.message_id());
        headers.insert(super::DIGEST_HEADER.into(), notice.digest());
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            connected.connection.publish_claim(subject, headers),
        )
        .await
        .unwrap_or(Err("bus_publish_timeout"));
        if result.is_err() {
            *slot = None;
        }
        result
    }
}
#[async_trait]
impl Consumer for LiveBus {
    async fn next(&self) -> Result<Option<Box<dyn Delivery>>, &'static str> {
        self.maintain().await?;
        let mut slot = self.connected.lock().await;
        let connected = slot.as_ref().ok_or("bus_connect")?;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            connected.connection.next_view(&connected.credential.acct),
        )
        .await
        .unwrap_or(Err("bus_consumer_timeout"));
        if result.is_err() {
            *slot = None;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex as StdMutex,
    };

    #[test]
    fn a_live_step_hint_carries_the_closed_body_and_no_notice_headers() {
        use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished, StepRef};
        let hint = StepFinished::new(
            StepRef::new(crate::MODULE_ID, "session-ref", "lineage", 7),
            "run",
            "msg_step",
            std::num::NonZeroU64::MIN,
            "completed",
            "opencode",
            "session",
            "provider",
            "model",
            10,
            11,
        )
        .with_harness_step_ref("msg_step");
        let notice = Notice::step_finished(&hint, None, None).unwrap();
        let (headers, payload) = wire(&notice);
        assert!(headers.is_empty());
        assert_eq!(payload.as_ref(), notice.body.as_bytes());
        assert_eq!(
            decode_step_finished(&notice.subject("acme").unwrap(), &payload).unwrap(),
            hint
        );
        let mut unclosed: Value = serde_json::from_slice(&payload).unwrap();
        unclosed["prompt"] = json!("private content");
        assert!(decode_step_finished(
            &notice.subject("acme").unwrap(),
            &serde_json::to_vec(&unclosed).unwrap()
        )
        .is_err());
    }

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
        claims: StdMutex<Vec<BTreeMap<String, String>>>,
        read_accounts: StdMutex<Vec<String>>,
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
        async fn publish_claim(
            &self,
            subject: String,
            headers: BTreeMap<String, String>,
        ) -> Result<(), &'static str> {
            if self.0.fail_publish.load(Ordering::Relaxed) {
                return Err("bus_publish");
            }
            self.0.subjects.lock().unwrap().push(subject);
            self.0.claims.lock().unwrap().push(headers);
            Ok(())
        }
        async fn next_view(
            &self,
            account: &str,
        ) -> Result<Option<Box<dyn Delivery>>, &'static str> {
            self.0.read_accounts.lock().unwrap().push(account.into());
            Ok(None)
        }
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
    }
    fn bus(fake: &Fake) -> LiveBus {
        LiveBus {
            factory: Arc::new(fake.clone()),
            credentials: Mutex::new(None),
            connected: Mutex::new(None),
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

    #[tokio::test]
    async fn compaction_claim_uses_contract_headers_and_shares_session_event_connection() {
        use crate::compaction::publisher::Bus as _;
        let fake = Fake::default();
        let bus = bus(&fake);
        bus.publish(&crate::session_events::tests::notice())
            .await
            .unwrap();
        let notice =
            AdvanceNotice::new("a".repeat(32), 1, "l1", 0, "0".repeat(64), 5, "test/model");
        bus.publish_advance(&notice).await.unwrap();
        assert!(bus.next().await.unwrap().is_none());
        assert_eq!(fake.0.initialized.load(Ordering::Relaxed), 1);
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 1);
        assert_eq!(
            fake.0.read_accounts.lock().unwrap().as_slice(),
            ["credential_account"]
        );
        assert_eq!(
            fake.0.subjects.lock().unwrap()[1],
            "ck.credential_account.event.thalamus-harness.compaction.advanced.v1"
        );
        let mut expected = notice.to_headers();
        expected.insert(
            "Nats-Msg-Id".into(),
            format!("{}:advanced:1", "a".repeat(32)),
        );
        expected.insert("Ck-Content-Digest".into(), notice.digest());
        assert_eq!(fake.0.claims.lock().unwrap().as_slice(), [expected]);
        fake.0.fail_publish.store(true, Ordering::Relaxed);
        assert_eq!(bus.publish_advance(&notice).await, Err("bus_publish"));
        assert!(bus.connected.lock().await.is_none());
        fake.0.fail_publish.store(false, Ordering::Relaxed);
        bus.publish_advance(&notice).await.unwrap();
        assert_eq!(fake.0.connections.load(Ordering::Relaxed), 2);
        assert_eq!(fake.0.initialized.load(Ordering::Relaxed), 1);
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
