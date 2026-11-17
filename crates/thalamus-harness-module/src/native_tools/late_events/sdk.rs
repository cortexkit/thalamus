//! Adapter for the SDK's credential-renewing durable reader. Keeping the client
//! beside its reader keeps credential maintenance alive across idle periods.
use super::{relative_subject, Bus, Delivery, Receipt, DURABLE, RETRY};
use async_trait::async_trait;
use cortexkit_bus_client::{BusClient, BusClientOptions, EventDelivery, EventItem, EventReader};
use cortexkit_bus_naming::{AccountNames, EventSubject};
use std::sync::Arc;
use tokio::sync::Mutex;

#[async_trait]
pub(crate) trait Reader: Send {
    async fn next(&mut self) -> Result<Option<Delivery>, &'static str>;
}
#[async_trait]
pub(crate) trait Connector: Send + Sync {
    async fn bind(&self) -> Result<Box<dyn Reader>, &'static str>;
}

pub(crate) struct SdkBus {
    connector: Arc<dyn Connector>,
    reader: Mutex<Option<Box<dyn Reader>>>,
}
impl SdkBus {
    pub(crate) fn new(live: Arc<crate::session_events::live::LiveBus>) -> Self {
        Self::with_connector(Arc::new(Connect(live)))
    }
    pub(crate) fn with_connector(connector: Arc<dyn Connector>) -> Self {
        Self {
            connector,
            reader: Mutex::new(None),
        }
    }
}
struct Connect(Arc<crate::session_events::live::LiveBus>);
#[async_trait]
impl Connector for Connect {
    async fn bind(&self) -> Result<Box<dyn Reader>, &'static str> {
        let consumer = self.0.consumer().await?;
        let opts = BusClientOptions::new(crate::MODULE_ID).map_err(|_| "bus_module")?;
        let client = BusClient::connect(consumer, opts)
            .await
            .map_err(|_| "bus_connect")?;
        // The service provisions the durable and filters. The SDK only attaches and
        // rebinds it when the module credential is replaced.
        let reader = client
            .event_reader(DURABLE)
            .await
            .map_err(|_| "bus_reader_bind")?;
        Ok(Box::new(SdkReader { client, reader }))
    }
}
struct SdkReader {
    client: BusClient,
    reader: EventReader,
}
#[async_trait]
impl Reader for SdkReader {
    async fn next(&mut self) -> Result<Option<Delivery>, &'static str> {
        match self.reader.next().await.map_err(|_| "bus_reader_next")? {
            EventItem::Delivery(event) => {
                let body = event.body.to_vec();
                let subject = event.subject.clone();
                delivery(
                    self.client.acct(),
                    &subject,
                    body,
                    Box::new(SdkReceipt(event)),
                )
                .map(Some)
            }
            EventItem::Malformed(event) => {
                tracing::warn!(target: "native_tools", reason = ?event.reason,
                    "malformed late-results bus record terminated");
                event.term().await.map_err(|_| "bus_reader_term")?;
                Ok(None)
            }
            _ => Err("bus_reader_item"),
        }
    }
}

/// The SDK validates the original subject against its credential's account before
/// exposing EventSubject. Reconstitute that account-qualified spelling so the
/// decoder's account boundary stays explicit as the transport changes.
pub(crate) fn delivery(
    account: &str,
    subject: &EventSubject,
    body: Vec<u8>,
    receipt: Box<dyn Receipt>,
) -> Result<Delivery, &'static str> {
    let names = AccountNames::derive(account).map_err(|_| "bus_account")?;
    let full = match &subject.reader {
        Some(reader) => names.event_subject_with_reader(
            &subject.module,
            &subject.event,
            subject.version,
            reader,
        ),
        None => names.event_subject(&subject.module, &subject.event, subject.version),
    }
    .map_err(|_| "late_result_subject")?;
    Ok(Delivery {
        subject: relative_subject(account, &full)?.to_owned(),
        body,
        receipt,
    })
}
struct SdkReceipt(EventDelivery);
#[async_trait]
impl Receipt for SdkReceipt {
    async fn ack(&self) -> Result<(), &'static str> {
        self.0.ack().await.map_err(|_| "bus_ack")
    }
    async fn retry(&self) -> Result<(), &'static str> {
        self.0.nak(RETRY).await.map_err(|_| "bus_nak")
    }
}
#[async_trait]
impl Bus for SdkBus {
    async fn next_late_result(&self) -> Result<Option<Delivery>, &'static str> {
        let mut slot = self.reader.lock().await;
        if slot.is_none() {
            *slot = Some(self.connector.bind().await?);
        }
        let result = slot.as_mut().expect("bound reader").next().await;
        if result.is_err() {
            *slot = None;
        }
        result
    }
}
