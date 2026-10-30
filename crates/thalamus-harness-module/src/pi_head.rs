//! Host control for a person-started Pi. Pi remains the only session-file writer;
//! deliveries share the runner's durable protocol-4 watch snapshot.
use crate::{
    bridge::shim_v4::WatchState,
    management::{OpenModel, SharedLedger},
    runner::{
        host::{Host, HostState, Launch, Launched},
        store::{Store, Tx},
    },
};
use async_trait::async_trait;
use cortexkit_role_llm_runner::errors::ContextCeilingDetail;
use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use thalamus_harness::{
    contract::{DeliverError, DeliveryId, InterruptError, SessionId},
    ledger::{DeliveryRequest, LedgerError, LedgerRefusal, Receipt, ReceiptState},
    read_surface::{ReadError, Usage},
};

pub mod history;

/// The model and limits reported by the extension when it attaches.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Model {
    #[serde(flatten)]
    pub model: OpenModel,
    pub context_window: u64,
    pub max_output_tokens: Option<u64>,
}

/// The file path is only metadata for a future history reader; attachment never
/// opens it. Persona selection belongs to the installation's plan source.
#[derive(Clone, Debug, Deserialize)]
pub struct OpenRequest {
    pub session_id: String,
    pub session_file: String,
    pub cwd: String,
    pub pi_version: String,
    pub model: Model,
}

pub mod open;

/// Pending controls in the flat watch reply's `pushes` array. Delivery ids are
/// the ledger's ids; interrupt ids are stable, generated control identities.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Push {
    Deliver {
        id: DeliveryId,
        request: DeliveryRequest,
    },
    Interrupt {
        id: String,
    },
}
impl Push {
    pub fn id(&self) -> &str {
        match self {
            Self::Deliver { id, .. } => &id.0,
            Self::Interrupt { id } => id,
        }
    }
}

struct Attached {
    reference: String,
    session: SessionId,
    model: Model,
    state: HostState,
    usage: Option<Usage>,
    context_tokens: Option<u64>,
    history: Option<history::Binding>,
}

#[cfg(test)]
type OfferObserver = Arc<dyn Fn(&str) + Send + Sync>;

pub struct PiHeadHost {
    db: Arc<SqliteStore>,
    store: Store,
    ledger: SharedLedger,
    attached: Mutex<BTreeMap<String, Attached>>,
    signals: Mutex<BTreeMap<String, tokio::sync::watch::Sender<u64>>>,
    liveness: std::sync::RwLock<Option<Arc<dyn open::Liveness>>>,
    #[cfg(test)]
    offer_observer: Mutex<Option<OfferObserver>>,
}

fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn pending(state: &Value) -> rusqlite::Result<Vec<Push>> {
    state.get("pushes").map_or(Ok(Vec::new()), |value| {
        serde_json::from_value(value.clone()).map_err(sql_error)
    })
}

fn delivery_error(error: LedgerError) -> DeliverError {
    match error {
        LedgerError::Refused(
            LedgerRefusal::DeliveryIdTextMismatch
            | LedgerRefusal::DeliveryIdMetadataMismatch
            | LedgerRefusal::CallerIdReuse,
        ) => DeliverError::DeliveryIdReuse,
        _ => DeliverError::TransportUnavailable,
    }
}

impl PiHeadHost {
    pub fn new(ledger: SharedLedger) -> Result<Self, crate::Error> {
        let db = ledger.lock().unwrap().agent_data_store().clone();
        Ok(Self {
            store: Store::open(db.clone())?,
            db,
            ledger,
            attached: Mutex::new(BTreeMap::new()),
            signals: Mutex::new(BTreeMap::new()),
            liveness: std::sync::RwLock::new(None),
            #[cfg(test)]
            offer_observer: Mutex::new(None),
        })
    }

    pub fn set_liveness(&self, liveness: Arc<dyn open::Liveness>) {
        *self.liveness.write().unwrap() = Some(liveness);
    }

    /// Register an already-running Pi. Its read-only history source is bound
    /// separately. `reference` is the runner session reference, distinct
    /// from its host key. Reattachment retains all unconfirmed durable controls.
    pub fn attach(
        &self,
        key: &str,
        reference: &str,
        session: SessionId,
        model: Model,
    ) -> Result<(), crate::Error> {
        let mut attached = self.attached.lock().unwrap();
        let record = self.store.snapshot(reference, |tx| tx.session::<Value>())?;
        if record.is_some_and(|record| record["harness"] != "pi") {
            return Err("pi_head_requires_pi_session".into());
        }
        if attached
            .get(key)
            .is_some_and(|current| current.session != session || current.reference != reference)
        {
            return Err("pi_head_session_mismatch".into());
        }
        attached.insert(
            key.into(),
            Attached {
                reference: reference.into(),
                session,
                model,
                state: HostState::Unknown,
                usage: None,
                context_tokens: None,
                history: None,
            },
        );
        Ok(())
    }

    /// Feed extension observations without adding an event route. Context size is
    /// a measured input size, not a token count invented from the model's capacity.
    pub fn report_state(
        &self,
        key: &str,
        session: &SessionId,
        state: HostState,
        usage: Option<Usage>,
        context_tokens: Option<u64>,
    ) -> Result<(), ReadError> {
        let mut attached = self.attached.lock().unwrap();
        let current = attached
            .get_mut(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        current.state = state;
        current.usage = usage;
        current.context_tokens = context_tokens;
        Ok(())
    }

    fn offer(&self, key: &str) {
        #[cfg(test)]
        if let Some(observer) = self.offer_observer.lock().unwrap().as_ref() {
            observer(key);
        }
        if let Some(signal) = self.signals.lock().unwrap().get(key) {
            signal.send_modify(|value| *value = value.wrapping_add(1));
        }
    }

    fn enqueue(&self, key: &str, push: Push) -> Result<(), crate::Error> {
        self.store.write(key, |tx| {
            let (_, mut state) = tx.transport()?;
            let mut pushes = pending(&state)?;
            if !pushes.iter().any(|current| current.id() == push.id()) {
                pushes.push(push);
            }
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            tx.put_transport(&state)?;
            Ok(())
        })?;
        self.offer(key);
        Ok(())
    }

    /// Read the existing watch row. A cursor is not a confirmation: every snapshot
    /// retains every unconfirmed control, once each, even after reconnect.
    pub fn watch_snapshot(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<WatchState, crate::Error> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            return Err("pi_head_detached".into());
        }
        let reference = &attached.get(key).unwrap().reference;
        self.store.snapshot(reference, |tx| {
            let (seq, mut state) = tx.transport()?;
            let render_tags = state["render_tags"].as_bool().unwrap_or(false);
            state
                .as_object_mut()
                .ok_or(rusqlite::Error::InvalidQuery)?
                .remove("render_tags");
            Ok(WatchState {
                seq,
                render_tags,
                fields: state
                    .as_object()
                    .cloned()
                    .ok_or(rusqlite::Error::InvalidQuery)?,
            })
        })
    }

    /// Subscribe before reading a snapshot, then combine these commit hints with
    /// the runner's view/tag notifications when serving the shared watch route.
    pub fn watch_changes(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<tokio::sync::watch::Receiver<u64>, crate::Error> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or("pi_head_detached")?;
        Ok(self
            .signals
            .lock()
            .unwrap()
            .entry(current.reference.clone())
            .or_insert_with(|| tokio::sync::watch::channel(0).0)
            .subscribe())
    }

    /// Remove a confirmed push and hand its delivery receipt to the host in one
    /// transaction. Repeated confirmations are no-ops. Interrupts have no receipt.
    pub fn confirm_push(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
    ) -> Result<(), crate::Error> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            return Err("pi_head_detached".into());
        }
        let ledger = self.ledger.lock().unwrap();
        let reference = attached.get(key).unwrap().reference.clone();
        let notification = self.db.with_conn_fenced(|tx| {
            let transport = Tx::detached(tx, &reference);
            let (_, mut state) = transport.transport()?;
            let mut pushes = pending(&state)?;
            let Some(index) = pushes.iter().position(|push| push.id() == id) else {
                return Ok(None);
            };
            let notification = match pushes.remove(index) {
                Push::Deliver { id, .. } => Some(
                    ledger
                        .transition_in_transaction(
                            tx,
                            &id,
                            ReceiptState::HandedToHost,
                            crate::now(),
                        )
                        .map_err(sql_error)?,
                ),
                Push::Interrupt { .. } => None,
            };
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            transport.put_transport(&state)?;
            Ok(notification)
        })?;
        drop(ledger);
        drop(attached);
        if let Some(notification) = notification {
            notification.publish();
        }
        self.offer(&reference);
        Ok(())
    }

    fn detach(&self, key: &str, session: &SessionId) {
        let mut attached = self.attached.lock().unwrap();
        if attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            attached.remove(key);
            if let Some(liveness) = self.liveness.read().unwrap().as_ref() {
                liveness.detached(&session.0);
            }
        }
    }
}

#[async_trait]
impl Host for PiHeadHost {
    async fn write_marker_or_draft(
        &self,
        key: &str,
        session: &SessionId,
        _messages: &[Value],
        draft: Option<&Value>,
    ) -> Result<crate::runner::host::MarkerWrite, crate::Error> {
        self.watch_snapshot(key, session)?;
        Ok(crate::runner::host::MarkerWrite::Deferred(
            draft.ok_or("pi_cut_draft_missing")?.clone(),
        ))
    }

    async fn launch(
        &self,
        _key: &str,
        _launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        Err(
            json!({"ok":false,"error":"pi_head_launch_unsupported","message":"Pi heads attach to an existing session; there is nothing to launch"}),
        )
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        let attached = self.attached.lock().unwrap();
        if !attached.get(key).is_some_and(|current| {
            current.session == request.session && current.state != HostState::Ended
        }) {
            return Err(DeliverError::SessionGone);
        }
        self.ledger
            .lock()
            .unwrap()
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(delivery_error)
    }

    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let attached = self.attached.lock().unwrap();
        if !attached.get(key).is_some_and(|current| {
            current.session == request.session && current.state != HostState::Ended
        }) {
            return Err(DeliverError::SessionGone);
        }
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .accept(request.clone(), crate::now())
            .map_err(delivery_error)?
            .receipt;
        if receipt.state == ReceiptState::Accepted {
            self.enqueue(
                &attached.get(key).unwrap().reference,
                Push::Deliver {
                    id: request.delivery_id.clone(),
                    request,
                },
            )
            .map_err(|_| DeliverError::TransportUnavailable)?;
        }
        Ok(receipt)
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session && current.state != HostState::Ended)
        {
            return Err(InterruptError::SessionGone);
        }
        self.enqueue(
            &attached.get(key).unwrap().reference,
            Push::Interrupt {
                id: format!("pi-interrupt:{}", uuid::Uuid::new_v4()),
            },
        )
        .map_err(|_| InterruptError::TransportUnavailable)
    }

    async fn message(
        &self,
        _key: &str,
        _session: &SessionId,
        _mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn history_page(
        &self,
        key: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        self.read_history_page(key, session, before, limit)
            .await
            .map(|page| {
                (
                    page.entries.into_iter().map(|entry| entry.raw).collect(),
                    page.more,
                )
            })
            .map_err(history::read_error)
    }

    async fn history_message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.read_history_message(key, session, mid)
            .await
            .map(|entry| entry.map(|entry| entry.raw))
            .map_err(history::read_error)
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        Ok((current.state, current.usage.clone()))
    }

    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        let attached = self.attached.lock().unwrap();
        Ok(attached
            .get(key)
            .filter(|current| &current.session == session && &current.model.model == model)
            .map(|current| {
                (
                    current.model.context_window,
                    current.model.max_output_tokens,
                )
            }))
    }

    async fn context_ceiling(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Option<ContextCeilingDetail> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)?;
        let size = current.context_tokens?;
        (size >= current.model.context_window)
            .then(|| ContextCeilingDetail::new(current.model.context_window, size, "over_window"))
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.detach(key, session);
        Ok(())
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.detach(key, session);
        true
    }
}

#[cfg(test)]
mod tests;
