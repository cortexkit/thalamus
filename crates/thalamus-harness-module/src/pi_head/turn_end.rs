//! A steer Pi still holds after its turn settles starts a turn of its own.
use super::*;
use crate::runner::{host::UntakenSteers, SendRecord};

mod retry;
use retry::{Next, ReplayLink};

/// The run assignment is written before clearing Pi. A verified clear is recorded
/// before prompting, so a restart can tell whether the clear was verified.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Replay {
    pub run: String,
    pub members: Vec<String>,
    pub cleared: bool,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub retries: std::collections::BTreeSet<String>,
}

impl Replay {
    fn key(&self, member: &str) -> String {
        let key = format!(
            "thalamus-replay-{}-{}",
            launch_hash(&self.run),
            launch_hash(member)
        );
        if self.retries.contains(member) {
            format!("{key}-retry")
        } else {
            key
        }
    }
}

impl PiHeadHost {
    #[cfg(test)]
    pub(crate) fn runs_for_test(&self, reference: &str) -> Vec<crate::runner::RunRecord> {
        self.store.read(reference, |tx| tx.runs()).unwrap()
    }
    #[cfg(test)]
    #[cfg(any(unix, windows))]
    pub(crate) fn hold_replays_for_test(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.replay_hold.lock().unwrap() = Some(gate.clone());
        gate
    }
    pub(super) fn held_steer_group(
        &self,
        key: &str,
        session: &SessionId,
        ids: &[DeliveryId],
    ) -> Vec<UntakenSteers> {
        let attached = self.attached.lock().unwrap();
        let Some(current) = attached
            .get(key)
            .filter(|current| current.session == *session)
        else {
            return Vec::new();
        };
        let mut held: Vec<_> = current
            .handed
            .iter()
            .filter(|(id, handed)| handed.kept && ids.iter().any(|candidate| candidate.0 == **id))
            .collect();
        held.sort_by_key(|(_, handed)| handed.order);
        if held.is_empty() {
            return Vec::new();
        }
        vec![UntakenSteers {
            steers: held
                .into_iter()
                .map(|(id, _)| DeliveryId(id.clone()))
                .collect(),
            joins: None,
        }]
    }

    pub(crate) fn replay_members(&self, reference: &str) -> Vec<String> {
        self.store
            .read(reference, |tx| {
                let sends: Vec<SendRecord> = tx.live_sends()?;
                Ok(sends
                    .into_iter()
                    .filter_map(|send| send.pi_replay)
                    .filter(|replay| replay.cleared)
                    .flat_map(|replay| replay.members)
                    .collect())
            })
            .unwrap_or_default()
    }

    pub(super) async fn resume_held_steers(&self, key: &str, session: &SessionId) {
        if self
            .replays_closed
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let Some((reference, rpc, handing)) = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|current| current.session == *session)
            .and_then(|current| {
                Some((
                    current.reference.clone(),
                    current.rpc()?,
                    current.handing.clone(),
                ))
            })
        else {
            return;
        };
        let Ok(handing) = handing.try_lock_owned() else {
            return;
        };
        if rpc.busy() != Some(false) {
            return;
        }
        let intent = self.store.read(&reference, |tx| {
            let sends: Vec<SendRecord> = tx.live_sends()?;
            Ok(sends.into_iter().find_map(|send| send.pi_replay))
        });
        let Ok(Some(mut replay)) = intent else {
            return;
        };
        let requests: Vec<_> = {
            let ledger = self.ledger.lock().unwrap();
            replay
                .members
                .iter()
                .filter_map(|id| {
                    ledger
                        .record(&DeliveryId(id.clone()))
                        .ok()
                        .flatten()
                        .filter(|receipt| {
                            matches!(
                                receipt.state,
                                ReceiptState::HandedToHost | ReceiptState::Landed { .. }
                            )
                        })
                        .map(|receipt| receipt.request)
                })
                .collect()
        };
        if requests.len() != replay.members.len() {
            return;
        }
        let images: Result<Vec<_>, _> = replay
            .members
            .iter()
            .map(|id| self.delivery_images(id))
            .collect();
        let Ok(images) = images else {
            return;
        };
        if !replay.cleared {
            // A completed clear without the durable confirmation below lost its reply.
            // The write alone cannot prove which messages Pi removed, so never replay it.
            match retry::next(
                &mut replay,
                "clear",
                &ReplayIo {
                    host: self,
                    reference: &reference,
                    rpc: &rpc,
                },
            )
            .await
            {
                Ok(Next::Write) => {}
                Ok(Next::Handed | Next::Unknown) => {
                    self.abandon_replay(key, &reference, &replay);
                    return;
                }
                Err(()) => return,
            }
            let cleared = match rpc
                .replay_call(&replay.key("clear"), json!({"type":"clear_queue"}))
                .await
            {
                Ok(data) => [&data["steering"], &data["followUp"]]
                    .into_iter()
                    .filter_map(Value::as_array)
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<Vec<_>>(),
                Err(_) => {
                    self.state_changed(&reference);
                    return;
                }
            };
            let expected: Vec<_> = requests
                .iter()
                .map(|request| to_pi(&request.text).into_owned())
                .collect();
            if cleared != expected {
                tracing::warn!(target:"pi_head",session=%reference,deliveries=?replay.members,
                    "Pi cleared a queue other than the held steers; none is replayed");
                self.abandon_replay(key, &reference, &replay);
                return;
            }
            let written = self.store.write(&reference, |tx| {
                let sends: Vec<SendRecord> = tx.live_sends()?;
                for mut send in sends {
                    if let Some(intent) = send
                        .pi_replay
                        .as_mut()
                        .filter(|intent| intent.run == replay.run)
                    {
                        intent.cleared = true;
                        tx.put_send(&send.send_id, &send)?;
                    }
                }
                Ok(())
            });
            if written.is_err() {
                return;
            }
            replay.cleared = true;
        }
        let mut pending = Vec::new();
        for (index, id) in replay.members.clone().iter().enumerate() {
            match retry::next(
                &mut replay,
                id,
                &ReplayIo {
                    host: self,
                    reference: &reference,
                    rpc: &rpc,
                },
            )
            .await
            {
                Ok(Next::Handed) => {}
                Ok(Next::Unknown) => {
                    self.abandon_replay(key, &reference, &replay);
                    return;
                }
                Ok(Next::Write) => {
                    let given = self
                        .attached
                        .lock()
                        .unwrap()
                        .get(key)
                        .and_then(|current| current.handed.get(id))
                        .is_none_or(|handed| !handed.kept && handed.given);
                    // The stand-in pipe has no holder table. Its acknowledged handoff
                    // still prevents an observation from sending it a second time.
                    if rpc.has_holder() || !given {
                        pending.push(index);
                    }
                }
                Err(_) => return,
            }
        }
        if pending.is_empty() {
            return;
        }
        {
            let mut attached = self.attached.lock().unwrap();
            let Some(current) = attached.get_mut(key) else {
                return;
            };
            for &index in &pending {
                if let Some(handed) = current.handed.get_mut(&replay.members[index]) {
                    handed.kept = false;
                    handed.steer = index != 0;
                    handed.given = false;
                    handed.at = Some(rpc.stored());
                    handed.aborts = rpc.aborts();
                }
            }
        }
        let (attached, ledger, listener, key) = (
            self.attached.clone(),
            self.ledger.clone(),
            self.listener.read().unwrap().clone(),
            key.to_owned(),
        );
        #[cfg(test)]
        let replay_gate = self.replay_hold.lock().unwrap().clone();
        let closed = self.replays_closed.clone();
        // Prompt preflight asks the runner for the turn's plan, so observation must
        // finish without waiting for the prompt's RPC answer.
        tokio::spawn(async move {
            #[cfg(test)]
            if let Some(gate) = replay_gate {
                let _ = gate.acquire().await;
            }
            if closed.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            let send = |index: usize, result: Result<Value, RpcError>| {
                let id = &replay.members[index];
                if let Err(error @ (RpcError::Refused { .. } | RpcError::InputHandled)) =
                    PiRpc::delivery_result(result)
                {
                    if let Some(current) = attached.lock().unwrap().get_mut(&key) {
                        current.handed.remove(id);
                    }
                    let refused =
                        Self::record_rpc_refusal(&ledger, &DeliveryId(id.clone()), &error);
                    if let Err(error) = refused {
                        tracing::warn!(target:"pi_head",session=%reference,delivery=%id,%error,"a refused replay could not be recorded as not delivered");
                    }
                    tracing::warn!(target:"pi_head",session=%reference,delivery=%id,%error,"Pi refused a replayed held steer");
                } else if let Some(handed) = attached
                    .lock()
                    .unwrap()
                    .get_mut(&key)
                    .and_then(|current| current.handed.get_mut(id))
                {
                    handed.given = true;
                }
            };
            let first = async {
                if pending.contains(&0) {
                    send(
                        0,
                        rpc.replay_call(
                            &replay.key(&replay.members[0]),
                            PiRpc::delivery_command(&to_pi(&requests[0].text), &images[0], false),
                        )
                        .await,
                    );
                }
            };
            let rest = async {
                for index in pending.iter().copied().filter(|index| *index != 0) {
                    send(
                        index,
                        rpc.replay_call(
                            &replay.key(&replay.members[index]),
                            PiRpc::delivery_command(
                                &to_pi(&requests[index].text),
                                &images[index],
                                true,
                            ),
                        )
                        .await,
                    );
                }
            };
            tokio::join!(first, rest);
            drop(handing);
            if let Some(listener) = listener {
                listener(&reference);
            }
        });
    }

    fn abandon_replay(&self, key: &str, reference: &str, replay: &Replay) {
        if let Some(current) = self.attached.lock().unwrap().get_mut(key) {
            for id in &replay.members {
                current.handed.remove(id);
            }
        }
        self.record_unknown(reference, &replay.members, 0);
    }
}

struct ReplayIo<'a> {
    host: &'a PiHeadHost,
    reference: &'a str,
    rpc: &'a PiRpc,
}

#[async_trait]
impl ReplayLink for ReplayIo<'_> {
    async fn lookup(&self, key: &str) -> Result<Option<crate::holder::protocol::OpRecord>, ()> {
        self.rpc.replay_op(key).await.map_err(|_| ())
    }

    fn persist(&self, replay: &Replay) -> Result<(), ()> {
        self.host
            .store
            .write(self.reference, |tx| {
                let sends: Vec<SendRecord> = tx.live_sends()?;
                let mut written = false;
                for mut send in sends {
                    if send
                        .pi_replay
                        .as_ref()
                        .is_some_and(|intent| intent.run == replay.run)
                    {
                        send.pi_replay = Some(replay.clone());
                        tx.put_send(&send.send_id, &send)?;
                        written = true;
                    }
                }
                Ok(written)
            })
            .map_err(|_| ())?
            .then_some(())
            .ok_or(())
    }
}
