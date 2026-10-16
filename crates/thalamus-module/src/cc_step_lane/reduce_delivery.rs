//! Queue response-side reductions without blocking streaming. Each response retains
//! the client that served its request, even if a later request changes conversations.

use crate::step_contract::StepClient;
use std::sync::Arc;
use thalamus_core::{
    reduce_intercept::ResponseReduceSink, ReduceCall, ReduceQueueError, ReduceSink, ReduceStats,
};
use tokio::sync::{mpsc, Mutex};

type Client = Arc<Mutex<StepClient>>;

pub(super) struct Queue(mpsc::Sender<Work>);

struct Work {
    client: Option<Client>,
    lineage: String,
    calls: Vec<ReduceCall>,
}

struct ResponseSink {
    sender: mpsc::Sender<Work>,
    client: Option<Client>,
    lineage: String,
}

impl Queue {
    pub(super) fn new(stats: Arc<ReduceStats>) -> Self {
        let (sender, mut receiver) = mpsc::channel::<Work>(1024);
        tokio::spawn(async move {
            // Forks can inherit the Magic Context conversation's session identifier,
            // and therefore reuse its daemon route. Deduplicate successful tool-use IDs
            // across those clients too; refuse at the memory bound instead of evicting.
            let mut delivered = std::collections::HashSet::new();
            while let Some(work) = receiver.recv().await {
                for call in work.calls {
                    let result = match &work.client {
                        Some(client) => match tokio::time::timeout(
                            crate::reduce_client::ATTEMPT_TIMEOUT,
                            client.lock(),
                        )
                        .await
                        {
                            Ok(mut client) => {
                                let id = (client.reduce_route_key(), call.tool_use_id.clone());
                                if delivered.contains(&id) {
                                    Ok(crate::step_contract::reduce::ReduceReply {
                                        duplicate: true,
                                        ..Default::default()
                                    })
                                } else if delivered.len() >= 65_536 {
                                    Err("step_reduce_delivery_ids_full".into())
                                } else {
                                    let reply = client.reduce(&call, &stats).await;
                                    if reply.is_ok() {
                                        delivered.insert(id);
                                    }
                                    reply
                                }
                            }
                            Err(_) => Err("step_reduce_client_busy".into()),
                        },
                        None => Err("step_reduce_client_missing".into()),
                    };
                    match result {
                        Ok(reply) => {
                            stats.record_unknown(reply.unknown, reply.after_retry);
                            stats.record_step_result(reply.acknowledged, reply.duplicate);
                            tracing::debug!(target: "reduce", lineage = %work.lineage,
                                tool_use_id = %call.tool_use_id, acknowledged = reply.acknowledged,
                                unknown = reply.unknown, after_retry = reply.after_retry,
                                "step ctx_reduce delivered");
                        }
                        Err(error) => {
                            stats.record_enqueue_failure(1);
                            tracing::warn!(target: "reduce", lineage = %work.lineage,
                                tool_use_id = %call.tool_use_id, %error, "step ctx_reduce failed");
                        }
                    }
                }
            }
        });
        Self(sender)
    }

    pub(super) fn capture(&self, lineage: String, client: Option<Client>) -> ResponseReduceSink {
        ResponseReduceSink(Arc::new(ResponseSink {
            sender: self.0.clone(),
            client,
            lineage,
        }))
    }
}

impl ReduceSink for ResponseSink {
    fn try_enqueue(
        &self,
        _conversation_key: String,
        calls: Vec<ReduceCall>,
    ) -> Result<(), ReduceQueueError> {
        self.sender
            .try_send(Work {
                client: self.client.clone(),
                lineage: self.lineage.clone(),
                calls,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ReduceQueueError::Full,
                mpsc::error::TrySendError::Closed(_) => ReduceQueueError::Closed,
            })
    }
}
