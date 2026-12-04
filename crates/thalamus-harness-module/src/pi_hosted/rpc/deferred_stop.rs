//! A deferred Stop has two boundaries: the holder's keyed stdin write proves it
//! was sent; a later get_state proves Pi is idle. Untaken steers remain queued for
//! the runner to assign to their successor run.
//! A lost abort reply never authorizes sending another abort for the same intent.

use super::*;

#[async_trait::async_trait]
trait StopLink: Sync {
    async fn write_once(&self, key: &str, command: &str) -> Result<(), RpcError>;
    async fn state(&self) -> Result<Value, RpcError>;
}

async fn finish(
    link: &impl StopLink,
    key: &str,
    session: &str,
    bound: Duration,
    on_written: impl FnOnce() + Send,
) -> Result<(), RpcError> {
    tokio::time::timeout(bound, async {
        let state = link.state().await?;
        if state["sessionId"].as_str() != Some(session) {
            return Err(RpcError::Refused {
                command: None,
                message: Some("the deferred Stop's native session changed".into()),
            });
        }
        link.write_once(&format!("{key}-abort"), "abort").await?;
        on_written();
        loop {
            let state = link.state().await?;
            if state["sessionId"].as_str() != Some(session) {
                return Err(RpcError::Refused {
                    command: None,
                    message: Some("the deferred Stop's native session changed".into()),
                });
            }
            match (
                state["isStreaming"].as_bool(),
                state["pendingMessageCount"].as_u64(),
            ) {
                (Some(false), Some(_)) => return Ok(()),
                (None, _) | (_, None) => return Err(RpcError::Unreadable),
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .map_err(|_| RpcError::Timeout)?
}

impl PiRpc {
    #[cfg(any(unix, windows, test))]
    pub(crate) fn bind_holder(&self, holder: Arc<thalamus_holder::attached::Attached>) {
        let _ = self.held.set(holder);
    }

    pub(crate) async fn stop_turn_keyed(
        &self,
        key: &str,
        session: &str,
        on_written: impl FnOnce() + Send,
    ) -> Result<(), RpcError> {
        let result = finish(self, key, session, ABORT_DEADLINE, on_written).await;
        if result.is_err() {
            tracing::warn!(target:"pi_hosted",head=%self.name,"a deferred Stop is still pending; its abort will not be sent twice");
        }
        result
    }
}

#[async_trait::async_trait]
impl StopLink for PiRpc {
    async fn write_once(&self, key: &str, command: &str) -> Result<(), RpcError> {
        use thalamus_holder::{client::Mutation, protocol::OpState};
        let holder = self.held.get().ok_or(RpcError::Closed)?;
        let body = json!({"id":key,"type":command});
        // The holder records this operation key before writing. A retry replays a
        // completed write from that record, never writes it to stdin again.
        let op = holder
            .mutate(
                Mutation {
                    op_id: key.into(),
                    fingerprint: crate::pi_head::launch_hash(&body.to_string()),
                    conflict: Some("stdin".into()),
                    method: "LINE".into(),
                    path: String::new(),
                    body: Some(body),
                    // The key is the stored stop's own, sent again (by this instance or a
                    // later one) until the module's store settles that stop, so the
                    // holder must keep its record to answer each repeat from it.
                    once: false,
                    subject: None,
                },
                COMMAND_DEADLINE,
            )
            .await
            .map_err(|_| RpcError::Closed)?;
        if op.state == OpState::Done
            && op
                .result
                .as_ref()
                .is_some_and(|value| value["written"] == true)
        {
            Ok(())
        } else {
            Err(RpcError::Unreadable)
        }
    }

    async fn state(&self) -> Result<Value, RpcError> {
        self.get_state().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[derive(Default)]
    struct Native {
        written: BTreeSet<String>,
        aborts: usize,
        gone: bool,
        busy: bool,
        session: Option<String>,
    }
    struct Pipe(Arc<Mutex<Native>>);

    #[async_trait::async_trait]
    impl StopLink for Pipe {
        async fn write_once(&self, key: &str, command: &str) -> Result<(), RpcError> {
            let mut native = self.0.lock().unwrap();
            if native.gone {
                return Err(RpcError::Closed);
            }
            if native.written.insert(key.into()) && command == "abort" {
                native.aborts += 1;
            }
            Ok(())
        }
        async fn state(&self) -> Result<Value, RpcError> {
            let native = self.0.lock().unwrap();
            if native.gone {
                return Err(RpcError::Closed);
            }
            Ok(
                json!({"isStreaming":native.busy,"pendingMessageCount":0,"sessionId":native.session.as_deref().unwrap_or("fixed-session")}),
            )
        }
    }

    #[tokio::test]
    async fn a_written_abort_outlives_the_rpc_pipe_and_is_never_sent_again() {
        let native = Arc::new(Mutex::new(Native::default()));
        {
            let old = Pipe(native.clone());
            old.write_once("intent-clear", "clear_queue").await.unwrap();
            old.write_once("intent-abort", "abort").await.unwrap();
        }
        finish(
            &Pipe(native.clone()),
            "intent",
            "fixed-session",
            Duration::from_secs(1),
            || {},
        )
        .await
        .unwrap();
        assert_eq!(
            native.lock().unwrap().aborts,
            1,
            "a repeated abort could stop a later turn"
        );
    }

    #[tokio::test]
    async fn an_unwritten_abort_is_sent_once_after_the_rpc_pipe_is_replaced() {
        let native = Arc::new(Mutex::new(Native::default()));
        drop(Pipe(native.clone()));
        finish(
            &Pipe(native.clone()),
            "intent",
            "fixed-session",
            Duration::from_secs(1),
            || {},
        )
        .await
        .unwrap();
        assert_eq!(native.lock().unwrap().aborts, 1);
    }

    #[tokio::test]
    async fn a_gone_pi_is_not_sent_a_deferred_abort() {
        let native = Arc::new(Mutex::new(Native {
            gone: true,
            ..Default::default()
        }));
        assert_eq!(
            finish(
                &Pipe(native.clone()),
                "intent",
                "fixed-session",
                Duration::from_secs(1),
                || {},
            )
            .await,
            Err(RpcError::Closed)
        );
        assert_eq!(native.lock().unwrap().aborts, 0);
    }

    #[tokio::test]
    async fn a_same_process_with_a_different_native_session_is_never_interrupted() {
        let native = Arc::new(Mutex::new(Native {
            session: Some("a-later-native-session".into()),
            ..Default::default()
        }));
        assert!(matches!(
            finish(
                &Pipe(native.clone()),
                "intent",
                "fixed-session",
                Duration::from_secs(1),
                || {},
            )
            .await,
            Err(RpcError::Refused { .. })
        ));
        assert_eq!(native.lock().unwrap().aborts, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_still_streaming_pi_leaves_the_stop_pending_at_the_bound() {
        let native = Arc::new(Mutex::new(Native {
            busy: true,
            ..Default::default()
        }));
        let task = tokio::spawn({
            let native = native.clone();
            async move {
                finish(
                    &Pipe(native),
                    "intent",
                    "fixed-session",
                    Duration::from_secs(1),
                    || {},
                )
                .await
            }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            task.is_finished(),
            "the pending Stop exceeded its state-observation bound"
        );
        assert_eq!(task.await.unwrap(), Err(RpcError::Timeout));
        assert_eq!(native.lock().unwrap().aborts, 1);
    }
}
