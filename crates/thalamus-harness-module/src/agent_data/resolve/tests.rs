use super::*;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

struct Connector {
    calls: Arc<AtomicUsize>,
    connections: Mutex<VecDeque<Result<Arc<dyn Entorhinal>, ReadError>>>,
}
#[async_trait::async_trait]
impl Connect for Connector {
    async fn connect(&self) -> Result<Arc<dyn Entorhinal>, ReadError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.connections
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected reconnect")
    }
}
struct Connection {
    fail: bool,
    hang: bool,
    reply: Value,
}
#[async_trait::async_trait]
impl Entorhinal for Connection {
    async fn request(&self, method: &str, _: Value) -> Result<Value, ReadError> {
        assert_eq!(method, "agent.session_for_ref");
        if self.hang {
            return std::future::pending().await;
        }
        if self.fail {
            return Err(ReadError::new("provider_unavailable", "dead route"));
        }
        Ok(self.reply.clone())
    }
}
fn connection(fail: bool, hang: bool, reply: Value) -> Arc<dyn Entorhinal> {
    Arc::new(Connection { fail, hang, reply })
}
fn lookup(
    connections: Vec<Result<Arc<dyn Entorhinal>, ReadError>>,
) -> (LiveLookup, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    (
        LiveLookup {
            connector: Box::new(Connector {
                calls: calls.clone(),
                connections: Mutex::new(connections.into()),
            }),
            connection: tokio::sync::Mutex::new(None),
        },
        calls,
    )
}

#[tokio::test]
async fn lookup_reconnects_after_transport_or_connection_failure() {
    for first in [
        Err(ReadError::new("provider_unavailable", "connect failed")),
        Ok(connection(true, false, Value::Null)),
    ] {
        let reply = serde_json::json!({"result":{"ref":"new-ref"}});
        let (lookup, calls) = lookup(vec![first, Ok(connection(false, false, reply.clone()))]);
        assert_eq!(
            lookup
                .request("agent.session_for_ref", Value::Null)
                .await
                .unwrap_err()
                .code,
            "provider_unavailable"
        );
        assert_eq!(
            lookup
                .request("agent.session_for_ref", Value::Null)
                .await
                .unwrap(),
            reply
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn lookup_keeps_connection_after_entorhinal_refusal() {
    let refusal = serde_json::to_value(cortexkit_project_identity::Refusal::new(
        IdentityRefusal::NotFound,
        "unknown ref".to_string(),
        None,
    ))
    .unwrap();
    let (lookup, calls) = lookup(vec![Ok(connection(false, false, refusal.clone()))]);
    for _ in 0..2 {
        assert_eq!(
            lookup
                .request("agent.session_for_ref", Value::Null)
                .await
                .unwrap(),
            refusal
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn lookup_timeout_is_bounded_and_next_request_reconnects() {
    let reply = serde_json::json!({"result":{"ref":"new-ref"}});
    let (lookup, calls) = lookup(vec![
        Ok(connection(false, true, Value::Null)),
        Ok(connection(false, false, reply.clone())),
    ]);
    let started = tokio::time::Instant::now();
    assert_eq!(
        lookup
            .request("agent.session_for_ref", Value::Null)
            .await
            .unwrap_err()
            .code,
        "provider_unavailable"
    );
    assert_eq!(started.elapsed(), LOOKUP_TIMEOUT);
    assert_eq!(
        lookup
            .request("agent.session_for_ref", Value::Null)
            .await
            .unwrap(),
        reply
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
