use super::*;
use crate::claude_code::{self, host::ClaudeCodeHost};
use crate::runner::{Binding, Refusal};

pub(super) async fn call(
    runner: &Runner,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method":method,"params":params}).to_string();
    Box::pin(runner.dispatch(binding, body.as_bytes()))
        .await
        .map(|response| serde_json::from_str(&response).unwrap())
}

pub(super) async fn gateway(
    runner: &Runner,
    host: &Arc<ClaudeCodeHost>,
    port: u16,
) -> claude_code::gateway::Gateway {
    use claude_code::gateway::{self, tests as stand_in};
    let route = crate::routing::tests::Fake::new();
    *route.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"acct-2","credential_id":stand_in::TWO}}));
    runner.set_routing(crate::routing::Relay::new(route));
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{port}")).unwrap(),
        sessions: host.clone(),
        vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
    })
    .await
    .unwrap();
    host.set_gateway(gateway.base_url());
    gateway
}
