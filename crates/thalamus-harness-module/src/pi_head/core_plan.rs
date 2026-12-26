//! The plan for a person-started Pi head, from Prefrontal core.
//!
//! When a person starts Pi with our extension, core decides which agent the session
//! is and composes that agent's head plan. Core finds the project's head by its root,
//! records the Pi residence and the runner-head binding, waits until the daemon holds
//! the head's scope with this module as a carrier, and answers with the plan and the
//! scope its routes open under. Core then adopts the session with that plan, byte for
//! byte. A repeated attach for the same session answers the same plan.

use super::OpenRequest;
use crate::runner::{
    plan::{HeadPlan, HeadPlanSource},
    Refusal,
};
use cortexkit_role_llm_runner::errors;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{scope::ScopeSelector, BindIdentity, RouteTarget};

const ATTACH: &str = "runner_head.attach";
/// Core waits for the daemon to hold the head's scope before it answers, so the call
/// gets most of the attach's admission deadline.
const CALL_TIMEOUT: Duration = Duration::from_secs(8);

pub struct CorePlanSource {
    connection_file: PathBuf,
    attested: bool,
    catalog: Arc<crate::native_tools::SubcProvider>,
    options: CallOptions,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}

impl CorePlanSource {
    /// Core admits the attach only from this module's own attested identity, so a
    /// module without a registration channel or launch nonce refuses every attach.
    pub fn new(
        connection_file: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Self {
        Self {
            catalog: crate::native_tools::SubcProvider::with_upgrade(
                connection_file.clone(),
                upgrade,
            ),
            connection_file,
            attested: nonce.is_some() || subc_os::registration_channel::supervised(),
            options: CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            },
            consumer: tokio::sync::Mutex::new(None),
        }
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, Refusal> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = slot.as_ref() {
            return Ok(consumer.clone());
        }
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map(Arc::new)
            .map_err(|_| unavailable("the daemon is unreachable"))?;
        *slot = Some(consumer.clone());
        Ok(consumer)
    }
}

#[async_trait::async_trait]
impl HeadPlanSource for CorePlanSource {
    async fn plan(&self, request: &OpenRequest) -> Result<HeadPlan, Refusal> {
        if !self.attested {
            return Err(unavailable("this module has no attested identity"));
        }
        let consumer = self.consumer().await?;
        let catalog = self
            .catalog
            .catalog()
            .await
            .map_err(|_| unavailable("the daemon catalog is unreachable"))?;
        let core = core_target(&catalog)?;
        let params = json!({
            "harness": "pi",
            "session": request.session_id,
            "project_root": request.cwd,
            "model": request.recorded_model(),
        });
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: core.into(),
                },
                BindIdentity::new("pi", &request.session_id),
                serde_json::to_vec(&json!({"method": ATTACH, "params": params}))
                    .expect("request is JSON"),
                self.options.clone(),
            )
            .await;
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => {
                // A failed call may leave a dead connection; the next attach reconnects.
                self.consumer.lock().await.take();
                return Err(core_refusal(&error.to_string()));
            }
        };
        decode(&reply)
    }
}

fn core_target(catalog: &Value) -> Result<&str, Refusal> {
    let modules = catalog["modules"]
        .as_array()
        .ok_or_else(|| unavailable("the daemon catalog has no modules"))?;
    crate::module_identity::PREFRONTAL_IDS
        .into_iter()
        .find(|id| {
            modules
                .iter()
                .any(|module| module["module_id"].as_str() == Some(id))
        })
        .ok_or_else(|| unavailable("prefrontal is not in the daemon catalog"))
}

#[derive(Deserialize)]
struct AttachReply {
    plan: Map<String, Value>,
    scope: AttachScope,
}

/// The head's scope in core's reply: `selector` is the scope a route opened for the head
/// names, in the daemon protocol's `ScopeSelector` form; `workdir` is the session's
/// folder, which the runner takes from the Pi session itself.
#[derive(Deserialize)]
struct AttachScope {
    selector: Value,
}

/// Core's reply: the plan `session.adopt` will carry, and the head's scope.
fn decode(reply: &[u8]) -> Result<HeadPlan, Refusal> {
    let value: Value =
        serde_json::from_slice(reply).map_err(|_| unavailable("core's reply is not JSON"))?;
    let result = value
        .get("result")
        .cloned()
        .ok_or_else(|| unavailable("core's reply has no result"))?;
    let AttachReply { plan, scope } = serde_json::from_value(result)
        .map_err(|_| unavailable("core's reply has no plan or scope"))?;
    let selector: ScopeSelector = serde_json::from_value(scope.selector)
        .map_err(|_| unavailable("core's reply names no usable scope"))?;
    let epoch = selector
        .scope_epoch
        .ok_or_else(|| unavailable("core's scope names no epoch"))?;
    Ok(HeadPlan {
        plan,
        scope: crate::management::SessionScope {
            owner: selector.owner,
            scope_ref: selector.scope_ref,
            epoch,
            project_id: None,
        },
    })
}

/// Core's own refusal codes pass through by name, so the person's notice in Pi says
/// why, for example `no_registry_head` or `head_live_elsewhere`.
fn core_refusal(error: &str) -> Refusal {
    let code = error
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .find(|word| {
            matches!(
                *word,
                "no_registry_head" | "head_live_elsewhere" | "runner_head_plans_unadvertised"
            )
        });
    match code {
        Some(code) => Refusal::new(code, "core refused the head's plan", None),
        None => unavailable("core did not answer the head's plan"),
    }
}

fn unavailable(message: &str) -> Refusal {
    Refusal::new(errors::FETCH_UNAVAILABLE, message, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefrontal_attach_target_follows_the_daemon_catalog() {
        assert_eq!(
            core_target(&json!({"modules": [{"module_id": "prefrontal"}]})).unwrap(),
            "prefrontal"
        );
        assert_eq!(
            core_target(&json!({"modules": [{"module_id": "prefrontal-core"}]})).unwrap(),
            "prefrontal-core"
        );
        assert_eq!(
            core_target(
                &json!({"modules": [{"module_id": "prefrontal-core"}, {"module_id": "prefrontal"}]})
            )
            .unwrap(),
            "prefrontal"
        );
        assert!(core_target(&json!({"modules": [{"module_id": "other"}]})).is_err());
        assert!(core_target(&json!({})).is_err());
    }

    #[test]
    fn decodes_core_reply_into_plan_and_scope() {
        let reply = json!({"result": {
            "agent_id": "agent_1",
            "plan": {"composition": {"providers": []}},
            "plan_identity": "abc",
            "scope": {"selector": {"owner": {"kind": "reserved", "module_id": "prefrontal-core"},
                "ref": "head-scope", "scope_epoch": 3}, "workdir": "/project"},
        }});
        let plan = decode(&serde_json::to_vec(&reply).unwrap()).unwrap();
        assert_eq!(plan.plan["composition"], json!({"providers": []}));
        assert_eq!(plan.scope.scope_ref, "head-scope");
        assert_eq!(plan.scope.epoch, 3);
        assert_eq!(
            plan.scope.owner,
            subc_protocol::Principal::Reserved {
                module_id: "prefrontal-core".into()
            }
        );
    }

    #[test]
    fn a_scope_without_an_epoch_is_refused() {
        let reply = json!({"result": {"plan": {}, "scope":
            {"selector": {"owner": "reserved:prefrontal-core", "ref": "head-scope"}, "workdir": "/p"}}});
        let Err(refusal) = decode(&serde_json::to_vec(&reply).unwrap()) else {
            panic!("a scope without an epoch was accepted");
        };
        assert_eq!(refusal.code, errors::FETCH_UNAVAILABLE);
    }

    #[test]
    fn core_refusal_codes_pass_through() {
        assert_eq!(
            core_refusal("provider error: no_registry_head: project has no head").code,
            "no_registry_head"
        );
        assert_eq!(
            core_refusal("connection reset").code,
            errors::FETCH_UNAVAILABLE
        );
    }
}
