//! Read-only Agent Runner sign-in status, joined to the vault by its relay shares.

use crate::vault_relay::{share::Plugin, vault, Vault};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::{peer::RouteBindPeer, BindIdentity, Principal};
use thalamus_harness_opencode::host::{Login, LoginOutcome};

pub(crate) const OPERATION: &str = "connectors.runner_sign_in";

pub(crate) struct Caller<'a> {
    pub principal: Option<&'a Principal>,
    pub scoped: bool,
    pub identity: Option<&'a BindIdentity>,
    pub peer: &'a RouteBindPeer,
}

/// Only this management read has the temporary plain-direct development admission.
fn connectors_admission(caller: &Caller<'_>) -> bool {
    if caller.scoped {
        return false;
    }
    if caller
        .peer
        .operator_app
        .as_ref()
        .is_some_and(|app| app.app == "alfonso-desktop")
    {
        return true;
    }
    match caller.principal {
        // Remove this development admission in the same change that admits the
        // operator-app stamp everywhere the desktop reads the runner.
        Some(Principal::Direct) if caller.peer.operator_app.is_none() => {
            tracing::info!(target: "connectors", admission = "development_direct", "admitted connectors.runner_sign_in");
            true
        }
        Some(Principal::Reserved { module_id }) if module_id == "cingulate" => true,
        Some(Principal::Reserved { module_id }) if module_id == "callosum" => caller
            .identity
            .is_some_and(|identity| identity.harness.starts_with("fed-phone:")),
        _ => false,
    }
}

pub(crate) fn is_request(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .is_some_and(|body| body["method"] == OPERATION)
}

pub(crate) fn deserialize_logins<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<Login>, D::Error> {
    let logins = Vec::<Login>::deserialize(deserializer)?;
    for login in &logins {
        if login
            .plugin
            .as_deref()
            .is_some_and(|id| Plugin::from_id(id).is_none())
        {
            return Err(serde::de::Error::custom("unknown relay plugin in login"));
        }
    }
    Ok(logins)
}

#[derive(Clone)]
pub(crate) struct SignIn {
    plugin: Plugin,
    version: Option<String>,
    outcome: LoginOutcome,
}

pub(crate) fn sign_ins(hosts: &crate::opencode2::Hosts, outcomes: &[LoginOutcome]) -> Vec<SignIn> {
    Plugin::ALL
        .into_iter()
        .filter_map(|plugin| {
            let logins: Vec<_> = hosts
                .logins
                .iter()
                .filter(|login| login.plugin.as_deref() == Some(plugin.id()))
                .collect();
            if logins.is_empty() {
                return None;
            }
            let finished: Option<Vec<_>> = logins
                .iter()
                .map(|login| {
                    outcomes.iter().find(|outcome| {
                        outcome.provider == login.provider && outcome.method == login.method
                    })
                })
                .collect();
            let finished = finished?;
            let mut outcome = (*finished
                .iter()
                .find(|outcome| !outcome.signed_in)
                .unwrap_or(&finished[0]))
            .clone();
            outcome.checked_at = finished.iter().map(|outcome| outcome.checked_at).max()?;
            let name = format!("@cortexkit/opencode-{}", plugin.id());
            let version = hosts.plugins.iter().find_map(|path| {
                let folder = if path.is_dir() {
                    path.as_path()
                } else {
                    path.parent()?
                };
                let package: Value =
                    serde_json::from_slice(&std::fs::read(folder.join("package.json")).ok()?)
                        .ok()?;
                (package["name"] == name)
                    .then(|| package["version"].as_str().map(str::to_owned))
                    .flatten()
            });
            Some(SignIn {
                plugin,
                version,
                outcome,
            })
        })
        .collect()
}

pub(crate) struct Service {
    pub host: Option<Arc<crate::opencode2::Opencode2Host>>,
    pub vault: Arc<dyn Vault>,
}

#[async_trait::async_trait]
trait Source: Sync {
    async fn sign_ins(&self) -> Vec<SignIn>;
    async fn credentials(&self) -> Result<Value, &'static str>;
}

#[async_trait::async_trait]
impl Source for Service {
    async fn sign_ins(&self) -> Vec<SignIn> {
        match &self.host {
            Some(host) => host.runner_sign_ins().await,
            None => Vec::new(),
        }
    }
    async fn credentials(&self) -> Result<Value, &'static str> {
        let body = self
            .vault
            .call(
                vault::Service::Claustrum,
                crate::vault_relay::server::LIST_REQUEST.to_vec(),
            )
            .await
            .map_err(|_| "unavailable")?;
        serde_json::from_slice(&body).map_err(|_| "unavailable")
    }
}

pub(crate) async fn serve(
    service: Option<&Service>,
    caller: Caller<'_>,
    body: &[u8],
) -> Result<Value, &'static str> {
    answer(service.map(|service| service as &dyn Source), caller, body).await
}

async fn answer(
    source: Option<&dyn Source>,
    caller: Caller<'_>,
    body: &[u8],
) -> Result<Value, &'static str> {
    if !is_request(body) {
        return Err("unknown_method");
    }
    if !connectors_admission(&caller) {
        return Err("caller_forbidden");
    }
    let Some(source) = source else {
        return Ok(json!([]));
    };
    let sign_ins = source.sign_ins().await;
    if sign_ins.is_empty() {
        return Ok(json!([]));
    }
    let listing = source.credentials().await?;
    let rows = listing["result"]["credentials"]
        .as_array()
        .ok_or("unavailable")?;
    let mut result = Vec::new();
    for raw in rows {
        let Ok(row) = serde_json::from_value::<crate::vault_relay::share::Row>(raw.clone()) else {
            return Err("unavailable");
        };
        for sign_in in &sign_ins {
            if !sign_in.plugin.shares(&row) {
                continue;
            }
            let mut entry = json!({
                "account": row.id, "plugin": sign_in.plugin.id(),
                "signedIn": sign_in.outcome.signed_in, "checkedAt": sign_in.outcome.checked_at,
            });
            if let Some(version) = &sign_in.version {
                entry["version"] = json!(version);
            }
            if let Some(incarnation) = raw.get("incarnation") {
                entry["incarnation"] = incarnation.clone();
            }
            if let Some(reason) = sign_in.outcome.reason {
                entry["reason"] = json!(reason);
            }
            if !sign_in.outcome.signed_in {
                if let Some(status) = sign_in.outcome.exit_status {
                    entry["exitStatus"] = json!(status);
                }
            }
            result.push(entry);
        }
    }
    Ok(json!(result))
}

#[cfg(test)]
mod tests;
