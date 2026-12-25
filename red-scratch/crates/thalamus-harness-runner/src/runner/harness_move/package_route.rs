//! The route on which an import reads another module's package, over the daemon.

use super::fetch::{PackageRoute, PackageSource, PageError};
use crate::runner::daemon_upgrade::{Budget, Upgrade};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

/// Reaches other modules through the daemon that `connection_file` names, as this module: the
/// daemon stamps the caller, and the other runner serves a package only to the module that its
/// export named.
pub struct Daemon {
    connection_file: PathBuf,
    upgrade: Arc<Upgrade>,
}

impl Daemon {
    pub fn new(connection_file: PathBuf, upgrade: Arc<Upgrade>) -> Self {
        Self {
            connection_file,
            upgrade,
        }
    }
}

struct Route {
    consumer: SubcConsumer,
    module: String,
    session: String,
    upgrade: Arc<Upgrade>,
}

#[async_trait::async_trait]
impl PackageSource for Daemon {
    async fn open(&self, module: &str, session: &str) -> Result<Box<dyn PackageRoute>, PageError> {
        if !self.upgrade.ready().await {
            return Err(PageError::Away("the daemon is being replaced".into()));
        }
        // A connection of its own, so that one that failed is never used for another import.
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| PageError::Away(format!("no connection to the daemon: {error}")))?;
        Ok(Box::new(Route {
            consumer,
            module: module.to_owned(),
            session: session.to_owned(),
            upgrade: self.upgrade.clone(),
        }))
    }
}

#[async_trait::async_trait]
impl PackageRoute for Route {
    async fn call(&self, method: &str, params: Value, wait: Duration) -> Result<Value, PageError> {
        let body = json!({"method": method, "params": params})
            .to_string()
            .into_bytes();
        // A page can be read again, so a call that an upgrade of the daemon cut off is repeated.
        let answer = self
            .upgrade
            .replay(Budget::Attempt(wait), true, |budget| {
                self.consumer.call(
                    RouteTarget::ManagementSurface {
                        module_id: self.module.clone(),
                    },
                    BindIdentity::new(crate::MODULE_ID, &self.session),
                    body.clone(),
                    CallOptions {
                        timeout: budget,
                        ..CallOptions::default()
                    },
                )
            })
            .await
            .map_err(|error| failure(&error))?;
        result(&answer)
    }
}

fn failure(error: &CallError) -> PageError {
    // A refusal to open the route comes from the daemon: the module isn't there.
    if let Some(body) = error.route_open_refusal() {
        return PageError::Away(format!("{}: {}", body.code, body.message));
    }
    match error {
        CallError::Module(body) => PageError::Refused {
            code: body.code.clone(),
            message: body.message.clone(),
        },
        other => PageError::Away(other.to_string()),
    }
}

/// The `result` of an answer, or the refusal it holds instead.
fn result(answer: &[u8]) -> Result<Value, PageError> {
    let mut answer: Value = serde_json::from_slice(answer)
        .map_err(|_| PageError::Away("the answer isn't JSON".into()))?;
    if let Some(result) = answer.get_mut("result") {
        return Ok(result.take());
    }
    match answer["error"]["code"].as_str() {
        Some(code) => Err(PageError::Refused {
            code: code.to_owned(),
            message: answer["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        }),
        None => Err(PageError::Away("the answer has no result".into())),
    }
}

#[cfg(test)]
mod tests;
