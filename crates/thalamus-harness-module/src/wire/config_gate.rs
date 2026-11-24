//! Config gate traffic shares the registration connection with health and claims.

use super::*;
use crate::{config::LaunchConfig, settings};
use serde::{de::DeserializeOwned, Serialize};
use std::path::Path;
use subc_protocol::config::{
    ConfigAppliedReply, ConfigAppliedRequest, ConfigApplyResult, ConfigDeclareReply,
    ConfigDeclareRequest, ConfigGetReply, ConfigGetRequest, ConfigLayer, ConfigStatus, ConfigView,
    CONFIG_GATE_CAPABILITY,
};
use tokio::sync::oneshot;

// The converted files and their samples must be approved before the shipping
// module declares them. Integration tests exercise the real child via test-support.
pub(super) const DECLARE: bool = cfg!(any(test, feature = "test-support"));
pub(super) const SCHEMA_OP: &str = "config.schema";

pub(super) fn enabled(allowed: bool, ack: &ModuleHelloAckBody) -> bool {
    allowed
        && ack
            .subc_capabilities
            .iter()
            .any(|name| name == CONFIG_GATE_CAPABILITY)
}

fn declaration(user_path: &Path) -> Result<ConfigDeclareRequest, Error> {
    let path = user_path
        .to_str()
        .filter(|_| user_path.is_absolute())
        .ok_or("the config declaration needs an absolute UTF-8 user file path")?;
    Ok(ConfigDeclareRequest::new(settings::schema(), path, vec![]))
}

pub(super) fn schema_reply() -> Result<serde_json::Value, Error> {
    let schema = settings::review::schema();
    Ok(serde_json::json!({
        "op": SCHEMA_OP,
        "module_id": MODULE_ID,
        "schema_digest": schema.digest()?,
        "schema": schema.normalized(),
    }))
}

type Pending = Option<(u64, oneshot::Sender<Frame>)>;

#[derive(Default)]
pub(crate) struct Replies(Mutex<Pending>);

impl Replies {
    pub(super) fn receive(&self, frame: &Frame) -> bool {
        if frame.header.channel != 0
            || frame.header.epoch != 0
            || !matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        let mut pending = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if pending
            .as_ref()
            .is_some_and(|(corr, _)| *corr == frame.header.corr)
        {
            if let Some((_, reply)) = pending.take() {
                let _ = reply.send(frame.clone());
            }
            return true;
        }
        false
    }

    fn clear(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).take();
    }

    async fn call<T: DeserializeOwned>(
        &self,
        tx: &mpsc::Sender<Frame>,
        corr: u64,
        request: &impl Serialize,
    ) -> Result<T, Error> {
        let (reply, received) = oneshot::channel();
        *self.0.lock().unwrap_or_else(|p| p.into_inner()) = Some((corr, reply));
        let _waiter = Waiter(self);
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            corr,
            serde_json::to_vec(request)?,
        )?;
        let reply = tokio::time::timeout(HELLO_TIMEOUT, async {
            send(tx, frame).await?;
            Ok::<_, Error>(received.await?)
        })
        .await
        .map_err(|_| "daemon config request timed out")??;
        if reply.header.ty == FrameType::Error {
            let error: ErrorBody = serde_json::from_slice(&reply.body)?;
            // The SDK's LastView is a per-connection cache. A replacement module
            // has no previous view, and a refusal does not deliver one.
            return Err(if error.code == subc_protocol::error_codes::CONFIG_GATED {
                "NoApprovedConfig: daemon refused access to an approved configuration".into()
            } else {
                format!("daemon config request refused: {}", error.code).into()
            });
        }
        Ok(serde_json::from_slice(&reply.body)?)
    }

    pub(super) async fn load(
        &self,
        tx: &mpsc::Sender<Frame>,
        deployment: &Path,
        user_path: &Path,
    ) -> Result<(LaunchConfig, Option<ConfigAppliedRequest>), Error> {
        // HELLO spends correlation 1. Claims spend the high half of the space.
        let _: ConfigDeclareReply = self.call(tx, 2, &declaration(user_path)?).await?;
        let reply: ConfigGetReply = self.call(tx, 3, &ConfigGetRequest::new()).await?;
        let selected = select(reply);
        let Some(settings) = selected.settings else {
            if let Some(report) = selected.report {
                let _ = self.report(tx, &report).await;
            }
            return Err("NoApprovedConfig: daemon delivered no usable configuration".into());
        };
        let config = LaunchConfig::resolve(crate::config::Deployment::read(deployment)?, settings);
        Ok((config, selected.report))
    }

    pub(super) async fn report(
        &self,
        tx: &mpsc::Sender<Frame>,
        report: &ConfigAppliedRequest,
    ) -> Result<(), Error> {
        let _: ConfigAppliedReply = self.call(tx, 4, report).await?;
        Ok(())
    }
}

struct Waiter<'a>(&'a Replies);

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

pub(super) fn not_ready(report: &mut ConfigAppliedRequest) {
    if report.result.is_ack() {
        report.result = ConfigApplyResult::Nack;
        report
            .reasons
            .push("the configured hosts did not become ready".into());
    }
}

struct Selection {
    settings: Option<settings::Settings>,
    report: Option<ConfigAppliedRequest>,
}

fn select(reply: ConfigGetReply) -> Selection {
    let mut report = None;
    if let Some(pending) = reply.pending {
        if let Some(attempt) = pending.attempt.filter(|_| pending.project_id.is_none()) {
            let result = if pending.status == ConfigStatus::Pending && pending.generation != 0 {
                view_settings(&pending)
            } else {
                Err("invalid pending configuration status".into())
            };
            match result {
                Ok(settings) => {
                    return Selection {
                        settings: Some(settings),
                        report: Some(ConfigAppliedRequest::new(
                            pending.generation,
                            attempt,
                            ConfigApplyResult::Ack,
                            vec![],
                        )),
                    }
                }
                Err(reason) => {
                    report = Some(ConfigAppliedRequest::new(
                        pending.generation,
                        attempt,
                        ConfigApplyResult::Nack,
                        vec![reason],
                    ))
                }
            }
        }
    }
    let settings = reply.active.and_then(|view| {
        let last_view = match view.status {
            ConfigStatus::Unstamped => view.generation == 0 && view.attempt.is_none(),
            ConfigStatus::Active | ConfigStatus::Failed | ConfigStatus::Gated => {
                view.generation != 0
            }
            _ => false,
        };
        let settings = last_view.then(|| view_settings(&view).ok()).flatten()?;
        if report.is_none()
            && reply.declaration_pending.is_some()
            && view.status == ConfigStatus::Active
        {
            // The daemon can assign an attempt to confirm the previous view while
            // a changed declaration awaits approval.
            report = view.attempt.map(|attempt| {
                ConfigAppliedRequest::new(view.generation, attempt, ConfigApplyResult::Ack, vec![])
            });
        }
        Some(settings)
    });
    Selection { settings, report }
}

fn view_settings(view: &ConfigView) -> Result<settings::Settings, String> {
    if view.project_id.is_some()
        || view.layers.iter().any(|snapshot| {
            snapshot.layer != ConfigLayer::User
                || snapshot.module_id != MODULE_ID
                || snapshot.project_id.is_some()
                || snapshot.workspace_id.is_some()
        })
        || view.sources.values().any(|source| {
            !matches!(
                source,
                subc_config::Layer::Default | subc_config::Layer::User
            )
        })
    {
        return Err("configuration view is not for this module's user layer".into());
    }
    settings::from_effective(&view.effective)
        .map_err(|problem| format!("settings at {:?}: {}", problem.pointer, problem.reason))
}

#[cfg(test)]
mod tests;
