//! Config gate traffic shares the registration connection with health and claims.

use super::*;
use crate::{config::LaunchConfig, settings};
use serde::{de::DeserializeOwned, Serialize};
use start_hold::SettingsRefused;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::config::{
    ConfigAppliedReply, ConfigAppliedRequest, ConfigApplyResult, ConfigDeclareReply,
    ConfigDeclareRequest, ConfigGetReply, ConfigGetRequest, ConfigLayer, ConfigStatus, ConfigView,
    CONFIG_GATE_CAPABILITY,
};
use tokio::sync::oneshot;

pub(super) const SCHEMA_OP: &str = "config.schema";

/// The settings a start reads through the gate.
pub(super) struct Loaded {
    pub config: LaunchConfig,
    /// The `config.applied` report to send once startup's outcome is known. An
    /// acknowledgement becomes a negative acknowledgement if hosts did not become ready.
    pub report: Option<ConfigAppliedRequest>,
    /// Why the start runs on the built-in defaults instead of approved settings, if it
    /// does, and the sentence a person reads for it. Health shows it as a degraded reason
    /// while the hosts run.
    pub unapproved: Option<(String, String, crate::causes::HarnessCause)>,
}

pub(super) fn enabled(ack: &ModuleHelloAckBody) -> bool {
    ack.subc_capabilities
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
pub(crate) struct Replies {
    pending: Mutex<Pending>,
    /// The daemon has this connection's declaration. It takes one for each connection, and
    /// reads the person's file again at every `config.get`.
    declared: AtomicBool,
    /// Told when the daemon says that the view of this module's settings changed.
    changed: tokio::sync::Notify,
}

/// The daemon's answer to a second declaration on one connection, which a start sends when
/// the reply to its first one was lost.
const ALREADY_DECLARED: &str = "declaration_order";

impl Replies {
    /// The daemon sent a `config.changed` for the person's settings.
    pub(super) fn hint(&self) {
        self.changed.notify_one();
    }

    /// Resolves once for the hints that came since the last time.
    pub(super) async fn hinted(&self) {
        self.changed.notified().await;
    }

    pub(super) fn receive(&self, frame: &Frame) -> bool {
        if frame.header.channel != 0
            || frame.header.epoch != 0
            || !matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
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
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }

    async fn call<T: DeserializeOwned>(
        &self,
        tx: &mpsc::Sender<Frame>,
        corr: u64,
        request: &impl Serialize,
    ) -> Result<T, Error> {
        self.request(tx, corr, request)
            .await?
            .map_err(|error| refused(&error).into())
    }

    /// `request`'s reply, or the daemon's refusal of it as the inner error.
    async fn request<T: DeserializeOwned>(
        &self,
        tx: &mpsc::Sender<Frame>,
        corr: u64,
        request: &impl Serialize,
    ) -> Result<Result<T, ErrorBody>, Error> {
        let (reply, received) = oneshot::channel();
        *self.pending.lock().unwrap_or_else(|p| p.into_inner()) = Some((corr, reply));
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
        .map_err(|_| {
            "the CortexKit service didn't answer the request for the settings in time"
        })??;
        if reply.header.ty == FrameType::Error {
            return Ok(Err(serde_json::from_slice(&reply.body)?));
        }
        Ok(Ok(serde_json::from_slice(&reply.body)?))
    }

    pub(super) async fn load(
        &self,
        tx: &mpsc::Sender<Frame>,
        root: &Path,
        deployment: &Path,
        user_path: &Path,
    ) -> Result<Loaded, Error> {
        // HELLO spends correlation 1. Claims spend the high half of the space.
        // What a refusal leaves out: the file as this module reads it. It is read only to say
        // what is wrong, never to start on.
        let not_usable = |said: String| -> Error {
            SettingsRefused {
                said,
                file: settings::read(user_path).err(),
            }
            .into()
        };
        if !self.declared.load(Ordering::Relaxed) {
            match self
                .request::<ConfigDeclareReply>(tx, 2, &declaration(user_path)?)
                .await?
            {
                Err(error) if error.code != ALREADY_DECLARED => {
                    return Err(not_usable(refused(&error)))
                }
                _ => self.declared.store(true, Ordering::Relaxed),
            }
        }
        let selected = match self.request(tx, 3, &ConfigGetRequest::new()).await? {
            Ok(reply) => select(reply),
            // A stamped computer that has approved no view for this module. The SDK's
            // LastView is a per-connection cache, so a replacement module has none either.
            Err(error) if error.code == subc_protocol::error_codes::CONFIG_GATED => Selection {
                settings: None,
                report: None,
                unstamped: false,
                refused: None,
            },
            Err(error) => return Err(not_usable(refused(&error))),
        };
        let deployment = crate::config::Deployment::read(deployment)?;
        let Some(settings) = selected.settings else {
            if let Some(report) = selected.report {
                let _ = self.report(tx, &report).await;
            }
            if selected.unstamped {
                // With no stamp the person's file is the only authority. Defaults would
                // start hosts it may switch off, so an unusable file starts nothing, as
                // it does without the gate.
                return Err(not_usable(selected.refused.unwrap_or_else(|| {
                    "the CortexKit service delivered no usable settings".into()
                })));
            }
            // A stamped computer with no approved settings yet still runs its agents,
            // on the built-in defaults and never on the unapproved file, until the
            // person approves a view on the approving device.
            return Ok(Loaded {
                config: LaunchConfig::resolve(root, deployment, settings::Settings::default())
                    .beside(user_path),
                report: None,
                unapproved: Some(match selected.refused {
                    Some(reason) => (
                        format!("NoApprovedConfig: the approved settings can't be used: {reason}; running on the built-in defaults"),
                        start_hold::approved_sentence(&reason),
                        crate::causes::HarnessCause::SettingUnusable { setting: None, effect: crate::causes::SettingEffect::Defaults },
                    ),
                    None => (
                        "NoApprovedConfig: no approved settings on this computer; running on the built-in defaults until they are approved".into(),
                        "Settings aren't approved; the runner is using defaults".into(),
                        crate::causes::HarnessCause::SettingsNotApproved,
                    ),
                }),
            });
        };
        Ok(Loaded {
            config: LaunchConfig::resolve(root, deployment, settings).beside(user_path),
            report: selected.report,
            unapproved: selected.refused.map(|reason| {
                (
                    format!("the approved settings can't be used as a whole: {reason}; what this version doesn't know gets its default"),
                    start_hold::partly_approved_sentence(&reason),
                    crate::causes::HarnessCause::SettingUnusable { setting: None, effect: crate::causes::SettingEffect::PartLeftOut },
                )
            }),
        })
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

fn refused(error: &ErrorBody) -> String {
    format!(
        "the CortexKit service refused the settings ({}): {}",
        error.code, error.message
    )
}

struct Waiter<'a>(&'a Replies);

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

pub(super) fn not_ready(report: &mut ConfigAppliedRequest) {
    not_applied(report, "the configured hosts did not become ready");
}

pub(super) fn not_applied(report: &mut ConfigAppliedRequest, reason: &str) {
    if report.result.is_ack() {
        report.result = ConfigApplyResult::Nack;
        report.reasons.push(reason.into());
    }
}

struct Selection {
    settings: Option<settings::Settings>,
    report: Option<ConfigAppliedRequest>,
    /// The daemon's active view says this computer carries no approval stamp.
    unstamped: bool,
    /// What this module's own rules refuse in the active view.
    refused: Option<String>,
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
                        unstamped: false,
                        refused: None,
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
    let unstamped = reply
        .active
        .as_ref()
        .is_some_and(|view| view.status == ConfigStatus::Unstamped);
    let mut refused = None;
    let settings = reply.active.and_then(|view| {
        let last_view = match view.status {
            ConfigStatus::Unstamped => view.generation == 0 && view.attempt.is_none(),
            ConfigStatus::Active | ConfigStatus::Failed | ConfigStatus::Gated => {
                view.generation != 0
            }
            _ => false,
        };
        if !last_view {
            return None;
        }
        let settings = match view_settings(&view) {
            Ok(settings) => settings,
            Err(reason) => {
                refused = Some(reason);
                // With no stamp the person's file is the only authority, and a mistake in it
                // starts nothing.
                return (view.status != ConfigStatus::Unstamped && is_ours(&view))
                    .then(|| settings::usable(&view.effective))?;
            }
        };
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
    Selection {
        settings,
        report,
        unstamped,
        refused,
    }
}

/// Whether `view` holds this module's settings from the person's own file and nothing else.
fn is_ours(view: &ConfigView) -> bool {
    view.project_id.is_none()
        && view.layers.iter().all(|snapshot| {
            snapshot.layer == ConfigLayer::User
                && snapshot.module_id == MODULE_ID
                && snapshot.project_id.is_none()
                && snapshot.workspace_id.is_none()
        })
        && view.sources.values().all(|source| {
            matches!(
                source,
                subc_config::Layer::Default | subc_config::Layer::User
            )
        })
}

fn view_settings(view: &ConfigView) -> Result<settings::Settings, String> {
    if !is_ours(view) {
        return Err("configuration view is not for this module's user layer".into());
    }
    settings::from_effective(&view.effective)
        .map_err(|problem| format!("settings at {:?}: {}", problem.pointer, problem.reason))
}

#[cfg(test)]
mod tests;
