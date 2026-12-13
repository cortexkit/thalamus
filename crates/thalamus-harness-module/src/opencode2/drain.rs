//! Planned replacement of the held OpenCode 2 server.

use super::*;
use crate::{holder_launch::compat::Verdict, runner::held_ends};
use std::sync::Weak;
use thalamus_holder::record::HolderRecord;

mod backup;

impl Opencode2Host {
    pub(super) fn config_with_model_paths(
        &self,
        paths: Option<&crate::model_facts::Paths>,
    ) -> Config {
        let mut config = self.config.clone();
        if let Some(paths) = paths {
            paths.apply(&mut config.hosts.env);
        }
        config
    }

    pub(super) async fn maybe_begin_model_drain(&self) {
        let Some(paths) = self.compat().model_paths() else {
            return;
        };
        let mut server = self.server.lock().await;
        let Some(current) = server
            .as_mut()
            .filter(|s| s.ready && s.held.ended().is_none())
        else {
            return;
        };
        if current.checked_model_paths.as_ref() == Some(&paths) {
            return;
        }
        let record = &current.held.record;
        let config = self.config_with_model_paths(Some(&paths));
        let Ok(facts) = launch_facts(&config, self.module.vault_relay.get().is_some()) else {
            return;
        };
        current.checked_model_paths = Some(paths);
        let expected = crate::holder_launch::digest::launch_digest(&facts);
        let sidecar = auth_plugins::read(&self.data_root, record);
        let held = sidecar
            .as_ref()
            .map_or(record.launch_digest.as_str(), |s| s.held_digest());
        if held != expected && sidecar.as_ref().is_none_or(|s| !s.needs_update(&facts)) {
            self.begin_drain_with_reason(format!("{}: model facts launch changed", record.host_id));
        }
    }

    pub(super) fn begin_drain(&self, record: &HolderRecord) {
        if let Verdict::Drain(reason) = self.compat().verdict(record) {
            self.begin_drain_with_reason(reason);
        }
    }

    fn begin_drain_with_reason(&self, reason: String) {
        if let Some(runner) = self.runner.get().and_then(Weak::upgrade) {
            runner.begin_host_drain(
                self.role.holder_id(),
                self.held_host(),
                reason,
                crate::config::host_drain_max(self.config.drain_max_minutes),
            );
        }
    }

    pub(super) fn stopping_for_drain(&self) {
        if let Some(runner) = self.runner.get().and_then(Weak::upgrade) {
            runner.stopping_for_host_update(self.role.holder_id(), false);
        }
    }

    pub(super) fn finish_drain(&self) {
        if let Some(runner) = self.runner.get().and_then(Weak::upgrade) {
            runner.finish_host_drain(self.role.holder_id());
        }
    }

    pub(super) async fn maybe_replace_drained(&self) -> bool {
        let Some(runner) = self.runner.get().and_then(Weak::upgrade) else {
            return false;
        };
        let holder_id = self.role.holder_id();
        let Some(deadline) = runner.host_drain_deadline(holder_id) else {
            return false;
        };
        let (holder, attachment) = {
            let guard = self.server.lock().await;
            let Some(current) = guard
                .as_ref()
                .filter(|s| s.ready && s.held.ended().is_none())
            else {
                // Normal reach handles an old server that exited on its own.
                return false;
            };
            (
                current.held.record.holder.identity.clone(),
                current.held.attachment(),
            )
        };
        let idle = runner.host_drain_idle(holder_id).unwrap_or(false);
        let bound = !idle && tokio::time::Instant::now() >= deadline;
        if !idle && !bound {
            return false;
        }
        runner.stopping_for_host_update(holder_id, bound);
        if bound {
            // The ordinary interrupt reaches the attached server and must therefore run
            // outside the server lock, before asking its holder to stop the process.
            let _ =
                tokio::time::timeout(self.stop_within(), runner.interrupt_host_drain(holder_id))
                    .await;
        }
        let mut server = self.server.lock().await;
        if !server.as_ref().is_some_and(|current| {
            Arc::ptr_eq(&current.held.attachment(), &attachment) && current.held.ended().is_none()
        }) {
            return false;
        }
        let stopped = attachment.stop("replaced").await;
        let end = attachment.end(STOP_WITHIN).await;
        let reason = match end {
            Some(held::End::Exit(notice))
                if notice.reason != thalamus_holder::record::ExitReason::Stopped =>
            {
                crate::held_exit::reason_of(Some(notice.reason))
            }
            _ if stopped.is_ok() => held_ends::PLUGIN_REPLACED,
            _ => return false,
        };
        self.stop_server(&mut server);
        drop(attachment);
        if let Err(error) = self.record_ending(&holder, reason) {
            tracing::warn!(target: "opencode2", %error, "could not record the drained server's end");
        }
        if self.role == ServerRole::Workers {
            self.wanted
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
        if let Err(why) = self.gone_within(self.stop_within()).await {
            self.mark_unknown(format!("the drained server {why} after its stop"));
        } else if self.role == ServerRole::Workers {
            self.delete_holder_secret().await;
            self.mark_dormant();
        }
        if self.role == ServerRole::Workers {
            // Let the next caller through the drain gate so its own work, not the
            // drain, asks for the replacement with the new launch.
            self.finish_drain();
        }
        true
    }
}

impl Opencode2Host {
    /// Stop the server `found` names, whose plugin isn't this build's (`why`), through its
    /// holder, attached at `generation` only for that; then its runs are recorded to end
    /// `plugin_replaced` ([`ending`]), and the next reach launches a fresh server once the
    /// record reads Gone. A holder that
    /// can't be reached, or a server not proven gone after its stop, leaves the server
    /// Unknown, its runs open, and the watcher asks again.
    pub(super) async fn replace(
        &self,
        found: thalamus_holder::record::HolderRecord,
        why: String,
        generation: u64,
    ) -> Result<Reached, Value> {
        let holder = found.holder.identity.clone();
        let attached = thalamus_holder::attached::Attached::attach_to_replace(
            &self.secrets()?,
            &found,
            generation,
            self.waits().0,
            self.compat().as_ref(),
        )
        .await
        .map_err(|error| {
            self.mark_unknown(format!(
                "its server is to be replaced ({why}), but its holder can't be reached to stop it: {error}"
            ))
        })?;
        tracing::warn!(target: "opencode2", holder = holder.pid, %why,
            "the OpenCode 2 server runs a plugin this build doesn't serve; it alone is stopped through its holder and started fresh");
        if attached.ended().is_none() {
            if let Err(error) = attached.stop("replaced").await {
                tracing::warn!(target: "opencode2", %error, "the replaced OpenCode 2 server's holder refused its stop");
            }
            let _ = attached.end(STOP_WITHIN).await;
        }
        drop(attached);
        #[cfg(test)]
        if let Some(seam) = self.seams.after_replace_stop.get() {
            seam().await;
        }
        if let Err(unproven) = self.gone_within(self.stop_within()).await {
            return Err(self.mark_unknown(format!(
                "its server, to be replaced ({why}), {unproven} after its stop"
            )));
        }
        self.mark_known();
        self.record_ending(&holder, crate::runner::held_ends::PLUGIN_REPLACED)?;
        Ok(Reached::Again)
    }
}
