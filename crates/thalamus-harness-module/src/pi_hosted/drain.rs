//! Drain one hosted Pi head without holding other heads.

use super::{
    end_runs, host_id, pause, ran_on, stop_held, Attached, End, Halt, HeadRecord, HolderRecord,
    PiRpc, RunEnd, STOP_BOUND,
};
use crate::{
    holder_launch::compat::Verdict,
    proxy_change::{self, Change},
    runner::{
        held_ends::{self, HeldHost},
        Runner,
    },
};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use thalamus_holder::record;
use tokio::{sync::watch, time::Instant};

pub(in crate::pi_hosted) struct Settings {
    pub(super) runner: Weak<Runner>,
    max: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self::new(
            Weak::new(),
            crate::config::host_drain_max(crate::config::default_drain_max_minutes()),
        )
    }
}

impl Settings {
    pub(in crate::pi_hosted) fn new(runner: Weak<Runner>, max: Duration) -> Self {
        Self { runner, max }
    }

    pub(in crate::pi_hosted) fn max(&self) -> Duration {
        self.max
    }
}

/// Install the admission hold before the supervisor task can race the first recovery pass.
pub(super) fn begin_listed(settings: &super::Settings) {
    let dir = thalamus_holder::holders_dir(&settings.data);
    for listed in super::read_records(&super::folder(&settings.data))
        .0
        .values()
        .filter(|listed| !super::super::under_session_tree(&settings.data, &listed.session_file))
    {
        if let Ok(Some(found)) =
            record::read_record(&record::record_path(&dir, &host_id(&listed.name)))
        {
            begin(settings, listed, &found);
        }
    }
}

pub(super) fn begin(settings: &super::Settings, listed: &HeadRecord, found: &HolderRecord) {
    if record::absence(found) != record::Absence::Gone
        && found
            .pi
            .as_ref()
            .is_some_and(|pi| pi.session_file == listed.session_file)
        && settings.compat.problems(found).is_empty()
    {
        if let (Some(runner), Verdict::Drain(reason)) = (
            settings.update.runner.upgrade(),
            settings.compat.verdict(found),
        ) {
            runner.begin_host_drain(
                &found.host_id,
                HeldHost::PiHead(ran_on(found, listed)),
                reason,
                settings.update.max,
            );
        }
    }
}

pub(super) struct Watch<'a> {
    pub settings: &'a Arc<super::Settings>,
    pub listed: &'a HeadRecord,
    pub launched: bool,
}

impl Watch<'_> {
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.settings
            .update
            .runner
            .upgrade()?
            .host_drain_deadline(&host_id(&self.listed.name))
    }

    pub(super) fn ready(&self) {
        if self.launched {
            if let Some(runner) = self.settings.update.runner.upgrade() {
                runner.finish_host_drain(&host_id(&self.listed.name));
            }
        }
    }

    pub(super) fn outcome(&self, rpc: &Arc<PiRpc>, found: &HolderRecord) -> Option<RunEnd> {
        let runner = self.settings.update.runner.upgrade()?;
        let id = host_id(&self.listed.name);
        let proxy = super::proxy_change(self.settings, found, &self.listed.agent_dir);
        let head = || HeldHost::PiHead(ran_on(found, self.listed));
        let max = self.settings.update.max;
        let quiet = || self.settings.host.quiet_for_update(rpc);
        if runner.host_drain_deadline(&id).is_none() {
            // The model catalog this Pi was launched with can lose its trust at any time.
            let untrusted = self.settings.compat.untrusted(found);
            let failed = || (proxy == Some(Change::Now)).then(|| proxy_change::REASON.into());
            if let Some(why) = untrusted.or_else(failed) {
                runner.begin_host_drain(&id, head(), why, max);
            }
        }
        let Some(deadline) = runner.host_drain_deadline(&id) else {
            // A changed proxy alone holds nothing back while a turn runs.
            let begun = proxy.is_some()
                && quiet()
                && runner.begin_host_drain_if_idle(&id, head(), proxy_change::REASON.into(), max);
            return begun.then_some(RunEnd::Replace { bound: false });
        };
        if quiet() && runner.host_drain_idle(&id).unwrap_or(false) {
            Some(RunEnd::Replace { bound: false })
        } else if Instant::now() >= deadline {
            Some(RunEnd::Replace { bound: true })
        } else {
            None
        }
    }
}

pub(super) fn stopping(settings: &super::Settings, name: &str, bound: bool) {
    if let Some(runner) = settings.update.runner.upgrade() {
        runner.stopping_for_host_update(&host_id(name), bound);
    }
}

pub(super) async fn replace(
    settings: &super::Settings,
    listed: &HeadRecord,
    attached: &Attached,
    rpc: &Arc<PiRpc>,
    bound: bool,
    stop: &mut watch::Receiver<Halt>,
) -> bool {
    stopping(settings, &listed.name, bound);
    if bound {
        let within = crate::runner::CALLS_SETTLE_WITHIN + STOP_BOUND;
        let _ = tokio::time::timeout(within, async {
            if let Some(runner) = settings.update.runner.upgrade() {
                let _ = runner.interrupt_host_drain(&attached.record.host_id).await;
            }
            // An adopted head can still be between endpoint attaches, with a busy RPC
            // pipe but no runner session bound to that pipe yet.
            if rpc.busy() != Some(false) && attached.ended().is_none() {
                let _ = rpc.stop_turn(|| ()).await;
            }
        })
        .await;
    }
    if !stop_held(attached, "replaced", &settings.secrets).await {
        return false;
    }
    let reason = match attached.ended() {
        Some(End::Exit(notice)) if notice.reason != record::ExitReason::Stopped => {
            crate::held_exit::reason_of(Some(notice.reason))
        }
        _ => held_ends::PLUGIN_REPLACED,
    };
    while !end_runs(settings, &ran_on(&attached.record, listed), reason).await {
        if !pause(settings.reask, stop).await {
            return false;
        }
    }
    true
}
