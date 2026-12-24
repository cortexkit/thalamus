//! What the running module does when the installed OpenCode changes: it starts the server
//! once there is a program, replaces it by a newer version when its turns are over, and stops
//! it for a removal.

use super::{own::SIGN_INS, recorded, OPENCODE};
use crate::{
    harness_discovery::DiscoverableHarness,
    harness_programs::{Following, Programs, LOOK_AGAIN},
    harness_sign_ins,
    opencode2::{refusal, Opencode2Host, ServerRole},
    runner::program_refusal::NoProgram,
};
use serde_json::Value;
use std::sync::{
    atomic::{AtomicBool, Ordering::SeqCst},
    Arc, Mutex, Weak,
};

/// What a removal of OpenCode deletes: Thalamus's own copy, and the sign-in plugins for the
/// person's.
pub(crate) const STORES: [DiscoverableHarness; 2] = [OPENCODE, SIGN_INS];

fn key_needs_opencode(root: &std::path::Path) -> bool {
    std::fs::read(root.join(harness_sign_ins::FILE))
        .ok()
        .and_then(|bytes| harness_sign_ins::read(&bytes, crate::now().0))
        .is_some_and(|sign_ins| sign_ins.need(OPENCODE))
}

/// The part both servers share.
#[derive(Default)]
pub(in crate::opencode2) struct State {
    /// The folder name of the version a server started now runs, while it can run.
    selected: Mutex<Option<String>>,
    /// Whether no server can start now: the last look found no program, or nobody needs it.
    missing: AtomicBool,
    removal: Mutex<Removal>,
    /// Woken when a removal let the servers start again.
    removal_ended: tokio::sync::Notify,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Removal {
    #[default]
    None,
    /// Whether the servers are in use is being found out. They go on as before, but aren't
    /// replaced by another version meanwhile.
    Asked,
    /// The servers stop, and none starts until the removal has ended.
    Stopping,
}

impl State {
    fn removal(&self) -> Removal {
        *self.removal.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn set_removal(&self, removal: Removal) {
        *self.removal.lock().unwrap_or_else(|p| p.into_inner()) = removal;
    }

    pub(in crate::opencode2) fn program_missing(&self) -> bool {
        self.missing.load(SeqCst)
    }

    /// The refusal of a call to a server that is stopped for a removal.
    pub(in crate::opencode2) fn stopping(&self) -> Option<Value> {
        (self.removal() == Removal::Stopping)
            .then(|| refusal("host_unavailable", "OpenCode is being removed"))
    }

    /// Whether a removal decides about the servers now.
    pub(in crate::opencode2) fn being_removed(&self) -> bool {
        self.removal() != Removal::None
    }
}

/// Why a removal can't have the servers.
pub(crate) struct InUse;

/// Both servers are stopped. Dropping it lets them start again, which is what brings them
/// back when the removal failed.
pub(crate) struct LetGo {
    host: Arc<Opencode2Host>,
}

impl Drop for LetGo {
    fn drop(&mut self) {
        self.host.installed_state().set_removal(Removal::None);
        // Messages sent while the servers were stopped go on: to a new server, or to the
        // refusal when the program is gone.
        self.host.servers().for_each(Opencode2Host::finish_drain);
        self.host.installed_state().removal_ended.notify_one();
    }
}

impl Opencode2Host {
    fn servers(&self) -> impl Iterator<Item = &Self> {
        std::iter::once(self).chain(self.workers.as_ref().map(|workers| &*workers.server))
    }

    fn installed_state(&self) -> &State {
        &self.module.installed
    }

    /// Keep this host's servers in step with the installed program, while the returned
    /// guards live. `None` for a host whose program `config.json` names.
    pub(in crate::opencode2) fn follow_installed(self: &Arc<Self>) -> Option<[Following; 2]> {
        let programs = self.installed.as_ref()?.programs.clone();
        programs.set_opencode(self);
        let host = Arc::downgrade(self);
        Some([
            Following::spawn(follow(host, programs.clone())),
            programs.follow(OPENCODE),
        ])
    }

    pub(super) async fn installed_changed(&self) {
        let Some(source) = &self.installed else {
            return;
        };
        let found = source.available().await;
        let own = source.programs.own_opencode();
        // A key in the vault that only runs in OpenCode needs it too, unless the person has
        // removed OpenCode here.
        if own.waits() && own.decided().is_none() && key_needs_opencode(source.programs.root()) {
            own.need();
        }
        let can_run = found.is_ok() && !own.waits();
        let (compat, root) = (self.compat(), source.programs.root().to_owned());
        let selected = tokio::task::spawn_blocking(move || {
            compat.installed_changed();
            recorded(&root).map(|installed| installed.version)
        })
        .await
        .ok()
        .flatten();
        let state = self.installed_state();
        *state.selected.lock().unwrap_or_else(|p| p.into_inner()) = selected.filter(|_| can_run);
        state.missing.store(!can_run, SeqCst);
        // Without a server the served models follow from whether one can start.
        self.catalog_client
            .send_if_modified(|client| client.is_none());
        if can_run && self.running_client().await.is_none() {
            if let Err(error) = self.start_server().await {
                if !NoProgram::is_launch_reply(&error) {
                    tracing::warn!(target: "opencode2", %error, "the installed OpenCode 2 didn't start");
                }
            }
        }
    }

    /// Why this server is to be replaced by the version installed since it started.
    pub(in crate::opencode2) fn superseded(&self) -> Option<String> {
        let programs = &self.installed.as_ref()?.programs;
        let running = programs.opencode.version(self.role.holder_id())?;
        let state = self.installed_state();
        let selected = state.selected.lock().unwrap_or_else(|p| p.into_inner());
        let selected = selected.as_ref().filter(|selected| **selected != running)?;
        Some(format!(
            "{}: it runs OpenCode {running}, and {selected} is installed now",
            self.role.holder_id()
        ))
    }

    /// Let go of the installed version once the server started from it is proven gone.
    pub(in crate::opencode2) fn release_installed(&self) {
        let Some(source) = &self.installed else {
            return;
        };
        // A lock that is taken means a server is being started or stopped right now.
        if self.server.try_lock().is_ok_and(|server| server.is_none()) {
            let programs = &source.programs;
            let released = programs
                .opencode
                .release_gone(&self.data_root, self.role.holder_id());
            if released {
                programs.own_opencode().sweep();
            }
        }
    }

    /// Whether both servers are proven gone, whatever started them.
    pub(in crate::opencode2) fn none_runs(&self) -> bool {
        self.servers()
            .all(|server| super::running::gone(&self.data_root, server.role.holder_id()))
    }

    /// Wait until nothing keeps the installed versions any more. A holder's process keeps one
    /// until it has exited, which is a moment after its server's end is proven, and the
    /// removal would be refused for that with both servers stopped already.
    async fn await_released(&self) {
        let Some(source) = &self.installed else {
            return;
        };
        let store = source.programs.store();
        let deadline = tokio::time::Instant::now() + self.stop_within();
        while STORES.iter().all(|it| store.check_no_job(*it).is_ok())
            && STORES
                .iter()
                .any(|it| store.check_remove_busy(*it).is_err())
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Whether a removal would cut something off: a turn, a message waiting to be sent, a
    /// side question, an import or a read.
    pub(crate) fn in_use(&self) -> bool {
        let Some(runner) = self.runner.get().and_then(Weak::upgrade) else {
            // Still starting: what the servers have to do isn't known yet.
            return true;
        };
        runner.imports_under_way()
            || self.forks.any_busy()
            || self.servers().any(|server| {
                server.calls_under_way()
                    || server.has_unresolved()
                    || server.unknown().is_some()
                    || runner.host_has_work(&server.held_host()).unwrap_or(true)
            })
    }

    /// Stop both servers for a removal, unless they are in use. Nothing has changed then.
    pub(crate) async fn let_go(self: Arc<Self>) -> Result<LetGo, InUse> {
        let runner = self.runner.get().and_then(Weak::upgrade).ok_or(InUse)?;
        let state = self.installed_state();
        {
            let mut removal = state.removal.lock().unwrap_or_else(|p| p.into_inner());
            if *removal != Removal::None {
                return Err(InUse);
            }
            *removal = Removal::Asked;
        }
        // Drains hold back turns that would start from here on. One that was there before
        // belongs to an update, and stays if the servers are in use.
        let began: Vec<_> = self
            .servers()
            .filter(|server| {
                runner
                    .host_drain_deadline(server.role.holder_id())
                    .is_none()
            })
            .collect();
        let asked = Asked {
            host: &self,
            began: &began,
            kept: false,
        };
        for server in &began {
            server.begin_drain_with_reason("OpenCode is being removed".into());
        }
        // With both locks held, no call gets a client, and one that waits for it counts.
        let mut heads = self.server.lock().await;
        let mut workers = match &self.workers {
            Some(workers) => Some(workers.server.server.lock().await),
            None => None,
        };
        if self.in_use() {
            return Err(InUse);
        }
        state.set_removal(Removal::Stopping);
        asked.keep();
        let let_go = LetGo { host: self.clone() };
        for server in self.servers() {
            let held = match server.role {
                ServerRole::Heads => &mut *heads,
                ServerRole::Workers => workers.as_mut().expect("the workers server is there"),
            };
            server.wanted.store(false, SeqCst);
            server.publish_catalog(None);
            crate::opencode2::publish_endpoint(&server.server_key(), None);
            *server.program.lock().unwrap() = None;
            if let Some(current) = held.take() {
                server.stop_held(current).await;
            }
            // `stop_held` has waited for the end already.
            match server.gone_within(std::time::Duration::ZERO).await {
                Ok(()) => server.mark_dormant(),
                Err(why) => {
                    server.mark_unknown(format!("the server {why} after its stop for a removal"));
                }
            }
        }
        drop((heads, workers));
        self.servers().for_each(Self::release_installed);
        self.await_released().await;
        Ok(let_go)
    }
}

/// Undoes what [`Opencode2Host::let_go`] did to ask, also when the asking is cancelled.
struct Asked<'a> {
    host: &'a Opencode2Host,
    began: &'a [&'a Opencode2Host],
    kept: bool,
}

impl Asked<'_> {
    fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if !self.kept {
            self.host.installed_state().set_removal(Removal::None);
            for server in self.began {
                server.finish_drain();
            }
        }
    }
}

async fn follow(host: Weak<Opencode2Host>, programs: Arc<Programs>) {
    let mut found = programs.changes(OPENCODE);
    // Newer sign-in plugins alone don't change the version that is found.
    let mut selection = programs.store().selection_changed();
    loop {
        found.borrow_and_update();
        selection.borrow_and_update();
        let Some(host) = host.upgrade() else {
            return;
        };
        host.installed_changed().await;
        let module = host.module.clone();
        drop(host);
        // The senders live as long as `programs`, so neither change can fail.
        tokio::select! {
            _ = found.changed() => {}
            _ = selection.changed() => {}
            () = module.installed.removal_ended.notified() => {}
            // The vault's keys are noted in a file, and no change of it is told.
            () = tokio::time::sleep(LOOK_AGAIN), if programs.own_opencode().waits() => {}
        }
    }
}
