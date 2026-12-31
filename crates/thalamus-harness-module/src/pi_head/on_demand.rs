use super::*;
use crate::pi_hosted::{
    self,
    on_demand::{Generation, PendingLaunch, SessionLaunch, Started},
    rpc::RpcError,
    sessions::plan_paths,
};
use crate::runner::host::{LaunchCommit, LaunchLease};
use std::sync::Weak;

fn refused(code: &str) -> Value {
    json!({"ok":false,"error":code})
}

fn start_rpc_message(error: RpcError) -> Option<String> {
    let RpcError::Refused {
        command,
        message: Some(message),
    } = error
    else {
        return None;
    };
    let message = message.trim();
    if message.is_empty() {
        return None;
    }
    let end = message
        .char_indices()
        .nth(500)
        .map_or(message.len(), |(end, _)| end);
    let command = command.unwrap_or("the command");
    Some(format!("Pi refused {command}: {}", &message[..end]))
}

pub(super) fn session_file_missing(file: &Path) -> bool {
    matches!(std::fs::symlink_metadata(file), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
}

fn check_file(file: &Path, launch: &Launch, taken_nothing: bool) -> Result<bool, &'static str> {
    let Some(expected) = launch.native_id.as_ref() else {
        return session_file_missing(file)
            .then_some(true)
            .ok_or("pi_session_path_taken");
    };
    let missing = || taken_nothing.then_some(true).ok_or("pi_session_file_lost");
    match std::fs::symlink_metadata(file) {
        Ok(metadata) if metadata.is_file() => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return missing(),
        _ => return Err(RECOVERING),
    }
    let file = match std::fs::File::open(file) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return missing(),
        Err(_) => return Err(RECOVERING),
    };
    // A readable header naming a different chat is evidence; a missing header isn't.
    let header = thalamus_harness_pi::session_file::read_header_from(file).ok_or(RECOVERING)?;
    (header["id"] == expected.0)
        .then_some(false)
        .ok_or("pi_session_file_lost")
}

impl Generation {
    pub(super) fn check_native_id(
        &self,
        runner: &crate::runner::Runner,
        id: &str,
    ) -> Result<bool, &'static str> {
        if let Some(bound) = self.native_id() {
            return (bound == id).then_some(false).ok_or("pi_session_mismatch");
        }
        let launch = &self.request.launch;
        let rebind = check_file(
            &self.request.paths.session_file,
            launch,
            launch.native_id.is_some()
                && runner
                    .pi_took_nothing(&launch.session_ref)
                    .map_err(|_| RECOVERING)?,
        )?;
        if !rebind && launch.native_id.as_ref().is_some_and(|bound| bound.0 != id) {
            return Err("pi_session_mismatch");
        }
        Ok(rebind)
    }
}

struct Activate {
    pending: PendingLaunch,
    endpoint: Weak<open::Endpoint>,
    order: Value,
}

impl std::fmt::Debug for Activate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Activate")
            .field(&self.pending.generation().id())
            .finish()
    }
}

impl LaunchLease for Activate {
    fn committed(self: Box<Self>) {
        let Self {
            pending,
            endpoint,
            order,
        } = *self;
        let generation = pending.generation().clone();
        let after = endpoint.clone();
        let active = generation.clone();
        pending.commit_then(
            async move {
                if let Some(endpoint) = endpoint.upgrade() {
                    endpoint.flush_session_open(&generation, &order).await;
                }
            },
            move || {
                if let Some(endpoint) = after.upgrade() {
                    endpoint.session_activated(&active);
                }
            },
        );
    }
}

impl PiHeadHost {
    pub(super) fn on_demand_for(&self, key: &str, session: &SessionId) -> Option<Arc<Generation>> {
        self.session_generations
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .find(|g| g.request.key == key && g.bound_id().as_deref() == Some(&session.0))
    }

    pub(crate) fn unlanded_generation(
        &self,
        key: &str,
        generation: &str,
    ) -> std::collections::BTreeSet<String> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|bound| {
                bound
                    .rpc
                    .as_ref()
                    .is_some_and(|(hash, _)| hash == generation)
            })
            .map(|bound| bound.handed.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub(crate) fn forget_on_demand_binding(&self, generation: &Generation) {
        let key = &generation.request.key;
        let removed = {
            let mut attached = self.attached.lock().unwrap();
            if attached
                .get(key)
                .and_then(|current| current.rpc.as_ref())
                .is_some_and(|(hash, _)| hash == generation.id())
            {
                attached.remove(key)
            } else {
                None
            }
        };
        self.let_go_pi_hashed(generation.id());
        if let Some(removed) = removed {
            if let Some(liveness) = self.liveness.read().unwrap().as_ref() {
                liveness.detached(&removed.session.0);
            }
        }
    }

    pub(super) async fn launch_on_demand(
        &self,
        key: &str,
        launch: &Launch,
    ) -> Result<Option<Launched>, Value> {
        let attached = self.attached.lock().unwrap().get(key).map(|current| {
            (
                current.rpc.as_ref().map(|(hash, _)| hash.clone()),
                current.model.model.clone(),
            )
        });
        if let Some((hash, model)) = attached {
            match hash
                .as_deref()
                .and_then(|hash| self.session_generation(hash))
            {
                Some(generation) if generation.is_active() => {
                    return Ok(Some(launched(
                        &generation,
                        Some(model),
                        false,
                        LaunchCommit::default(),
                    )?));
                }
                None if launch.private_host_paths.is_none() => return Ok(None),
                _ => {}
            }
        }
        let Some(supervisor) = self.session_supervisor() else {
            return Ok(None);
        };
        let data = supervisor.data();
        if launch.private_host_paths.is_none()
            && (launch.native_id.is_some() || listed_reference(data, &launch.session_ref))
        {
            return Ok(None);
        }
        supervisor.await_startup().await?;
        // A start stores the paths it used, so the session then has today's.
        let mut launch = launch.clone();
        if let Some(stored) = &mut launch.private_host_paths {
            stored.session_dir = pi_hosted::sessions::current_dir(data, &stored.session_dir);
        }
        let launch = &launch;
        if let Some(stored) = &launch.private_host_paths {
            let file = stored.session_dir.join("session.jsonl");
            let held = self
                .hosted
                .lock()
                .unwrap()
                .iter()
                .find_map(|(hash, pi)| (pi.session_file == file).then(|| hash.clone()));
            if held.is_some_and(|hash| {
                self.session_generation(&hash)
                    .is_none_or(|generation| generation.reopen.is_some() && !generation.is_active())
            }) {
                // The holder is already known for this file, but no reopened
                // connection is ready. A replacement could write the same journal.
                return Err(refused("resume_unsupported"));
            }
        }
        if self
            .held_keys
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|identity| !thalamus_harness::process_identity::proven_gone(identity))
            && !self
                .attached
                .lock()
                .unwrap()
                .get(key)
                .is_some_and(|attached| attached.rpc.is_some())
        {
            return Err(refused("resume_unsupported"));
        }
        let runner = supervisor
            .runner()
            .ok_or_else(|| refused("module_stopping"))?;
        let (paths, taken_nothing) = match &launch.private_host_paths {
            Some(stored) => (
                pi_hosted::sessions::checked_stored_paths(data, stored).map_err(|error| {
                    refused(if pi_hosted::sessions::no_folder(&error) {
                        "pi_session_file_lost"
                    } else {
                        RECOVERING
                    })
                })?,
                runner
                    .pi_took_nothing(&launch.session_ref)
                    .map_err(|_| refused(RECOVERING))?,
            ),
            None => (
                plan_paths(data, key).map_err(|_| refused("pi_session_path_taken"))?,
                true,
            ),
        };
        check_file(&paths.session_file, launch, taken_nothing).map_err(refused)?;
        let surface = match &launch.open_surface {
            Some(surface) => surface.clone(),
            None => serde_json::from_value(
                runner
                    .surface_on_record(&launch.session_ref)
                    .map_err(|_| refused(RECOVERING))?,
            )
            .map_err(|_| refused("invalid_surface"))?,
        };
        let endpoint = supervisor
            .endpoint()
            .ok_or_else(|| refused("host_unavailable"))?;
        let request = SessionLaunch {
            key: key.to_owned(),
            paths,
            launch: launch.clone(),
            surface,
        };
        let pending = match supervisor
            .start(request, || supervisor.sessions_max())
            .await?
        {
            Started::Existing(generation) => {
                return Ok(Some(launched(
                    &generation,
                    self.attached_model(key),
                    false,
                    LaunchCommit::default(),
                )?))
            }
            Started::Pending(pending) => pending,
        };
        let ready = pending.ready().await?;
        let generation = pending.generation().clone();
        let Some(metadata) = generation.open_metadata.get() else {
            return Err(pending.fail("pi_start_failed", None).await);
        };
        let model = launch.model.as_ref().unwrap_or(&metadata.model.model);
        let provider = ready.rpc.native_provider(&model.provider, &model.id).await;
        let switch =
            provider != metadata.model.model.provider || model.id != metadata.model.model.id;
        let configured = async {
            match launch.variant.as_deref() {
                None => ready
                    .rpc
                    .reset_level(provider, &model.id, switch)
                    .await
                    .map_err(Some),
                Some(variant) => {
                    let Some(level) = crate::pi_hosted::rpc::thinking_level(variant) else {
                        return Err(None);
                    };
                    if switch {
                        ready
                            .rpc
                            .set_model(provider, &model.id)
                            .await
                            .map_err(Some)?;
                    }
                    match ready.rpc.set_thinking_level(level).await.map_err(Some)? {
                        Some(running) if running != level => Err(None),
                        _ => Ok(()),
                    }
                }
            }
        }
        .await;
        if let Err(error) = configured {
            let lacks_it = matches!(
                &error,
                Some(RpcError::Refused {
                    command: Some("set_model"),
                    ..
                })
            ) && self.surely_lacks(&ready.rpc, model).await;
            let reason = if lacks_it {
                "unsupported_model"
            } else if error.is_none() {
                // Pi has no such thinking level, or doesn't have it for this model.
                "unsupported_variant"
            } else {
                "pi_model_failed"
            };
            return Err(pending
                .fail(reason, error.and_then(start_rpc_message))
                .await);
        }
        let session = SessionId(ready.native_id);
        if let Err(reason) = self
            .attach(
                key,
                &launch.session_ref,
                session.clone(),
                metadata.model.clone(),
            )
            .map_err(|_| "pi_session_mismatch")
            .and_then(|()| {
                supervisor.host().bind_launch_hash(
                    generation.id(),
                    key,
                    &session,
                    &generation.working_dir.to_string_lossy(),
                )
            })
        {
            if reason != SESSION_BOUND {
                self.detach(key, &session);
            }
            return Err(pending.fail(reason, None).await);
        }
        self.set_answers_forks(key, metadata.forks);
        self.associate_session_file(key, generation.request.paths.session_file.clone());
        let lease = LaunchCommit::new(Activate {
            pending,
            endpoint,
            order: ready.tool_order,
        });
        Ok(Some(launched(
            &generation,
            Some(model.clone()),
            launch.native_id.is_none(),
            lease,
        )?))
    }

    /// Stop the Pi of the listed head on session file `file`, whose chat `reference` is being
    /// released, and keep it stopped ([`pi_hosted::released`]). Whether it is proven gone;
    /// a Pi that takes longer is waited for again at the runner's next try.
    pub(super) async fn stop_listed(&self, reference: &str, file: &Path) -> bool {
        const LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(50);
        self.releases.stop(reference);
        // Without a supervisor this module starts no Pi, so none of its own runs.
        let Some(supervisor) = self.session_supervisor() else {
            return true;
        };
        let deadline = tokio::time::Instant::now() + pi_hosted::STOP_BOUND;
        loop {
            if !pi_hosted::may_run_on(supervisor.data(), file) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }

    fn attached_model(&self, key: &str) -> Option<OpenModel> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .map(|attached| attached.model.model.clone())
    }
}

fn launched(
    generation: &Generation,
    model: Option<OpenModel>,
    created: bool,
    commit: LaunchCommit,
) -> Result<Launched, Value> {
    let session = generation
        .native_id()
        .ok_or_else(|| refused("pi_start_failed"))?;
    Ok(Launched {
        session: SessionHandle {
            native_id: NativeSessionId(session.clone()),
            id: SessionId(session.clone()),
            host: HostHandle {
                id: HostId(generation.id().to_owned()),
                harness: HarnessIdentity::Pi,
            },
        },
        registrations: vec![],
        model: model.map(crate::runner::pi_model::fleet_model),
        content: Some(ContentLocator::Pi {
            file: generation.request.paths.session_file.clone(),
            session,
        }),
        created,
        private_host_paths: generation.request.launch.private_host_paths.clone(),
        commit,
    })
}

pub(super) fn listed_reference(data: &Path, reference: &str) -> bool {
    pi_hosted::read_records(&pi_hosted::folder(data))
        .0
        .values()
        .any(|record| {
            pi_hosted::released::reference(&record.session_file)
                .is_some_and(|listed| listed == reference)
        })
}
