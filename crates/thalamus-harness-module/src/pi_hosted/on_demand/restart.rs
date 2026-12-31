use super::*;
use crate::pi_hosted::{supervise, HeadRecord};
use crate::runner::held_ends;
use thalamus_holder::classify::{classify_found, Classification};

impl Supervisor {
    pub(in crate::pi_hosted::supervise) async fn recover_at_start(self: &Arc<Self>) -> bool {
        let Some(runner) = self.runner() else {
            return true;
        };
        let launches = match runner.private_host_launches(crate::pi_head::HARNESS) {
            Ok(launches) => launches,
            Err(error) => {
                supervise::unknown(
                    &self.settings,
                    "pi-session",
                    Some(format!("could not read stored Pi launches: {error}")),
                );
                return false;
            }
        };
        let dir = thalamus_holder::holders_dir(self.data());
        let (found, unreadable) = supervise::session_records(&dir);
        for (id, why) in unreadable {
            supervise::unknown(&self.settings, &id, Some(why));
        }
        futures_util::future::join_all(found.into_iter().map(|found| {
            let launch = found.pi.as_ref().and_then(|pi| launches.get(&pi.head));
            self.recover_one(&runner, found, launch)
        }))
        .await;

        supervise::sweep_session_launches(self.data(), &launches);
        true
    }

    pub(in crate::pi_hosted::supervise) fn reconcile_billing_at_start(&self) -> bool {
        let Some(runner) = self.runner() else {
            return true;
        };
        let launches = match runner.private_host_launches(crate::pi_head::HARNESS) {
            Ok(launches) => launches,
            Err(error) => {
                supervise::unknown(
                    &self.settings,
                    "pi-session",
                    Some(format!("could not read stored Pi launches: {error}")),
                );
                return false;
            }
        };
        for launch in launches.values() {
            let (Some(paths), Some(native)) = (&launch.private_host_paths, &launch.native_id)
            else {
                continue;
            };
            let journal = crate::pi_hosted::sessions::current_dir(self.data(), &paths.session_dir)
                .join("session.jsonl");
            if let Err(why) = super::workdir::reconcile_for_launch(
                &self.billing,
                &journal,
                &launch.session_ref,
                &native.0,
                &launch.project_root,
            ) {
                tracing::warn!(target: "pi_hosted", session = %launch.session_ref, %why,
                    "could not recover the billing cut before publishing Pi declarations");
            }
        }
        let dir = thalamus_holder::holders_dir(self.data());
        let (held, unreadable) = supervise::session_records(&dir);
        let (heads, unreadable_heads) = supervise::held_pi_records(&dir);
        if unreadable.is_empty() && unreadable_heads.is_empty() {
            // A crash after billing declaration but before the first send commits, or a first
            // start that failed, can leave the imported journal on disk without a runner session
            // record. Keep its billing declaration until the import can finish. The same goes for
            // a chat that moved here from another harness and waits for its start.
            let folder = |key: &str| {
                let paths = crate::pi_hosted::sessions::plan_paths(self.data(), key)?;
                Ok(paths
                    .session_file
                    .parent()
                    .expect("Pi journal directory")
                    .to_owned())
            };
            let pending = match runner.unstarted_pi_folders(folder).and_then(|mut folders| {
                for key in runner.staged_pi_moves()? {
                    folders.push(folder(&key)?);
                }
                Ok(folders)
            }) {
                Ok(folders) => folders,
                Err(error) => {
                    supervise::unknown(
                        &self.settings,
                        "pi-session",
                        Some(format!("could not read pending Pi moves: {error}")),
                    );
                    return false;
                }
            };
            // An older copy of the store, put back by an undo or in place of a damaged one,
            // doesn't know the chats that began after it was made. Only the store can say that a
            // chat is over, so the folder of one that it doesn't name stays.
            let unknown = self
                .billing
                .begun()
                .into_iter()
                .filter(|(folder, reference)| {
                    let unknown = !matches!(runner.session(reference), Ok(Some(_)));
                    if unknown {
                        tracing::warn!(target: "pi_hosted", folder = %folder.display(),
                            "no record names the chat in this folder; it is kept");
                    }
                    unknown
                });
            let keep = launches
                .values()
                .filter_map(|launch| Some(launch.private_host_paths.as_ref()?.session_dir.clone()))
                .chain(pending.iter().cloned())
                .chain(unknown.map(|(folder, _)| folder))
                .chain(
                    held.iter()
                        .chain(&heads)
                        .filter(|found| record::absence(found) != record::Absence::Gone)
                        .filter_map(|found| {
                            Some(found.pi.as_ref()?.session_file.parent()?.to_owned())
                        }),
                )
                .collect();
            let reconciled = self
                .billing
                .reopen(&pending)
                .and_then(|()| self.billing.reconcile(&keep, runner.now()));
            if let Err(error) = reconciled {
                self.settings.health.as_deref().inspect(|health| {
                    health.host_for(
                        crate::pi_hosted::billing::HEALTH,
                        Some(error.clone()),
                        crate::causes::HarnessCause::UsageRecordsClosed {
                            program: Some(crate::causes::Thing("pi")),
                        },
                    );
                });
                tracing::warn!(target: "pi_hosted", %error, "could not reconcile Pi billing declarations at startup");
                return false;
            }
        }
        self.maintain_billing();
        true
    }

    async fn recover_one(
        self: &Arc<Self>,
        runner: &Runner,
        found: HolderRecord,
        launch: Option<&Launch>,
    ) {
        match self.recovery_paths(&found, launch) {
            Ok(paths) => self.recover_checked(runner, found, launch, paths).await,
            Err(error) => {
                self.unknown_session(
                    &found,
                    &format!("could not check the held Pi journal directory: {error}"),
                );
                // Keep the reservation without making unrelated starts wait for this
                // filesystem. Don't infer that the holder is idle from the failed read.
                let supervisor = Arc::downgrade(self);
                let launch = launch.cloned();
                let mut halt = self.halt.clone();
                let reask = self.settings.reask;
                tokio::spawn(async move {
                    while supervise::pause(reask, &mut halt).await {
                        let Some(supervisor) = supervisor.upgrade() else {
                            return;
                        };
                        let Some(runner) = supervisor.runner() else {
                            return;
                        };
                        if let Ok(paths) = supervisor.recovery_paths(&found, launch.as_ref()) {
                            supervisor
                                .recover_checked(&runner, found, launch.as_ref(), paths)
                                .await;
                            return;
                        }
                    }
                });
            }
        }
    }

    fn recovery_paths(
        &self,
        found: &HolderRecord,
        launch: Option<&Launch>,
    ) -> std::io::Result<Option<SessionPaths>> {
        let Some((launch, stored)) =
            launch.and_then(|launch| Some((launch, launch.private_host_paths.as_ref()?)))
        else {
            return Ok(None);
        };
        let paths = crate::pi_hosted::sessions::read_stored_paths(self.data(), stored)?;
        let Some(paths) = paths else {
            return Ok(None);
        };
        let pi = found
            .pi
            .as_ref()
            .expect("Pi holder scan requires a Pi record");
        Ok((paths.host_id == found.host_id
            && paths.session_file == pi.session_file
            && launch.native_id.is_some())
        .then_some(paths))
    }

    async fn recover_checked(
        self: &Arc<Self>,
        runner: &Runner,
        found: HolderRecord,
        launch: Option<&Launch>,
        paths: Option<SessionPaths>,
    ) {
        let pi = found
            .pi
            .as_ref()
            .expect("Pi holder scan requires a Pi record");
        let id = &found.host_id;
        let hash = &pi.launch_token_hash;
        let settings = &self.settings;
        let work = if runner.carry_containment() && paths.is_some() {
            let launch = launch.expect("stored paths require a launch");
            match runner.private_host_has_work(&launch.session_ref, &pi.head, hash) {
                Ok(work) => work,
                Err(error) => {
                    self.unknown_session(
                        &found,
                        &format!("could not read the held Pi session: {error}"),
                    );
                    return;
                }
            }
        } else {
            false
        };
        let (send, events) = supervise::held_events();
        let reason = if record::absence(&found) != record::Absence::Gone
            && crate::holder_launch::compat::to_replace(&settings.compat, &found).is_some()
        {
            match Attached::attach_to_replace(
                &settings.secrets,
                &found,
                settings.generation,
                settings.hello_wait,
                settings.compat.as_ref(),
            )
            .await
            {
                Ok(attached) => {
                    self.stop_at_start(&attached, held_ends::PLUGIN_REPLACED)
                        .await
                }
                Err(error) => Err(error),
            }
        } else {
            let plugin = supervise::plugin_answerer(settings, hash, &pi.head);
            match classify_found(
                &settings.secrets,
                found.clone(),
                settings.generation,
                settings.hello_wait,
                send,
                Some(plugin),
                settings.compat.as_ref(),
            )
            .await
            {
                Classification::Live(attached)
                    if supervise::stdin_broken_at_handover(&attached.handed_ops).is_some() =>
                {
                    tracing::warn!(target: "pi_hosted", holder = %id,
                        "the held Pi session cannot be adopted: an earlier stdin line may be partly written");
                    self.stop_at_start(&attached, held_ends::HOST_STDIN_BROKEN)
                        .await
                }
                Classification::Live(attached) if work => {
                    let launch = launch.expect("work requires a stored launch");
                    let working_dir = std::fs::canonicalize(&launch.project_root)
                        .unwrap_or_else(|_| launch.project_root.clone().into());
                    let request = SessionLaunch {
                        key: pi.head.clone(),
                        paths: paths.expect("work requires stored paths"),
                        launch: launch.clone(),
                        // An adopted process only opens from the stored session.
                        surface: OpenSurface {
                            pre_tool_wait_ms: Default::default(),
                            generation: 0,
                            system_text: None,
                            tools: Vec::new(),
                        },
                    };
                    let mut generation = Generation::new(
                        request,
                        working_dir,
                        self.data().join("pi-sessions-agent"),
                        hash.clone(),
                    );
                    generation.reopen = Some(tokio::sync::Mutex::new(()));
                    generation.recorded.send_replace(Some(true));
                    let _ = generation.holder.set(attached.record.clone());
                    let hosted = super::hosted_for(settings);
                    let revision = super::program_revision(&hosted, &settings.home).ok();
                    if let Some(revision) = revision {
                        // Only mark the running program current if the launch digest
                        // also matches today's inputs. Idle maintenance then parks an
                        // adopted process when a subsequent update changes them.
                        let request = &generation.request;
                        let record = HeadRecord {
                            name: request.key.clone(),
                            session_file: request.paths.session_file.clone(),
                            agent_dir: generation.agent_dir.clone(),
                        };
                        let current = !matches!(
                            settings.compat.verdict(&attached.record),
                            crate::holder_launch::compat::Verdict::Drain(_)
                        ) && supervise::head_digests(
                            &record,
                            &hosted,
                            &settings.home,
                            settings.vault_relay.is_some(),
                            &settings.data,
                            settings.commit.as_deref(),
                        )
                        .is_ok_and(|digests| digests.launch == found.launch_digest);
                        let _ = generation.program_revision.set(if current {
                            revision
                        } else {
                            String::new()
                        });
                    }
                    let generation = Arc::new(generation);
                    let attached = Arc::new(attached);
                    {
                        let mut room = self.room.lock().unwrap();
                        room.slots.insert(
                            pi.head.clone(),
                            Slot {
                                generation: generation.clone(),
                                claimed: false,
                            },
                        );
                        room.revision += 1;
                    }
                    // The token must dispatch to the session route before a published
                    // RPC pipe could make it enter the listed-head open path.
                    self.host().register_session_generation(&generation);
                    self.install_rpc(&generation, attached.clone(), events);
                    supervise::unknown(settings, id, None);
                    let supervisor = self.clone();
                    tokio::spawn(async move { supervisor.track(generation, Some(attached)).await });
                    return;
                }
                Classification::Live(attached) => {
                    self.stop_at_start(&attached, "idle_at_start").await
                }
                Classification::Ended(attached, notice) => {
                    self.stop_at_start(&attached, crate::held_exit::reason_of(Some(notice.reason)))
                        .await
                }
                Classification::Gone(found) => Ok(crate::held_exit::reason_of(found.exit_reason)),
                Classification::Unknown(error) => Err(error),
                Classification::Absent => unreachable!("holder was read before classification"),
            }
        };
        let reason = match reason {
            Ok(reason) => reason,
            Err(error) => {
                self.unknown_session(&found, &error);
                return;
            }
        };
        if let Some(launch) = launch {
            if let Err(error) = runner
                .park_exited_generation(
                    &launch.session_ref,
                    &pi.head,
                    hash,
                    reason,
                    &BTreeSet::new(),
                )
                .await
            {
                // The holder is gone. A temporary freeze or a failed write must
                // not keep the startup gate closed for every other Pi session.
                tracing::warn!(target: "pi_hosted", holder = %id, %error, "could not park the ended Pi session");
                supervise::unknown(
                    settings,
                    id,
                    Some(format!("could not record the ended session: {error}")),
                );
                self.room.lock().unwrap().settling.insert(pi.head.clone());
                let supervisor = Arc::downgrade(self);
                let mut halt = self.halt.clone();
                let reask = settings.reask;
                let reference = launch.session_ref.clone();
                let (key, hash, id) = (pi.head.clone(), hash.clone(), id.clone());
                tokio::spawn(async move {
                    while supervise::pause(reask, &mut halt).await {
                        let Some(supervisor) = supervisor.upgrade() else {
                            return;
                        };
                        let Some(runner) = supervisor.runner() else {
                            return;
                        };
                        if runner
                            .park_exited_generation(
                                &reference,
                                &key,
                                &hash,
                                reason,
                                &BTreeSet::new(),
                            )
                            .await
                            .is_ok()
                        {
                            supervisor.forget_left(&runner, &reference, &id);
                            supervisor.host().release_pi_hashed(&hash);
                            supervise::unknown(&supervisor.settings, &id, None);
                            supervisor.room.lock().unwrap().settling.remove(&key);
                            return;
                        }
                    }
                });
                return;
            }
            self.forget_left(runner, &launch.session_ref, id);
        }
        self.host().release_pi_hashed(hash);
        supervise::unknown(settings, id, None);
    }

    async fn stop_at_start(
        &self,
        attached: &Attached,
        reason: &'static str,
    ) -> Result<&'static str, String> {
        tracing::info!(target: "pi_hosted", holder = %attached.record.host_id, %reason,
            "stopping a held Pi at the module's start");
        if !supervise::stop_held(attached, reason, &self.settings.secrets).await {
            return Err("the stopped holder and its processes are not proven gone".into());
        }
        Ok(
            if matches!(
                reason,
                held_ends::PLUGIN_REPLACED | held_ends::HOST_STDIN_BROKEN
            ) {
                reason
            } else {
                exit_reason(Some(attached))
            },
        )
    }

    fn unknown_session(&self, found: &HolderRecord, reason: &str) {
        if let Some(pi) = &found.pi {
            self.host().pi_adoption_unknown(&pi.launch_token_hash);
        }
        tracing::warn!(target: "pi_hosted", holder = %found.host_id, %reason, "the held Pi session could not be recovered");
        supervise::unknown(&self.settings, &found.host_id, Some(reason.to_owned()));
    }

    /// Take no new process beside an unclassifiable holder. A normal reservation
    /// for the key, including adoption, is handled by the room state instead.
    pub(super) fn unclaimed_holder(&self, generation: &Generation) -> bool {
        let path = record::record_path(
            &thalamus_holder::holders_dir(self.data()),
            &generation.request.paths.host_id,
        );
        let not_gone = match record::read_record(&path) {
            Ok(found) => {
                found.is_some_and(|found| record::absence(&found) != record::Absence::Gone)
            }
            Err(_) => true,
        };
        not_gone
            && !self
                .room
                .lock()
                .unwrap()
                .slots
                .contains_key(&generation.request.key)
    }
}
