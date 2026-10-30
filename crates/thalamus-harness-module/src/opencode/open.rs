use super::*;
use crate::management::{Bootstrap, OpenParams};
use sha2::{Digest, Sha256};

/// The durable answer to one open, replayed when the same open id is retried.
#[derive(Clone, Serialize, Deserialize)]
struct Recorded {
    reply: Value,
    /// Why the session ended, once it has: `host_lost` or `closed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended: Option<String>,
}

impl Manager {
    pub(super) fn resume_locator(
        &self,
        caller: &str,
        native: &NativeSessionId,
    ) -> Result<delete::StoredSession, Refusal> {
        let ledger = self
            .ledger
            .lock()
            .map_err(|_| Refusal::TransportUnavailable)?;
        let rows = ledger
            .managed_sessions::<Option<delete::StoredSession>>(caller)
            .map_err(|_| Refusal::TransportUnavailable)?;
        let Some(row) = rows.into_iter().find(|row| {
            row.metadata
                .as_ref()
                .is_some_and(|stored| stored.session.native_id == *native)
        }) else {
            return self.seeded_head(native).ok_or(Refusal::SessionGone);
        };
        let opens = ledger
            .open_records::<Recorded>(Some(caller))
            .map_err(|_| Refusal::TransportUnavailable)?;
        if row.deleting
            || opens
                .iter()
                .any(|open| open.session == row.session && open.metadata.ended.is_some())
        {
            return Err(Refusal::SessionClosed);
        }
        let stored = row.metadata.ok_or(Refusal::SessionGone)?;
        let name = &stored.session.host.id.0;
        let mut components = std::path::Path::new(name).components();
        if stored.lane != LANE_NAME
            || !name.starts_with("launch-")
            || !matches!(components.next(), Some(std::path::Component::Normal(_)))
            || components.next().is_some()
            || !delete::private_path(&self.root, name, &stored.path)
        {
            return Err(Refusal::SessionGone);
        }
        Ok(stored)
    }

    /// A head instance's folder that was seeded with its OpenCode database but never
    /// started: the first start resumes the seeded session in it. The database must
    /// already hold the session, so a missing or wrong seed is refused as a gone
    /// session rather than started empty.
    fn seeded_head(&self, native: &NativeSessionId) -> Option<delete::StoredSession> {
        let name = head_folder(native);
        let path = self.root.join(&name);
        let database = path.join("data/opencode/opencode.db");
        if !database.is_file() {
            return None;
        }
        // No host has run on the seed yet, so nothing writes it: an immutable read needs
        // no -shm file beside a WAL-mode database.
        let uri = format!("file:{}?mode=ro&immutable=1", database.display());
        let flags =
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI;
        let holds = rusqlite::Connection::open_with_flags(uri, flags)
            .and_then(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session WHERE id=?1)",
                    [&native.0],
                    |row| row.get::<_, bool>(0),
                )
            })
            .unwrap_or(false);
        holds.then(|| delete::StoredSession {
            session: SessionHandle {
                id: SessionId(format!("session:{name}")),
                host: HostHandle {
                    id: HostId(name),
                    harness: HarnessIdentity::Opencode,
                },
                native_id: native.clone(),
            },
            lane: LANE_NAME.into(),
            path,
        })
    }

    pub(super) async fn open_guard(&self, caller: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.open_locks
            .lock()
            .await
            .entry(caller.into())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
            .lock_owned()
            .await
    }

    pub(crate) async fn open_managed(
        &self,
        caller: &str,
        params: &OpenParams,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Value, Error> {
        let root = match params.check() {
            Ok(root) => root,
            Err(error) => return Ok(error.reply()),
        };
        let _guard = self.open_guard(caller).await;
        let mut digest_params = serde_json::to_value(params)?;
        digest_params
            .as_object_mut()
            .expect("open object")
            .remove("open_id");
        if let Some(scope) = digest_params
            .get_mut("scope")
            .and_then(Value::as_object_mut)
        {
            scope.remove("epoch");
            // Project attribution can arrive on a retry from a newer daemon; it
            // must not turn the same host launch into a different open request.
            scope.remove("project_id");
        }
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&digest_params)?));
        let open_id = params.open_id.to_string();
        let existing = self
            .ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .open_records::<Recorded>(Some(caller))?
            .into_iter()
            .find(|r| r.open_id == open_id);
        if let Some(mut row) = existing {
            if row.digest != digest {
                return Ok(json!({"ok":false,"error":"open_id_conflict"}));
            }
            let slot = self.slot(caller).await;
            let mut live = slot.lock().await;
            if let Some(live) = live.as_mut().filter(|l| l.session.id == row.session) {
                self.refresh_scope(live, params.scope.as_ref()).await;
            }
            if row.metadata.ended.is_none()
                && !live.as_ref().is_some_and(|l| {
                    l.session.id == row.session && l.launch.admitted(&l.session.native_id)
                })
            {
                drop(live);
                if params.native_id.is_some() {
                    let resumed = self
                        .open_session_with_event_stamp(
                            caller,
                            OpenOptions {
                                session_id: Some(&row.session),
                                bootstrap: Some(&params.bootstrap),
                                native: params.native_id.as_ref(),
                                scope: params.scope.as_ref(),
                                project_root: Some(&root),
                                model: params.model.as_ref(),
                                native_tools: &params.native_tools,
                                model_variant: params.model_variant.as_deref(),
                                runner_session_ref: params.runner_session_ref.as_deref(),
                                no_tools: params.no_tools,
                                submit: params.submit.as_ref(),
                            },
                            stamp,
                            params.agent.as_deref(),
                        )
                        .await;
                    row.metadata.reply = match resumed {
                        Ok(session) => crate::management::open_reply(
                            session,
                            self.native_registrations(caller).await,
                        ),
                        Err(error) => {
                            let retryable = error.retryable();
                            let reply = refusal_reply(error);
                            if !retryable {
                                row.metadata.ended = Some(
                                    reply["error"].as_str().unwrap_or("resume_refused").into(),
                                );
                            }
                            reply
                        }
                    };
                    self.ledger
                        .lock()
                        .map_err(|_| "ledger mutex poisoned")?
                        .complete_open(caller, &row.open_id, &row.metadata)?;
                } else {
                    row.metadata.reply["ended"] = json!("host_lost");
                }
            }
            return Ok(row.metadata.reply);
        }
        if let Err(error) = self.check_bootstrap(&params.bootstrap) {
            return Ok(refusal_reply(error));
        }
        if self.config.executable.as_os_str().is_empty() {
            return Ok(refusal_reply(Refusal::NoAdapter));
        }
        if let Some(refusal) = self.root_refusal(&root) {
            return Ok(refusal_reply(refusal));
        }
        let existing = self
            .slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|l| l.session.id.clone());
        let id = match (&existing, &params.native_id) {
            (Some(id), _) => id.clone(),
            (_, Some(native)) => match self.resume_locator(caller, native) {
                Ok(stored) => stored.session.id,
                Err(error) => return Ok(refusal_reply(error)),
            },
            _ => SessionId(format!("session:{}", uuid::Uuid::new_v4())),
        };
        let mut recorded = Recorded {
            // A reservation is not an admitted native session. If startup dies here, do not
            // replay success or invent a session reference without a native id.
            reply: json!({"ok":false,"error":"host_lost","session":{"id":id},"ended":"host_lost"}),
            ended: None,
        };
        self.ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .reserve_open(caller, &open_id, &digest, &id, &recorded)?;
        let result = self
            .open_session_with_event_stamp(
                caller,
                OpenOptions {
                    session_id: Some(&id),
                    bootstrap: Some(&params.bootstrap),
                    native: params.native_id.as_ref(),
                    scope: params.scope.as_ref(),
                    project_root: Some(&root),
                    model: params.model.as_ref(),
                    native_tools: &params.native_tools,
                    model_variant: params.model_variant.as_deref(),
                    runner_session_ref: params.runner_session_ref.as_deref(),
                    no_tools: params.no_tools,
                    submit: params.submit.as_ref(),
                },
                stamp,
                params.agent.as_deref(),
            )
            .await;
        match result {
            Ok(session) => {
                recorded.reply =
                    crate::management::open_reply(session, self.native_registrations(caller).await);
            }
            Err(error) => {
                let retryable_resume = params.native_id.is_some() && error.retryable();
                recorded.reply = refusal_reply(error);
                recorded.reply["session"] = json!({"id":id});
                if !retryable_resume {
                    recorded.reply["ended"] = json!("host_lost");
                    recorded.ended = Some("host_lost".into());
                }
            }
        }
        self.ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .complete_open(caller, &open_id, &recorded)?;
        Ok(recorded.reply)
    }

    pub(super) async fn refresh_scope(
        &self,
        live: &mut Live,
        scope: Option<&crate::management::SessionScope>,
    ) {
        if live.scope.as_ref() == scope {
            return;
        }
        if let (Some(old), Some(new)) = (&live.scope, scope) {
            if old.owner == new.owner && old.scope_ref == new.scope_ref {
                live.launch.native_scope(new.clone()).await;
                let root = live
                    .project_root
                    .clone()
                    .unwrap_or_else(|| self.root.clone());
                let harness = "opencode".to_owned();
                live.launch
                    .ui_scope(Some(new.clone()), root.clone(), harness.clone());
                live.launch.ui_route(self.bridge.ui_route_session(
                    Some(new.clone()),
                    root,
                    harness,
                ));
                live.scope = Some(new.clone());
            }
        }
    }

    /// Why a session can't run in `root`, if it can't: the folder no longer exists, or
    /// it isn't under an allowed root. A missing folder is named apart, so a session
    /// whose worktree was removed doesn't read as a configuration problem.
    pub(super) fn root_refusal(&self, root: &std::path::Path) -> Option<Refusal> {
        if !root.is_dir() {
            return Some(Refusal::ProjectRootMissing);
        }
        (!self.root_allowed(root)).then_some(Refusal::ProjectRootNotAllowed)
    }

    pub(super) fn root_allowed(&self, root: &std::path::Path) -> bool {
        let roots: Vec<_> = if self.config.allowed_roots.is_empty() {
            self.configured_roots()
                .into_iter()
                .map(|(_, root)| root)
                .collect()
        } else {
            self.config
                .allowed_roots
                .iter()
                .map(PathBuf::as_path)
                .collect()
        };
        if roots.is_empty() {
            return false;
        }
        let Ok(root) = std::fs::canonicalize(root) else {
            return false;
        };
        root.is_dir()
            && roots.into_iter().any(|allowed| {
                std::fs::canonicalize(allowed)
                    .ok()
                    .is_some_and(|allowed| root.starts_with(allowed))
            })
    }

    pub(super) fn check_bootstrap(&self, bootstrap: &Bootstrap) -> Result<(), Refusal> {
        if bootstrap.permissions.as_ref().is_some_and(|p| !p.valid()) {
            return Err(Refusal::BootstrapInvalid("permissions".into()));
        }
        if bootstrap
            .agent
            .as_ref()
            .is_some_and(|a| !matches!(a.as_str(), "build" | "plan"))
        {
            return Err(Refusal::BootstrapUnsupported("agent".into()));
        }
        Ok(())
    }

    pub(super) fn record_closed(&self, caller: &str, session: &SessionId) -> Result<(), Error> {
        let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        for mut row in ledger.open_records::<Recorded>(Some(caller))? {
            if &row.session == session {
                row.metadata.ended = Some("closed".into());
                row.metadata.reply["ended"] = json!("closed");
                ledger.complete_open(caller, &row.open_id, &row.metadata)?;
            }
        }
        Ok(())
    }
}

fn refusal_reply(error: Refusal) -> Value {
    match error {
        Refusal::NativeTools(error) => error.reply(),
        Refusal::ProjectRootMismatch(source) => {
            crate::management::OpenRefusal::ProjectRootMismatch(source).reply()
        }
        Refusal::BootstrapUnsupported(field) => {
            json!({"ok":false,"error":"bootstrap_unsupported","field":field})
        }
        Refusal::BootstrapInvalid(field) => {
            json!({"ok":false,"error":"bootstrap_invalid","field":field})
        }
        Refusal::HostSupervisorStartupFailed(detail) => {
            json!({"ok":false,"error":"host_supervisor_startup_failed","detail":detail})
        }
        error => json!({"ok":false,"error":error}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supervisor_startup_reply_preserves_its_diagnostic() {
        let detail = "host_supervisor_startup_failed: supervisor exit status: 23";
        assert_eq!(
            refusal_reply(Refusal::HostSupervisorStartupFailed(detail.into())),
            json!({"ok":false,"error":"host_supervisor_startup_failed","detail":detail})
        );
    }
}
