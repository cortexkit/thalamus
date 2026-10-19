use super::*;
use crate::management::{Bootstrap, OpenParams, SessionDescription};
use sha2::{Digest, Sha256};

#[derive(Clone, Serialize, Deserialize)]
struct Recorded {
    reply: Value,
    description: SessionDescription,
}

impl Manager {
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
        let scoped = serde_json::from_str::<Value>(caller)
            .ok()
            .is_some_and(|v| v.get("scope").is_some());
        if scoped && params.open_id.is_none() {
            return Ok(json!({"ok":false,"error":"open_id_required"}));
        }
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
        }
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&digest_params)?));
        let requested_id = params.open_id.map(|id| id.to_string());
        if let Some(id) = &requested_id {
            let existing = self
                .ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .open_records::<Recorded>(Some(caller))?
                .into_iter()
                .find(|r| &r.open_id == id);
            if let Some(mut row) = existing {
                if row.digest != digest {
                    return Ok(json!({"ok":false,"error":"open_id_conflict"}));
                }
                let slot = self.slot(caller).await;
                let claude_alive = if let Some(claude) = &self.claude {
                    claude
                        .current_session(caller)
                        .await
                        .is_some_and(|s| s.id == row.session)
                } else {
                    false
                };
                let mut live = slot.lock().await;
                if let Some(live) = live.as_mut().filter(|l| l.session.id == row.session) {
                    self.refresh_scope(live, params.scope.as_ref()).await;
                }
                if !claude_alive
                    && row.metadata.description.ended.is_none()
                    && !live.as_ref().is_some_and(|l| {
                        l.session.id == row.session && l.launch.admitted(&l.session.native_id)
                    })
                {
                    row.metadata.reply["ended"] = json!("host_lost");
                }
                return Ok(row.metadata.reply);
            }
        }
        if let Err(error) = self.check_bootstrap(params.harness, &params.bootstrap) {
            return Ok(refusal_reply(error));
        }
        if !self.adapter_available(params.harness) {
            return Ok(refusal_reply(Refusal::NoAdapter));
        }
        if !self.root_allowed(&root) {
            return Ok(refusal_reply(Refusal::ProjectRootNotAllowed));
        }
        let existing = self
            .slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|l| l.session.id.clone());
        let existing = if existing.is_none() {
            if let Some(claude) = &self.claude {
                claude.current_session(caller).await.map(|s| s.id)
            } else {
                None
            }
        } else {
            existing
        };
        let id = existing.unwrap_or_else(|| SessionId(format!("session:{}", uuid::Uuid::new_v4())));
        let mut recorded = Recorded {
            // A reservation is not an admitted native session. If startup dies here, do not
            // replay success or invent a session reference without a native id.
            reply: json!({"ok":false,"error":"host_lost","session":{"id":id},"ended":"host_lost"}),
            description: SessionDescription {
                ended: None,
                harness: params.harness.identity(),
                lane: String::new(),
                model: params.model.clone(),
                native_id: NativeSessionId(String::new()),
                native_tools: vec![],
                project_root: params.project_root.clone(),
                session: id.clone(),
                turn_end_quality: Quality::Weak,
                unreachable: vec![],
                version: String::new(),
            },
        };
        let open_id = requested_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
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
                    harness: params.harness,
                    native: params.native_id.as_ref(),
                    requires_magic_context: params.requires_magic_context,
                    scope: params.scope.as_ref(),
                    project_root: Some(&root),
                    model: params.model.as_ref(),
                    native_tools: &params.native_tools,
                    model_variant: params.model_variant.as_deref(),
                    runner_session_ref: params.runner_session_ref.as_deref(),
                },
                stamp,
            )
            .await;
        match result {
            Ok(session) => {
                let session_ref = thalamus_harness::session_events::SessionBinding::new(
                    session.host.harness,
                    &root.to_string_lossy(),
                    &session.native_id.0,
                    None,
                )
                .expect("open harness has session event identity")
                .session_ref;
                recorded.reply = crate::management::open_reply(
                    session.clone(),
                    self.native_registrations(caller).await,
                    !params.native_tools.is_empty() && !self.native_tools_enabled(),
                    self.native_unreachable(caller).await,
                    session_ref.as_str(),
                );
                recorded.reply["applied"] = params.bootstrap.applied();
                if let Some(description) = self
                    .sessions()
                    .await
                    .into_iter()
                    .find(|s| s.session == session.id)
                {
                    recorded.description = description;
                }
            }
            Err(error) => {
                recorded.reply = refusal_reply(error);
                recorded.reply["session"] = json!({"id":id});
                recorded.reply["ended"] = json!("host_lost");
                recorded.description.ended = Some("host_lost".into());
            }
        }
        self.ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .complete_open(caller, &open_id, &recorded)?;
        if requested_id.is_none() && recorded.reply["ok"] == false {
            recorded
                .reply
                .as_object_mut()
                .expect("reply object")
                .remove("session");
            recorded
                .reply
                .as_object_mut()
                .expect("reply object")
                .remove("ended");
        }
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
                let harness = if live.lane == Lane::Pi {
                    "pi"
                } else {
                    "opencode"
                }
                .to_owned();
                live.launch
                    .ui_scope(Some(new.clone()), root.clone(), harness.clone());
                live.launch.relay_scope(self.bridge.mc_relay_session(
                    Some(new.clone()),
                    root,
                    harness,
                ));
                live.scope = Some(new.clone());
            }
        }
    }

    pub(super) fn lost_sessions(&self, live: &[SessionDescription]) -> Vec<SessionDescription> {
        self.ledger
            .lock()
            .ok()
            .and_then(|l| l.open_records::<Recorded>(None).ok())
            .unwrap_or_default()
            .into_iter()
            .filter(|r| {
                r.metadata.description.ended.as_deref() != Some("closed")
                    && !live.iter().any(|s| s.session == r.session)
            })
            .map(|r| {
                let mut d = r.metadata.description;
                d.ended.get_or_insert_with(|| "host_lost".into());
                (d.session.clone(), d)
            })
            .collect::<BTreeMap<_, _>>()
            .into_values()
            .collect()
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

    pub(super) fn adapter_available(&self, harness: crate::management::OpenHarness) -> bool {
        match harness {
            crate::management::OpenHarness::Opencode => {
                self.config.opencode2.is_some() || !self.config.executable.as_os_str().is_empty()
            }
            crate::management::OpenHarness::Pi => self.config.pi.is_some(),
            crate::management::OpenHarness::ClaudeCode => self.claude.is_some(),
        }
    }

    pub(super) fn check_bootstrap(
        &self,
        harness: crate::management::OpenHarness,
        bootstrap: &Bootstrap,
    ) -> Result<(), Refusal> {
        if bootstrap.permissions.as_ref().is_some_and(|p| !p.valid()) {
            return Err(Refusal::BootstrapInvalid("permissions".into()));
        }
        if harness == crate::management::OpenHarness::Opencode
            && bootstrap
                .agent
                .as_ref()
                .is_some_and(|a| !matches!(a.as_str(), "build" | "plan"))
        {
            return Err(Refusal::BootstrapUnsupported("agent".into()));
        }
        let unsupported = if harness == crate::management::OpenHarness::Pi {
            if bootstrap.agent.is_some() {
                Some("agent")
            } else if bootstrap.permissions.is_some() {
                Some("permissions")
            } else {
                None
            }
        } else if harness == crate::management::OpenHarness::ClaudeCode
            || self.config.opencode2.is_some()
        {
            if bootstrap.system.is_some() {
                Some("system")
            } else if bootstrap.agent.is_some() {
                Some("agent")
            } else if bootstrap.permissions.is_some() {
                Some("permissions")
            } else if bootstrap.disabled_builtins.is_some() {
                Some("disabled_builtins")
            } else {
                None
            }
        } else {
            None
        };
        if let Some(field) = unsupported {
            return Err(Refusal::BootstrapUnsupported(field.into()));
        }
        Ok(())
    }

    pub(super) fn record_closed(&self, caller: &str, session: &SessionId) -> Result<(), Error> {
        let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        for mut row in ledger.open_records::<Recorded>(Some(caller))? {
            if &row.session == session {
                row.metadata.description.ended = Some("closed".into());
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
        error => json!({"ok":false,"error":error}),
    }
}
