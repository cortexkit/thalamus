use super::*;
use async_trait::async_trait;
use thalamus_harness::ledger::delete::ManagedSession;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct StoredSession {
    pub session: SessionHandle,
    pub lane: String,
    pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StepResult {
    Deleted,
    AlreadyGone,
    NotApplicable,
    Failed,
    NotAttempted,
}
#[derive(Debug, Serialize)]
pub(crate) struct Step {
    step: &'static str,
    result: StepResult,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
}
#[derive(Debug, Serialize)]
pub(crate) struct DeleteReply {
    ok: bool,
    session: SessionId,
    steps: Vec<Step>,
}

#[async_trait]
trait Effects: Sync {
    async fn history(&self, stored: &StoredSession) -> Result<StepResult, &'static str>;
}

async fn retire(
    ledger: &SharedLedger,
    caller: &str,
    row: ManagedSession<Option<StoredSession>>,
    effects: &dyn Effects,
    close: Result<(), &'static str>,
) -> DeleteReply {
    let mut reply = DeleteReply {
        ok: true,
        session: row.session,
        steps: Vec::new(),
    };
    for (index, name) in ["mc_state", "host_history", "module_record"]
        .into_iter()
        .enumerate()
    {
        let step = index as u8 + 1;
        let outcome = if !reply.ok {
            Ok(StepResult::NotAttempted)
        } else if row.completed >= step {
            Ok(StepResult::AlreadyGone)
        } else if let Err(code) = close {
            Err(code)
        } else {
            let result = match (step, row.metadata.as_ref()) {
                // Keep the first journal slot so stores written before this adapter
                // cutover retain the same deletion progress numbers.
                (1, Some(_)) => Ok(StepResult::NotApplicable),
                (1, None) => Err("module_record_invalid"),
                (2, Some(stored)) => effects.history(stored).await,
                (3, _) => Ok(StepResult::Deleted),
                _ => Err("module_record_invalid"),
            };
            match result {
                Ok(result) => ledger
                    .lock()
                    .map_err(|_| "module_record_failed")
                    .and_then(|mut l| {
                        l.finish_deletion_step(caller, &reply.session, step)
                            .map_err(|_| "module_record_failed")
                    })
                    .map(|()| result),
                Err(code) => Err(code),
            }
        };
        let (result, code) = match outcome {
            Ok(result) => (result, None),
            Err(code) => {
                reply.ok = false;
                (StepResult::Failed, Some(code))
            }
        };
        reply.steps.push(Step {
            step: name,
            result,
            code,
            retryable: code.and_then(|code| match code {
                "module_record_invalid" => Some(false),
                "module_record_failed" => Some(true),
                _ => None,
            }),
        });
    }
    reply
}

impl Manager {
    /// Delete `caller`'s session: close its host, erase the private host history, then
    /// retire the module's record. Only the caller that opened the session may delete it.
    pub async fn delete(&self, caller: &str, session: &SessionId) -> Value {
        let owner = self
            .ledger
            .lock()
            .ok()
            .and_then(|l| l.managed_session_owner(session).ok())
            .flatten();
        let Some(owner) = owner.filter(|owner| owner == caller) else {
            return json!({"ok":false,"error":"not_admitted"});
        };
        let _guard = self.open_guard(&owner).await;
        let slot = self.slot(&owner).await;
        let mut live = slot.lock().await;
        let record = self
            .ledger
            .lock()
            .ok()
            .and_then(|l| l.managed_sessions::<Option<StoredSession>>(&owner).ok());
        let Some(records) = record else {
            return json!({"ok":false,"error":"transport_unavailable"});
        };
        let Some(row) = records.into_iter().find(|r| r.session == *session) else {
            return json!({"ok":false,"error":"not_admitted"});
        };
        let begin = self
            .ledger
            .lock()
            .map_err(|_| "module_record_failed")
            .and_then(|mut l| {
                l.begin_session_deletion(&owner, session)
                    .map_err(|_| "module_record_failed")
            });
        let close = if begin.is_err() {
            begin
        } else if live.as_ref().is_some_and(|l| l.session.id == *session) {
            self.close_locked(&owner, &mut live)
                .await
                .map_err(|_| "close_failed")
        } else {
            Ok(())
        };
        serde_json::to_value(retire(&self.ledger, &owner, row, self, close).await)
            .expect("delete reply serializes")
    }
}

#[async_trait]
impl Effects for Manager {
    async fn history(&self, stored: &StoredSession) -> Result<StepResult, &'static str> {
        let root = self.root.clone();
        let stored = stored.clone();
        tokio::task::spawn_blocking(move || remove_private_host_state(&root, &stored))
            .await
            .map_err(|_| "host_history_failed")?
    }
}

pub(super) fn private_path(root: &std::path::Path, name: &str, path: &std::path::Path) -> bool {
    path == root.join(name)
        || (!name.starts_with("launch-head-") && path == root.join("opencode-sessions").join(name))
}

fn remove_private_host_state(
    root: &std::path::Path,
    stored: &StoredSession,
) -> Result<StepResult, &'static str> {
    use std::path::Component;
    let name = &stored.session.host.id.0;
    let mut components = std::path::Path::new(name).components();
    if !name.starts_with("launch-")
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
        || name.starts_with("launch-head-")
        || !private_path(root, name, &stored.path)
    {
        return Err("host_history_failed");
    }
    let result = match std::fs::symlink_metadata(&stored.path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => StepResult::AlreadyGone,
        Err(_) => return Err("host_history_failed"),
        Ok(m) if !m.is_dir() || m.file_type().is_symlink() => return Err("host_history_failed"),
        Ok(_) => {
            // One host and session own this entire HOME/XDG tree. After the normal close
            // has stopped the host, remove the database, its sidecars and private history
            // together; never restart a host or follow links into unrelated state.
            match std::fs::remove_dir_all(&stored.path) {
                Ok(()) => StepResult::Deleted,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => StepResult::AlreadyGone,
                Err(_) => return Err("host_history_failed"),
            }
        }
    };
    // Persist the directory removal before committing the host-history step to the ledger.
    std::fs::File::open(stored.path.parent().ok_or("host_history_failed")?)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| "host_history_failed")?;
    Ok(result)
}

#[cfg(test)]
mod tests;
