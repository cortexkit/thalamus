//! Drive folder changes through the daemon's real scope owner and read the host's own location.
use super::{error, native, private_dir, route, Host, Subject};
use cortexkit_role_harness::{HarnessError, RouteStamp};
use cortexkit_role_llm_runner_conformance::{FollowsFolderEmptyScope, FollowsFolderScenario};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Default)]
pub(super) struct Folders {
    pub(super) routes: BTreeMap<String, route::Rebind>,
    queued_missing: BTreeMap<String, PathBuf>,
}

pub(super) fn case_enabled(case: &str) -> bool {
    case.starts_with("follows_folder_")
}

pub(super) fn renews_route(case: &str) -> bool {
    matches!(
        case,
        "follows_folder_new_place"
            | "follows_folder_owner_silent"
            | "follows_folder_missing_direct"
            | "follows_folder_file_in_its_place"
            | "follows_folder_missing_queued"
    )
}

pub(super) fn scope_file(root: &Path, case: &str) -> PathBuf {
    root.join(format!("{case}.scope"))
}

fn read_json(path: &Path) -> Result<Option<Value>, HarnessError> {
    match std::fs::read(path) {
        Ok(raw) => serde_json::from_slice(&raw).map(Some).map_err(error),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(error(e)),
    }
}

fn stamp(epoch: u64) -> RouteStamp {
    let mut stamp = super::stamp("conformance-owner");
    stamp
        .scope
        .as_mut()
        .expect("fixture owner has a scope")
        .scope_epoch = epoch;
    stamp
}

impl Subject {
    fn folder_root(&self, session: &str) -> Result<PathBuf, HarnessError> {
        let captures = self.captures.lock().unwrap();
        captures.root_for(session).or_else(|_| captures.main_root())
    }

    async fn publish_folder(
        &self,
        root: &Path,
        kind: &str,
        path: Option<&Path>,
    ) -> Result<RouteStamp, HarnessError> {
        let case = self.current_case.lock().unwrap().clone();
        let file = scope_file(root, &case);
        let epoch = read_json(&file)?
            .and_then(|current| current["scope_epoch"].as_u64())
            .unwrap_or(1)
            + 1;
        let mut scope = json!({"scope_epoch":epoch,"kind":kind});
        if let Some(path) = path {
            scope["workdir"] = json!(path);
        }
        let temp = file.with_extension("scope-tmp");
        super::json_file(&temp, &scope)?;
        std::fs::rename(temp, &file).map_err(error)?;

        let live = self
            .instances
            .lock()
            .unwrap()
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .any(|state| {
                state.data.parent() == Some(root) && state.daemon.lock().unwrap().is_some()
            });
        if !live {
            // Before opening the first route of a case, the owner will load this as its first sync.
            return Ok(stamp(epoch));
        }
        let ack = file.with_extension("ack");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(ack) = read_json(&ack)?.filter(|ack| ack["epoch"] == epoch) {
                let result = &ack["response"]["results"][0];
                if matches!(
                    result["outcome"].as_str(),
                    Some("created" | "updated" | "replaced")
                ) {
                    return Ok(stamp(epoch));
                }
                return Err(error(format!(
                    "owner could not raise scope to epoch {epoch}: {ack}"
                )));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(error(format!(
                    "owner did not acknowledge scope epoch {epoch}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub(super) async fn arrange_folder(
        &self,
        session: &str,
        scenario: FollowsFolderScenario,
    ) -> Result<Option<String>, HarnessError> {
        use FollowsFolderScenario::*;
        let root = self.folder_root(session)?;
        let path = root.join(match scenario {
            Initial => "project",
            Moved => "moved-project",
            Missing | MissingBeforeQueuedStart => "missing-project",
            File => "file-in-place-of-project",
            _ => return Ok(None),
        });
        match scenario {
            Initial | Moved => private_dir(&path)?,
            File => std::fs::write(&path, b"not a directory").map_err(error)?,
            _ => {}
        }
        match scenario {
            Initial => {}
            MissingBeforeQueuedStart => {
                self.folders
                    .lock()
                    .unwrap()
                    .queued_missing
                    .insert(session.to_owned(), path.clone());
            }
            _ => {
                let rebind = self.folder_route(session)?;
                rebind.detach().await?;
                let stamp = self.publish_folder(&root, "head", Some(&path)).await?;
                rebind
                    .advance_scope(self.bound_root(&root, session, &stamp).await?)
                    .await?;
            }
        }
        Ok(Some(path.to_string_lossy().into_owned()))
    }

    fn folder_route(&self, session: &str) -> Result<route::Rebind, HarnessError> {
        self.folders
            .lock()
            .unwrap()
            .routes
            .get(session)
            .cloned()
            .ok_or_else(|| error("no open owner route for the folder fixture"))
    }

    pub(super) async fn folder_epoch(
        &self,
        session: &str,
        previous: Option<&RouteStamp>,
        describe_available: bool,
    ) -> Result<Option<(RouteStamp, String)>, HarnessError> {
        if !describe_available
            || previous.is_some()
            || self
                .current_case
                .lock()
                .unwrap()
                .starts_with("follows_folder_head_barrier_")
        {
            // The daemon both answers describe and drains routes at superseded epochs.
            return Ok(None);
        }
        let root = self.folder_root(session)?;
        let path = root.join("project");
        let stamp = self.publish_folder(&root, "ephemeral", Some(&path)).await?;
        Ok(Some((stamp, path.to_string_lossy().into_owned())))
    }

    pub(super) async fn empty_folder(
        &self,
        session: &str,
        state: FollowsFolderEmptyScope,
    ) -> Result<Option<RouteStamp>, HarnessError> {
        if state != FollowsFolderEmptyScope::PreviouslyLocal {
            // These hosts require a folder for first admission; the fixture also cannot
            // supply an existing chat whose earlier local folder is unknown.
            return Ok(None);
        }
        let root = self.folder_root(session)?;
        self.publish_folder(&root, "ephemeral", None)
            .await
            .map(Some)
    }

    pub(super) fn hold_queued_folder_start(&self, session: &str) -> Result<(), HarnessError> {
        if self
            .folders
            .lock()
            .unwrap()
            .queued_missing
            .contains_key(session)
        {
            // The first run must already be in the model hold before we park dequeues.
            native::hold_retention_queue(&self.folder_root(session)?, session, true)?;
        }
        Ok(())
    }

    pub(super) async fn finish_queued_folder_fixture(
        &self,
        session: &str,
    ) -> Result<(), HarnessError> {
        let path = self.folders.lock().unwrap().queued_missing.remove(session);
        let Some(path) = path else {
            return Ok(());
        };
        let root = self.folder_root(session)?;
        let state = async {
            // The runner's private idle-queue hold keeps selection parked after the first run ends.
            wait_for_runs(&root, session, 1).await?;
            let rebind = self.folder_route(session)?;
            rebind.detach().await?;
            let stamp = self.publish_folder(&root, "head", Some(&path)).await?;
            Ok::<_, HarnessError>((rebind, stamp))
        }
        .await;
        native::hold_retention_queue(&root, session, false)?;
        let (rebind, stamp) = state?;
        // Let dequeue discover the epoch itself, before any new route supplies its stamp.
        wait_for_runs(&root, session, 2).await?;
        rebind
            .advance_scope(self.bound_root(&root, session, &stamp).await?)
            .await
    }

    pub(super) async fn observe_folder(&self, session: &str) -> Result<String, HarnessError> {
        let root = self.folder_root(session)?;
        match self.host {
            Host::OpenCode2 => {
                native::execution_workdir(&root, session, &self.native_read_grants).await
            }
            Host::ClaudeCode => super::claude_code::execution_workdir(&root, session),
            Host::Pi => super::super::pi::execution_workdir(&root, session),
        }
    }
}

async fn wait_for_runs(root: &Path, session: &str, count: usize) -> Result<(), HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let snapshot = native::recovery_snapshot(root, session)?;
        let runs = snapshot["runs"]
            .as_array()
            .ok_or_else(|| error("no private run rows"))?;
        let records = runs
            .iter()
            .map(|record| {
                serde_json::from_str::<Value>(record.as_str().unwrap_or_default()).map_err(error)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if records.len() >= count
            && records.iter().all(|run| {
                matches!(
                    run["state"].as_str(),
                    Some("completed" | "error" | "cancelled")
                )
            })
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error(format!(
                "expected {count} settled run rows: {records:?}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
