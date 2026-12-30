//! Catalog changes can ride a run's existing reconcile point, not a tool dispatch.

use cortexkit_role_tool_provider::catalog::{
    composition_digest, CatalogRequest, CatalogTool, ToolVersion,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::native_tools::{fetch_plan_catalog, probe_plan_catalog};

use super::session_change::{due_in_place, PendingPlan, HOST_TOOLS};
use super::{Refusal, Runner, SessionRecord, Shared};

// Each probe opens and closes its own provider route, because catalog reads are scoped to
// the session. Once an hour keeps that to a few route opens per provider per session a
// day. A tool's new compatible minor version isn't urgent: every `session.refresh` from
// the session's owner reads its providers' catalogs in full and takes such a version
// anyway.
pub(super) const PROBE_INTERVAL_MS: u64 = 60 * 60 * 1000;

#[derive(Clone, Debug)]
pub struct Catalog {
    pub provider: String,
    pub request: CatalogRequest,
    pub digest: String,
}

/// The definitions offered by the install handshake, not yet in effect. Keep them
/// across module restart so a host can confirm the same offer after reconnecting.
#[derive(Serialize, Deserialize)]
pub(crate) struct Candidate {
    key: Key,
    pub tools: Value,
    pub tools_digest: String,
    digests: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Key {
    incarnation: String,
    applied_generation: u64,
    generation: u64,
    owner_install: bool,
    frozen_digest: String,
}

impl Key {
    fn of(session: &SessionRecord, pending: Option<&PendingPlan>) -> Self {
        let applied_generation = session.baseline.applied_generation;
        Self {
            incarnation: session.incarnation(),
            applied_generation,
            generation: pending.map_or(applied_generation, |p| p.generation),
            owner_install: pending.is_some(),
            frozen_digest: composition_digest(
                session.frozen.get(HOST_TOOLS).unwrap_or(&Value::Null),
            )
            .expect("frozen tool definitions are JSON"),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Evaluation {
    key: Key,
    started_at_ms: u64,
    candidate: Option<Candidate>,
    without_install: Vec<(String, String)>,
}

impl Candidate {
    pub(super) fn matches(&self, session: &SessionRecord, pending: Option<&PendingPlan>) -> bool {
        self.key == Key::of(session, pending)
    }

    pub(super) fn merge(&self, pending: &mut PendingPlan) {
        pending.tool_definitions = Some(Shared::new(self.tools.clone()));
        pending.tools_digest = Some(self.tools_digest.clone());
        pending.tools_changed = true;
    }

    pub(super) fn commit(&self, tx: &super::store::Tx<'_>) -> rusqlite::Result<()> {
        for (provider, digest) in &self.digests {
            tx.put_tool_catalog_digest(self.key.generation, provider, digest)?;
        }
        tx.clear_tool_catalog_candidate()
    }
}

fn version(definition: &Value) -> Option<ToolVersion> {
    definition["version"].as_str()?.parse().ok()
}

fn compatible(current: Option<ToolVersion>, fresh: Option<ToolVersion>) -> bool {
    current
        .zip(fresh)
        .is_some_and(|(current, fresh)| fresh.major == current.major && fresh > current)
}

/// On a refresh of the effective plan, compare versions only when both definitions
/// are versioned and the provider is not named in `refetch`. Otherwise take the
/// fresh definition, including when it repairs an unversioned tool's schema.
pub(super) fn retain_incompatible(
    session: &SessionRecord,
    refetch: &[String],
    admitted: &mut super::plan::Admitted,
) -> Result<(), Refusal> {
    let Some(installed) = session.frozen.get(HOST_TOOLS).and_then(Value::as_array) else {
        return Ok(());
    };
    let installed_routes = crate::native_tools::tool_routes::frozen(&session.frozen)
        .map_err(|error| Refusal::transient(&error.to_string()))?;
    let mut retained = false;
    for (provider, names) in &admitted.tools {
        if refetch.contains(provider) {
            continue;
        }
        for name in names {
            let Some(current) = installed.iter().find(|tool| tool["name"] == *name) else {
                continue;
            };
            let Some(fresh) = admitted
                .tool_definitions
                .iter_mut()
                .find(|tool| tool["name"] == *name)
            else {
                continue;
            };
            let current_version = version(current);
            let fresh_version = version(fresh);
            if current == fresh
                || current_version.is_none()
                || fresh_version.is_none()
                || compatible(current_version, fresh_version)
            {
                continue;
            }
            if let Some(slots) = admitted.reference_slots.get_mut(name) {
                *slots = match current.get("reference_slots") {
                    Some(slots) => serde_json::from_value(slots.clone())
                        .map_err(|error| Refusal::transient(&error.to_string()))?,
                    None => Vec::new(),
                };
            }
            *fresh = current.clone();
            match installed_routes.get(name) {
                Some(route) => {
                    admitted.routes.insert(name.clone(), route.clone());
                }
                None => {
                    admitted.routes.remove(name);
                }
            }
            retained = true;
        }
    }
    if retained {
        admitted.tools_digest =
            composition_digest(&Value::Array(admitted.tool_definitions.clone()))
                .map_err(|error| Refusal::transient(&error.to_string()))?;
    }
    Ok(())
}

fn replace_compatible(
    definitions: &mut [Value],
    provider_names: &[String],
    fresh: &[CatalogTool],
    routes: &crate::native_tools::tool_routes::OfferedRoutes,
) -> bool {
    let mut changed = false;
    for definition in definitions {
        let Some(name) = definition["name"].as_str() else {
            continue;
        };
        if !provider_names.iter().any(|item| item == name) {
            continue;
        }
        let Some(tool) = fresh.iter().find(|tool| tool.name == name) else {
            continue;
        };
        if compatible(version(definition), tool.version) {
            let mut replacement = serde_json::to_value(tool).expect("a catalog tool is JSON");
            replacement
                .as_object_mut()
                .expect("a catalog tool is an object")
                .remove("remote");
            if let Some(frozen) = routes.get(name) {
                // Route eligibility belongs to the admitted plan. Catalog discovery
                // cannot turn routing off or install a schema that uses its argument.
                if !frozen.routes.offered(tool)
                    || frozen.routes.check_schema(&tool.input_schema, 0).is_err()
                {
                    continue;
                }
                replacement["input_schema"] = frozen.routes.offer(&tool.input_schema);
            }
            *definition = replacement;
            changed = true;
        }
    }
    changed
}

impl Runner {
    pub(super) fn discovers_tools(&self, session: &SessionRecord) -> bool {
        self.discovers_tools_on(&session.harness)
    }

    /// Queue a background read for a future fold. No caller waits for this task, and no
    /// session guard is passed to it.
    pub(super) fn queue_tool_discovery(&self, reference: &str) {
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let reference = reference.to_owned();
        runtime.spawn(async move {
            if let Err(error) = runner.warm_catalogs(&reference, runner.now()).await {
                tracing::warn!(target: "runner", session = reference, code = %error.code,
                    "could not prepare tool catalogs for a later reconcile point");
            }
        });
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn warm_tool_catalogs_for_test(&self, reference: &str, now: u64) {
        self.warm_catalogs(reference, now).await.unwrap();
    }

    /// Move the session's last catalog probes a probe interval into the past, so a test
    /// can probe right after an admission, which counts as the last probe.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn age_catalog_probes_for_test(&self, reference: &str) {
        self.store
            .write(reference, |tx| tx.age_catalog_probes(PROBE_INTERVAL_MS))
            .unwrap();
    }

    /// Let real-host tests await a fresh read even if the previous run already probed.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn warm_tool_catalogs_after_probe_interval_for_test(&self, reference: &str) {
        self.warm_tool_catalogs_for_test(reference, self.now() + PROBE_INTERVAL_MS)
            .await;
    }

    async fn warm_catalogs(&self, reference: &str, now: u64) -> Result<(), Refusal> {
        let Some(session) = self.session(reference)? else {
            return Ok(());
        };
        if !self.discovers_tools(&session)
            || session.expired_at.is_some()
            || session.ended_reason.is_some()
        {
            return Ok(());
        }
        let (Some(provider), Some(scope)) = (self.plan_provider(), session.launch.scope.as_ref())
        else {
            return Ok(());
        };
        // A fold applies the pending surface if there is one. Read its exact request, not
        // the currently applied plan's variant, even while the pending plan waits to apply.
        let pending = next_fold_plan(&session);
        let key = Key::of(&session, pending);
        let mut catalogs = self
            .store
            .snapshot(reference, |tx| tx.due_tool_catalogs(key.generation, now))?;
        // The refresh already fetched the catalogs it named. Keep those definitions
        // until the pending change is installed or superseded.
        if let Some(refetched) = pending.and_then(|pending| {
            session
                .change
                .refreshes
                .iter()
                .find(|refresh| refresh.generation == pending.generation)
                .and_then(|refresh| refresh.refetch.as_deref())
        }) {
            catalogs.retain(|catalog| !refetched.contains(&catalog.provider));
        }
        if catalogs.is_empty() {
            return Ok(());
        }
        self.store.write(reference, |tx| {
            let reserved = catalogs
                .drain(..)
                .filter_map(|catalog| {
                    tx.reserve_catalog_probe(&catalog.provider, now)
                        .map(|yes| yes.then_some(catalog))
                        .transpose()
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;
            catalogs = reserved;
            Ok(())
        })?;
        if catalogs.is_empty() {
            return Ok(());
        }
        let evaluation = Self::evaluate_catalogs(
            reference, &session, pending, catalogs, &provider, scope, key, now,
        )
        .await?;

        let _guard = self.lock(reference).await;
        let Some(current) = self.session(reference)? else {
            return Ok(());
        };
        if current.expired_at.is_some()
            || current.ended_reason.is_some()
            || evaluation.key != Key::of(&current, next_fold_plan(&current))
        {
            return Ok(());
        }
        self.store.write(reference, |tx| {
            if tx
                .ready_catalog_evaluation()?
                .is_none_or(|ready| ready.started_at_ms <= now)
            {
                tx.put_catalog_evaluation(&evaluation)?;
            }
            Ok(())
        })?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_catalogs(
        reference: &str,
        session: &SessionRecord,
        pending: Option<&PendingPlan>,
        catalogs: Vec<Catalog>,
        provider: &std::sync::Arc<dyn crate::native_tools::Provider>,
        scope: &crate::management::SessionScope,
        key: Key,
        now: u64,
    ) -> Result<Evaluation, Refusal> {
        let tools = if session.launch.no_tools {
            None
        } else {
            pending
                .and_then(|p| p.tool_definitions.as_deref())
                .or_else(|| session.frozen.get(HOST_TOOLS))
        };
        let mut definitions = tools.and_then(Value::as_array).cloned().unwrap_or_default();
        let applied_routes = crate::native_tools::tool_routes::frozen(&session.frozen)
            .map_err(|error| Refusal::transient(&error.to_string()))?;
        let routes = pending.map_or(&applied_routes, |pending| &pending.routes);
        let mut without_install = Vec::new();
        let mut with_install = Vec::new();
        let deadline = tokio::time::Instant::now() + super::plan::ADMISSION_DEADLINE;
        let bind = &session.session_bind();
        let answers = futures_util::future::join_all(catalogs.into_iter().map(|catalog| {
            async move {
                let id = &catalog.provider;
                let bind = bind.for_provider(id);
                let evaluated = async {
                    let probe = probe_plan_catalog(provider, id, bind, scope, catalog.request.clone()).await?;
                    if probe == catalog.digest {
                        return Ok(None);
                    }
                    fetch_plan_catalog(provider, id, bind, scope, catalog.request.clone())
                        .await
                        .map(|answer| Some(answer.catalog))
                };
                let answer = match tokio::time::timeout_at(deadline, evaluated).await {
                    Ok(Ok(answer)) => answer,
                    failure => {
                        tracing::warn!(target: "runner", session = reference, provider = id, ?failure,
                            "tool catalog discovery failed; its baseline was not advanced");
                        None
                    }
                };
                (catalog.provider, answer)
            }
        })).await;
        for (module, answer) in answers {
            let Some(answer) = answer else { continue };
            let names = match pending {
                Some(pending) => pending
                    .tools
                    .iter()
                    .find(|(id, _)| id == &module)
                    .map(|(_, names)| names),
                None => session
                    .registrations
                    .iter()
                    .find(|reg| reg.module_id == module)
                    .map(|reg| &reg.names),
            };
            if names.is_some_and(|names| {
                replace_compatible(&mut definitions, names, &answer.tools, routes)
            }) {
                with_install.push((module, answer.catalog_digest));
            } else {
                without_install.push((module, answer.catalog_digest));
            }
        }
        let candidate = if with_install.is_empty() {
            None
        } else {
            let tools = Value::Array(definitions);
            let tools_digest = composition_digest(&tools)
                .map_err(|error| Refusal::transient(&error.to_string()))?;
            Some(Candidate {
                key: key.clone(),
                tools,
                tools_digest,
                digests: with_install,
            })
        };
        Ok(Evaluation {
            key,
            started_at_ms: now,
            candidate,
            without_install,
        })
    }

    /// Consume only local, completed work. A miss leaves this run on its ordinary surface.
    pub(super) fn take_ready_catalogs(
        &self,
        reference: &str,
        session: &SessionRecord,
        pending: Option<&PendingPlan>,
    ) -> Result<Option<Candidate>, Refusal> {
        if !self.discovers_tools(session) {
            return Ok(None);
        }
        let Some(evaluation) = self
            .store
            .snapshot(reference, |tx| tx.ready_catalog_evaluation())?
        else {
            return Ok(None);
        };
        let valid = evaluation.key == Key::of(session, pending);
        self.store.write(reference, |tx| {
            tx.clear_catalog_evaluation()?;
            if valid {
                for (provider, digest) in &evaluation.without_install {
                    tx.put_tool_catalog_digest(evaluation.key.generation, provider, digest)?;
                }
                if let Some(candidate) = &evaluation.candidate {
                    tx.stage_tool_catalog_candidate(candidate)?;
                }
            }
            Ok(())
        })?;
        Ok(valid.then_some(evaluation.candidate).flatten())
    }

    pub(super) fn offered_catalog(
        &self,
        reference: &str,
        session: &SessionRecord,
        offered: Option<u64>,
    ) -> Result<Option<Candidate>, Refusal> {
        let Some(generation) = offered else {
            return Ok(None);
        };
        if !self.discovers_tools(session) {
            return Ok(None);
        }
        let candidate = self
            .store
            .snapshot(reference, |tx| tx.tool_catalog_candidate())?;
        let candidate = candidate.filter(|candidate| candidate.key.generation == generation);
        if candidate
            .as_ref()
            .is_some_and(|candidate| !candidate.matches(session, due_in_place(session)))
        {
            // The host already rendered the offer. Do not acknowledge a different
            // surface under the same generation if an owner change overtook it.
            return Err(Refusal::transient(
                "the tool install offer is no longer current",
            ));
        }
        Ok(candidate)
    }
}

fn next_fold_plan(session: &SessionRecord) -> Option<&PendingPlan> {
    session
        .change
        .pending
        .as_ref()
        .filter(|pending| !pending.surfaces().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(name: &str, version: Option<(u64, u64, u64)>) -> CatalogTool {
        let mut tool = CatalogTool::new(name, "a".repeat(64), 1, json!({"type":"object"}));
        tool.version = version.map(|(major, minor, patch)| ToolVersion::new(major, minor, patch));
        tool
    }

    #[test]
    fn reconcile_discovery_replaces_only_same_major_increases() {
        let original = [
            tool("newer", Some((3, 1, 0))),
            tool("patch", Some((3, 1, 0))),
            tool("rollback", Some((3, 1, 0))),
            tool("major", Some((3, 1, 0))),
            tool("gain_version", None),
            tool("lose_version", Some((3, 1, 0))),
            tool("removed", Some((3, 1, 0))),
            tool("another_provider", Some((3, 1, 0))),
        ];
        let names = original
            .iter()
            .take(7)
            .map(|tool| tool.name.clone())
            .collect::<Vec<_>>();
        let json = |entries: &[CatalogTool]| {
            entries
                .iter()
                .map(|tool| serde_json::to_value(tool).unwrap())
                .collect::<Vec<_>>()
        };
        let mut definitions = json(&original);
        let fresh = [
            tool("newer", Some((3, 2, 0))),
            tool("patch", Some((3, 1, 1))),
            tool("rollback", Some((3, 0, 0))),
            tool("major", Some((4, 0, 0))),
            tool("gain_version", Some((3, 1, 0))),
            tool("lose_version", None),
            tool("added", Some((3, 1, 0))),
            tool("another_provider", Some((3, 2, 0))),
        ];
        assert!(replace_compatible(
            &mut definitions,
            &names,
            &fresh,
            &Default::default()
        ));
        assert_eq!(definitions[..2], json(&fresh[..2]));
        assert_eq!(definitions[2..], json(&original[2..]));
        assert!(!replace_compatible(
            &mut definitions,
            &names,
            &fresh,
            &Default::default()
        ));
    }

    #[tokio::test]
    async fn reconcile_discovery_uses_the_confirmed_tool_digest_for_step_causes() {
        use super::super::{
            stand_in::{fixture, owner},
            step_events::causes::digests,
            tests::{send, worker_plan},
        };
        use std::sync::atomic::Ordering;

        let f = fixture();
        f.host.in_place.store(true, Ordering::SeqCst);
        let bash = ("aft".into(), "bash".into());
        f.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(bash.clone(), ToolVersion::new(2, 1, 0));
        let mut request = send("hello", "first");
        request["plan"] = worker_plan();
        let sent = f.call(&owner(), "session.send", request).await.unwrap();
        let reference = owner().session_ref().unwrap();
        let run = sent["run_id"].as_str().unwrap();
        let old = f.runner.session(&reference).unwrap().unwrap();
        let current = f.runner.surface_on_record(&reference).unwrap();
        let old_digest = digests("", &current["tools"]).0;

        f.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(bash.clone(), ToolVersion::new(2, 2, 0));
        f.provider
            .tool_descriptions
            .lock()
            .unwrap()
            .insert(bash, "new tool input guidance".into());
        f.provider
            .catalog_salt
            .lock()
            .unwrap()
            .insert("aft".into(), "-new".into());
        // Admission read the catalogs just now; probe as if one probe interval had passed.
        f.runner.age_catalog_probes_for_test(&reference);
        f.runner
            .warm_tool_catalogs_for_test(&reference, f.runner.now())
            .await;
        use super::super::plan_notes::RunStart;
        assert!(!f
            .runner
            .run_start_reconcile(&reference, Some("provider/one"), None, RunStart::Runner)
            .await
            .unwrap());
        assert!(f
            .runner
            .run_start_reconcile(&reference, Some("provider/two"), None, RunStart::Runner)
            .await
            .unwrap());
        let offer = f
            .runner
            .discover_run_start_surface(&reference)
            .await
            .unwrap()
            .unwrap();
        let new_digest = digests("", &offer["tools"]).0;
        assert_ne!(new_digest, old_digest);
        let generation = offer["generation"].as_u64().unwrap();
        assert_eq!(
            f.runner
                .session(&reference)
                .unwrap()
                .unwrap()
                .change
                .tools_digest,
            old.change.tools_digest
        );

        let applied = f
            .runner
            .confirm_surface(&reference, generation, true, "")
            .await
            .unwrap();
        assert_eq!(new_digest, digests("", &applied["tools"]).0);
        // The stand-in doesn't report the prompt until asked. Record the active run
        // that would have been reported before the host renders its model request.
        let active: super::super::RunRecord = serde_json::from_value(json!({
            "run_id": run, "lineage": old.lineage, "send_id": "first", "state": "active",
            "start_message": "prompt", "started_at": crate::now().0,
        }))
        .unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_run(run, &active)?;
                tx.event(json!({"event":"run_started", "run_id": run}));
                Ok(())
            })
            .unwrap();
        assert_eq!(f.runner.active_run_id(&reference).as_deref(), Some(run));
        let installed = f.runner.surface_on_record(&reference).unwrap();
        f.runner
            .compaction_step(
                &reference,
                "rendered",
                Some(("", &installed["tools"])),
                None,
                None,
            )
            .await
            .unwrap();
        let causes = f
            .runner
            .store
            .step_causes
            .of(&reference, run, &old.lineage, u64::MAX)
            .unwrap();
        assert_eq!(causes.tools_digest.as_deref(), Some(new_digest.as_str()));
    }

    #[tokio::test]
    async fn reconcile_discovery_warms_after_a_run_ends_and_leaves_the_surface_alone() {
        use super::super::{
            stand_in::{fixture, owner},
            tests::{send, worker_plan},
        };
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let f = fixture();
        f.host.in_place.store(true, Ordering::SeqCst);
        let bash = ("aft".into(), "bash".into());
        f.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(bash.clone(), ToolVersion::new(2, 1, 0));
        let mut request = send("hello", "first");
        request["plan"] = worker_plan();
        let sent = f.call(&owner(), "session.send", request).await.unwrap();
        let run_id = sent["run_id"].as_str().unwrap();
        let reference = owner().session_ref().unwrap();
        let surface = f.runner.surface_on_record(&reference).unwrap();
        f.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(bash, ToolVersion::new(2, 2, 0));
        f.provider
            .catalog_salt
            .lock()
            .unwrap()
            .insert("aft".into(), "-new".into());
        // Commit an ending directly so the test depends only on the post-commit hook,
        // not on when the stand-in reports its reply to the observer. The admission read
        // the catalogs just now; a probe interval has gone by since.
        f.runner
            .store
            .write(&reference, |tx| {
                tx.age_catalog_probes(PROBE_INTERVAL_MS)?;
                let mut run = tx.run_state::<super::super::RunRecord>(run_id)?.unwrap();
                run.state = "completed".into();
                run.ended_at = Some(f.runner.now());
                tx.put_run_state(run_id, &run)
            })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let ready = f
                    .runner
                    .store
                    .snapshot(&reference, |tx| tx.ready_catalog_evaluation())
                    .unwrap();
                if let Some(ready) = ready {
                    assert!(ready.candidate.is_some());
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a durable run ending should queue discovery");
        assert_eq!(
            f.runner.run_start_surface(&reference).await.unwrap(),
            surface,
            "warming alone does not change the next ordinary request"
        );
    }

    /// A plan's admission has just read the session's catalogs, so discovery reads them
    /// again only a probe interval later: a run that ends before then queues no read.
    #[tokio::test]
    async fn admission_counts_as_the_catalogs_last_probe() {
        use super::super::{
            stand_in::{fixture, owner},
            tests::{send, worker_plan},
        };

        let f = fixture();
        let mut request = send("hello", "first");
        request["plan"] = worker_plan();
        let before = f.runner.now();
        f.call(&owner(), "session.send", request).await.unwrap();
        let reference = owner().session_ref().unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        let generation = session.baseline.applied_generation;
        let due = |at: u64| {
            f.runner
                .store
                .snapshot(&reference, |tx| tx.due_tool_catalogs(generation, at))
                .unwrap()
                .into_iter()
                .map(|catalog| catalog.provider)
                .collect::<Vec<_>>()
        };
        let after = f.runner.now();
        let saved = f
            .runner
            .store
            .snapshot(&reference, |tx| tx.tool_catalogs(generation))
            .unwrap();
        assert!(!saved.is_empty());
        assert_eq!(due(after), Vec::<String>::new(), "read at admission");
        assert_eq!(due(before + PROBE_INTERVAL_MS - 1), Vec::<String>::new());
        assert_eq!(due(after + PROBE_INTERVAL_MS).len(), saved.len());
    }
}
