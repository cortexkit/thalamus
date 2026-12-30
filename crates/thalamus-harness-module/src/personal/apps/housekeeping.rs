//! Reconcile known chats with the person's stores without reading any message bodies.
use super::{admission, profiles, sql_time, App, Apps, Profile, Scope};
use crate::{
    health::Health,
    runner::person_store::{OpenCodeStore, CHAT_PAGE_SIZE},
    Error,
};
use cortexkit_store::SqliteStore;
use rusqlite::params;
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};
use subc_client_rs::{CallError, CallOptions, CatalogEntry, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

#[cfg(test)]
mod tests;

const DAY: Duration = Duration::from_secs(86_400);
const KEEP_MS: i64 = 30 * 86_400_000;
const CALL_BUDGET: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProviderStatus {
    Absent,
    Unavailable,
    Available,
}

fn provider_status(modules: &[CatalogEntry], complete: bool) -> ProviderStatus {
    let Some(module) = modules
        .iter()
        .find(|module| module.module_id == super::plan::MAGIC_CONTEXT)
    else {
        // A provider can be missing transiently while the daemon restores its catalog.
        return if complete {
            ProviderStatus::Absent
        } else {
            ProviderStatus::Unavailable
        };
    };
    if module.is_running()
        && module.capabilities.as_ref().is_some_and(|caps| {
            caps.provides
                .iter()
                .any(|token| token == crate::personal::SCOPE_CAPABILITY)
        })
    {
        ProviderStatus::Available
    } else {
        ProviderStatus::Unavailable
    }
}

struct Provider<'a> {
    consumer: SubcConsumer,
    scope: &'a Scope,
    harness: &'static str,
}

#[async_trait::async_trait]
trait ChatProvider: Sync {
    async fn known(&self) -> Option<BTreeSet<String>>;
    async fn erase(&self, session: &str) -> bool;
}

impl Provider<'_> {
    async fn call(&self, body: Value) -> Option<Value> {
        let options = CallOptions {
            timeout: CALL_BUDGET,
            scope: Some(self.scope.route_scope().selector()),
            ..Default::default()
        };
        match self
            .consumer
            .call(
                RouteTarget::ToolProvider {
                    module_id: super::plan::MAGIC_CONTEXT.into(),
                },
                bind(self.harness),
                body.to_string().into_bytes(),
                options,
            )
            .await
        {
            Ok(body) => serde_json::from_slice(&body).ok(),
            Err(CallError::Module(error)) => {
                Some(json!({"error": {"code": error.code, "detail": error.detail}}))
            }
            Err(_) => None,
        }
    }
}

#[async_trait::async_trait]
impl ChatProvider for Provider<'_> {
    async fn known(&self) -> Option<BTreeSet<String>> {
        let mut known = BTreeSet::new();
        let mut after = None;
        loop {
            let reply = self
                .call(known_request(self.harness, after.as_deref()))
                .await?;
            after = known_page(&reply, after.as_deref(), &mut known)?;
            if after.is_none() {
                return Some(known);
            }
        }
    }

    async fn erase(&self, session: &str) -> bool {
        for attempt in 0..=5 {
            let Some(answer) = self.call(erase_request(self.harness, session)).await else {
                break;
            };
            let result = &answer["result"];
            if result["erased"] == true
                || (result["erased"] == false && result["reason"] == "absent")
            {
                return true;
            }
            let error = &answer["error"];
            if attempt == 5 || error["code"] != "chat_live" || error["detail"]["retryable"] != true
            {
                break;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        tracing::info!(target: "personal", app = self.harness, "Magic Context could not erase a missing chat; the next sweep will retry");
        false
    }
}

fn bind(harness: &str) -> BindIdentity {
    BindIdentity::new(harness, "own-housekeeping")
}

fn known_request(harness: &str, after: Option<&str>) -> Value {
    let mut body =
        json!({"method":"chat.known", "params":{"harness":harness, "limit":CHAT_PAGE_SIZE}});
    if let Some(after) = after {
        body["params"]["after"] = json!(after);
    }
    body
}

fn erase_request(harness: &str, session: &str) -> Value {
    json!({"method":"chat.erase", "params":{"harness":harness, "session":session}})
}

fn known_page<'a>(
    reply: &'a Value,
    mut previous: Option<&'a str>,
    known: &mut BTreeSet<String>,
) -> Option<Option<String>> {
    let result = &reply["result"];
    let page = result["sessions"].as_array()?;
    if result["schema"] != 1 || page.len() > CHAT_PAGE_SIZE {
        return None;
    }
    for session in page {
        let session = session.as_str()?;
        if previous.is_some_and(|previous| previous >= session) {
            return None;
        }
        known.insert(session.to_owned());
        previous = Some(session);
    }
    match result.get("next")? {
        Value::Null => Some(None),
        Value::String(next) if !page.is_empty() && previous == Some(next) => {
            Some(Some(next.clone()))
        }
        _ => None,
    }
}

fn native<'a>(session: &'a str, store: &str) -> Option<&'a str> {
    let native = session
        .strip_prefix("own-")?
        .strip_prefix(store)?
        .strip_prefix('-')?;
    admission::valid_id(native).then_some(native)
}

fn stores(db: &SqliteStore, app: App) -> Result<Vec<Profile>, Error> {
    Ok(db.with_read(|conn| {
        let mut stmt =
            conn.prepare("SELECT id,path FROM personal_app_store WHERE harness=?1 ORDER BY id")?;
        let rows = stmt.query_map([app.harness()], |row| {
            Ok(Profile {
                app,
                store_id: row.get(0)?,
                store_path: row.get::<_, String>(1)?.into(),
                profile_id: String::new(),
                data_path: None,
                created: false,
            })
        })?;
        rows.collect::<rusqlite::Result<_>>()
    })?)
}

fn local(db: &SqliteStore, profile: &Profile) -> Result<BTreeSet<String>, Error> {
    let prefix = format!("own-{}-", profile.store_id);
    let upper = format!("own-{}.", profile.store_id);
    let mut after = prefix.clone();
    let mut sessions = BTreeSet::new();
    loop {
        let page = db.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT session FROM personal_app_chat WHERE harness=?1 AND temporary=0 AND session>?2 AND session<?3
                 UNION SELECT session FROM personal_app_absent WHERE store_id=?4 AND session>?2 AND reported=0
                 ORDER BY session LIMIT ?5",
            )?;
            let rows = query.query_map(params![profile.app.harness(), after, upper, profile.store_id, CHAT_PAGE_SIZE as i64], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        sessions.extend(
            page.iter()
                .filter(|id| native(id, &profile.store_id).is_some())
                .cloned(),
        );
        if page.len() < CHAT_PAGE_SIZE {
            return Ok(sessions);
        }
        after = page.last().expect("full page").clone();
    }
}

fn missing(
    root: &Path,
    profile: &Profile,
    sessions: &BTreeSet<String>,
) -> Result<BTreeSet<String>, Error> {
    let path = profiles::app_store(root, profile.app, &profile.store_path, false)?;
    if path != profile.store_path {
        return Err("the app's store no longer resolves to its registered path".into());
    }
    let ids = sessions
        .iter()
        .filter_map(|id| native(id, &profile.store_id))
        .collect::<Vec<_>>();
    let lost = match profile.app {
        App::Opencode2 => {
            let store = OpenCodeStore::open(&path)?;
            let mut lost = Vec::new();
            for page in ids.chunks(CHAT_PAGE_SIZE) {
                lost.extend(store.missing_chats(page)?);
            }
            lost
        }
        App::Pi => {
            let present = thalamus_harness_pi::session_file::present_ids(&path)?;
            ids.into_iter()
                .filter(|id| !present.contains(*id))
                .map(str::to_owned)
                .collect()
        }
    };
    Ok(lost
        .into_iter()
        .map(|id| super::session(profile, &id))
        .collect())
}

fn mark(
    db: &SqliteStore,
    profile: &Profile,
    sessions: &BTreeSet<String>,
    missing: &BTreeSet<String>,
    now: i64,
) -> Result<(bool, Vec<String>), Error> {
    let replaced = missing.len() >= 20 && missing.len() > sessions.len() / 2;
    let due = db.with_conn_fenced(|conn| {
        let mut clear = conn.prepare("DELETE FROM personal_app_absent WHERE session=?1 AND reported=0")?;
        for id in sessions.difference(missing) {
            clear.execute([id])?;
        }
        if replaced {
            return Ok(Vec::new());
        }
        let mut add = conn.prepare(
            "INSERT OR IGNORE INTO personal_app_absent(session,harness,store_id,first_missing_ms) VALUES(?1,?2,?3,?4)",
        )?;
        let mut first = conn.prepare("SELECT first_missing_ms,reported FROM personal_app_absent WHERE session=?1")?;
        let mut due = Vec::new();
        for id in missing {
            add.execute(params![id, profile.app.harness(), profile.store_id, now])?;
            let (since, reported): (i64, bool) = first.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
            if !reported && now.saturating_sub(since) >= KEEP_MS {
                due.push(id.clone());
            }
        }
        Ok(due)
    })?;
    Ok((replaced, due))
}

fn reports(db: &SqliteStore, profile: &Profile) -> Result<BTreeSet<String>, Error> {
    Ok(db.with_read(|conn| {
        let mut query = conn.prepare("SELECT session FROM personal_app_absent WHERE store_id=?1 AND reported=1 ORDER BY session")?;
        let rows = query.query_map([&profile.store_id], |row| row.get(0))?;
        rows.collect::<rusqlite::Result<_>>()
    })?)
}

impl Apps {
    pub(super) fn chat_deletion_reported(&self, session: &str) -> Result<bool, Error> {
        Ok(self.db.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM personal_app_absent WHERE session=?1 AND reported=1)",
                [session],
                |row| row.get(0),
            )
        })?)
    }

    pub(super) fn housekeeping_wake(&self, app: App) -> &tokio::sync::Notify {
        match app {
            App::Opencode2 => &self.housekeeping_opencode,
            App::Pi => &self.housekeeping_pi,
        }
    }

    pub(in crate::personal) async fn reconcile(self: Arc<Self>, health: Arc<Health>) {
        // The module's control connection registers the temporary provider scopes. Wait
        // briefly for it at startup, but scan local stores even when it isn't available.
        let _ = tokio::time::timeout(CALL_BUDGET, self.housekeeping_connected.notified()).await;
        tokio::join!(
            self.reconcile_loop(App::Opencode2, &health),
            self.reconcile_loop(App::Pi, &health),
        );
    }

    async fn reconcile_loop(&self, app: App, health: &Health) {
        let mut every_day = tokio::time::interval(DAY);
        every_day.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let reported_only = tokio::select! {
                _ = self.housekeeping_wake(app).notified() => true,
                _ = every_day.tick() => false,
            };
            let replaced = self
                .reconcile_with_provider(app, reported_only, crate::now().0)
                .await;
            if !reported_only {
                health.personal_replaced_stores(app.harness(), replaced);
            }
        }
    }

    async fn reconcile_with_provider(&self, app: App, reported_only: bool, now: u64) -> usize {
        let consumer = tokio::time::timeout(
            CALL_BUDGET,
            SubcConsumer::connect(&self.connection_file, Default::default()),
        )
        .await
        .ok()
        .and_then(Result::ok);
        // The live provider catalog omits stopped modules. Only a complete snapshot can
        // distinguish an uninstalled Magic Context from one that can't answer right now.
        let status = if let Some(consumer) = &consumer {
            tokio::time::timeout(CALL_BUDGET, consumer.catalog_snapshot(None))
                .await
                .ok()
                .and_then(Result::ok)
                .map_or(ProviderStatus::Unavailable, |catalog| {
                    provider_status(&catalog.modules, catalog.catalog_complete == Some(true))
                })
        } else {
            ProviderStatus::Unavailable
        };
        let scope = if status == ProviderStatus::Available {
            self.begin_housekeeping(app).await
        } else {
            None
        };
        let provider = scope
            .as_ref()
            .zip(consumer)
            .map(|(scope, consumer)| Provider {
                consumer,
                scope,
                harness: app.harness(),
            });
        let provider = provider
            .as_ref()
            .map(|provider| provider as &dyn ChatProvider);
        let result = self
            .reconcile_app(
                app,
                provider,
                status == ProviderStatus::Absent,
                reported_only,
                now,
            )
            .await;
        if let Some(scope) = scope {
            let _ = self.end_catalog_scope(&scope).await;
        }
        result.unwrap_or_else(|_| {
            tracing::warn!(target: "personal", app = app.harness(), "the missing-chat sweep could not complete");
            0
        })
    }

    async fn begin_housekeeping(&self, app: App) -> Option<Scope> {
        let mut state = self.state.lock().await;
        let scope = Scope::housekeeping(app.harness(), self.epoch().ok()?);
        state
            .owner
            .apply(std::slice::from_ref(&scope), &[])
            .await
            .ok()?;
        Some(scope)
    }

    async fn reconcile_app(
        &self,
        app: App,
        provider: Option<&dyn ChatProvider>,
        provider_absent: bool,
        reported_only: bool,
        now: u64,
    ) -> Result<usize, Error> {
        let profiles = stores(&self.db, app)?;
        let known = match provider {
            Some(provider) if !reported_only => provider.known().await,
            _ => None,
        };
        let mut unknown = known.as_ref().map_or(0, BTreeSet::len);
        let mut replaced = 0;
        for profile in profiles {
            let reported = reports(&self.db, &profile)?;
            if !reported.is_empty() {
                self.flush_reports(&profile, &reported, provider, provider_absent)
                    .await?;
            }
            if reported_only {
                continue;
            }
            let mut sessions = local(&self.db, &profile)?;
            if let Some(known) = &known {
                let prefix = format!("own-{}-", profile.store_id);
                for id in known
                    .range(prefix.clone()..)
                    .take_while(|id| id.starts_with(&prefix))
                {
                    if native(id, &profile.store_id).is_some() {
                        unknown -= 1;
                        sessions.insert(id.clone());
                    }
                }
            }
            sessions.retain(|id| !reported.contains(id));
            let mut never_opened = Vec::new();
            for id in &sessions {
                let reference = crate::runner::route_session_ref(app.harness(), id);
                if self
                    .runner
                    .personal_chat_listed_unopened(&reference)
                    .map_err(|error| error.message)?
                {
                    // A provider can know about the offline migration before the app opens its chat.
                    never_opened.push(id.clone());
                }
            }
            for id in never_opened {
                sessions.remove(&id);
            }
            if sessions.is_empty() {
                continue;
            }
            let root = self.root.clone();
            let scan_profile = profile.clone();
            let scanned = tokio::task::spawn_blocking(move || {
                let absent = missing(&root, &scan_profile, &sessions)?;
                Ok::<_, Error>((sessions, absent))
            })
            .await?;
            let Ok((sessions, absent)) = scanned else {
                continue;
            };
            let (store_replaced, due) =
                mark(&self.db, &profile, &sessions, &absent, sql_time(now))?;
            replaced += usize::from(store_replaced);
            if due.is_empty() {
                continue;
            }
            // Recheck overdue chats after writing the marks: a restoration can race the scan.
            let scan_profile = profile.clone();
            let root = self.root.clone();
            let due: BTreeSet<_> = due.into_iter().collect();
            let confirmed = tokio::task::spawn_blocking(move || {
                let absent = missing(&root, &scan_profile, &due)?;
                Ok::<_, Error>((due, absent))
            })
            .await?;
            let Ok((due, absent)) = confirmed else {
                continue;
            };
            for id in due.difference(&absent) {
                self.db.with_conn_fenced(|conn| {
                    conn.execute("DELETE FROM personal_app_absent WHERE session=?1", [id])
                })?;
            }
            for id in absent {
                let native =
                    native(&id, &profile.store_id).expect("scan only returns this store's ids");
                {
                    let mut state = self.state.lock().await;
                    if state.routes.get(&id).is_some_and(|routes| {
                        routes
                            .iter()
                            .filter_map(std::sync::Weak::upgrade)
                            .any(|route| route.live())
                    }) {
                        continue;
                    }
                    // A plugin can report the same deletion while the daily scan runs.
                    // Leave a newly reported chat for the plugin-report sweep instead.
                    let reported = self.chat_deletion_reported(&id)?;
                    if reported
                        || self
                            .erase(&mut state, &profile, native, &id, false)
                            .await
                            .is_err()
                    {
                        continue;
                    }
                }
                let done = match (&known, provider) {
                    (Some(known), Some(provider)) if known.contains(&id) => {
                        provider.erase(&id).await
                    }
                    (Some(_), _) => true,
                    (None, _) => provider_absent,
                };
                if done {
                    self.db.with_conn_fenced(|conn| {
                        conn.execute(
                            "DELETE FROM personal_app_absent WHERE session=?1 AND reported=0",
                            [&id],
                        )
                    })?;
                }
            }
        }
        tracing::info!(target: "personal", app = app.harness(), unmapped = unknown, replaced, "checked for missing chats in the app's stores");
        Ok(replaced)
    }

    async fn flush_reports(
        &self,
        profile: &Profile,
        reports: &BTreeSet<String>,
        provider: Option<&dyn ChatProvider>,
        provider_absent: bool,
    ) -> Result<(), Error> {
        if provider_absent {
            // The chat was erased locally when it was reported, and no provider can hold it.
            self.db.with_conn_fenced(|conn| {
                let mut clear = conn
                    .prepare("DELETE FROM personal_app_absent WHERE session=?1 AND reported=1")?;
                for id in reports {
                    clear.execute([id])?;
                }
                Ok(())
            })?;
            return Ok(());
        }
        let (root, scan_profile, candidates) =
            (self.root.clone(), profile.clone(), reports.clone());
        let checked =
            tokio::task::spawn_blocking(move || missing(&root, &scan_profile, &candidates)).await?;
        let Ok(absent) = checked else { return Ok(()) };
        for id in reports {
            let done = if !absent.contains(id) {
                true
            } else if let Some(provider) = provider {
                provider.erase(id).await
            } else {
                false
            };
            if done {
                self.db.with_conn_fenced(|conn| {
                    conn.execute(
                        "DELETE FROM personal_app_absent WHERE session=?1 AND reported=1",
                        [id],
                    )
                })?;
            }
        }
        Ok(())
    }
}
