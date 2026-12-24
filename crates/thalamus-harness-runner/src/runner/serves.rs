use super::provider_names::{Gateways, ANTHROPIC_PLATFORM, OPENAI_PLATFORM};
use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, ListedCredential, ScopedCredentialListing,
};
use cortexkit_role_llm_runner::{
    capabilities::SERVES,
    serves::{Serves, ServesEntry, ServesModels},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

pub const MAX_PROVIDERS: usize = 1_024;
pub const MAX_MODEL_IDS: usize = 4_096;
const CATALOG_REFRESH: Duration = Duration::from_secs(15 * 60);
// Retry transient read failures sooner so a new server isn't left unlisted for a full refresh period.
const CATALOG_READ_RETRY: Duration = Duration::from_secs(30);
// A settled plugin can still be registering its models. Don't let one provider
// without a usable model indefinitely hide the models the others can serve.
const PROVIDER_WAIT: Duration = Duration::from_secs(60);

type Harnesses = BTreeMap<String, Vec<ServesEntry>>;

pub fn all_models(provider: impl Into<String>) -> ServesEntry {
    ServesEntry::new(provider, ServesModels::All)
}

pub fn explicit_models(provider: String, models: BTreeSet<String>) -> ServesEntry {
    ServesEntry::new(provider, ServesModels::List(models.into_iter().collect()))
}

pub fn generation(harnesses: &Harnesses) -> String {
    let mut canonical = serde_json::to_value(harnesses).expect("harness lists are JSON encodable");
    // A serializer's struct field order is not the canonical JSON key order.
    canonical.sort_all_objects();
    format!("{:x}", Sha256::digest(canonical.to_string()))
}

/// Published harness lists, and the company gateways, which come from the same listing of the
/// vault as Claude Code's list. The host readers never hold the lock while doing I/O.
pub struct State(pub Mutex<Serves>, pub Gateways);

impl State {
    pub fn new(configured: impl Fn(&str) -> bool) -> Self {
        let mut harnesses = BTreeMap::new();
        for harness in [
            crate::runner::host::OPENCODE2,
            crate::runner::host::CLAUDE_CODE,
            crate::runner::host::PI,
        ] {
            if !configured(harness) {
                harnesses.insert(harness.to_owned(), vec![]);
            }
        }
        // An omitted harness lets routing keep a previous process's list until this one
        // knows its own.
        let serves = Serves::new(generation(&harnesses)).with_harnesses(harnesses);
        Self(Mutex::new(serves), Gateways::default())
    }

    pub fn describe(&self, params: &Value, description: &mut Value) {
        if params.get(SERVES).and_then(Value::as_bool) == Some(true) {
            let snapshot = self.0.lock().unwrap_or_else(|p| p.into_inner());
            description[SERVES] =
                serde_json::to_value(&*snapshot).expect("serves is JSON encodable");
        }
    }

    pub fn replace(&self, harness: &str, list: Option<Vec<ServesEntry>>) {
        let mut snapshot = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let harnesses = snapshot
            .harnesses
            .as_mut()
            .expect("runner has named harnesses");
        let providers = list.as_ref().map(Vec::len);
        if let Some(list) = list {
            harnesses.insert(harness.to_owned(), list);
        } else {
            harnesses.remove(harness);
        }
        let next = generation(harnesses);
        // Operators and placement scripts wait on this line to know a harness is
        // listed after a restart; it is written only when the served lists change.
        if next != snapshot.generation {
            tracing::info!(
                harness,
                listed = providers.is_some(),
                providers = providers.unwrap_or(0),
                generation = %next,
                "serves list changed"
            );
        }
        snapshot.generation = next;
    }

    /// Keep OpenCode 2's list up to date from the server attached now. While there is none,
    /// `absent` tells whether none can start because the program isn't installed: the list is
    /// empty then, and otherwise left out until a server answers.
    pub fn watch_catalog_with<T, F>(
        self: &Arc<Self>,
        mut attachments: watch::Receiver<Option<Arc<T>>>,
        absent: impl Fn() -> bool + Send + 'static,
        mut catalog: impl FnMut(Arc<T>) -> F + Send + 'static,
    ) -> RefreshTask
    where
        T: Send + Sync + 'static,
        F: Future<Output = Result<Vec<ServesEntry>, String>> + Send,
    {
        let state = self.clone();
        RefreshTask(tokio::spawn(async move {
            let mut refresh = interval(CATALOG_REFRESH);
            loop {
                let client = attachments.borrow_and_update().clone();
                let none = (client.is_none() && absent()).then(Vec::new);
                state.replace(crate::runner::host::OPENCODE2, none);
                refresh.reset_immediately();
                if let Some(client) = client {
                    loop {
                        let read = async {
                            refresh.tick().await;
                            catalog(client.clone()).await
                        };
                        let answer = tokio::select! {
                            biased;
                            change = attachments.changed() => {
                                if change.is_err() { return; }
                                break;
                            }
                            answer = read => answer,
                        };
                        // Hold the attachment borrow through publication, so a completed
                        // read cannot replace the list for a newly attached server.
                        let attached = attachments.borrow();
                        if !attached
                            .as_ref()
                            .is_some_and(|now| Arc::ptr_eq(now, &client))
                        {
                            continue;
                        }
                        match answer {
                            Ok(list) => {
                                state.replace(crate::runner::host::OPENCODE2, Some(list));
                                refresh.reset();
                            }
                            Err(error) => {
                                tracing::warn!(%error, "could not refresh OpenCode 2's provider catalog");
                                refresh.reset_after(CATALOG_READ_RETRY);
                            }
                        }
                    }
                } else if attachments.changed().await.is_err() {
                    return;
                }
            }
        }))
    }

    /// Keep Claude Code's list up to date. `excluded` answers the models its program can't
    /// serve, or `None` while no program can run; the list is empty then, so routing never
    /// picks a harness that isn't installed. `program` wakes when that may have changed.
    ///
    /// `listed` gets the rows of every listing the vault answered, also while no program can
    /// run: only then does it matter whether a sign-in waits for one. A listing that failed
    /// says nothing about the sign-ins and isn't reported.
    pub fn watch_vault<T, F, Fut>(
        self: &Arc<Self>,
        resolver: Arc<dyn CredentialResolver>,
        mut program: watch::Receiver<T>,
        excluded: F,
        listed: impl Fn(&[ListedCredential]) + Send + 'static,
    ) -> RefreshTask
    where
        T: Send + Sync + 'static,
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Option<Vec<String>>> + Send,
    {
        let state = self.clone();
        RefreshTask(tokio::spawn(async move {
            let harness = crate::runner::host::CLAUDE_CODE;
            let mut refresh = interval(Duration::from_secs(5 * 60));
            let mut absent = false;
            loop {
                tokio::select! {
                    _ = refresh.tick() => {}
                    () = woken(&mut program) => {}
                }
                program.borrow_and_update();
                let Some(excluded) = excluded().await else {
                    state.replace(harness, Some(vec![]));
                    absent = true;
                    tokio::select! {
                        answer = list(resolver.as_ref()) => {
                            if let Ok(Ok(listing)) = answer {
                                listed(&listing.credentials);
                            }
                        }
                        () = woken(&mut program) => refresh.reset_immediately(),
                    }
                    continue;
                };
                // What Claude Code serves with no gateway account doesn't depend on the
                // vault, which can take seconds to answer or not answer at all.
                if std::mem::take(&mut absent) {
                    if let Some(list) = claude_code_list(vec![]) {
                        state.replace(harness, Some(excepting(list, &excluded)));
                    }
                }
                tokio::select! {
                    answer = list(resolver.as_ref()) => {
                        if let Ok(Ok(listing)) = &answer {
                            listed(&listing.credentials);
                        }
                        state.publish_vault(answer, &excluded);
                    }
                    // The answer would describe a program that may be gone.
                    () = woken(&mut program) => refresh.reset_immediately(),
                }
            }
        }))
    }

    fn publish_vault(&self, answer: Listing, excluded: &[String]) {
        match answer {
            Ok(Ok(listing)) => {
                self.1.replace(gateways(&listing.credentials));
                if let Some(list) = claude_code_list(listing.credentials) {
                    self.replace(
                        crate::runner::host::CLAUDE_CODE,
                        Some(excepting(list, excluded)),
                    );
                } else {
                    tracing::warn!("Claude Code's provider roster exceeds the serves limit");
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "could not refresh Claude Code's provider roster")
            }
            Err(_) => tracing::warn!("refreshing Claude Code's provider roster timed out"),
        }
    }
}

type Listing =
    Result<Result<ScopedCredentialListing, CredentialResolverError>, tokio::time::error::Elapsed>;

async fn list(resolver: &dyn CredentialResolver) -> Listing {
    tokio::time::timeout(Duration::from_secs(5), resolver.list_scoped()).await
}

/// The next change; never, once nothing can change any more.
async fn woken<T>(program: &mut watch::Receiver<T>) {
    if program.changed().await.is_err() {
        std::future::pending().await
    }
}

fn excepting(mut list: Vec<ServesEntry>, excluded: &[String]) -> Vec<ServesEntry> {
    if !excluded.is_empty() {
        for entry in &mut list {
            entry.except = Some(excluded.to_vec());
        }
    }
    list
}

pub struct RefreshTask(tokio::task::JoinHandle<()>);

impl Drop for RefreshTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn interval(period: Duration) -> tokio::time::Interval {
    let mut refresh = tokio::time::interval(period);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refresh
}

const ANTHROPIC: &str = "anthropic";

/// Providers whose every catalog model OpenCode 2 can drive here.
const WHOLE_PROVIDERS: [&str; 15] = [
    OPENAI_PLATFORM,
    ANTHROPIC_PLATFORM,
    "anthropic",
    "openai",
    "deepseek",
    "cerebras",
    "openrouter",
    "ollama-cloud",
    "fireworks-ai",
    "kimi-code-plan-global",
    "meta",
    "xai",
    "inception",
    "minimax-coding-plan",
    "synthetic",
];

/// Whether `provider` can have any model served here. The catalog read needn't wait
/// for an enabled provider whose models are never served, such as `opencode`.
fn may_serve(provider: &str) -> bool {
    WHOLE_PROVIDERS.contains(&provider)
        || matches!(
            provider,
            "google" | super::provider_names::GOOGLE_PLATFORM | "opencode-go"
        )
}

/// Whether catalog model `id` of `provider`, driven by `driver`, is served here.
fn served(provider: &str, id: &str, driver: Option<&str>) -> bool {
    match provider {
        // claustrum-auth 0.6 puts a key only on requests to Fireworks' main address, and the
        // routers that stay in the US have one of their own.
        "fireworks-ai" => {
            let router = id.strip_prefix("accounts/fireworks/routers/");
            !router.is_some_and(|name| name.ends_with("-us") || name.ends_with("-us-spot"))
        }
        provider if WHOLE_PROVIDERS.contains(&provider) => true,
        "google" | super::provider_names::GOOGLE_PLATFORM => {
            super::provider_names::serves_native_model(provider, id)
        }
        // OpenCode's own provider, `opencode`, is left out on purpose: without a key its service
        // answers only requests that carry OpenCode's built-in tools, which no session here
        // has, and refuses every other one with `FreeUsageLimitError`. `opencode-go` goes out
        // with a key and isn't held to that.
        "opencode-go" => driver.is_some_and(|driver| {
            !matches!(
                driver,
                "@opencode/ai/providers/google"
                    | "@opencode/ai/providers/google-vertex"
                    | "@ai-sdk/google"
                    | "@ai-sdk/google-vertex"
            )
        }),
        _ => false,
    }
}

/// The models that the `enabled` providers report, once each of them that may serve any has
/// answered: routing refuses the chats of a provider that a list lacks. Only a provider that
/// is known to be `without_login` isn't waited for, since it may never answer.
pub async fn wait_for_providers<E: std::fmt::Display, F: Future<Output = Result<Vec<Value>, E>>>(
    enabled: &BTreeSet<&str>,
    poll_interval: Duration,
    without_login: impl Fn(&str) -> bool,
    mut read: impl FnMut() -> F,
) -> Result<Vec<ServesEntry>, String> {
    let mut latest = None;
    let mut last_error = None;
    let awaited: BTreeSet<&str> = enabled
        .iter()
        .copied()
        .filter(|provider| may_serve(provider))
        .collect();
    let poll = async {
        loop {
            match read().await {
                Ok(rows) => {
                    let models = opencode_models(enabled, rows);
                    let ready = awaited
                        .iter()
                        .all(|provider| models.contains_key(*provider) || without_login(provider));
                    latest = Some(models);
                    if ready {
                        break;
                    }
                }
                Err(error) => last_error = Some(error.to_string()),
            }
            tokio::time::sleep(poll_interval).await;
        }
    };
    let timed_out = tokio::time::timeout(PROVIDER_WAIT, poll).await.is_err();
    let models =
        latest.ok_or_else(|| last_error.unwrap_or_else(|| "no model catalog read".into()))?;
    if timed_out {
        let missing: Vec<_> = awaited
            .iter()
            .filter(|id| !models.contains_key(**id) && !without_login(id))
            .collect();
        tracing::warn!(
            ?missing,
            "OpenCode 2 enabled providers reported no servable models"
        );
    }
    let list = bounded_list(
        fleet_models(models)
            .into_iter()
            .map(|(provider, models)| explicit_models(provider, models))
            .collect(),
    );
    list.ok_or_else(|| "OpenCode 2's model catalog exceeds the serves limit".into())
}

/// Models listed by the harness's own provider names, merged under their fleet names: a
/// `google` list holds antigravity-auth's models and claustrum-auth's API-key models alike.
fn fleet_models(models: BTreeMap<String, BTreeSet<String>>) -> BTreeMap<String, BTreeSet<String>> {
    let mut fleet = BTreeMap::<String, BTreeSet<String>>::new();
    for (provider, ids) in models {
        fleet
            .entry(super::provider_names::fleet_provider(&provider).to_owned())
            .or_default()
            .extend(ids);
    }
    fleet
}

fn opencode_models(
    enabled: &BTreeSet<&str>,
    rows: Vec<Value>,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut models = BTreeMap::<String, BTreeSet<String>>::new();
    for row in rows {
        let (Some(provider), Some(id)) = (row["providerID"].as_str(), row["id"].as_str()) else {
            continue;
        };
        if id.is_empty() || !enabled.contains(provider) || row["enabled"] == false {
            continue;
        }
        let driver = row["package"]
            .as_str()
            .or_else(|| row["api"]["npm"].as_str());
        if served(provider, id, driver) {
            models.entry(provider.into()).or_default().insert(id.into());
        }
    }
    models
}

/// The active company gateways that serve Anthropic's models, by their own provider names.
fn gateways(credentials: &[ListedCredential]) -> BTreeMap<String, String> {
    let serving = credentials.iter().filter(|row| {
        row.auth_method.as_deref() == Some(crate::routing::GATEWAY_METHOD)
            && row.categories.iter().any(|c| c == "llm-gateway")
            && row.state == "active"
            && row.operations.iter().any(|op| op == "read")
            && row.serves.iter().any(|id| id == ANTHROPIC)
    });
    serving
        .flat_map(|row| &row.provider_ids)
        .filter(|id| !id.is_empty())
        .map(|id| (id.clone(), ANTHROPIC.to_owned()))
        .collect()
}

pub fn claude_code_list(credentials: Vec<ListedCredential>) -> Option<Vec<ServesEntry>> {
    let mut providers = BTreeSet::from([ANTHROPIC.to_owned()]);
    providers.extend(gateways(&credentials).into_keys());
    bounded_list(providers.into_iter().map(all_models).collect())
}

pub fn bounded_list(providers: Vec<ServesEntry>) -> Option<Vec<ServesEntry>> {
    if providers.len() > MAX_PROVIDERS
        || providers.iter().any(|provider| match &provider.models {
            ServesModels::All => false,
            ServesModels::List(models) => models.is_empty() || models.len() > MAX_MODEL_IDS,
        })
    {
        return None;
    }
    Some(providers)
}
