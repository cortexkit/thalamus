use super::key_providers::KeyProviders;
use super::program_refusal::NoProgram;
use super::provider_names::Gateways;
use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, ListedCredential, ScopedCredentialListing,
};
use cortexkit_role_llm_runner::{
    capabilities::SERVES,
    serves::{absent_reasons, Serves, ServesEntry, ServesModels},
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
const CATALOG_REFRESH: Duration = Duration::from_secs(5 * 60);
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

/// Why no program can run for a harness, as `serves.absent` names it. Its list is empty then,
/// and an empty list without a reason says that the program runs and no login fits it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absent {
    NotInstalled,
    /// The settings switch the harness off, or the deployment file does.
    SwitchedOff,
    /// A program is there and can't be used on this computer. The contract's words are an open
    /// set: a reader that doesn't know this one, or the next, takes it as no reason known.
    Broken,
    /// A company's settings on this computer keep CortexKit from running the program.
    NotAllowed,
}

impl Absent {
    fn as_str(self) -> &'static str {
        match self {
            Self::NotInstalled => absent_reasons::NOT_INSTALLED,
            Self::SwitchedOff => absent_reasons::SWITCHED_OFF,
            Self::Broken => "broken",
            Self::NotAllowed => "not_allowed",
        }
    }
}

/// What stands in a harness's place while it has no list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoList {
    /// Not known yet, or not this time. Routing keeps the last list that it had.
    NotReady,
    /// Known to be empty, though a program could run.
    Empty,
    Absent(Absent),
}

impl From<&NoProgram> for NoList {
    fn from(why: &NoProgram) -> Self {
        match why {
            NoProgram::NotInstalled => Self::Absent(Absent::NotInstalled),
            NoProgram::Broken(_) | NoProgram::Outdated(_) => Self::Absent(Absent::Broken),
            NoProgram::NoAnswer(_) => Self::NotReady,
        }
    }
}

type Reasons = BTreeMap<String, String>;

pub fn generation(harnesses: &Harnesses, absent: &Reasons) -> String {
    let mut canonical = serde_json::json!({"harnesses": harnesses, "absent": absent});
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
        let mut absent = Reasons::new();
        for harness in [
            crate::runner::host::OPENCODE2,
            crate::runner::host::CLAUDE_CODE,
            crate::runner::host::PI,
            crate::runner::host::ANTIGRAVITY,
        ] {
            if !configured(harness) {
                harnesses.insert(harness.to_owned(), vec![]);
                absent.insert(harness.to_owned(), Absent::SwitchedOff.as_str().to_owned());
            }
        }
        // An omitted harness lets routing keep a previous process's list until this one
        // knows its own.
        let serves = Serves::new(generation(&harnesses, &absent))
            .with_harnesses(harnesses)
            .with_absent(absent);
        Self(Mutex::new(serves), Gateways::default())
    }

    pub fn describe(&self, params: &Value, description: &mut Value) {
        if params.get(SERVES).and_then(Value::as_bool) == Some(true) {
            let snapshot = self.0.lock().unwrap_or_else(|p| p.into_inner());
            description[SERVES] =
                serde_json::to_value(&*snapshot).expect("serves is JSON encodable");
        }
    }

    /// Whether the list published for `harness` rules `model` out: it names `provider`, and
    /// `model` isn't among that provider's models. No list, or one without the provider, says
    /// nothing: a sign-in plugin can still be starting.
    pub fn lacks(&self, harness: &str, provider: &str, model: &str) -> bool {
        let provider = super::provider_names::fleet_provider(provider);
        let snapshot = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let mut list = snapshot.list_for(Some(harness)).into_iter().flatten();
        let Some(entry) = list.find(|entry| entry.provider == provider) else {
            return false;
        };
        let named = |ids: &[String]| ids.iter().any(|id| id == model);
        entry.except.as_deref().is_some_and(named)
            || matches!(&entry.models, ServesModels::List(ids) if !named(ids))
    }

    pub fn replace(&self, harness: &str, list: Option<Vec<ServesEntry>>) {
        self.publish(harness, list, None);
    }

    /// Say why `harness` has no list, in place of the one it had.
    pub fn withdraw(&self, harness: &str, why: NoList) {
        match why {
            NoList::NotReady => self.publish(harness, None, None),
            NoList::Empty => self.publish(harness, Some(vec![]), None),
            NoList::Absent(why) => self.publish(harness, Some(vec![]), Some(why)),
        }
    }

    fn publish(&self, harness: &str, list: Option<Vec<ServesEntry>>, why: Option<Absent>) {
        let mut serves = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let serves = &mut *serves;
        let harnesses = serves
            .harnesses
            .as_mut()
            .expect("runner has named harnesses");
        // Named with every list, also when it is empty: then a reader knows that a program runs.
        let absent = serves.absent.get_or_insert_default();
        let providers = list.as_ref().map(Vec::len);
        if let Some(list) = list {
            harnesses.insert(harness.to_owned(), list);
        } else {
            harnesses.remove(harness);
        }
        match why {
            Some(why) => absent.insert(harness.to_owned(), why.as_str().to_owned()),
            None => absent.remove(harness),
        };
        let next = generation(harnesses, absent);
        // Operators and placement scripts wait on this line to know a harness is
        // listed after a restart; it is written only when the served lists change.
        if next != serves.generation {
            tracing::info!(
                harness,
                listed = providers.is_some(),
                providers = providers.unwrap_or(0),
                absent = why.map(tracing::field::debug),
                generation = %next,
                "serves list changed"
            );
        }
        serves.generation = next;
    }

    /// Keep OpenCode 2's list up to date from the server attached now. While there is none,
    /// `without` tells what to say in the list's place.
    pub fn watch_catalog_with<T, F>(
        self: &Arc<Self>,
        mut attachments: watch::Receiver<Option<Arc<T>>>,
        without: impl Fn() -> NoList + Send + 'static,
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
                let none = match client {
                    None => without(),
                    Some(_) => NoList::NotReady,
                };
                state.withdraw(crate::runner::host::OPENCODE2, none);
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
    /// serve, or why no program can run, so that routing never picks a harness that isn't
    /// installed. `program` wakes when that may have changed.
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
        Fut: Future<Output = Result<Vec<String>, NoList>> + Send,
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
                let excluded = match excluded().await {
                    Ok(excluded) => excluded,
                    Err(why) => {
                        state.withdraw(harness, why);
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
                    }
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

/// Providers whose own sign-in plugin takes every model that OpenCode 2 lists for them.
const SIGNED_IN: [&str; 2] = [ANTHROPIC, "openai"];

/// Whether `provider` can have any model served here. The catalog read needn't wait
/// for an enabled provider whose models are never served, such as `opencode`.
fn may_serve(keys: &KeyProviders, provider: &str) -> bool {
    SIGNED_IN.contains(&provider) || provider == "google" || keys.has(provider)
}

/// Whether catalog model `id` of `provider`, in `row` of OpenCode's list, is served here.
///
/// OpenCode's own provider, `opencode`, is left out on purpose: without a key its service
/// answers only requests that carry OpenCode's built-in tools, which no session here has, and
/// refuses every other one with `FreeUsageLimitError`.
fn served(keys: &KeyProviders, provider: &str, id: &str, row: &Value) -> bool {
    let driver = row["package"].as_str();
    let driver = driver.or_else(|| row["api"]["npm"].as_str());
    let address = row["settings"]["baseURL"].as_str();
    SIGNED_IN.contains(&provider)
        || (provider == "google" || keys.signs(provider, driver, address))
            && super::provider_names::serves_native_model(provider, id)
}

/// The models that the `enabled` providers report, once each of them that may serve any has
/// answered: routing refuses the chats of a provider that a list lacks. Only a provider that
/// is known to be `without_login` isn't waited for, since it may never answer.
///
/// `keys` are the API-key providers that the sign-in plugin serves.
pub async fn wait_for_providers<E: std::fmt::Display, F: Future<Output = Result<Vec<Value>, E>>>(
    enabled: &BTreeSet<&str>,
    keys: &KeyProviders,
    poll_interval: Duration,
    without_login: impl Fn(&str) -> bool,
    mut read: impl FnMut() -> F,
) -> Result<Vec<ServesEntry>, String> {
    let mut latest = None;
    let mut last_error = None;
    let awaited: BTreeSet<&str> = enabled
        .iter()
        .copied()
        .filter(|provider| may_serve(keys, provider))
        .collect();
    let poll = async {
        loop {
            match read().await {
                Ok(rows) => {
                    let models = opencode_models(enabled, keys, rows);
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
    keys: &KeyProviders,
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
        if served(keys, provider, id, &row) {
            models.entry(provider.into()).or_default().insert(id.into());
        }
    }
    models
}

/// Whether `row` is an active company gateway that serves Anthropic's models.
pub fn is_gateway(row: &ListedCredential) -> bool {
    row.auth_method.as_deref() == Some(crate::routing::GATEWAY_METHOD)
        && row.categories.iter().any(|c| c == "llm-gateway")
        && row.state == "active"
        && row.operations.iter().any(|op| op == "read")
        && row.serves.iter().any(|id| id == ANTHROPIC)
}

/// Whether `provider` signs in with an account or a key of its own, so that no company gateway
/// goes by its name.
pub fn is_vendor(provider: &str) -> bool {
    let provider = super::provider_names::fleet_provider(provider);
    may_serve(&KeyProviders::built_in(), provider)
}

/// The active company gateways that serve Anthropic's models, by their own provider names.
fn gateways(credentials: &[ListedCredential]) -> BTreeMap<String, String> {
    let serving = credentials.iter().filter(|row| is_gateway(row));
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
