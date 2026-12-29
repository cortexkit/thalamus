use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
    time::Duration,
};

use cortexkit_role_llm_runner::serves::ServesEntry;
use serde_json::Value;
use thalamus_holder::{
    attached::Attached,
    client::stop_once,
    process::StderrLog,
    record::{self, PluginEntry},
    LaunchSpec,
};
use tokio::sync::{mpsc, watch};

use super::{
    folder, head_facts, held_rpc, host, host_id, hosted_launch, launch_token, pi_launch_for,
    program_facts, read_records, relay_plugins, spawn_holder_at, stop_held, wait_gone, Halt,
    HostedHeadsConfig, LaunchPurpose, PiRpc, Settings, STOP_BOUND,
};
use crate::{
    harness_programs::NotStarted,
    holder_launch::digest,
    model_facts::Paths,
    module_secrets::Secrets,
    pi_head::{ModelNames, HARNESS},
    pi_hosted::rpc::{ModelRevision, ModelRoster, RpcError},
    private_fs,
    runner::serves::{bounded_list, explicit_models, Absent, NoList, State},
    vault_relay::{logins::Known, share::Plugin, HostVault, HostedRelay},
};

const CHECK_INPUTS: Duration = Duration::from_secs(30);
/// How long a Pi that was started only for its catalog may take, its start, its sign-in
/// packages and its look at the online lists (pi-extension/thalamus/catalog.ts) included. On an overloaded computer that can be most of a minute.
const FRESH_PI: Duration = Duration::from_secs(60);
/// How long a list that no running listed head answers for holds. Then a Pi is started again
/// for it, so that a computer on which no Pi runs learns new models too. Pi itself asks for
/// each provider's online list at most this often.
pub(in crate::pi_hosted) const READ_AGAIN: Duration = Duration::from_secs(4 * 60 * 60);
/// How long the vault may take to say which logins there are before Pi starts for its list.
const READ_LOGINS: Duration = Duration::from_secs(5);
/// The longest pause between two attempts to read a catalog that can't be read.
const LONGEST_RETRY: Duration = Duration::from_secs(8 * 60);
// Listed head IDs use `pi-<name>` and can have their own launch expectations.
const PROBE_ID: &str = "pi.catalog";

struct SelectedHead {
    rpc: Weak<PiRpc>,
    revision: watch::Receiver<ModelRevision>,
    handled_ready: Option<u64>,
}

impl SelectedHead {
    fn new(rpc: &Arc<PiRpc>) -> Self {
        Self {
            rpc: Arc::downgrade(rpc),
            revision: rpc.model_revision(),
            handled_ready: None,
        }
    }

    fn needs_refresh(&mut self) -> bool {
        let revision = *self.revision.borrow_and_update();
        let ready = revision.ready_generation();
        ready.is_some() && self.handled_ready != ready
    }

    fn publish(
        &mut self,
        state: &State,
        result: Result<ModelRoster, RpcError>,
        started: ModelRevision,
        warned: &mut bool,
    ) {
        match result {
            Ok(roster) => {
                let result = entries(roster.rows());
                if roster
                    .while_current(|_| publish_entries(state, result, warned))
                    .is_some()
                {
                    self.handled_ready = Some(roster.generation());
                }
            }
            Err(error) => {
                let revision = self.revision.borrow();
                let ready = revision.ready_generation();
                if ready.is_none() || ready == started.ready_generation() {
                    publish_entries(state, Err(error.to_string()), warned);
                    self.handled_ready = ready;
                }
            }
        }
    }
}

pub(super) async fn watch(
    settings: Arc<Settings>,
    state: Arc<State>,
    mut stop: watch::Receiver<Halt>,
) {
    let mut previous: Option<Inputs> = None;
    let mut selected: Option<SelectedHead> = None;
    let mut warned = false;
    let mut retry = Retry::default();
    let mut set_up = Retry::default();
    let mut learned = settings.host.learned_models();
    // What the chats' Pis had learned when a Pi was last started for the list. That Pi may not
    // offer all of it, and another start wouldn't change that.
    let mut asked_for = ModelNames::new();
    let mut changes = settings.persons.as_ref().map(|pi| pi.changes());
    // A running Pi's sign-in packages see a new login themselves. Without one, the module does,
    // and starts a Pi again for the list. `logins` are those that the last such Pi could use.
    let relay = settings
        .vault_relay
        .as_ref()
        .and_then(HostVault::relay)
        .cloned();
    let mut plugins = Vec::new();
    let mut logins = Known::NotAsked;
    let mut other_logins = false;
    'scan: while *stop.borrow_and_update() == Halt::Run {
        // Keeps the files of a Pi that is started below.
        let mut hold = None;
        if let Some(pi) = &settings.persons {
            let wait = if !pi.needed() {
                // Nothing copies or starts a Pi that is only there.
                let why = match pi.found().await {
                    Err(NotStarted::Missing(why)) => (&why).into(),
                    _ => NoList::NotReady,
                };
                state.withdraw(HARNESS, why);
                Some(CHECK_INPUTS)
            } else {
                let launched = tokio::select! {
                    biased;
                    _ = stop.changed() => return,
                    launched = pi.launch_if_needed(&settings.hosted) => launched,
                };
                // Removed while this waited.
                let Some(launched) = launched else { continue };
                match launched {
                    Ok((_, held)) => {
                        hold = Some(held);
                        None
                    }
                    Err(NotStarted::Missing(why)) => {
                        // No Pi can start, so none of its models can be used.
                        state.withdraw(HARNESS, (&why).into());
                        Some(CHECK_INPUTS)
                    }
                    Err(NotStarted::Unanswered(why)) => {
                        tracing::warn!(target: "pi_hosted", why = why.reason, "the person's Pi can't be set up yet");
                        set_up.after(&Err::<(), _>(()));
                        Some(set_up.pause())
                    }
                }
            };
            // A change that this look made or saw needs no second one.
            if let Some(changes) = &mut changes {
                changes.mark_unchanged();
            }
            if let Some(wait) = wait {
                previous = None;
                selected = None;
                tokio::select! {
                    biased;
                    _ = stop.changed() => return,
                    () = pi_changed(&mut changes) => {}
                    () = tokio::time::sleep(wait) => {}
                }
                continue;
            }
            set_up = Retry::default();
        }
        let (hosted, paths) = hosted_launch(&settings);
        let scan = tokio::task::spawn_blocking({
            let settings = settings.clone();
            let hosted = hosted.clone();
            move || {
                let program = program_facts(&hosted, &settings.home);
                let head = program
                    .as_ref()
                    .ok()
                    .and_then(|program| attached_head(&settings, &hosted, program));
                (program, head)
            }
        });
        let scan = tokio::select! {
            biased;
            _ = stop.changed() => return,
            scan = scan => scan,
        };
        let (program, head) = scan.unwrap_or_else(|error| (Err(error.to_string()), None));
        let inputs = (program, paths.clone());
        // A new attached head can replace a probe result. Losing a head does not by itself
        // invalidate the last inventory or justify starting another Pi with those inputs.
        let new_head = head.as_ref().is_some_and(|rpc| {
            !selected
                .as_ref()
                .is_some_and(|prior| prior.rpc.ptr_eq(&Arc::downgrade(rpc)))
        });
        let changed = previous.as_ref() != Some(&inputs);
        if changed {
            forget_other_pis_list(&state, previous.as_ref(), &inputs);
            warned = false;
            retry = Retry::default();
            plugins = relay_plugins(&hosted);
            settings.host.set_sign_ins(relay.clone(), plugins.clone());
        }
        let mut refresh = changed
            || new_head
            || (warned && head.is_some())
            || retry.is_due()
            || std::mem::take(&mut other_logins);
        if head.is_some() {
            // The head says itself when its list changes.
            retry = Retry::read(settings.catalog_every);
            logins = Known::NotAsked;
        } else {
            let learned = learned.borrow_and_update();
            let unasked = learned.difference(&asked_for);
            refresh |= !settings.host.catalog_has(unasked);
        }
        if new_head || head.is_none() {
            selected = head.as_ref().map(SelectedHead::new);
        }
        drop(head);
        if refresh && selected.is_none() && *stop.borrow() == Halt::Run {
            asked_for.clone_from(&learned.borrow_and_update());
            if let Some(relay) = &relay {
                // Read before the start, so that one added meanwhile counts as another login.
                match tokio::time::timeout(READ_LOGINS, relay.logins(&plugins)).await {
                    Ok(Some(now)) => logins = Known::Are(now),
                    // Too slow this time. Forgetting the logins that led here would count the
                    // vault's next answer as news, and start one Pi after another.
                    _ if matches!(logins, Known::Are(_)) => {}
                    _ => logins = Known::Unanswered,
                }
            }
            let result = match &inputs.0 {
                Err(error) => Err(error.clone()),
                Ok(_) => match settings.compat.launch_catalog().await {
                    Err(why) => Err(why.to_string()),
                    Ok(_) => one_shot(&settings, &hosted, paths.clone(), &mut stop).await,
                },
            };
            if settings.compat.model_paths() != paths {
                continue;
            }
            if *stop.borrow() == Halt::Run {
                retry.after(&result);
                if let Ok(rows) = &result {
                    // Whether the online lists could be reached doesn't show here: without a
                    // network Pi still lists the models it knows.
                    retry = Retry::read(settings.catalog_every);
                    settings.host.note_catalog(rows);
                }
                publish(&state, result, &mut warned);
                if let Some(pi) = &settings.persons {
                    pi.models_listed();
                }
            }
        }
        previous = Some(inputs);
        // No Pi of this list runs any more. Held on, it would keep a removal waiting.
        drop(hold);

        let alone = selected.is_none();
        let tick = tokio::time::sleep(retry.pause().min(CHECK_INPUTS));
        tokio::pin!(tick);
        loop {
            if *stop.borrow() != Halt::Run {
                return;
            }
            if let Some(head) = &mut selected {
                if refresh || head.needs_refresh() {
                    let Some(rpc) = head.rpc.upgrade() else {
                        selected = None;
                        continue;
                    };
                    let started = *head.revision.borrow_and_update();
                    let result = tokio::select! {
                        biased;
                        _ = stop.changed() => return,
                        result = rpc.model_roster() => result,
                    };
                    if *stop.borrow() != Halt::Run {
                        return;
                    }
                    // The model paths can change during the RPC. Do not publish for an
                    // obsolete launch, even if its model inventory is otherwise current.
                    if settings.compat.model_paths() != paths {
                        previous = None;
                        continue 'scan;
                    }
                    refresh = false;
                    if let Ok(roster) = &result {
                        settings.host.note_catalog(roster.rows());
                    }
                    head.publish(&state, result, started, &mut warned);
                    if let Some(pi) = &settings.persons {
                        pi.models_listed();
                    }
                    // A notice can arrive during an RPC or publication. Check once more
                    // before sleeping; the receiver is not replaced on input timer ticks.
                    if head.needs_refresh() {
                        continue;
                    }
                }
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                _ = &mut tick => continue 'scan,
                () = pi_changed(&mut changes) => continue 'scan,
                Ok(()) = learned.changed(), if alone => continue 'scan,
                () = new_logins(relay.as_ref(), &plugins, &mut logins), if alone => {
                    other_logins = true;
                    continue 'scan;
                }
                _ = wait_for_notice(selected.as_mut()) => {}
            }
        }
    }
}

/// What a catalog was read with: Pi's program and sign-in packages, and the model files.
type Inputs = (Result<Value, String>, Option<Paths>);

/// Withdraw the list that was read with `before`, unless it holds for `now` as well until
/// the next one is read. The model files are replaced several times an hour, mostly for facts
/// that change no list, so a change of only these keeps it.
fn forget_other_pis_list(state: &State, before: Option<&Inputs>, now: &Inputs) {
    let trust = |inputs: &Inputs| inputs.1.as_ref().and_then(|paths| paths.trust_id.clone());
    let same = before.is_some_and(|before| before.0 == now.0 && trust(before) == trust(now));
    if now.0.is_err() {
        // No Pi can start, so none of its models can be used.
        state.withdraw(HARNESS, NoList::Absent(Absent::Broken));
    } else if !same {
        // Unknown isn't empty: routing refuses every chat on a harness that lists no model,
        // and keeps the last list of one that is left out for now.
        state.replace(HARNESS, None);
    }
}

/// When a catalog that no running listed head answers for is read again: soon after a read
/// that failed, and later after one that succeeded.
#[derive(Default)]
struct Retry {
    failures: u32,
    at: Option<tokio::time::Instant>,
}

impl Retry {
    fn read(again: Duration) -> Self {
        Self {
            failures: 0,
            at: Some(tokio::time::Instant::now() + again),
        }
    }

    fn is_due(&self) -> bool {
        self.at.is_some_and(|at| at <= tokio::time::Instant::now())
    }

    fn pause(&self) -> Duration {
        self.at.map_or(CHECK_INPUTS, |at| {
            at.saturating_duration_since(tokio::time::Instant::now())
        })
    }

    fn after<T, E>(&mut self, result: &Result<T, E>) {
        if result.is_ok() {
            *self = Self::default();
            return;
        }
        let pause = CHECK_INPUTS * 2_u32.pow(self.failures.min(4));
        self.failures += 1;
        self.at = Some(tokio::time::Instant::now() + pause.min(LONGEST_RETRY));
    }
}

/// Wakes when the person's Pi became needed, was set up anew or was removed. Never without
/// one.
async fn pi_changed(changes: &mut Option<watch::Receiver<()>>) {
    if let Some(changes) = changes {
        if changes.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Wakes when Pi's sign-in packages may use other logins than `known`. Never without a relay.
async fn new_logins(relay: Option<&HostedRelay>, plugins: &[Plugin], known: &mut Known) {
    match relay {
        Some(relay) => relay.other_logins(plugins, known).await,
        None => std::future::pending().await,
    }
}

async fn wait_for_notice(head: Option<&mut SelectedHead>) {
    if let Some(head) = head {
        if head.revision.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

fn attached_head(
    settings: &Settings,
    hosted: &HostedHeadsConfig,
    program: &Value,
) -> Option<Arc<PiRpc>> {
    let holders = thalamus_holder::holders_dir(&settings.data);
    read_records(&folder(&settings.data))
        .0
        .into_values()
        .find_map(|head| {
            let found = record::read_record(&record::record_path(&holders, &host_id(&head.name)))
                .ok()??;
            let entry = found.pi?;
            if entry.session_file != head.session_file
                || found.stopped
                || found.digest_algorithm.as_deref() != Some(digest::ALGORITHM)
            {
                return None;
            }
            let rpc = settings.host.attached_pi_rpc(&entry.launch_token_hash)?;
            let facts = head_facts(
                program.clone(),
                &head,
                hosted,
                &settings.home,
                settings.vault_relay.is_some(),
            );
            (found.launch_digest == digest::launch_digest(&facts)).then_some(rpc)
        })
}

fn prepare_probe_root(data: &std::path::Path) -> Result<std::path::PathBuf, String> {
    let root = data.join(PROBE_ID);
    let io = |error: std::io::Error| error.to_string();
    if let Err(error) = private_fs::create_dir(&root) {
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(io(error));
        }
        if !private_fs::directory(&std::fs::symlink_metadata(&root).map_err(io)?) {
            return Err("the Pi catalog folder is not a private directory".into());
        }
        let path = record::record_path(&thalamus_holder::holders_dir(&root), PROBE_ID);
        if record::read_record(&path)
            .map_err(io)?
            .as_ref()
            .is_some_and(|found| record::absence(found) != record::Absence::Gone)
        {
            return Err("the previous Pi catalog holder is not proven gone".into());
        }
        std::fs::remove_dir_all(&root).map_err(io)?;
        private_fs::create_dir(&root).map_err(io)?;
    }
    root.canonicalize().map_err(io)
}

async fn one_shot(
    settings: &Settings,
    hosted: &HostedHeadsConfig,
    paths: Option<Paths>,
    stop: &mut watch::Receiver<Halt>,
) -> Result<Vec<Value>, String> {
    let io = |error: std::io::Error| error.to_string();
    let halted = || "the Pi catalog was stopped".to_owned();
    if *stop.borrow() != Halt::Run {
        return Err(halted());
    }
    let root = prepare_probe_root(&settings.data)?;
    let journal = root.join("journal");
    std::fs::create_dir(&journal).map_err(io)?;
    let agent = super::super::sessions::prepare_agent(&settings.data, settings.health.as_deref())
        .map_err(|error| {
        error["message"]
            .as_str()
            .unwrap_or("invalid Pi agent folder")
            .to_owned()
    })?;
    let token = launch_token();
    let launch = pi_launch_for(
        &journal.join("session.jsonl"),
        settings,
        hosted,
        &token,
        LaunchPurpose::Catalog,
    )?;
    let held = host::prepare_held_session(launch, root.clone(), agent, root.join("launch"))
        .await
        .map_err(|error| error.to_string())?;
    let spec = LaunchSpec {
        host_id: PROBE_ID.into(),
        kind: HARNESS.into(),
        program: held.executable,
        args: held.arguments,
        env: held.env.into_iter().collect(),
        env_clear: true,
        cwd: Some(held.working_dir),
        launch_digest: String::new(),
        digest_algorithm: None,
        plugin: PluginEntry::default(),
        pi: None,
        // The catalog entry installs vault access without any session hooks.
        plugin_link: None,
        control: None,
        inventory: None,
        rpc: true,
        term_grace: None,
        stderr: Some(StderrLog {
            path: held.stderr_log,
            limit: held.stderr_limit,
        }),
    };
    // Nothing from a catalog-only launch needs a stored secret or a runner session.
    let secrets = Secrets::in_memory();
    if *stop.borrow() != Halt::Run {
        std::fs::remove_dir_all(&root).map_err(io)?;
        return Err(halted());
    }
    let found = spawn_holder_at(settings, &root, &secrets, hosted, &spec, paths).await?;
    let (sender, events) = mpsc::unbounded_channel();
    let attach = Attached::attach(
        &secrets,
        &found,
        settings.generation,
        settings.hello_wait,
        sender,
        None,
        settings.compat.as_ref(),
    );
    let attached = if *stop.borrow() == Halt::Run {
        tokio::select! {
            biased;
            _ = stop.changed() => Err(halted()),
            attached = attach => attached,
        }
    } else {
        Err(halted())
    };
    let (result, gone) = match attached {
        Ok(attached) => {
            let attached = Arc::new(attached);
            let (broken, _) = watch::channel(None);
            let rpc = held_rpc(PROBE_ID, attached.clone(), events, Arc::new(broken));
            // Cancel discovery, not the holder's stop. A halt after spawning must not
            // leave the catalog-only Pi running, even if it is waiting on a notice.
            let models = if *stop.borrow() == Halt::Run {
                tokio::select! {
                    biased;
                    _ = stop.changed() => Err(halted()),
                    models = rpc.model_roster_within(FRESH_PI) => models.map_err(|error| error.to_string()),
                }
            } else {
                Err(halted())
            };
            let gone = stop_held(&attached, "catalog_listed", &secrets).await;
            (
                models.and_then(|roster| {
                    roster
                        .while_current(<[Value]>::to_vec)
                        .ok_or_else(|| "Pi's catalog changed before the probe stopped".into())
                }),
                gone,
            )
        }
        Err(error) => {
            // Even before an attachment exists, this dedicated launch can be stopped
            // by its private credentials. An unproven stop leaves its record intact.
            let deadline = tokio::time::Instant::now() + STOP_BOUND;
            if let Ok(credentials) = secrets.credentials(&found).await {
                let _ = tokio::time::timeout_at(
                    deadline,
                    stop_once(&credentials, settings.generation, "catalog_listed"),
                )
                .await;
            }
            (Err(error), wait_gone(&found, deadline, &secrets).await)
        }
    };
    secrets.revoke_relay(PROBE_ID);
    if gone {
        std::fs::remove_dir_all(&root).map_err(io)?;
        result
    } else {
        tracing::warn!(target: "pi_hosted", "the Pi catalog holder is not proven stopped");
        Err("the Pi catalog holder is not proven stopped".into())
    }
}

fn entries(rows: &[Value]) -> Result<Vec<ServesEntry>, String> {
    let mut providers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in rows {
        let (Some(provider), Some(id)) = (row["provider"].as_str(), row["id"].as_str()) else {
            continue;
        };
        if !provider.is_empty()
            && !id.is_empty()
            && crate::runner::provider_names::serves_native_model(provider, id)
        {
            providers
                .entry(crate::runner::pi_model::fleet_provider(provider).into())
                .or_default()
                .insert(id.into());
        }
    }
    bounded_list(
        providers
            .into_iter()
            .map(|(provider, models)| explicit_models(provider, models))
            .collect(),
    )
    .ok_or_else(|| "Pi's model catalog exceeds the serves limit".into())
}

fn publish(state: &State, result: Result<Vec<Value>, String>, warned: &mut bool) {
    publish_entries(state, result.and_then(|rows| entries(&rows)), warned);
}

fn publish_entries(state: &State, result: Result<Vec<ServesEntry>, String>, warned: &mut bool) {
    match result {
        Ok(list) => {
            *warned = false;
            state.replace(HARNESS, Some(list));
        }
        Err(error) if !*warned => {
            tracing::warn!(target: "pi_hosted", %error, "could not read Pi's model catalog; keeping only previously confirmed models");
            *warned = true;
        }
        Err(_) => {}
    }
}

#[cfg(all(unix, test))]
pub(in crate::pi_hosted) mod repeat_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(unix)]
    #[test]
    fn pi_catalog_launch_uses_its_commit_entry_with_the_same_sign_ins_and_environment() {
        use crate::pi_hosted::tests::{settings, Layout};

        let layout = Layout::new("demo");
        let home = layout.root.join("home");
        let mut settings = settings(&layout, &home, Some("012345678"));
        let version = layout.data.join("pi-extension-012345678");
        let loader = layout.root.join("loader");
        let first = layout.root.join("z-auth");
        let second = layout.root.join("a-auth");
        for dir in [&version, &loader, &first, &second] {
            std::fs::create_dir(dir).unwrap();
        }
        let catalog = version.join("catalog.ts");
        let fixed = loader.join("index.ts");
        for entry in [&catalog, &fixed, &version.join("index.ts")] {
            std::fs::write(entry, "export default () => {};").unwrap();
        }
        settings.hosted.loader = Some(loader);
        settings.hosted.plugins = Some(vec![first.clone(), second.clone()]);
        settings.vault_relay = Some(crate::vault_relay::HostVault::Unavailable);
        let facts = Paths {
            facts: layout.data.join("facts.json"),
            models: Some(layout.data.join("models.json")),
            trust_id: None,
        };
        settings.compat.update_model_paths(
            &layout.data,
            Arc::new(crate::config::LaunchConfig::default()),
            facts.clone(),
        );
        let (hosted, _) = hosted_launch(&settings);
        let journal = layout.root.join("session.jsonl");
        let probe = || {
            pi_launch_for(
                &journal,
                &settings,
                &hosted,
                "token",
                LaunchPurpose::Catalog,
            )
        };
        let head = || super::super::session_launch_for(&journal, &settings, &hosted, "token");
        let launch = probe().unwrap();
        let head_launch = head().unwrap();
        assert_eq!(
            launch.extensions,
            [catalog.clone(), first.clone(), second.clone()]
        );
        assert_eq!(head_launch.extensions, [fixed.clone(), first, second]);
        assert_eq!(launch.env, head_launch.env);
        let env: BTreeMap<_, _> = launch.env.into_iter().collect();
        assert_eq!(env["CORTEXKIT_VAULT_HOST"], "thalamus");
        assert_eq!(env[crate::model_facts::MARKER], facts.facts.as_os_str());
        assert_eq!(
            env[crate::model_facts::MODELS_PATH],
            facts.models.unwrap().as_os_str()
        );

        std::fs::remove_file(fixed).unwrap();
        assert!(head().err().unwrap().contains("has no index.ts"));
        assert!(probe().is_ok(), "a catalog must not need the loader");
        std::fs::remove_file(catalog).unwrap();
        assert_eq!(
            probe().unwrap().extensions[0],
            crate::runtime_trees::RuntimeTree::Pi
                .folder(&layout.data)
                .join("catalog.ts"),
        );
    }

    pub(super) fn pi_list(state: &State) -> Value {
        let mut description = json!({});
        state.describe(&json!({"serves": true}), &mut description);
        description["serves"]["harnesses"][HARNESS].take()
    }

    #[test]
    fn pi_catalog_publishes_exact_inventory_including_anthropic() {
        let state = State::new(|harness| harness == HARNESS);
        publish(
            &state,
            Ok(vec![
                json!({"provider": "openai-codex", "id": "second"}),
                json!({"provider": "google", "id": "antigravity-one"}),
                json!({"provider": "google", "id": "gemini-stock-only"}),
                json!({"provider": "google-platform", "id": "antigravity-wrong"}),
                json!({"provider": "google-platform", "id": "gemini-paid"}),
                json!({"provider": "anthropic", "id": "one-claude"}),
                json!({"provider": "stand-in", "id": "custom"}),
                json!({"provider": "openai-codex", "id": "first"}),
                json!({"provider": "openai-codex", "id": "first"}),
                json!({"provider": "openai", "id": "api-key"}),
                json!({"provider": "deepseek"}),
                json!({"provider": "empty", "id": ""}),
            ]),
            &mut false,
        );
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": ["one-claude"]},
                {"provider": "google", "models": ["antigravity-one", "gemini-paid"]},
                {"provider": "openai", "models": ["api-key", "first", "second"]},
                {"provider": "stand-in", "models": ["custom"]},
            ])
        );
    }

    #[test]
    fn pi_catalog_never_promises_a_model_without_an_inventory_row() {
        let state = State::new(|harness| harness == HARNESS);
        let mut warned = false;
        assert_eq!(pi_list(&state), Value::Null, "left out until it is known");
        publish(&state, Err("RPC timeout".into()), &mut warned);
        assert!(warned);
        assert_eq!(pi_list(&state), Value::Null);
        for id in ["claude-opus-5-5", "claude-opus-5-6"] {
            publish(
                &state,
                Ok(vec![json!({"provider":"anthropic","id":id})]),
                &mut warned,
            );
            assert!(!warned);
            let expected = json!([{"provider":"anthropic","models":[id]}]);
            assert_eq!(pi_list(&state), expected);
            publish(&state, Err("RPC timeout".into()), &mut warned);
            assert!(warned);
            assert_eq!(pi_list(&state), expected);
        }
        publish(&state, Ok(vec![]), &mut warned);
        assert!(!warned);
        assert_eq!(pi_list(&state), json!([]));
    }

    #[test]
    fn a_list_outlives_new_model_files_but_not_another_pi_or_a_catalog_no_longer_trusted() {
        let inputs = |program: &str, facts: &str, trust: &str| -> Inputs {
            let paths = Paths {
                facts: facts.into(),
                models: None,
                trust_id: Some(trust.into()),
            };
            (Ok(json!({"executable": program})), Some(paths))
        };
        let first = inputs("pi", "facts-1", "trusted");
        let gone = (Err("no Pi".to_owned()), first.1.clone());
        let listed = json!([{"provider": "openai", "models": ["one"]}]);
        for (next, expected) in [
            (inputs("pi", "facts-2", "trusted"), listed.clone()),
            (inputs("other", "facts-1", "trusted"), Value::Null),
            (inputs("pi", "facts-1", "another"), Value::Null),
            (gone, json!([])),
        ] {
            let state = State::new(|harness| harness == HARNESS);
            let rows = vec![json!({"provider": "openai", "id": "one"})];
            publish(&state, Ok(rows), &mut false);
            assert_eq!(pi_list(&state), listed);
            forget_other_pis_list(&state, Some(&first), &next);
            assert_eq!(pi_list(&state), expected, "{next:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_catalog_that_could_not_be_read_is_asked_for_again() {
        let mut retry = Retry::default();
        assert!(!retry.is_due(), "nothing failed yet");
        for pause in [30, 60, 120, 240, 480, 480] {
            retry.after(&Err::<(), _>("timeout"));
            assert!(!retry.is_due());
            tokio::time::advance(Duration::from_secs(pause - 1)).await;
            assert!(!retry.is_due(), "{pause}");
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(retry.is_due(), "{pause}");
        }
        retry.after(&Ok::<_, &str>(()));
        tokio::time::advance(LONGEST_RETRY).await;
        assert!(!retry.is_due(), "the last read succeeded");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and THALAMUS_TEST_HOLDER_IMAGE; synthetic scoped auth"]
    async fn real_pi_catalog_lists_scoped_sign_in_models_and_recovers_after_timeout() {
        use crate::pi_hosted::tests::{settings, Layout};
        use crate::vault_relay::{stand_in::StandIn, vault::Service, HostVault, Relay};
        use std::{fs, path::Path};

        let layout = Layout::new("demo");
        let home = layout.root.join("home");
        fs::create_dir(&home).unwrap();
        let mut settings = settings(&layout, &home, Some("012345678"));
        let extension = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../pi-extension/thalamus")
            .canonicalize()
            .unwrap();
        std::os::unix::fs::symlink(&extension, layout.data.join("pi-extension-012345678")).unwrap();
        settings.hosted.loader = Some(extension.join("loader"));
        settings.hosted.pi = fs::canonicalize(std::env::var_os("PI_BIN").unwrap()).unwrap();
        settings.hosted.node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .find(|dir| dir.join("node").is_file())
            .unwrap()
            .canonicalize()
            .unwrap();

        let package = layout.root.join("@cortexkit/pi-anthropic-auth");
        fs::create_dir_all(&package).unwrap();
        fs::write(
            package.join("package.json"),
            json!({"name": "@cortexkit/pi-anthropic-auth", "type": "module",
                "pi": {"extensions": ["./index.js"]}})
            .to_string(),
        )
        .unwrap();
        fs::write(package.join("index.js"), include_str!("catalog/sign-in.js")).unwrap();
        let observed = layout.root.join("observed.json");
        settings.hosted.plugins = Some(vec![package.clone()]);
        settings.hosted.env.extend([
            ("PI_OFFLINE".into(), "1".into()),
            ("PI_SKIP_VERSION_CHECK".into(), "1".into()),
            ("PI_TELEMETRY".into(), "0".into()),
            (
                "CATALOG_TEST_OBSERVED".into(),
                observed.display().to_string(),
            ),
            ("CATALOG_TEST_MODEL".into(), "before-timeout".into()),
        ]);
        let vault = StandIn::new();
        let relay = Relay::start(&settings.data, vault.clone()).unwrap();
        settings.vault_relay = Some(HostVault::Relay(relay.hosted()));

        let state = State::new(|harness| harness == HARNESS);
        let mut warned = false;
        let (_halt, mut stop) = watch::channel(Halt::Run);
        let result = one_shot(&settings, &settings.hosted, None, &mut stop).await;
        let observation: Value = serde_json::from_slice(&fs::read(observed).unwrap()).unwrap();
        assert_eq!(
            observation["extensions"],
            json!([extension.join("catalog.ts"), package]),
            "inventory-only Pi loaded a session extension or loader"
        );
        assert_eq!(observation["hosted"], "thalamus");
        assert_eq!(observation["relay_env_present"], false);
        assert_eq!(observation["has_scoped_share"], true);
        assert!(!vault
            .sent(Service::Claustrum, "credential.list_scoped")
            .is_empty());
        let rows = result.expect("fresh Pi inventory RPC");
        let mut ids = rows
            .iter()
            .filter(|r| r["provider"] == "anthropic")
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        assert!(!ids.is_empty());
        publish(&state, Ok(rows), &mut warned);
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": ids},
                {"provider": "catalog-fixture", "models": ["before-timeout"]}
            ])
        );
        assert!(!warned);
        assert!(!settings.data.join(PROBE_ID).exists());

        settings
            .hosted
            .env
            .insert("CATALOG_TEST_STALL".into(), "1".into());
        let error = one_shot(&settings, &settings.hosted, None, &mut stop)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            super::super::super::rpc::RpcError::Timeout.to_string()
        );
        assert!(
            !settings.data.join(PROBE_ID).exists(),
            "timed-out Pi must stop"
        );
        publish(&state, Err(error), &mut warned);
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": ids},
                {"provider": "catalog-fixture", "models": ["before-timeout"]}
            ])
        );

        settings.hosted.env.remove("CATALOG_TEST_STALL");
        settings
            .hosted
            .env
            .insert("CATALOG_TEST_MODEL".into(), "after-timeout".into());
        let models = one_shot(&settings, &settings.hosted, None, &mut stop)
            .await
            .expect("catalog recovers on a fresh Pi");
        publish(&state, Ok(models), &mut warned);
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": ids},
                {"provider": "catalog-fixture", "models": ["after-timeout"]}
            ])
        );
        assert!(!settings.data.join(PROBE_ID).exists());
    }

    #[tokio::test]
    async fn pi_catalog_does_not_publish_an_inventory_invalidated_after_its_reply() {
        use crate::pi_hosted::rpc::tests::FakePi;

        let pi = FakePi::start();
        let state = State::new(|harness| harness == HARNESS);
        pi.state.lock().unwrap().models =
            vec![json!({"provider": "google-platform", "id": "removed"})];
        let mut head = SelectedHead::new(&pi.rpc);
        let started = *head.revision.borrow_and_update();
        let obsolete = pi.rpc.model_roster().await;
        pi.state.lock().unwrap().models.clear();
        pi.emit(
            json!({"type": "extension_ui_request", "method": "notify", "notifyType": "info",
            "message": "cortexkit:claustrum-auth:models-ready:v1"}),
        );
        pi.rpc.get_state().await.unwrap();
        let before = pi_list(&state);
        head.publish(&state, obsolete, started, &mut false);
        assert_eq!(pi_list(&state), before);
        tokio::time::timeout(Duration::from_secs(2), wait_for_notice(Some(&mut head)))
            .await
            .expect("ready arrived before the watcher started waiting");
        assert!(head.needs_refresh());
        let started = *head.revision.borrow_and_update();
        head.publish(&state, pi.rpc.model_roster().await, started, &mut false);
        assert_eq!(pi_list(&state), json!([]));
        assert!(!head.needs_refresh());

        // A newly selected pipe also sees a Ready that was read before subscription.
        assert!(SelectedHead::new(&pi.rpc).needs_refresh());
    }

    #[tokio::test]
    #[ignore = "needs real Pi 1.12.0 (PI_BIN) and Node; no credentials or network"]
    async fn real_pi_catalog_ready_notices_refresh_the_serves_list() {
        use std::{process::Stdio, sync::mpsc};

        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let extension = path.join("activation.mjs");
        std::fs::write(&extension, include_str!("catalog/activation.mjs")).unwrap();
        let pi = std::fs::canonicalize(std::env::var_os("PI_BIN").unwrap()).unwrap();
        let mut child = tokio::process::Command::new(pi)
            .args(["--mode", "rpc", "--no-session", "--no-extensions", "-e"])
            .arg(extension)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", path)
            .env("PI_CODING_AGENT_DIR", path.join("agent"))
            .env("PI_OFFLINE", "1")
            .env("PI_SKIP_VERSION_CHECK", "1")
            .env("PI_TELEMETRY", "0")
            .env("PI_CATALOG_FIXTURE", path)
            .current_dir(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let rpc = PiRpc::spawn(
            "catalog-fixture",
            child.stdout.take().unwrap(),
            child.stdin.take().unwrap(),
        );
        let (tap, events) = mpsc::channel();
        rpc.tap(tap);
        let state = State::new(|harness| harness == HARNESS);
        let mut head = SelectedHead::new(&rpc);
        rpc.get_state().await.unwrap();
        // A raw RPC read proves Pi really has no fixture models yet. The cache's read
        // must not use that early result once the exact Pending notice was observed.
        let early = rpc
            .call(
                json!({"type": "get_available_models"}),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert!(!early["models"].to_string().contains("fixture-google"));
        let started = *head.revision.borrow_and_update();
        let mut listing = Box::pin(rpc.model_roster());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut listing)
                .await
                .is_err(),
            "Pi's first list is provisional until the exact Ready notice"
        );
        std::fs::write(path.join("allow-first"), "").unwrap();
        head.publish(&state, listing.await, started, &mut false);
        assert_eq!(
            pi_list(&state),
            json!([{"provider": "fixture-google", "models": ["first"]}])
        );

        std::fs::write(path.join("allow-second"), "").unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !head.needs_refresh() {
                wait_for_notice(Some(&mut head)).await;
            }
        })
        .await
        .expect("a second material change must wake the selected catalog");
        let started = *head.revision.borrow_and_update();
        head.publish(&state, rpc.model_roster().await, started, &mut false);
        assert_eq!(
            pi_list(&state),
            json!([{"provider": "fixture-extra", "models": ["second"]}])
        );
        let notices: Vec<_> = events
            .try_iter()
            .filter(|record| {
                record["type"] == "extension_ui_request" && record["method"] == "notify"
            })
            .map(|record| (record["message"].clone(), record["notifyType"].clone()))
            .collect();
        assert_eq!(
            notices,
            [
                (
                    json!("cortexkit:claustrum-auth:models-pending:v1"),
                    json!("info")
                ),
                (
                    json!("cortexkit:claustrum-auth:models-ready:v1"),
                    json!("info")
                ),
                (
                    json!("cortexkit:claustrum-auth:models-ready:v1"),
                    json!("info")
                ),
            ]
        );
        rpc.close().await;
        assert!(tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success());
    }

    #[tokio::test]
    async fn paid_platform_pi_catalog_lists_exact_ids_and_preserves_existing_provider_rules() {
        let rows = vec![
            json!({"provider":"anthropic-platform", "id":"shared"}),
            json!({"provider":"anthropic", "id":"shared"}),
            json!({"provider":"openai-codex", "id":"shared"}),
            json!({"provider":"openai-platform", "id":"shared"}),
            json!({"provider":"openai-platform", "id":"paid-only"}),
            json!({"provider":"openai-platform", "id":"paid-only"}),
            json!({"provider":"openai-platform", "id":""}),
            json!({"provider":"google-platform", "id":"gemini"}),
        ];
        let fixture = crate::runner::stand_in::fixture_for(HARNESS);
        fixture
            .runner
            .serves
            .replace(HARNESS, Some(entries(&rows).unwrap()));
        let mut unbound = crate::runner::stand_in::owner();
        unbound.identity.harness.clear();
        unbound.identity.session.clear();
        let raw = fixture
            .runner
            .dispatch(
                &unbound,
                br#"{"method":"role.describe","params":{"serves":true}}"#,
            )
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            reply["serves"]["harnesses"][HARNESS],
            json!([
                {"provider":"anthropic", "models":["shared"]},
                {"provider":"anthropic-platform", "models":["shared"]},
                {"provider":"google", "models":["gemini"]},
                {"provider":"openai", "models":["shared"]},
                {"provider":"openai-platform", "models":["paid-only", "shared"]}
            ])
        );
        let rows: Vec<_> = (0..=crate::runner::serves::MAX_MODEL_IDS)
            .map(|index| json!({"provider":"anthropic-platform", "id": format!("model-{index}")}))
            .collect();
        assert_eq!(
            entries(&rows).unwrap_err(),
            "Pi's model catalog exceeds the serves limit"
        );
        if std::env::var_os("THALAMUS_RECORD_PLATFORM_SERVES").is_some() {
            println!("PLATFORM_SERVES_PI_SYNTHETIC {raw}");
        }
    }
}
