//! The unattended logins of a host's sign-in plugins, before its server first starts.
//!
//! One OpenCode server of this module's own ([`PrivateServer`]) loads the host's own plugins
//! and nothing else, is asked for each login over its HTTP API, as OpenCode's own
//! `auth login` asks a server, and is stopped again. Starting it takes seconds, a login
//! takes a tenth of one. They run one after another: a server stores them one at a time, so
//! starting several at once saved nothing.

use super::{
    check_preparation_stop, disable_automations, host_plugin_entries,
    identity::HostEnvironment,
    plugin_environment, preparation_stopped, private_file,
    private_server::{PrivateServer, STOP_GRACE},
    seal_project_config, HostConfig, HostError, Login, LoginFailure, LoginOutcome, LOGINS_DONE,
    STARTUP_BUDGET,
};
use crate::http::{segment, ClientError, Http};

use serde_json::{json, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// How long one login may take, and how long the server may take before the first.
pub(super) struct Limits {
    pub start: Duration,
    pub login: Duration,
}

const LIMITS: Limits = Limits {
    start: STARTUP_BUDGET,
    login: Duration::from_secs(60),
};

/// How often a starting server is asked whether it's ready.
const LOOK_EVERY: Duration = Duration::from_millis(50);
/// How long a server may take over an answer that no plugin has a part in.
const ANSWER_BUDGET: Duration = Duration::from_secs(5);
/// How long a server that has stopped answering gets to be seen as ended.
const ENDING: Duration = Duration::from_secs(1);
/// How long the server gets to end by itself when nobody waits for its logins any more.
const HURRIED_GRACE: Duration = Duration::from_secs(1);

/// Run the `config.logins` that haven't succeeded in this host's folder yet, under the
/// host's private roots and with the host's own plugins only ([`host_plugin_entries`]: the
/// vault accessor, when the host has one, then the auth plugins). Each success is recorded
/// at once, so an interrupted start goes on where it was. Without a pending login nothing is
/// started.
///
/// A failed login is told in `outcomes` and doesn't stop the others. A server that doesn't
/// start or ends early fails the logins that are left and doesn't refuse the launch. What
/// does refuse it is an error with the login files, and a server that can't be ended: it has
/// ended whenever this returns `Ok`, since it has the host's database open.
pub(super) fn login(
    executable: &Path,
    state_dir: &Path,
    config: &HostConfig,
    version: &str,
    outcomes: &mut Vec<LoginOutcome>,
    stop: Option<&watch::Receiver<()>>,
) -> Result<(), HostError> {
    login_within(
        &LIMITS, executable, state_dir, config, version, outcomes, stop,
    )
}

pub(super) fn login_within(
    limits: &Limits,
    executable: &Path,
    state_dir: &Path,
    config: &HostConfig,
    version: &str,
    outcomes: &mut Vec<LoginOutcome>,
    stop: Option<&watch::Receiver<()>>,
) -> Result<(), HostError> {
    check_preparation_stop(stop)?;
    // Nothing writes this file any more. A folder from an older build can still have one, with
    // output that quotes credentials.
    match fs::remove_file(state_dir.join("login-output.txt")) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if config.logins.is_empty() {
        return Ok(());
    }
    let mut record = Record::read(state_dir, outcomes)?;
    let (done, pending): (Vec<&Login>, _) =
        config.logins.iter().partition(|login| record.has(login));
    for login in done {
        record.outcome(login, None);
    }
    if pending.is_empty() {
        return Ok(());
    }
    let login_config = state_dir.join("login-opencode.json");
    // Files these logins write are new each time: one an interrupted start left behind
    // is removed first, since they are created only if absent.
    let _ = fs::remove_file(&login_config);
    let mut file = private_file(&login_config)?;
    let mut settings = json!({"plugin": host_plugin_entries(config)?});
    disable_automations(&mut settings, version);
    serde_json::to_writer(&mut file, &settings).map_err(|e| HostError::Health(e.to_string()))?;
    file.sync_all()?;
    drop(file);

    let folders = config.vault_accessor.iter().chain(&config.plugins);
    let place = Place {
        // As configured: Windows' canonical form of a path is one that OpenCode's sessions
        // never use.
        directory: config
            .state_dir
            .to_str()
            .ok_or_else(|| HostError::Health("the state folder's path is not UTF-8".into()))?,
        // OpenCode loads and lists only folders.
        plugins: folders
            .map(fs::canonicalize)
            .filter(|folder| !folder.as_ref().is_ok_and(|folder| folder.is_file()))
            .collect::<io::Result<_>>()?,
    };
    // This thread's own runtime: it is a blocking one, and the server is stopped from it.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let command = login_command(executable, state_dir, &login_config, config, version);
    let Ok(mut server) = PrivateServer::start(command, HostEnvironment::Clear) else {
        record.all_failed(&pending, LoginFailure::ServerStartFailed);
        fs::remove_file(&login_config)?;
        return Ok(());
    };
    let ran = runtime.block_on(async {
        tokio::select! {
            biased;
            () = stop_requested(stop) => Err(preparation_stopped()),
            ran = sign_in(&mut server, &place, &pending, limits, &mut record) => ran,
        }
    });
    // Closes the connections, which a server that ends by itself could wait for.
    drop(runtime);
    let grace = if ran.is_ok() {
        STOP_GRACE
    } else {
        HURRIED_GRACE
    };
    server.stop(grace)?;
    ran?;
    fs::remove_file(&login_config)?;
    Ok(())
}

/// The server's program, folder and environment. It takes nothing from this process.
fn login_command(
    executable: &Path,
    state_dir: &Path,
    login_config: &Path,
    config: &HostConfig,
    version: &str,
) -> Command {
    let mut command = Command::new(executable);
    command
        .current_dir(state_dir)
        .env_clear()
        .env("HOME", state_dir.join("home"))
        .env("XDG_CONFIG_HOME", state_dir.join("config"))
        .env("XDG_DATA_HOME", state_dir.join("data"))
        .env("XDG_STATE_HOME", state_dir.join("state"))
        .env("XDG_CACHE_HOME", state_dir.join("cache"))
        .env("TMPDIR", state_dir.join("tmp"))
        .envs(&config.proxy)
        .env("OPENCODE_CONFIG", login_config)
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true");
    seal_project_config(&mut command);
    #[cfg(unix)]
    command.env("PATH", "/usr/bin:/bin");
    #[cfg(windows)]
    {
        command.envs(super::windows_private_environment(state_dir));
        if let Some(root) = std::env::var_os("SystemRoot") {
            command
                .env("SystemRoot", &root)
                .env("PATH", Path::new(&root).join("System32"));
        }
    }
    plugin_environment(&mut command, config, version);
    command
}

/// Ends once the preparation is to stop.
async fn stop_requested(stop: Option<&watch::Receiver<()>>) {
    match stop.cloned() {
        // Only its end is a request.
        Some(mut stop) => while stop.changed().await.is_ok() {},
        None => std::future::pending().await,
    }
}

/// Where the server looks for its plugins, and which it has to load.
struct Place<'a> {
    directory: &'a str,
    plugins: Vec<PathBuf>,
}

impl Place<'_> {
    fn route(&self, path: &str) -> String {
        format!("{path}?location[directory]={}", segment(self.directory))
    }

    /// Whether the server has tried all plugins, also those that failed. It lists none
    /// until then.
    fn loaded(&self, listing: &Value) -> bool {
        let Some(listed) = listing["data"].as_array() else {
            return false;
        };
        let listed: Vec<PathBuf> = listed
            .iter()
            .filter_map(|plugin| fs::canonicalize(plugin["source"]["path"].as_str()?).ok())
            .collect();
        // The path of a loaded plugin is its entry file.
        let tried = |folder: &PathBuf| listed.iter().any(|path| path.starts_with(folder));
        listing["data"] != json!([]) && self.plugins.iter().all(tried)
    }
}

/// Ask `server` for each of `pending` in turn, and note what came of it.
async fn sign_in(
    server: &mut PrivateServer,
    place: &Place<'_>,
    pending: &[&Login],
    limits: &Limits,
    record: &mut Record<'_>,
) -> Result<(), HostError> {
    let ready = match ready(server, place, Instant::now() + limits.start).await {
        Ok(ready) => ready,
        Err(why) => {
            record.all_failed(pending, why);
            return Ok(());
        }
    };
    for (index, login) in pending.iter().enumerate() {
        match ready
            .log_in(place, login, Instant::now() + limits.login)
            .await
        {
            Ok(()) => record.succeeded(login)?,
            Err(LoginFailure::ServerNoAnswer) if ends(server).await => {
                record.all_failed(&pending[index..], LoginFailure::ServerEnded);
                return Ok(());
            }
            Err(why) => record.all_failed(&[*login], why),
        }
    }
    Ok(())
}

/// Whether a server that gave no answer is ending.
async fn ends(server: &mut PrivateServer) -> bool {
    let deadline = Instant::now() + ENDING;
    loop {
        if has_ended(server) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
}

fn has_ended(server: &mut PrivateServer) -> bool {
    matches!(server.exited(), Ok(Some(_)))
}

/// A server that has loaded its plugins, or ran out of time with some of them.
struct Ready {
    client: Http,
    /// The providers with their login methods, as the server lists them.
    offered: Value,
    /// Whether that list is complete.
    complete: bool,
}

async fn ready(
    server: &mut PrivateServer,
    place: &Place<'_>,
    deadline: Instant,
) -> Result<Ready, LoginFailure> {
    let client = loop {
        if has_ended(server) {
            return Err(LoginFailure::ServerStartFailed);
        }
        if let Some(client) = server.client() {
            break client;
        }
        if Instant::now() >= deadline {
            return Err(LoginFailure::ServerStartTimedOut);
        }
        tokio::time::sleep(LOOK_EVERY).await;
    };
    // The server answers before its plugins are loaded, with no provider at all.
    let plugins = place.route("/api/plugin");
    let complete = loop {
        let asked = client.json("GET", &plugins, None, left(deadline)).await;
        if asked.is_ok_and(|listing| listing.is_some_and(|listing| place.loaded(&listing))) {
            break true;
        }
        if has_ended(server) {
            return Err(LoginFailure::ServerStartFailed);
        }
        if Instant::now() >= deadline {
            break false;
        }
        tokio::time::sleep(LOOK_EVERY).await;
    };
    let providers = place.route("/api/integration");
    match client.json("GET", &providers, None, ANSWER_BUDGET).await {
        Ok(Some(offered)) => Ok(Ready {
            client,
            offered,
            complete,
        }),
        _ if ends(server).await => Err(LoginFailure::ServerStartFailed),
        _ if complete => Err(LoginFailure::ServerNoAnswer),
        _ => Err(LoginFailure::ServerStartTimedOut),
    }
}

impl Ready {
    async fn log_in(
        &self,
        place: &Place<'_>,
        login: &Login,
        deadline: Instant,
    ) -> Result<(), LoginFailure> {
        let route = |action: &str| {
            let provider = segment(&login.provider);
            place.route(&format!("/api/integration/{provider}/connect/{action}"))
        };
        let begin = |kind| self.begin(route(kind), &login.method, deadline);
        match self.method_type(login)? {
            // It has stored the login when it answers.
            "external" => begin("external").await.map(drop),
            "oauth" => {
                let begun = begin("oauth").await?;
                let attempt = begun["data"]["attemptID"]
                    .as_str()
                    .ok_or(LoginFailure::ServerNoAnswer)?;
                let attempt = route(&format!("oauth/{}", segment(attempt)));
                let ended = if begun["data"]["mode"] == "code" {
                    Err(LoginFailure::NeedsPerson)
                } else {
                    self.finished(&attempt, deadline).await
                };
                if matches!(
                    ended,
                    Err(LoginFailure::NeedsPerson | LoginFailure::TimedOut)
                ) {
                    // Nobody waits for it any more, so the plugin can let go of it.
                    let _ = self
                        .client
                        .json("DELETE", &attempt, None, ANSWER_BUDGET)
                        .await;
                }
                ended
            }
            _ => Err(LoginFailure::NeedsPerson),
        }
    }

    fn method_type(&self, login: &Login) -> Result<&str, LoginFailure> {
        let missing = |why| {
            if self.complete {
                why
            } else {
                LoginFailure::ServerStartTimedOut
            }
        };
        let provider = find(&self.offered["data"], &login.provider)
            .ok_or_else(|| missing(LoginFailure::ProviderMissing))?;
        // The method that asks for a provider's own key has no id.
        let asks_for_key = |method: &&Value| login.method == "key" && method["type"] == "key";
        let methods = &provider["methods"];
        find(methods, &login.method)
            .or_else(|| methods.as_array()?.iter().find(asks_for_key))
            .and_then(|method| method["type"].as_str())
            .ok_or_else(|| missing(LoginFailure::MethodMissing))
    }

    async fn begin(
        &self,
        route: String,
        method: &str,
        deadline: Instant,
    ) -> Result<Value, LoginFailure> {
        let body = json!({"methodID": method});
        let answer = self.client.json("POST", &route, Some(body), left(deadline));
        match answer.await {
            Ok(Some(begun)) => Ok(begun),
            Ok(None) => Err(LoginFailure::ProviderMissing),
            Err(_) if Instant::now() >= deadline => Err(LoginFailure::TimedOut),
            Err(ClientError::InvalidResponse) => Err(LoginFailure::Refused),
            Err(_) => Err(LoginFailure::ServerNoAnswer),
        }
    }

    /// Wait until the login that `attempt` names has ended.
    async fn finished(&self, attempt: &str, deadline: Instant) -> Result<(), LoginFailure> {
        let begun = Instant::now();
        loop {
            let answer = self.client.json("GET", attempt, None, left(deadline)).await;
            let status = answer.map(|answer| {
                let answer = answer?;
                Some(answer["data"]["status"].as_str()?.to_owned())
            });
            match status.as_ref().map(Option::as_deref) {
                Ok(Some("complete")) => return Ok(()),
                Ok(Some("failed")) => return Err(LoginFailure::Failed),
                Ok(Some("expired")) => return Err(LoginFailure::Expired),
                _ if Instant::now() >= deadline => return Err(LoginFailure::TimedOut),
                Ok(Some("pending")) => {}
                _ => return Err(LoginFailure::ServerNoAnswer),
            }
            // Most take a tenth of a second. OpenCode logs each question, so a slow one is
            // asked about less and less often.
            let wait = begun.elapsed() / 5;
            let wait = wait.clamp(Duration::from_millis(10), Duration::from_millis(500));
            tokio::time::sleep(wait.min(left(deadline))).await;
        }
    }
}

fn find<'a>(rows: &'a Value, id: &str) -> Option<&'a Value> {
    rows.as_array()?.iter().find(|row| row["id"] == *id)
}

fn left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

/// What came of the logins, for the caller and in the file.
struct Record<'a> {
    file: PathBuf,
    done: Vec<(String, String)>,
    outcomes: &'a mut Vec<LoginOutcome>,
}

impl<'a> Record<'a> {
    fn read(state_dir: &Path, outcomes: &'a mut Vec<LoginOutcome>) -> Result<Self, HostError> {
        let file = state_dir.join(LOGINS_DONE);
        let done = match fs::read(&file) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| HostError::Health(format!("{LOGINS_DONE} is unreadable: {e}")))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        Ok(Self {
            file,
            done,
            outcomes,
        })
    }

    fn has(&self, login: &Login) -> bool {
        let mut done = self.done.iter();
        done.any(|(provider, method)| *provider == login.provider && *method == login.method)
    }

    fn outcome(&mut self, login: &Login, failure: Option<LoginFailure>) {
        self.outcomes.push(LoginOutcome {
            provider: login.provider.clone(),
            method: login.method.clone(),
            plugin: login.plugin.clone(),
            failure,
        });
    }

    fn succeeded(&mut self, login: &Login) -> Result<(), HostError> {
        self.outcome(login, None);
        self.done
            .push((login.provider.clone(), login.method.clone()));
        let staged = self.file.with_file_name(format!("{LOGINS_DONE}.new"));
        let _ = fs::remove_file(&staged);
        let mut file = private_file(&staged)?;
        serde_json::to_writer(&mut file, &self.done)
            .map_err(|e| HostError::Health(e.to_string()))?;
        file.sync_all()?;
        drop(file);
        fs::rename(&staged, &self.file)?;
        Ok(())
    }

    fn all_failed(&mut self, logins: &[&Login], failure: LoginFailure) {
        for login in logins {
            self.outcome(login, Some(failure));
            tracing::warn!(target: "opencode-host", plugin = ?login.plugin,
                provider = %login.provider, method = %login.method, reason = failure.reason(),
                "auth plugin failed to sign in on the OpenCode 2 server");
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "login_tests.rs"]
mod tests;
