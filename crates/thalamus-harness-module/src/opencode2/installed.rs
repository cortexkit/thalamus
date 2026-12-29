//! What an OpenCode server gets when `config.json` has no `opencode2` section: the person's own
//! program ([`own`]) or the one Thalamus installed, each with the sign-in plugins that Thalamus
//! brings. They are looked up for each server started, so an install or an update counts from
//! the next one on, without a module restart. Everything
//! else that a section would say is said here ([`section`]).

use super::{launcher, Config, HARNESS};
use crate::{
    config::{OpenCodeDeployment, OpenCodeHosts},
    harness_discovery::DiscoverableHarness,
    harness_install::{self, Installed, SignInPlugin},
    harness_programs::{NotStarted, Programs},
    private_fs,
    runner::{key_providers::KeyProviders, program_refusal::NoProgram},
    runtime_trees::RuntimeTree,
    vault_relay::share::Plugin,
};
use running::Kept;
use serde_json::{json, Value};
pub(crate) mod follow;
pub(crate) mod own;
pub(crate) mod running;

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) const OPENCODE: DiscoverableHarness = DiscoverableHarness::OpenCode;

/// Each provider's login: the method its sign-in plugin offers without a browser.
///
/// All are listed whichever sign-ins the vault holds: a login only sets the plugin up, so a
/// sign-in the person adds later needs no new server. They run one after another before a
/// first start, the personal plans (Claude, ChatGPT, Antigravity) before the API keys. The
/// enabled providers follow this order, and a running server with others is replaced, so
/// changing it replaces every running server.
///
/// The API-key providers come after these ([`key_logins`]).
const LOGINS: [(&str, &str, Plugin); 3] = [
    ("anthropic", "native-claude-vault", Plugin::Anthropic),
    ("openai", "openai-auth-vault", Plugin::OpenAi),
    ("google", "antigravity-vault", Plugin::Antigravity),
];

const CLAUSTRUM_METHOD: &str = "claustrum-auth";

/// The sign-in plugins in the order OpenCode loads them, which is also the order their hooks
/// run in. Changing it replaces every running server too.
const PLUGINS: [Plugin; 4] = [
    Plugin::Anthropic,
    Plugin::OpenAi,
    Plugin::Claustrum,
    Plugin::Antigravity,
];

/// The providers whose sign-in plugin reads a session's cache policy.
const CACHE_POLICY: [&str; 2] = ["openai", "anthropic"];

/// Where the sign-in plugins keep their own state, in the module's data folder.
const PROVIDER_AUTH: &str = "provider-auth";
const ANTIGRAVITY_STATE: &str = "antigravity-auth";
const CLAUSTRUM_STATE: &str = "claustrum-auth";

/// The person's own settings of the Claude sign-in plugin, beside this module's.
const CLAUDE_SETTINGS: &str = "anthropic-auth.jsonc";

/// The module's data folder as the installer names it: the way to it may lead through links,
/// and the paths below it are part of a server's launch identity.
fn resolved(root: &Path) -> PathBuf {
    #[cfg(unix)]
    return root.canonicalize().unwrap_or_else(|_| root.to_owned());
    #[cfg(not(unix))]
    root.to_owned()
}

/// What an `opencode2` section would name on this computer, without the program and the
/// sign-in plugins. `user_folder` holds the person's settings files.
pub(crate) fn section(root: &Path, user_folder: &Path) -> OpenCodeDeployment {
    let root = resolved(root);
    let plugin = RuntimeTree::OpenCode2.folder(&root);
    let state = root.join(PROVIDER_AUTH);
    let mut env: BTreeMap<String, String> = [
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", ANTIGRAVITY_STATE),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", CLAUSTRUM_STATE),
        ("OPENCODE_OPENAI_AUTH_FILE", "openai-auth.json"),
        ("OPENCODE_OPENAI_AUTH_STATE_FILE", "openai-auth-state.json"),
    ]
    .into_iter()
    .map(|(name, file)| (name.to_owned(), text(&state.join(file))))
    .collect();
    if !user_folder.as_os_str().is_empty() {
        // The plugin runs under a private home folder, where it would find no settings.
        env.insert(
            "ANTHROPIC_AUTH_SETTINGS_FILE".into(),
            text(&user_folder.join(CLAUDE_SETTINGS)),
        );
    }
    OpenCodeDeployment {
        executable: PathBuf::new(),
        loader: Some(plugin.join(LOADER)),
        plugin: Some(plugin),
        // Thinking models can stay silent this long before their first byte (Google) or
        // between two chunks (OpenAI).
        providers: json!({"provider": {
            "google": {"options": {"headerTimeout": 660_000}},
            "openai": {"options": {"chunkTimeout": 300_000}},
        }})
        .as_object()
        .expect("an object")
        .clone(),
        hosts: OpenCodeHosts {
            plugins: Vec::new(),
            env,
            logins: LOGINS
                .iter()
                .map(|(provider, method, plugin)| login(provider, method, *plugin))
                .chain(key_logins(&KeyProviders::built_in()))
                .collect(),
            cache_policy: CACHE_POLICY.map(String::from).to_vec(),
        },
    }
}

fn login(provider: &str, method: &str, plugin: Plugin) -> launcher::Login {
    launcher::Login {
        provider: provider.into(),
        method: method.into(),
        plugin: Some(plugin.id().into()),
    }
}

/// The logins of the API-key providers that claustrum-auth can put a key on requests for. A
/// key of any other provider has no plugin to do that.
///
/// Those of the built-in list keep their places, so that a plugin which only names them in
/// another order replaces no running server.
fn key_logins(keys: &KeyProviders) -> impl Iterator<Item = launcher::Login> {
    let built_in = KeyProviders::built_in();
    let known = built_in.names().filter(|name| keys.has(name));
    let new = keys.names().filter(|name| !built_in.has(name));
    let logins: Vec<_> = known
        .chain(new)
        .map(|name| login(name, CLAUSTRUM_METHOD, Plugin::Claustrum))
        .collect();
    logins.into_iter()
}

/// The API-key providers that the claustrum-auth in `folder` serves.
pub(super) fn key_providers(folder: &Path) -> KeyProviders {
    let file = folder.join("dist/providers.json");
    let read = match std::fs::read(&file) {
        Ok(bytes) => KeyProviders::read(&bytes),
        // Before 0.7.0 the plugin has no such file.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return KeyProviders::built_in();
        }
        Err(_) => None,
    };
    read.unwrap_or_else(|| {
        tracing::warn!(target: "opencode2", file = %file.display(),
            "the key plugin's list of providers can't be read; the built-in one is used");
        KeyProviders::built_in()
    })
}

/// The folder of the plugin tree that OpenCode loads; it loads the rest itself.
pub(crate) const LOADER: &str = "loader";

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// The installed OpenCode, from its record alone. For comparing a running server with what a
/// new one would be; a start checks the files as well ([`Source::launch`]).
pub(crate) fn recorded(root: &Path) -> Option<Installed> {
    let root = resolved(root);
    let own = own::taken(&root).zip(harness_install::recorded(&root, own::SIGN_INS));
    if let Some(((copy, executable), plugins)) = own {
        return Some(Installed {
            version: running::own_version(&copy.folder(), &plugins.version),
            executable,
            sign_ins: plugins.sign_ins,
        });
    }
    harness_install::recorded(&root, OPENCODE)
}

/// The digest of the plugin folder a server started by this build loads. It comes from the
/// files this build carries, which may not be written to the disk yet.
pub(crate) fn plugin_digest() -> String {
    RuntimeTree::OpenCode2.digest_of(LOADER)
}

impl Config {
    /// This configuration with an installed program and its sign-in plugins.
    pub(crate) fn with_program(mut self, installed: Installed) -> Result<Self, String> {
        self.hosts.plugins = load_order(&installed.sign_ins)?;
        self.executable = installed.executable;
        let keys = self.hosts.plugins.iter();
        if let Some(folder) = keys
            .into_iter()
            .find(|folder| Plugin::from_path(folder) == Some(Plugin::Claustrum))
        {
            let keys = key_providers(folder);
            self.sign_in_to(&keys);
        }
        Ok(self)
    }

    /// Replace the API-key providers' logins, and the enabled providers with them unless the
    /// person's settings chose those.
    fn sign_in_to(&mut self, keys: &KeyProviders) {
        let enabled = |logins: &[launcher::Login]| {
            let names = logins.iter().map(|login| &login.provider);
            json!(names.collect::<Vec<_>>())
        };
        let by_logins = self.providers["enabled_providers"] == enabled(&self.hosts.logins);
        let claustrum = Some(Plugin::Claustrum.id());
        self.hosts
            .logins
            .retain(|login| login.plugin.as_deref() != claustrum);
        self.hosts.logins.extend(key_logins(keys));
        if by_logins {
            self.providers["enabled_providers"] = enabled(&self.hosts.logins);
        }
    }
}

fn load_order(sign_ins: &[SignInPlugin]) -> Result<Vec<PathBuf>, String> {
    PLUGINS
        .iter()
        .map(|plugin| {
            let id = plugin.id();
            let found = sign_ins
                .iter()
                .find(|sign_in| sign_in.plugin == id)
                .ok_or_else(|| format!("the installed OpenCode has no {id}"))?;
            // The module's relay to the vault tells by the plugin's path which logins the plugin
            // may see.
            if Plugin::from_path(&found.folder) != Some(*plugin) {
                return Err(format!(
                    "the folder of {id} doesn't name it: {}",
                    found.folder.display()
                ));
            }
            Ok(found.folder.clone())
        })
        .collect()
}

/// Where a server without a section gets its program.
#[derive(Clone)]
pub(super) struct Source {
    pub programs: Arc<Programs>,
}

/// A server's configuration with the program it starts now.
pub(super) struct Found {
    pub config: Config,
    /// Keeps the installed version from being deleted. Hold it until the server is proven gone.
    pub pin: Option<Kept>,
}

impl Source {
    /// The version a server started now would run, or why none can.
    pub async fn available(&self) -> crate::harness_programs::Found {
        self.programs.available(OPENCODE).await
    }

    /// The program for a server started now, with `config` for the rest. Its error is the
    /// reply to a launch.
    pub async fn launch(&self, config: &Config) -> Result<Found, Value> {
        let unavailable = |why: String| super::refusal("host_unavailable", why);
        let program = self
            .programs
            .launch(OPENCODE)
            .await
            .map_err(|why| match why {
                NotStarted::Missing(missing) => missing.launch_reply(HARNESS),
                NotStarted::Unanswered(why) => unavailable(why.reason),
            })?;
        let (installed, pin) = if program.own.is_some() {
            if !self.programs.own_opencode().needed() {
                return Err(NoProgram::NotInstalled.launch_reply(HARNESS));
            }
            let set_up = self.programs.set_up_own(&program).await;
            self.programs
                .own_opencode()
                .note_trouble(set_up.as_ref().err());
            let (installed, kept) = set_up.map_err(unavailable)?;
            (installed, Some(kept))
        } else {
            let installed = Installed {
                version: program.version,
                executable: program.path,
                sign_ins: program.sign_ins,
            };
            (installed, program.pin.map(Kept::Installed))
        };
        let config = config
            .clone()
            .with_program(installed)
            .map_err(|why| NoProgram::Broken(why).launch_reply(HARNESS))?;
        let root = self.programs.root().to_owned();
        tokio::task::spawn_blocking(move || prepare_folders(&root))
            .await
            .map_err(|error| unavailable(error.to_string()))?
            .map_err(|error| unavailable(format!("OpenCode's folders: {error}")))?;
        Ok(Found { config, pin })
    }
}

/// Write this build's plugin if it isn't there or was changed, and make the sign-in plugins'
/// folders, which only the owner may read.
fn prepare_folders(root: &Path) -> io::Result<()> {
    RuntimeTree::OpenCode2.prepare(root)?;
    let state = root.join(PROVIDER_AUTH);
    for folder in [
        &state,
        &state.join(ANTIGRAVITY_STATE),
        &state.join(CLAUSTRUM_STATE),
    ] {
        match private_fs::create_dir(folder) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
        if !private_fs::directory(&std::fs::symlink_metadata(folder)?) {
            return Err(io::Error::other(format!(
                "{} is not a directory",
                folder.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests;
