//! Pi heads that the module runs itself, headless.
//!
//! On Windows the keeper runs Pi's npm CLI through Node in a Job Object. It passes
//! the holder's bearer on the inherited token pipe, separate from Pi's RPC streams.
//!
//! For each listed head, the module starts `pi --mode rpc --session <file>
//! --no-extensions -e <extension> -e <sign-in package> ...` under a holder (`thalamus_holder`),
//! which keeps Pi running across a module restart, and keeps it running. The module
//! controls that Pi over Pi's RPC mode ([`rpc`]), carried by its holder attachment: it
//! reads from Pi's own events whether a turn runs, stops turns, and has Pi run each run's
//! model. The Thalamus extension inside Pi attaches the session through the holder's
//! plugin connection and carries messages: deliveries, each request's render, and the
//! plan's tools and system text. An attach names the launch token its Pi was started with
//! ([`LAUNCH_ENV`]), which ties the session to that Pi's RPC pipe; the holder's record
//! keeps the token's hash, so a later module instance that adopts the Pi takes its attach
//! too. A Pi this instance launched whose attach doesn't come in time is stopped, so no
//! head runs long without the module in control; a refused attach never stops a Pi.
//!
//! The list is a folder of owner-only records in the module's data folder, one per head,
//! managed by `ck-thalamus-harness pi-head add|remove|list --data <module data folder>`.
//! The command works whether the module runs or not; a running module reads the folder
//! every few seconds, starts heads that were added and stops heads that were removed.
//! Each head has its own Pi agent folder, `<data>/pi-heads/<name>/agent`, whose settings
//! turn Pi's compaction and cache warming off. Its `auth.json` must have the Anthropic
//! vault placeholder and may have the Antigravity placeholder, but no credentials.
//!
//! Pi is the only writer of a head's session file: nothing here creates or writes it.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(any(unix, windows))]
mod billing;
#[cfg(any(unix, windows))]
mod compiled;
pub(crate) mod place;
pub(crate) mod released;
pub mod rpc;
#[cfg(any(unix, windows))]
pub mod sessions;
#[cfg(any(unix, windows))]
mod supervise;
#[cfg(all(any(unix, windows), test))]
pub(crate) use supervise::head_digests;
#[cfg(any(unix, windows, test))]
mod held_rpc;
#[cfg(test)]
pub(crate) use held_rpc::held_rpc;
#[cfg(any(unix, windows))]
pub(crate) use supervise::launch_digests;
#[cfg(any(unix, windows))]
pub(crate) use supervise::sweep_session_launches;
#[cfg(any(unix, windows))]
pub(crate) use supervise::{may_run_on, STOP_BOUND};

/// The nine-hex commit prefix used in the extension folder name, for a clean build.
pub(crate) fn build_commit() -> Option<String> {
    commit_of(
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    )
}

/// The nine-hex commit prefix used for a clean build with a full revision.
fn commit_of(revision: &str, state: &str) -> Option<String> {
    (state == "clean"
        && revision.len() == 40
        && revision
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then(|| revision[..9].to_owned())
}
#[cfg(any(unix, windows))]
pub(crate) use supervise::start;
pub use supervise::{on_demand, recovering, Hosted};

#[cfg(all(unix, test))]
pub(crate) fn start_for_import_test(
    fixture: &crate::pi_head::open::tests::Fixture,
    data: &std::path::Path,
    home: &std::path::Path,
    commit: String,
    hosted: crate::config::HostedHeadsConfig,
    secrets: crate::module_secrets::Secrets,
    health: std::sync::Arc<crate::health::Health>,
) -> Hosted {
    use crate::pi_head::open::tests as open_tests;
    let settings = settings_for_test(
        &fixture.endpoint,
        open_tests::epoch(fixture),
        data,
        home,
        commit,
        hosted,
        secrets,
        health,
    );
    supervise::start_with(settings)
}

/// The hosted heads behind a test's endpoint, for the Pi a person installed. Its models are
/// listed too.
#[cfg(all(any(unix, windows), test))]
pub(crate) fn start_persons_for_test(
    fixture: &crate::pi_head::open::tests::Fixture,
    data: &std::path::Path,
    home: &std::path::Path,
    hosted: crate::config::HostedHeadsConfig,
    pi: std::sync::Arc<crate::pi_program::PersonsPi>,
    secrets: crate::module_secrets::Secrets,
    health: std::sync::Arc<crate::health::Health>,
) -> Hosted {
    use crate::pi_head::open::tests as open_tests;
    let mut settings = settings_for_test(
        &fixture.endpoint,
        open_tests::epoch(fixture),
        data,
        home,
        String::new(),
        hosted,
        secrets,
        health,
    );
    settings.commit = None;
    settings.persons = Some(pi);
    settings.vault_relay = Some(crate::vault_relay::HostVault::Unavailable);
    let serves = open_tests::runner(fixture).serves.clone();
    supervise::start_with_catalog(settings, Some(serves))
}

/// The hosted Pis behind `endpoint`, whose model catalog the module reads as it does when it
/// serves.
#[cfg(all(unix, test))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn start_for_move_test(
    endpoint: &std::sync::Arc<crate::pi_head::open::Endpoint>,
    generation: u64,
    data: &std::path::Path,
    home: &std::path::Path,
    commit: String,
    hosted: crate::config::HostedHeadsConfig,
    secrets: crate::module_secrets::Secrets,
) -> Hosted {
    let settings = settings_for_test(
        endpoint,
        generation,
        data,
        home,
        commit,
        hosted,
        secrets,
        Default::default(),
    );
    let serves = crate::runner::serves::State::new(|harness| harness == crate::pi_head::HARNESS);
    supervise::start_with_catalog(settings, Some(std::sync::Arc::new(serves)))
}

#[cfg(all(any(unix, windows), test))]
#[allow(clippy::too_many_arguments)]
fn settings_for_test(
    endpoint: &std::sync::Arc<crate::pi_head::open::Endpoint>,
    generation: u64,
    data: &std::path::Path,
    home: &std::path::Path,
    commit: String,
    hosted: crate::config::HostedHeadsConfig,
    secrets: crate::module_secrets::Secrets,
    health: std::sync::Arc<crate::health::Health>,
) -> supervise::Settings {
    use std::{sync::Arc, time::Duration};
    let (runner, host) = crate::pi_head::open::tests::parts(endpoint);
    let runner = Arc::downgrade(&runner);
    recovering(data, &host);
    supervise::Settings {
        data: data.to_owned(),
        secrets,
        hosted,
        persons: None,
        home: home.to_owned(),
        commit: Some(commit),
        poll: Duration::from_millis(200),
        sessions_max: crate::config::PiConfig::default().sessions_max,
        idle_stop_minutes: crate::config::PiConfig::default().idle_stop_minutes,
        host,
        attach_within: Duration::from_secs(20),
        vault_relay: None,
        generation,
        endpoint: Some(Arc::downgrade(endpoint)),
        health: Some(health),
        hello_wait: Duration::from_secs(10),
        serve_wait: Duration::from_secs(10),
        reask: Duration::from_secs(1),
        compat: Arc::default(),
        catalog_every: supervise::catalog::READ_AGAIN,
        update: supervise::drain::Settings::new(
            runner.clone(),
            crate::config::host_drain_max(crate::config::default_drain_max_minutes()),
        ),
        end_runs: Some(supervise::runner_ends(runner)),
        session_files: Default::default(),
        test_hook: None,
        stdin_unknown: None,
    }
}

pub const SUBCOMMAND: &str = "pi-head";

/// The variable a started Pi finds its launch token in. The extension reads it once and
/// removes it, so the tools Pi runs don't inherit it, and names the token when it
/// attaches (pi-extension/thalamus/head/bootstrap.ts). It isn't a credential: it ties
/// an attach to the RPC pipe of the Pi that was started with it.
pub const LAUNCH_ENV: &str = "THALAMUS_HEAD_LAUNCH";

/// Set to `online` for a Pi whose extension may ask pi.dev for new model lists
/// (`MODEL_LISTS` in the extension's `head/models.ts`). Every hosted Pi is started with
/// `--offline`, so that it looks for nothing on its own, and Pi then sets `PI_OFFLINE` for
/// itself: the extension can't tell from there whether the deployment wants no requests.
pub(crate) const MODEL_LISTS_ENV: &str = "THALAMUS_MODEL_LISTS";

/// The folder of hosted-head records, under the module's data folder.
pub fn folder(data: &Path) -> PathBuf {
    data.join("hosted-heads")
}

/// Where the Pi launcher keeps a record of each running head's process, so the next
/// start finds a child a crashed module left behind.
pub fn inventory(data: &Path) -> PathBuf {
    data.join("hosted-heads-processes")
}

/// A head's own Pi agent folder.
pub fn agent_folder(data: &Path, name: &str) -> PathBuf {
    data.join("pi-heads").join(name).join("agent")
}

fn session_tree(data: &Path) -> PathBuf {
    data.join("pi-sessions")
}

/// Both the record and the reserved tree can be reached by a symlink. Also recognize
/// an already-canonical record if its file has since been removed.
fn under_session_tree(data: &Path, file: &Path) -> bool {
    let tree = session_tree(data);
    let file = fs::canonicalize(file).unwrap_or_else(|_| file.to_path_buf());
    fs::canonicalize(&tree).is_ok_and(|tree| file.starts_with(tree))
        || fs::canonicalize(data).is_ok_and(|data| file.starts_with(session_tree(&data)))
}

/// One listed head.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadRecord {
    pub name: String,
    /// The session file Pi resumes, canonical.
    pub session_file: PathBuf,
    /// The head's Pi agent folder, canonical.
    pub agent_dir: PathBuf,
}

/// A head name: it is also a folder and a file name.
pub fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 40
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
}

fn record_path(folder: &Path, name: &str) -> Result<PathBuf, String> {
    if !valid_name(name) {
        return Err(format!(
            "{name:?} isn't a head name: lowercase letters, digits, - and _, starting with a letter or digit, at most 40"
        ));
    }
    Ok(folder.join(format!("{name}.json")))
}

/// anthropic-auth's vault placeholder in a Pi `auth.json`: an API-key entry whose key is
/// the placeholder anthropic-auth replaces with a vault credential on each request. It
/// is not a credential itself. The match is exact because anthropic-auth's own input
/// check is: any other key, even one that looks like a placeholder, makes it refuse every
/// prompt as the head's own Claude login, and Pi then starts no turn.
pub(crate) const AUTH_PLACEHOLDER: &str = "common-auth-placeholder.anthropic";

fn is_auth_placeholder(entry: &Value, key: &str) -> bool {
    entry.as_object().is_some_and(|fields| fields.len() == 2)
        && entry["type"] == "api_key"
        && entry["key"] == key
}

fn is_claustrum_auth_placeholder(provider: &str, entry: &Value) -> bool {
    // claustrum-auth marks each Pi slot it serves with a placeholder naming that slot.
    // The value carries no secret, and requiring it to name its own slot keeps it from
    // standing in for another provider's entry. No slot list is kept here, so a provider
    // a later claustrum-auth release adds doesn't refuse the next on-demand launch.
    is_auth_placeholder(entry, &format!("cortexkit-claustrum-auth-v1-{provider}"))
}

fn read_json(path: &Path) -> Result<Value, String> {
    let bytes =
        std::fs::read(path).map_err(|error| format!("reading {}: {error}", path.display()))?;
    serde_json::from_slice(&bytes)
        .map_err(|error| format!("{} isn't JSON: {error}", path.display()))
}

/// The head's agent folder must keep Pi from compacting or warming its cache (the
/// session's compaction belongs to its provider, and the extension refuses to attach
/// otherwise) and must hold no credential of its own. On-demand launches share an
/// agent folder, so the next launch must accept the exact non-secret placeholders that
/// Antigravity and claustrum-auth can leave in that folder's `auth.json`.
fn check_agent(agent: &Path) -> Result<(), String> {
    let settings_path = agent.join("settings.json");
    let settings = read_json(&settings_path)?;
    if settings["compaction"]["enabled"] != false {
        return Err(format!(
            "{} must turn compaction off (\"compaction\": {{\"enabled\": false}})",
            settings_path.display()
        ));
    }
    if settings["cacheWarming"] != "off" {
        return Err(format!(
            "{} must turn cache warming off (\"cacheWarming\": \"off\")",
            settings_path.display()
        ));
    }
    let auth_path = agent.join("auth.json");
    let auth = read_json(&auth_path)?;
    let Some(entries) = auth.as_object() else {
        return Err(format!("{} must be a JSON object", auth_path.display()));
    };
    let others: Vec<&str> = entries
        .iter()
        .filter_map(|(provider, entry)| match provider.as_str() {
            "anthropic" => None,
            "google" if is_auth_placeholder(entry, "antigravity-vault-custody") => None,
            provider if is_claustrum_auth_placeholder(provider, entry) => None,
            other => Some(other),
        })
        .collect();
    if !others.is_empty() {
        return Err(format!(
            "{} must hold only vault placeholders; it also holds {}",
            auth_path.display(),
            others.join(", ")
        ));
    }
    if !entries
        .get("anthropic")
        .is_some_and(|entry| is_auth_placeholder(entry, AUTH_PLACEHOLDER))
    {
        return Err(format!(
            "{} must hold anthropic-auth's vault placeholder as its anthropic entry",
            auth_path.display()
        ));
    }
    Ok(())
}

/// Everything `pi-head add` checks before it lists a head: the name, that the session
/// file is a Pi session file, and the head's agent folder. Only reads.
pub fn check(data: &Path, name: &str, session_file: &Path) -> Result<HeadRecord, String> {
    record_path(&folder(data), name)?;
    let file = std::fs::canonicalize(session_file)
        .map_err(|error| format!("no session file at {}: {error}", session_file.display()))?;
    if under_session_tree(data, &file) {
        return Err(format!(
            "{} is reserved for on-demand Pi sessions and cannot be listed as a head",
            file.display()
        ));
    }
    if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
        return Err(format!("{} isn't a file", file.display()));
    }
    let header = thalamus_harness_pi::session_file::read_header(&file).ok_or_else(|| {
        format!(
            "{} isn't a Pi session file: it has no session header",
            file.display()
        )
    })?;
    if !header["cwd"].is_string() {
        return Err(format!(
            "{}'s session header names no working directory",
            file.display()
        ));
    }
    let agent = agent_folder(data, name);
    if !agent.is_dir() {
        return Err(format!(
            "no agent folder at {}; make it first, with a settings.json that sets \"compaction\": {{\"enabled\": false}} and \"cacheWarming\": \"off\", and an auth.json with anthropic-auth's vault placeholder as its anthropic entry and no credentials",
            agent.display()
        ));
    }
    let agent = std::fs::canonicalize(&agent)
        .map_err(|error| format!("reading {}: {error}", agent.display()))?;
    check_agent(&agent)?;
    Ok(HeadRecord {
        name: name.to_owned(),
        session_file: file,
        agent_dir: agent,
    })
}

/// Every listed head by name, and a description of each record that couldn't be read.
pub fn read_records(folder: &Path) -> (BTreeMap<String, HeadRecord>, Vec<String>) {
    let mut records = BTreeMap::new();
    let mut problems = Vec::new();
    let entries = match std::fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return (records, problems),
        Err(error) => {
            problems.push(format!("reading {}: {error}", folder.display()));
            return (records, problems);
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let file_name = entry.file_name();
        let Some(name) = file_name
            .to_str()
            .and_then(|file| file.strip_suffix(".json"))
            .filter(|name| !name.starts_with('.'))
        else {
            continue;
        };
        let record = read_json(&path).and_then(|value| {
            serde_json::from_value::<HeadRecord>(value)
                .map_err(|error| format!("{} isn't a head record: {error}", path.display()))
        });
        match record {
            Ok(record) if record.name == name && valid_name(name) => {
                records.insert(record.name.clone(), record);
            }
            Ok(_) => problems.push(format!(
                "{} names another head than its file name",
                path.display()
            )),
            Err(problem) => problems.push(problem),
        }
    }
    (records, problems)
}

/// Names and paths of listed records that would give a head ownership of an on-demand
/// journal. Keep them in the on-disk listing so an operator can remove or fix them.
pub(crate) fn reserved_records<'a>(
    data: &Path,
    records: impl Iterator<Item = &'a HeadRecord>,
) -> BTreeMap<String, PathBuf> {
    records
        .filter(|head| under_session_tree(data, &head.session_file))
        .map(|head| (head.name.clone(), head.session_file.clone()))
        .collect()
}

pub(crate) fn report_reserved(
    health: &crate::health::Health,
    reserved: &BTreeMap<String, PathBuf>,
) {
    health.host_for(
        "pi-head-listing",
        (!reserved.is_empty()).then(|| {
            reserved
                .iter()
                .map(|(name, file)| {
                    format!(
                        "listed Pi head {name} uses the reserved pi-sessions path {}",
                        file.display()
                    )
                })
                .collect::<Vec<_>>()
                .join("; ")
        }),
        crate::causes::HarnessCause::ProgramNotReady {
            program: Some(crate::causes::Thing("pi")),
        },
    );
}

/// The listing folder's lock file. Its name starts with a dot, so [`read_records`] never
/// reads it as a head.
const LISTING_LOCK: &str = ".listing.lock";

/// Take the listing folder's exclusive lock, held until the answer is dropped. Each
/// change to the listing reads, checks and writes it under this lock, so two `pi-head`
/// commands at once can't both pass the check that no other head names their session
/// file. The lock belongs to the open file, so it orders other processes and other
/// threads of this one alike.
fn lock_listing(folder: &Path) -> Result<std::fs::File, String> {
    let path = folder.join(LISTING_LOCK);
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&path)
        .map_err(|error| format!("opening {}: {error}", path.display()))?;
    file.lock()
        .map_err(|error| format!("locking {}: {error}", path.display()))?;
    Ok(file)
}

/// Write `record` owner-only, replacing nothing: a head already listed under the name,
/// or another head on the same session file, is refused, since two Pis on one session
/// file would both write it.
fn put(folder: &Path, record: &HeadRecord) -> Result<PathBuf, String> {
    let path = record_path(folder, &record.name)?;
    #[cfg(unix)]
    std::fs::create_dir_all(folder)
        .map_err(|error| format!("creating {}: {error}", folder.display()))?;
    #[cfg(windows)]
    broca_owner_only::create_dir_all(folder)
        .and_then(|()| broca_owner_only::repair(folder))
        .map_err(|error| format!("creating private directory {}: {error}", folder.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
    }
    let _listing = lock_listing(folder)?;
    if path.exists() {
        return Err(format!(
            "{} is already listed; remove it first to change it",
            record.name
        ));
    }
    let (listed, _) = read_records(folder);
    if let Some(other) = listed
        .values()
        .find(|other| other.session_file == record.session_file)
    {
        return Err(format!(
            "{} already runs {}",
            other.name,
            record.session_file.display()
        ));
    }
    let bytes = serde_json::to_vec_pretty(record).map_err(|error| error.to_string())?;
    let staged = folder.join(format!(".{}.json.{}", record.name, std::process::id()));
    write_private(&path, &staged, &bytes)?;
    Ok(path)
}

/// Put `bytes` in the owner-only file `path`, replacing it in one step from `staged`, a new
/// file beside it.
fn write_private(path: &Path, staged: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = options
        .open(staged)
        .and_then(|mut out| out.write_all(bytes).and_then(|()| out.sync_all()))
        .and_then(|()| std::fs::rename(staged, path));
    if let Err(error) = written {
        let _ = std::fs::remove_file(staged);
        return Err(format!("writing {}: {error}", path.display()));
    }
    Ok(())
}

fn remove(folder: &Path, name: &str) -> Result<(), String> {
    let path = record_path(folder, name)?;
    // No folder lists no head; otherwise the removal waits out a change in progress.
    let _listing = folder.is_dir().then(|| lock_listing(folder)).transpose()?;
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Err(format!("{name} isn't listed"))
        }
        Err(error) => Err(format!("removing {}: {error}", path.display())),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Add {
        data: PathBuf,
        name: String,
        session_file: PathBuf,
    },
    Remove {
        data: PathBuf,
        name: String,
    },
    List {
        data: PathBuf,
    },
}

const USAGE: &str = "pi-head add --data <module data folder> --name <head> --session-file <file> | remove --data <folder> --name <head> | list --data <folder>";

fn parse(args: Vec<OsString>) -> Result<Action, String> {
    let mut args = args.into_iter();
    let action = args
        .next()
        .ok_or(format!("{USAGE}\n{}", crate::cli::try_help(SUBCOMMAND)))?;
    let sub = action.to_str().unwrap_or("").to_owned();
    let known = matches!(sub.as_str(), "add" | "remove" | "list");
    let try_here = || {
        if known {
            crate::cli::try_subcommand(SUBCOMMAND, &sub)
        } else {
            crate::cli::try_help(SUBCOMMAND)
        }
    };
    let (mut data, mut name, mut session_file) = (None, None, None);
    while let Some(arg) = args.next() {
        let mut value = |flag: &str| {
            args.next().filter(|v| !v.is_empty()).ok_or(format!(
                "{} requires a value\n{}",
                flag,
                try_here()
            ))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => data = Some(PathBuf::from(value("--data")?)),
            Some("--name") if name.is_none() => {
                name = Some(
                    value("--name")?
                        .into_string()
                        .map_err(|_| format!("--name must be text\n{}", try_here()))?,
                )
            }
            Some("--session-file") if session_file.is_none() => {
                session_file = Some(PathBuf::from(value("--session-file")?))
            }
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    if !known {
        return Err(format!(
            "unknown action {}: {USAGE}\n{}",
            action.to_string_lossy(),
            crate::cli::try_help(SUBCOMMAND)
        ));
    }
    let data = data.ok_or(format!(
        "--data <module data folder> is required\n{}",
        try_here()
    ))?;
    match action.to_str() {
        Some("add") => Ok(Action::Add {
            data,
            name: name.ok_or(format!("--name <head> is required\n{}", try_here()))?,
            session_file: session_file
                .ok_or(format!("--session-file <file> is required\n{}", try_here()))?,
        }),
        Some("remove") if session_file.is_none() => Ok(Action::Remove {
            data,
            name: name.ok_or(format!("--name <head> is required\n{}", try_here()))?,
        }),
        Some("list") if name.is_none() && session_file.is_none() => Ok(Action::List { data }),
        _ => Err(format!(
            "{} takes only the flags in: {USAGE}\n{}",
            action.to_string_lossy(),
            try_here()
        )),
    }
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all};

    if let Some(first) = args.first().and_then(|arg| arg.to_str()) {
        if crate::cli::is_subcommand(SUBCOMMAND, first) && crate::cli::contains_help(&args[1..]) {
            if let Some(usage) = crate::cli::subcommand_usage(SUBCOMMAND, first) {
                outln!("{usage}");
                return 0;
            }
        }
    }
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|action| match action {
        Action::Add {
            data,
            name,
            session_file,
        } => {
            let record = check(&data, &name, &session_file)?;
            let path = put(&folder(&data), &record)?;
            Ok(format!(
                "listed {name} in {}: Pi resumes {} with {}; a running module starts it within a few seconds",
                path.display(),
                record.session_file.display(),
                record.agent_dir.display()
            ))
        }
        Action::Remove { data, name } => {
            remove(&folder(&data), &name)?;
            Ok(format!(
                "removed {name}; a running module stops it within a few seconds"
            ))
        }
        Action::List { data } => {
            let (records, problems) = read_records(&folder(&data));
            for problem in problems {
                errln!("pi-head: {problem}");
            }
            for name in released::saved(&folder(&data), &records) {
                errln!("pi-head: {}", released::hint(&name));
            }
            let lines = records
                .values()
                .map(serde_json::to_string)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| format!("couldn't encode the head list: {error}"))?
                .join("\n");
            if !lines.is_empty() {
                write_all(format!("{lines}\n").as_bytes())
                    .map_err(|error| format!("couldn't write the head list: {error}"))?;
            }
            Ok(String::new())
        }
    });
    match result {
        Ok(out) => {
            if !out.is_empty() {
                outln!("{out}");
            }
            0
        }
        Err(error) => {
            errln!("pi-head: {error}");
            2
        }
    }
}

/// On platforms without a Pi launcher, the listed heads are reported but not started.
#[cfg(not(any(unix, windows)))]
pub enum Hosted {}

#[cfg(not(any(unix, windows)))]
impl Hosted {
    pub async fn shutdown(self) {
        match self {}
    }
    pub async fn release(self) {
        match self {}
    }
    pub fn let_go(self) {
        match self {}
    }
}

#[cfg(not(any(unix, windows)))]
pub(crate) const UNSUPPORTED: &str = "Hosted Pi is not supported on this platform";

#[cfg(not(any(unix, windows)))]
pub(crate) fn launch_digests(
    root: &Path,
    hosted: Option<&crate::config::HostedHeadsConfig>,
    _home: Option<&Path>,
    _commit: Option<&str>,
    only: Option<&str>,
) -> BTreeMap<String, crate::holder_launch::compat::Expectation> {
    if hosted.is_none() {
        return BTreeMap::new();
    }
    read_records(&folder(root))
        .0
        .into_keys()
        .map(|name| format!("pi-head:{name}"))
        .filter(|id| only.is_none_or(|only| id == only))
        .map(|id| {
            (
                id,
                crate::holder_launch::compat::Expectation::unmeasurable(UNSUPPORTED.to_owned()),
            )
        })
        .collect()
}

#[cfg(not(any(unix, windows)))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn start(
    _data: PathBuf,
    _secrets: crate::module_secrets::Secrets,
    _config: Option<crate::config::HostedHeadsConfig>,
    _persons: Option<std::sync::Arc<crate::pi_program::PersonsPi>>,
    _host: std::sync::Arc<crate::pi_head::PiHeadHost>,
    _vault_relay: Option<crate::vault_relay::HostVault>,
    _generation: u64,
    _compat: std::sync::Arc<crate::holder_launch::compat::Compat>,
    _endpoint: std::sync::Weak<crate::pi_head::open::Endpoint>,
    health: std::sync::Arc<crate::health::Health>,
    _runner: std::sync::Weak<crate::runner::Runner>,
    _drain_max_minutes: u32,
    _sessions_max: u32,
    _idle_stop_minutes: u32,
) -> Result<std::convert::Infallible, crate::Error> {
    health.host_for(
        crate::pi_head::HARNESS,
        Some(UNSUPPORTED.into()),
        crate::causes::HarnessCause::ProgramNotForSystem {
            program: crate::causes::Thing("pi"),
        },
    );
    Err(std::io::Error::new(std::io::ErrorKind::Unsupported, UNSUPPORTED).into())
}

#[cfg(test)]
mod tests;
