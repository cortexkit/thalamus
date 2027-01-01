//! The launch and plugin digests a holder records for its host,
//! so a later build can tell whether it would launch the host the same way.
//!
//! The two digests are judged differently ([`Verdict`]). The plugin digest (the content of
//! this build's plugin or Pi extension) must be the recorded one for this build to serve
//! the host. The launch digest (executable, arguments, environment, host settings, auth
//! plugins and logins) may differ: the host keeps running its settings, and takes this
//! build's at its next launch. Each digest is computed from the build and its configuration
//! alone, so a build computes it without launching anything: a start judges each held host
//! by it ([`super::compat`]), a drain `restart` asks the next build whether it adopts the
//! held hosts ([`next_instance_adopts`]), and `launch-digests` prints it for staging.
//!
//! What the launch digest covers, per host kind:
//! - OpenCode 2 (`crate::opencode2::launch_facts`): the executable's content; the server's
//!   argument template; the variables the configuration gives its plugins
//!   (`opencode2.hosts.env`, as the vault relay rewrites them, without the relay's address
//!   and token); the provider configuration; the disabled built-in tools; native tools off
//!   and the runner's own compaction; each auth plugin's path and content; whether the vault
//!   accessor plugin loads; the `auth.json` entries; and the unattended logins.
//! - A hosted Pi head (`crate::pi_hosted::launch_facts`): Pi's executable and Node's
//!   content; the head's session file and agent folder; the variables the configuration
//!   gives its extensions (`pi.hosted_heads.env`, as the relay rewrites them); the person's
//!   home and the anthropic-auth file path; and the sign-in packages' paths, contents and
//!   load order.
//!
//! It never covers per-launch secrets and tokens (Pi's launch token, the vault relay's
//! token and address), what a holder assigns (the plugin's link and its token's pipe, the
//! server's password and port), the build commit (the per-commit Pi extension folder is the
//! plugin, covered by the plugin digest instead), or the holder's and keeper's executable.
//! The variables the module itself inherits are not covered either: they are the daemon's,
//! not the host's configuration.
//!
//! The plugin digest is the content of the host-loaded folder: the fixed loader when
//! configured, otherwise OpenCode 2's bridge plugin or a Pi head's extension. With a loader,
//! implementation changes keep the host, but changed launch settings replace it.

mod kept;

use super::compat::{Digests, Expectation, Source};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

/// The digest algorithm's version, recorded beside the digests: a build that computes them
/// another way (another field set, another encoding) names a new one, and a start judges a
/// held host's digests only against the same algorithm.
pub const ALGORITHM: &str = "thalamus-launch-digest/1";

/// The subcommand that prints this build's digests for a module data folder.
pub const SUBCOMMAND: &str = "launch-digests";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `sha256:<hex>` of the launch facts `facts`, as canonical JSON (object members sorted).
pub fn launch_digest(facts: &serde_json::Value) -> String {
    let bytes = serde_json::to_vec(facts).expect("JSON values serialize");
    format!("sha256:{}", hex(&Sha256::digest(bytes)))
}

static KEPT: std::sync::LazyLock<kept::Kept> = std::sync::LazyLock::new(Default::default);

/// The file in the module's data folder that spares the next start the reading of unchanged
/// program files ([`kept`]).
const KEPT_FILE: &str = "launch-files.json";

/// `sha256:<hex>` of the file at `path`'s content, following links. A file is read again only
/// after it changed ([`kept`]). This tells an update from no update; it's no proof of where
/// a file comes from.
pub fn file_digest(path: &Path) -> io::Result<String> {
    KEPT.digest(path, std::time::SystemTime::now())
        .map(|(digest, _)| digest)
}

/// Run `measure`, which asks for the checksums of the files that hosts are launched from, for
/// the instance that serves the data folder `root`: it takes over what the start before read
/// and leaves its own for the next one.
pub(crate) fn with_kept_files<T>(root: &Path, measure: impl FnOnce() -> T) -> T {
    let file = root.join(KEPT_FILE);
    KEPT.take_over(&file);
    let measured = measure();
    if let Err(error) = KEPT.leave(&file) {
        tracing::warn!(target: "lifecycle", %error, path = %file.display(),
            "the checksums of the launch files weren't kept; the next start reads the files again");
    }
    measured
}

/// Use the checksums that the instance serving the data folder `root` left ([`with_kept_files`]),
/// and leave none.
pub(crate) fn use_kept_files(root: &Path) {
    KEPT.take_over(&root.join(KEPT_FILE));
}

/// `sha256:<hex>` of everything under `path`: each entry's path relative to it, in sorted
/// order, with each file's content digest. Links are followed, each folder at most once.
/// A plain file is digested as [`file_digest`].
pub fn content_digest(path: &Path) -> io::Result<String> {
    if !std::fs::metadata(path)?.is_dir() {
        return file_digest(path);
    }
    let mut hasher = Sha256::new();
    let mut seen = std::collections::BTreeSet::new();
    walk(path, Path::new(""), &mut hasher, &mut seen)?;
    Ok(format!("sha256:{}", hex(&hasher.finalize())))
}

fn walk(
    dir: &Path,
    relative: &Path,
    hasher: &mut Sha256,
    seen: &mut std::collections::BTreeSet<PathBuf>,
) -> io::Result<()> {
    if !seen.insert(std::fs::canonicalize(dir)?) {
        return Ok(());
    }
    let mut entries: Vec<_> = std::fs::read_dir(dir)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<io::Result<_>>()?;
    entries.sort();
    for name in entries {
        let path = dir.join(&name);
        let relative = relative.join(&name);
        let name = relative.to_string_lossy();
        if std::fs::metadata(&path)?.is_dir() {
            hasher.update(format!("d {}\n", name.len()));
            hasher.update(name.as_bytes());
            walk(&path, &relative, hasher, seen)?;
        } else {
            hasher.update(format!("f {}\n", name.len()));
            hasher.update(name.as_bytes());
            hasher.update(file_digest(&path)?.as_bytes());
        }
    }
    Ok(())
}

/// The digests this build's configuration in the module data folder `root` gives each host
/// it would hold, by host id: the shared OpenCode 2 server's, and each listed hosted Pi
/// head's. A configured host whose digests can't both be computed now is left out; [`expectations`] keeps it,
/// with the reason.
pub(crate) fn expected(
    root: &Path,
    config: std::sync::Arc<crate::config::LaunchConfig>,
) -> BTreeMap<String, Digests> {
    let config = config
        .cached_model_paths(root, &crate::catalog_trust::Checker::open(root))
        .map(|paths| std::sync::Arc::new(config.with_model_paths(&paths)))
        .unwrap_or(config);
    measured(expectations(&source(root, config)))
}

/// Where this build measures the expectations of the hosts in the module data folder
/// `root`: the person's home folder its hosted heads run in (`HOME`, as the daemon started
/// the module), and this build's commit.
///
/// An OpenCode or a Pi without a section in `config.json` is looked up here, so the source
/// describes the ones installed now.
pub(crate) fn source(root: &Path, config: std::sync::Arc<crate::config::LaunchConfig>) -> Source {
    let config = match config.finds_opencode2 || config.finds_pi() {
        true => std::sync::Arc::new(config.with_installed(root)),
        false => config,
    };
    Source {
        root: root.to_owned(),
        home: std::env::var_os("HOME")
            .filter(|home| !home.is_empty())
            .map(PathBuf::from),
        commit: crate::pi_hosted::build_commit(),
        config,
    }
}

/// What this build's configuration in the module data folder `root` expects of each host it
/// would hold, by host id ([`Expectation`]): each digest, or why it can't be computed. A
/// host the configuration doesn't name is left out.
pub(crate) fn expectations(source: &Source) -> BTreeMap<String, Expectation> {
    expectations_with(
        &source.root,
        &source.config,
        source.home.as_deref(),
        source.commit.as_deref(),
    )
}

/// The hosts of `expectations` whose two digests could both be computed.
fn measured(expectations: BTreeMap<String, Expectation>) -> BTreeMap<String, Digests> {
    expectations
        .into_iter()
        .filter_map(|(host, expectation)| Some((host, expectation.measured()?)))
        .collect()
}

/// [`expected`] for the hosted heads of a person whose home folder is `home`, run by a
/// build of `commit`.
#[cfg(test)]
#[cfg(unix)]
pub(crate) fn expected_with(
    root: &Path,
    config: &crate::config::LaunchConfig,
    home: Option<&Path>,
    commit: Option<&str>,
) -> BTreeMap<String, Digests> {
    measured(expectations_with(root, config, home, commit))
}

/// [`expectations`] for the hosted heads of a person whose home folder is `home`, run by a
/// build of `commit`. A configuration that can't be read leaves it unknown whether the
/// host is configured, so it counts as configured with neither digest measurable.
fn expectations_with(
    root: &Path,
    config: &crate::config::LaunchConfig,
    home: Option<&Path>,
    commit: Option<&str>,
) -> BTreeMap<String, Expectation> {
    let mut expectations = BTreeMap::new();
    if let Some(opencode2) = &config.opencode2 {
        let expectation = opencode2_expectation(root, config, opencode2);
        if crate::opencode2::expects_workers(root, opencode2) {
            expectations.insert(
                crate::opencode2::held::WORKERS_HOST_ID.to_owned(),
                expectation.clone(),
            );
        }
        expectations.insert(crate::opencode2::held::HOST_ID.to_owned(), expectation);
    }
    expectations.extend(crate::pi_hosted::launch_digests(
        root,
        config.pi.as_ref().and_then(|pi| pi.hosted_heads.as_ref()),
        home,
        commit,
        None,
    ));
    expectations
}

/// The expectation of the one host `host` that `source` names, measured now; `None` when
/// the configuration doesn't name it.
pub fn expectation_of(source: &Source, host: &str) -> Option<Expectation> {
    if host == crate::opencode2::held::HOST_ID {
        return source
            .config
            .opencode2
            .as_ref()
            .map(|opencode2| opencode2_expectation(&source.root, &source.config, opencode2));
    }
    if host == crate::opencode2::held::WORKERS_HOST_ID {
        return source
            .config
            .opencode2
            .as_ref()
            .filter(|config| crate::opencode2::expects_workers(&source.root, config))
            .map(|opencode2| opencode2_expectation(&source.root, &source.config, opencode2));
    }
    crate::pi_hosted::launch_digests(
        &source.root,
        source
            .config
            .pi
            .as_ref()
            .and_then(|pi| pi.hosted_heads.as_ref()),
        source.home.as_deref(),
        source.commit.as_deref(),
        Some(host),
    )
    .remove(host)
}

/// Measure the shared OpenCode 2 server's launch and plugin independently.
fn opencode2_expectation(
    root: &Path,
    launch: &crate::config::LaunchConfig,
    config: &crate::opencode2::Config,
) -> Expectation {
    let found = launch.finds_opencode2;
    let launch = crate::opencode2::launch_facts(config, true)
        .map(|facts| launch_digest(&facts))
        .map_err(|error| format!("the OpenCode 2 server's launch can't be read: {error}"));
    let bundled = crate::runtime_trees::RuntimeTree::OpenCode2;
    let loaded = config.loaded_plugin();
    let plugin = if found {
        Ok(crate::opencode2::installed::plugin_digest())
    } else if loaded == bundled.folder(root) {
        Ok(bundled.content_digest().into())
    } else {
        content_digest(loaded)
            .map_err(|error| format!("the OpenCode 2 plugin folder {}: {error}", loaded.display()))
    };
    Expectation {
        algorithm: ALGORITHM.into(),
        launch,
        plugin,
        replace_changed_launch: true,
    }
}

/// The held hosts in `root` this build must not keep across a restart into itself: only
/// those the next start can neither adopt nor replace, which are those whose protocols this
/// build doesn't serve. Every other host is kept for the next start to judge alone:
/// - one to replace (its plugin digest differs, [`Verdict::Replace`]): the next start stops
///   that host through its holder and launches it fresh, and every other host's turns go
///   on;
/// - one to leave (this build's plugin digest can't be computed, [`Verdict::Leave`]): it is
///   already unadopted in this instance, by the same measurement, and stays so in the next
///   until its plugin can be measured;
/// - one launched with other settings ([`Verdict::AdoptFlagged`]) is adopted, and one this
///   build's configuration doesn't name any more is left to the hosts' own reconcile.
///
/// Records proven Gone, and records that can't be read, don't count.
pub fn not_adoptable(root: &Path) -> Vec<String> {
    let compat = super::compat::Compat::this_build();
    let dir = thalamus_holder::holders_dir(root);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut refused = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json")
            || entry.file_name().to_string_lossy().starts_with('.')
        {
            continue;
        }
        let Ok(Some(record)) = thalamus_holder::record::read_record(&path) else {
            continue;
        };
        if thalamus_holder::record::absence(&record) == thalamus_holder::record::Absence::Gone {
            continue;
        }
        refused.extend(compat.problems(&record));
    }
    refused
}

/// The path the daemon launches this module from, as it was when this instance started:
/// a deploy may put another build there while this one runs.
static PLACED_IMAGE: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();

/// Note the path this instance was launched from ([`PLACED_IMAGE`]). Call it early at start,
/// before a deploy can have replaced the file.
pub fn note_placed_image() {
    PLACED_IMAGE.get_or_init(|| std::env::current_exe().ok());
}

/// The path this instance was launched from ([`PLACED_IMAGE`]), for a program outside the
/// module that starts it by that path later: after a deploy replaced the file,
/// `current_exe` names a file that is gone on Linux (`... (deleted)`). A process that noted
/// no path uses its current one.
pub fn placed_image() -> io::Result<PathBuf> {
    match PLACED_IMAGE.get() {
        Some(Some(placed)) => Ok(placed.clone()),
        _ => std::env::current_exe(),
    }
}

/// How long the next build's `stage-compatibility` may take at a restart, at most: the
/// restart's own stop still has to fit inside the drain deadline after it.
pub const NEXT_BUILD_CHECK_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Whether a restart may keep the held hosts in `root` for the instance the daemon starts
/// next, or why not. That instance runs the executable at this instance's placed path
/// ([`note_placed_image`]), which a deploy may have replaced.
/// - The same image as this instance runs: the next instance is this build, so the hosts
///   are kept unless one of them speaks a protocol this build doesn't serve
///   ([`not_adoptable`]); a host to replace is replaced by the next start alone.
/// - Another image: only that build can say whether it adopts them, so its
///   `stage-compatibility` judges the held records against the configuration it will start
///   with, within `bound`. Only an answer of `restart` keeps the hosts; a `terminal` or
///   `refused` answer, a failed or unparsable run, a build without the command, or no
///   answer within `bound` stops them.
///
/// The hashing runs on the blocking pool, never on the task that polls the control loop.
pub(crate) async fn next_instance_adopts(
    root: &Path,
    bound: std::time::Duration,
    config: std::sync::Arc<crate::config::LaunchConfig>,
) -> Result<(), String> {
    let placed = PLACED_IMAGE
        .get()
        .cloned()
        .flatten()
        .ok_or("the path this module was launched from isn't known")?;
    let running = thalamus_host_supervisor::self_executable()
        .map_err(|error| format!("this instance's own image can't be found: {error}"))?;
    next_instance_adopts_with(root, &placed, &running, bound, config).await
}

/// [`next_instance_adopts`] with the next instance launched from `placed` and this instance
/// running `running`. What becomes of each held host is logged, one line per host
/// ([`restart_plan`]), whichever way the answer goes.
pub(crate) async fn next_instance_adopts_with(
    root: &Path,
    placed: &Path,
    running: &Path,
    bound: std::time::Duration,
    config: std::sync::Arc<crate::config::LaunchConfig>,
) -> Result<(), String> {
    let (answer, decision) = next_instance_answer(root, placed, running, bound).await;
    let plan = {
        let (root, answer, decision) = (root.to_owned(), answer.clone(), decision.clone());
        tokio::task::spawn_blocking(move || restart_plan(&root, &answer, decision.as_ref(), config))
            .await
            .unwrap_or_default()
    };
    for host in plan {
        tracing::info!(target: "lifecycle", host = %host.host, fate = host.fate, why = %host.why,
            "a held host at this restart");
    }
    answer
}

/// [`next_instance_adopts_with`]'s answer, and the next build's decision when another
/// build gave one.
async fn next_instance_answer(
    root: &Path,
    placed: &Path,
    running: &Path,
    bound: std::time::Duration,
) -> (Result<(), String>, Option<serde_json::Value>) {
    let same = {
        let (placed, running) = (placed.to_owned(), running.to_owned());
        match tokio::task::spawn_blocking(move || same_image(&placed, &running))
            .await
            .map_err(|error| error.to_string())
        {
            Ok(Ok(same)) => same,
            Ok(Err(error)) | Err(error) => return (Err(error), None),
        }
    };
    if same {
        let root = root.to_owned();
        let refused = match tokio::task::spawn_blocking(move || not_adoptable(&root)).await {
            Ok(refused) => refused,
            Err(error) => return (Err(error.to_string()), None),
        };
        return if refused.is_empty() {
            (Ok(()), None)
        } else {
            (Err(refused.join("; ")), None)
        };
    }
    let mut command = tokio::process::Command::new(placed);
    thalamus_holder::isolate_environment(command.as_std_mut());
    command
        .arg("stage-compatibility")
        .arg("--holders")
        .arg(thalamus_holder::holders_dir(root))
        .arg("--data")
        .arg(root)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return (
                Err(format!(
                    "the next build {} can't be run: {error}",
                    placed.display()
                )),
                None,
            )
        }
    };
    let output = match tokio::time::timeout(bound, child.wait_with_output()).await {
        Err(_) => {
            return (
                Err(format!("the next build gave no placement within {bound:?}")),
                None,
            )
        }
        Ok(Err(error)) => {
            return (
                Err(format!("the next build's placement can't be read: {error}")),
                None,
            )
        }
        Ok(Ok(output)) => output,
    };
    let decision = serde_json::from_slice::<serde_json::Value>(&output.stdout).ok();
    let placement = decision
        .as_ref()
        .and_then(|decision| decision["placement"].as_str().map(str::to_owned));
    let answer = match (output.status.success(), placement.as_deref()) {
        (true, Some("restart")) => Ok(()),
        (_, Some(placement)) => Err(format!(
            "the next build answers {placement}: {}",
            String::from_utf8_lossy(&output.stdout).trim()
        )),
        (_, None) => Err(format!(
            "the next build gave no placement ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    };
    (answer, decision)
}

/// What becomes of one held host at a restart ([`restart_plan`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostAtRestart {
    pub host: String,
    /// `kept`: the next instance adopts it as it runs. `replaced`: the next instance stops
    /// it alone and launches it fresh. `stopped`: this stop ends it, with every other host.
    /// `unaccounted`: its record can't be read (damaged, or written by a later build), so
    /// neither this instance nor the next can adopt, replace or stop it; it may still run.
    pub fate: &'static str,
    pub why: String,
}

/// Each held host in `root` (every record not proven Gone) and what the restart answered
/// `answer` does with it. `decision` is the next build's `stage-compatibility` answer when
/// another build gave one; without it (the next instance is this build) each host is
/// judged as this build's own start would judge it. A restart that stops the hosts stops
/// every one, each named with its own reason when it has one and the restart's otherwise.
pub(crate) fn restart_plan(
    root: &Path,
    answer: &Result<(), String>,
    decision: Option<&serde_json::Value>,
    config: std::sync::Arc<crate::config::LaunchConfig>,
) -> Vec<HostAtRestart> {
    let Ok(entries) = std::fs::read_dir(thalamus_holder::holders_dir(root)) else {
        return Vec::new();
    };
    let mut held: Vec<thalamus_holder::record::HolderRecord> = Vec::new();
    let mut unaccounted = Vec::new();
    for path in entries.flatten().map(|entry| entry.path()) {
        if path.extension().is_none_or(|ext| ext != "json")
            || path
                .file_name()
                .is_none_or(|name| name.to_string_lossy().starts_with('.'))
        {
            continue;
        }
        match thalamus_holder::record::read_record(&path) {
            Ok(Some(record))
                if thalamus_holder::record::absence(&record)
                    != thalamus_holder::record::Absence::Gone =>
            {
                held.push(record)
            }
            Ok(_) => {}
            Err(error) => unaccounted.push(HostAtRestart {
                host: path
                    .file_stem()
                    .map(|stem| stem.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                fate: "unaccounted",
                why: format!("its holder record can't be read: {error}"),
            }),
        }
    }
    held.sort_by(|a, b| a.host_id.cmp(&b.host_id));
    let compat = decision
        .is_none()
        .then(|| crate::wire::start_compat(root, config));
    // The next build's reasons that name `host`, from its decision's list `member`.
    let named = |host: &str, member: &str| -> Option<String> {
        let prefix = format!("{host}:");
        decision?[member]
            .as_array()?
            .iter()
            .filter_map(serde_json::Value::as_str)
            .find(|reason| {
                reason
                    .strip_prefix(super::compat::DRAIN_PREFIX)
                    .unwrap_or(reason)
                    .starts_with(&prefix)
            })
            .map(str::to_owned)
    };
    let mut plan: Vec<HostAtRestart> = held
        .into_iter()
        .map(|record| {
            let host = record.host_id.clone();
            let (verdict, own) = match &compat {
                Some(compat) => {
                    let problems = compat.problems(&record);
                    match compat.verdict(&record) {
                        _ if !problems.is_empty() => ("stopped", Some(problems.join("; "))),
                        super::compat::Verdict::Replace(why) => ("replaced", Some(why)),
                        super::compat::Verdict::Leave(why) => (
                            "kept",
                            Some(format!("left unadopted until it can be measured: {why}")),
                        ),
                        super::compat::Verdict::AdoptFlagged(why) => ("kept", Some(why)),
                        super::compat::Verdict::Drain(why) => (
                            "kept",
                            Some(format!("{}{why}", super::compat::DRAIN_PREFIX)),
                        ),
                        _ => ("kept", None),
                    }
                }
                None => {
                    let stopping = ["protocols", "digests", "unmeasured"]
                        .iter()
                        .find_map(|member| named(&host, member));
                    match (stopping, named(&host, "replaced"), named(&host, "flagged")) {
                        (Some(why), _, _) => ("stopped", Some(why)),
                        (None, Some(why), _) => ("replaced", Some(why)),
                        (None, None, flagged) => ("kept", flagged),
                    }
                }
            };
            match answer {
                Err(why) => HostAtRestart {
                    host,
                    fate: "stopped",
                    why: own
                        .filter(|_| verdict == "stopped")
                        .unwrap_or_else(|| format!("the restart stops every host: {why}")),
                },
                Ok(()) => HostAtRestart {
                    host,
                    fate: verdict,
                    why: own.unwrap_or_else(|| "adopted as it runs".into()),
                },
            }
        })
        .collect();
    plan.extend(unaccounted);
    plan.sort_by(|a, b| a.host.cmp(&b.host));
    plan
}

/// Whether the files at `placed` and `running` are the same image: the same file, or the
/// same content.
fn same_image(placed: &Path, running: &Path) -> Result<bool, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(a), Ok(b)) = (std::fs::metadata(placed), std::fs::metadata(running)) {
            if (a.dev(), a.ino()) == (b.dev(), b.ino()) {
                return Ok(true);
            }
        }
    }
    let placed = file_digest(placed).map_err(|error| {
        format!(
            "the placed executable {} can't be read: {error}",
            placed.display()
        )
    })?;
    let running = file_digest(running)
        .map_err(|error| format!("this instance's own image can't be read: {error}"))?;
    Ok(placed == running)
}

/// What `launch-digests --data <module data folder>` prints: the algorithm and each host's
/// digests, as JSON.
fn report(root: &Path, config: crate::config::LaunchConfig) -> serde_json::Value {
    report_of(expected(root, std::sync::Arc::new(config)))
}

/// The report of `digests`, by host id.
pub fn report_of(digests: BTreeMap<String, Digests>) -> serde_json::Value {
    serde_json::json!({
        "algorithm": ALGORITHM,
        "hosts": digests
            .into_iter()
            .map(|(host, digests)| (host, serde_json::json!({
                "launch": digests.launch,
                "plugin": digests.plugin,
            })))
            .collect::<serde_json::Map<_, _>>(),
    })
}

/// Run `launch-digests` with `args`, the arguments after the subcommand. Launches nothing
/// and writes nothing.
pub fn run(args: Vec<std::ffi::OsString>, user_path: &Path) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let mut args = args.into_iter();
    let root = match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(root), None) if flag == "--data" => PathBuf::from(root),
        (Some(flag), _, _) if flag.to_str().is_some_and(|s| s.starts_with('-')) => {
            errln!(
                "unknown argument: {}\n{}",
                flag.to_string_lossy(),
                crate::cli::try_help(SUBCOMMAND)
            );
            return 2;
        }
        _ => {
            errln!(
                "--data <module data folder> is required\n{}",
                crate::cli::try_help(SUBCOMMAND)
            );
            return 2;
        }
    };
    let config = match crate::config::LaunchConfig::read_for_offline(
        &root,
        &crate::config::config_path(&root),
        user_path,
    ) {
        Ok(config) => config,
        Err(error) => {
            errln!("refusing: {error}");
            return 1;
        }
    };
    match write_all(format!("{}\n", report(&root, config)).as_bytes()) {
        Ok(()) => 0,
        Err(error) => {
            errln!("{SUBCOMMAND}: couldn't write the digests: {error}");
            1
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
