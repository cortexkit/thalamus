//! The launch and plugin digests a holder records for its host (design §1, `launch_digest`),
//! so a later build can tell whether it would launch the host the same way.
//!
//! A held host is kept across a restart only while the incoming build would launch it
//! exactly as it runs: same executable, arguments, environment, host settings, auth plugins
//! and logins (the launch digest), and the same plugin content (the plugin digest). Each
//! digest is computed from the build and its configuration alone, so a build computes it
//! without launching anything: a start's preflight compares it with what each holder
//! recorded ([`super::compat`]), a drain `restart` compares it with what is held now
//! ([`differs_from_held`]), and `launch-digests` prints it for staging.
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
//!   home and the anthropic-auth file path; and the anthropic-auth package's path and
//!   content.
//!
//! It never covers per-launch secrets and tokens (Pi's launch token, the vault relay's
//! token and address), what a holder assigns (the plugin's link and its token's pipe, the
//! server's password and port), the build commit (the per-commit Pi extension folder is the
//! plugin, covered by the plugin digest instead), or the holder's and keeper's executable.
//! The variables the module itself inherits are not covered either: they are the daemon's,
//! not the host's configuration.
//!
//! The plugin digest is the content of the plugin folder: OpenCode 2's bridge plugin
//! folder, or a Pi head's extension folder.

use super::compat::Digests;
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

/// `sha256:<hex>` of the file at `path`'s content, following links.
pub fn file_digest(path: &Path) -> io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    io::copy(&mut file, &mut hasher)?;
    Ok(format!("sha256:{}", hex(&hasher.finalize())))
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
/// head's. A host whose launch can't be resolved now (its executable missing, no extension
/// placed for this build) is left out: no record of it can then be judged by digest.
pub fn expected(root: &Path) -> BTreeMap<String, Digests> {
    let home = std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from);
    expected_with(
        root,
        home.as_deref(),
        crate::pi_hosted::build_commit().as_deref(),
    )
}

/// [`expected`] for the hosted heads of a person whose home folder is `home`, run by a
/// build of `commit`.
pub fn expected_with(
    root: &Path,
    home: Option<&Path>,
    commit: Option<&str>,
) -> BTreeMap<String, Digests> {
    let mut digests = BTreeMap::new();
    let relay = crate::config::VaultRelayConfig::read(root)
        .map(|config| config.enabled)
        .unwrap_or(false);
    match crate::opencode2::configured(root) {
        Ok(Some(config)) => match crate::opencode2::launch_digests(&config, relay) {
            Ok(found) => {
                digests.insert(crate::opencode2::held::HOST_ID.to_owned(), found);
            }
            Err(error) => {
                tracing::warn!(target: "lifecycle", %error, "the OpenCode 2 server's digests can't be computed");
            }
        },
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(target: "lifecycle", %error, "the OpenCode 2 configuration can't be read for its digests");
        }
    }
    digests.extend(crate::pi_hosted::launch_digests(root, relay, home, commit));
    digests
}

/// The held hosts whose recorded digests differ from what `root`'s configuration gives
/// them now, each named with the difference. A host this build's configuration doesn't name
/// any more is left to the hosts' own reconcile. Records proven Gone don't count.
pub fn differs_from_held(root: &Path) -> Vec<String> {
    let mut compat = super::compat::Compat::this_build();
    compat.digests = expected(root);
    let dir = super::holders_dir(root);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut differs = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json")
            || entry.file_name().to_string_lossy().starts_with('.')
        {
            continue;
        }
        let Ok(Some(record)) = super::record::read_record(&path) else {
            continue;
        };
        if super::record::absence(&record) == super::record::Absence::Gone {
            continue;
        }
        let Some(expected) = compat.digests.get(&record.host_id) else {
            continue;
        };
        let recorded = Digests {
            algorithm: record.digest_algorithm.clone().unwrap_or_default(),
            launch: record.launch_digest.clone(),
            plugin: record.plugin.digest.clone(),
        };
        if &recorded != expected {
            differs.push(format!(
                "{}: held as {recorded:?}, configured as {expected:?}",
                record.host_id
            ));
        }
    }
    differs
}

/// What `launch-digests --data <module data folder>` prints: the algorithm and each host's
/// digests, as JSON.
pub fn report(root: &Path) -> serde_json::Value {
    report_of(expected(root))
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
pub fn run(args: Vec<std::ffi::OsString>) -> i32 {
    let mut args = args.into_iter();
    let root = match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(root), None) if flag == "--data" => PathBuf::from(root),
        _ => {
            eprintln!("usage: {SUBCOMMAND} --data <module data folder>");
            return 2;
        }
    };
    println!("{}", report(&root));
    0
}

#[cfg(test)]
mod tests;
