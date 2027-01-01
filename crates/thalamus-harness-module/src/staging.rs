//! Placement checks read records, never a holder secret or the store. Start-time preflight
//! still authenticates each holder; staging must not attach, displace or change one.
//!
//! Each held record not proven Gone is judged as the candidate's start would judge it
//! ([`Compat::problems`], [`Compat::verdict`]):
//! - a protocol the candidate doesn't serve, or no protocols recorded, needs a terminal
//!   placement, which ends every holder before the candidate starts;
//! - a host the candidate doesn't configure needs a terminal placement too, except for
//!   on-demand Pi sessions, which startup reconciles from their stored sessions;
//! - a host the candidate would replace (its plugin digest or digest algorithm differs)
//!   allows a restart: the candidate's start stops that host alone through its holder and
//!   launches it fresh, so that host's turns end at the restart and every other host's go
//!   on (`replaced`);
//! - a host that needs the relay but has no per-launch capability marker also allows a
//!   restart: its turns drain before it is replaced (`replaced`). Staging cannot check
//!   the saved capability itself; live startup checks Claustrum.
//! - a host the candidate would adopt, flagged or not, allows a restart;
//! - a host whose plugin digest the candidate can't compute, or records that can't be
//!   read, refuse the card: nothing could be measured to place it on.

use crate::holder_launch::compat::{Compat, Verdict};
use serde::Serialize;
use std::path::Path;
use thalamus_holder::record;

/// The subcommand name, shared with the command table and dispatch.
pub const SUBCOMMAND: &str = "stage-compatibility";

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    Restart,
    Terminal,
    Refused,
}

#[derive(Debug, Serialize)]
pub struct Decision {
    pub placement: Placement,
    /// Protocols the candidate doesn't serve: each needs a terminal placement.
    pub protocols: Vec<String>,
    /// Held hosts with neither a candidate digest nor on-demand recovery need a terminal placement.
    pub digests: Vec<String>,
    /// Hosts the candidate would replace after restart. A host missing the relay marker
    /// drains existing turns before replacement if its plugin can still be served.
    pub replaced: Vec<String>,
    /// Hosts whose plugin digest the candidate can't compute: each refuses the card.
    pub unmeasured: Vec<String>,
    /// Hosts the candidate would adopt although they run settings it wouldn't launch them
    /// with: they allow a restart, and get those settings after draining or at another launch.
    pub flagged: Vec<String>,
}

/// Read only the JSON records under `holders`. Unknown process identities remain in the
/// comparison; only proof that every recorded process is gone permits ignoring a record.
pub fn check(holders: &Path, candidate: &Compat) -> Result<Decision, String> {
    let mut decision = Decision {
        placement: Placement::Restart,
        protocols: Vec::new(),
        digests: Vec::new(),
        replaced: Vec::new(),
        unmeasured: Vec::new(),
        flagged: Vec::new(),
    };
    let entries = match std::fs::read_dir(holders) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(decide(decision));
        }
        Err(error) => return Err(format!("holder records: {error}")),
    };
    for entry in entries {
        let path = entry.map_err(|error| error.to_string())?.path();
        if path.extension().is_none_or(|ext| ext != "json")
            || path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        {
            continue;
        }
        let Some(found) = record::read_record(&path).map_err(|error| error.to_string())? else {
            continue;
        };
        if record::absence(&found) == record::Absence::Gone {
            continue;
        }
        if found.plugin.protocols_in_use.is_empty() {
            decision.protocols.push(format!("{}: plugin protocol inventory is unknown (empty protocols_in_use); terminal placement is required", found.host_id));
        }
        decision.protocols.extend(candidate.problems(&found));
        let verdict = candidate.verdict_at(&found, Some(holders));
        if !found.relay_provisioned
            && candidate.expects_relay(&found)
            && path.file_stem().and_then(|stem| stem.to_str()) == Some(found.host_id.as_str())
            && !matches!(verdict, Verdict::Leave(_) | Verdict::Replace(_))
        {
            decision.replaced.push(format!(
                "{}{}",
                crate::holder_launch::compat::DRAIN_PREFIX,
                crate::holder_launch::compat::relay_drain_reason(&found),
            ));
            continue;
        }
        match verdict {
            Verdict::Adopt => {}
            Verdict::AdoptFlagged(reason) => decision.flagged.push(reason),
            Verdict::Drain(reason) => decision.flagged.push(format!(
                "{}{reason}",
                crate::holder_launch::compat::DRAIN_PREFIX
            )),
            Verdict::Replace(reason) => decision.replaced.push(reason),
            Verdict::NotConfigured => {
                // Startup uses the stored session, not a configured launch, to reattach
                // a busy Pi worker or stop an idle one. Staging still checks its protocols.
                #[cfg(unix)]
                if found.pi.is_some()
                    && crate::pi_hosted::sessions::is_session_holder(&found.host_id)
                    && path.file_stem().and_then(|stem| stem.to_str())
                        == Some(found.host_id.as_str())
                {
                    continue;
                }
                decision
                    .digests
                    .push(format!("{}: no candidate launch digest", found.host_id));
            }
            Verdict::Leave(reason) => decision.unmeasured.push(reason),
        }
    }
    Ok(decide(decision))
}

fn decide(decision: Decision) -> Decision {
    let placement = if !decision.unmeasured.is_empty() {
        Placement::Refused
    } else if !decision.protocols.is_empty() || !decision.digests.is_empty() {
        Placement::Terminal
    } else {
        Placement::Restart
    };
    Decision {
        placement,
        ..decision
    }
}

/// Print a placement decision without opening a store, contacting a holder or launching a
/// host. Exit 1 means the candidate can't measure what it would place on, 2 that the held
/// records can't be read; both restart and terminal decisions exit 0.
pub fn run(args: Vec<std::ffi::OsString>, user_path: &Path) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let [holders_flag, holders, data_flag, data] = args.as_slice() else {
        errln!(
            "--holders <folder> is required\n{}",
            crate::cli::try_help(SUBCOMMAND)
        );
        return 2;
    };
    if holders_flag != "--holders" || data_flag != "--data" {
        let unknown = if holders_flag != "--holders" {
            holders_flag
        } else {
            data_flag
        };
        errln!(
            "unknown argument: {}\n{}",
            unknown.to_string_lossy(),
            crate::cli::try_help(SUBCOMMAND)
        );
        return 2;
    }
    let root = Path::new(data);
    let config = match crate::config::LaunchConfig::read_for_offline(
        root,
        &crate::config::config_path(root),
        user_path,
    ) {
        Ok(config) => config,
        Err(error) => {
            errln!("refusing: {error}");
            return 1;
        }
    };
    // The running module gives this command a few seconds during an update, and reading the
    // hosts' program files anew can take longer on a slow disk.
    crate::holder_launch::digest::use_kept_files(root);
    let mut compat = crate::wire::start_compat(root, std::sync::Arc::new(config));
    // A sign-in plugin update is applied in place on a server whose launch facts the
    // module recorded beside its holder record, as at a real start (`wire::start_compat`):
    // the facts come from the candidate configuration, the record from the held hosts'
    // data folder.
    compat.opencode2_launch = compat
        .opencode2_launch
        .take()
        .and_then(|(_, facts)| Some((Path::new(holders).parent()?.to_owned(), facts)));
    match check(Path::new(holders), &compat) {
        Ok(decision) => {
            let json = serde_json::to_string(&decision).expect("decision is JSON");
            let written = write_all(format!("{json}\n").as_bytes());
            if let Err(error) = &written {
                errln!("{SUBCOMMAND}: couldn't write the placement decision: {error}");
            }
            if decision.placement == Placement::Refused {
                errln!(
                    "refusing: the candidate can't compute its own plugin digest for a held host"
                );
                1
            } else {
                i32::from(written.is_err())
            }
        }
        Err(error) => {
            errln!("refusing: cannot measure held compatibility: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
