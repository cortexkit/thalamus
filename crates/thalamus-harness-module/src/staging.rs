//! Placement checks read records, never a holder secret or the store. Start-time preflight
//! still authenticates each holder; staging must not attach, displace or change one.

use crate::holder::{compat::Compat, record};
use serde::Serialize;
use std::path::Path;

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
    pub protocols: Vec<String>,
    pub digests: Vec<String>,
}

/// Read only the JSON records under `holders`. Unknown process identities remain in the
/// comparison; only proof that every recorded process is gone permits ignoring a record.
pub fn check(holders: &Path, candidate: &Compat) -> Result<Decision, String> {
    let mut protocols = Vec::new();
    let mut digests = Vec::new();
    let entries = match std::fs::read_dir(holders) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(decide(protocols, digests));
        }
        Err(error) => return Err(format!("holder records: {error}")),
    };
    let protocol_only = Compat {
        digests: Default::default(),
        ..candidate.clone()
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
            protocols.push(format!("{}: plugin protocol inventory is unknown (empty protocols_in_use); terminal placement is required", found.host_id));
        }
        protocols.extend(protocol_only.problems(&found));
        match candidate.digests.get(&found.host_id) {
            Some(expected) => {
                if found.digest_algorithm.as_deref() != Some(&expected.algorithm)
                    || found.launch_digest != expected.launch
                    || found.plugin.digest != expected.plugin
                {
                    digests.push(format!(
                        "{}: launch, plugin or digest algorithm differs",
                        found.host_id
                    ));
                }
            }
            None => digests.push(format!("{}: no candidate launch digest", found.host_id)),
        }
    }
    Ok(decide(protocols, digests))
}

fn decide(protocols: Vec<String>, digests: Vec<String>) -> Decision {
    let placement = if !protocols.is_empty() {
        Placement::Refused
    } else if !digests.is_empty() {
        Placement::Terminal
    } else {
        Placement::Restart
    };
    Decision {
        placement,
        protocols,
        digests,
    }
}

/// Print a placement decision without opening a store, contacting a holder or launching a
/// host. Exit 1 means protocol-incompatible; both restart and terminal decisions exit 0.
pub fn run(args: Vec<std::ffi::OsString>) -> i32 {
    let [holders_flag, holders, data_flag, data] = args.as_slice() else {
        eprintln!(
            "usage: stage-compatibility --holders <folder> --data <candidate configuration folder>"
        );
        return 2;
    };
    if holders_flag != "--holders" || data_flag != "--data" {
        return 2;
    }
    let mut compat = Compat::this_build();
    compat.digests = crate::holder::digest::expected(Path::new(data));
    match check(Path::new(holders), &compat) {
        Ok(decision) => {
            println!(
                "{}",
                serde_json::to_string(&decision).expect("decision is JSON")
            );
            if decision.placement == Placement::Refused {
                eprintln!("refusing: incompatible protocols; terminal placement is required");
                1
            } else {
                0
            }
        }
        Err(error) => {
            eprintln!("refusing: cannot measure held compatibility: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
