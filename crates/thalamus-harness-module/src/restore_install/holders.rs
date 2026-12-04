//! Read-only refusal of a restore while a held host could still be ahead of its store.

use std::fmt;
use std::path::Path;

use thalamus_holder::record::{self, Absence};

#[derive(Debug)]
pub(super) struct HostsMayBeAlive(Vec<String>);

impl fmt::Display for HostsMayBeAlive {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} may still be alive; stop the module with a terminal stop (ck module stop thalamus-harness), which ends its hosts, then run the restore again",
            self.0.join(", ")
        )
    }
}

/// A stopped module may have left hosts running; adopting them after restoring an
/// older store would mix their newer runs and messages with the restored history.
pub(super) fn check(data: &Path) -> Result<(), HostsMayBeAlive> {
    let dir = thalamus_holder::holders_dir(data);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(HostsMayBeAlive(vec![format!(
                "holders/ (cannot read folder: {error})"
            )]));
        }
    };
    let mut hosts = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                hosts.push(format!("holders/ (cannot read entry: {error})"));
                continue;
            }
        };
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        match record::read_record(&path) {
            Ok(Some(found)) => {
                if let Absence::NotProven(roles) = record::absence(&found) {
                    hosts.push(format!(
                        "{} ({name}; {} not proven gone)",
                        found.host_id,
                        roles.join(", ")
                    ));
                }
            }
            Ok(None) => hosts.push(format!(
                "{name} (record disappeared before it could be read)"
            )),
            Err(error) => hosts.push(format!("{name} (record unreadable: {error})")),
        }
    }
    if hosts.is_empty() {
        Ok(())
    } else {
        hosts.sort();
        Err(HostsMayBeAlive(hosts))
    }
}
