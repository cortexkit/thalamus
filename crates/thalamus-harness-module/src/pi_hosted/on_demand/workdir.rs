//! Move Pi's journal to a new working directory without changing its path or its entries.

use super::{Billing, Supervisor};
use crate::{billing_roots, private_fs, runner::host::FolderPlacement, Error};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, BufReader, Write},
    path::Path,
};
use thalamus_harness_runner::agent_data::{bounded, receive::journal::pi_header};

const HANDOFF: &str = ".workdir-billing-handoff.json";
// Pi scans at most one MiB when it opens a session header.
const MAX_HEADER: usize = 1024 * 1024;

#[derive(Debug, Deserialize, Serialize)]
struct Handoff {
    from_header_bytes: u64,
    to_header_bytes: u64,
    from_cut: u64,
    to_cut: u64,
}

fn read_header(journal: &Path) -> Result<(Vec<u8>, BufReader<fs::File>), Error> {
    let mut reader = BufReader::new(private_fs::open_regular(journal)?);
    let mut bytes = Vec::new();
    bounded::line_with_limit(&mut reader, &mut bytes, MAX_HEADER)?;
    Ok((bytes, reader))
}

pub(super) fn reconcile(
    billing: &Billing,
    journal: &Path,
    key: &str,
    native: &str,
) -> Result<bool, Error> {
    let handoff_path = journal.with_file_name(HANDOFF);
    let saved = match private_fs::open_regular(&handoff_path) {
        Ok(saved) => saved,
        Err(why) if why.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(why) => return Err(why.into()),
    };
    let handoff: Handoff = serde_json::from_reader(saved)?;
    let (header, _) = read_header(journal)?;
    let size = header.len() as u64;
    if size != handoff.from_header_bytes && size != handoff.to_header_bytes {
        tracing::warn!(target: "pi_hosted", session = key,
            "the Pi journal length matches neither side of its working folder change; the billing cut is unchanged");
        return Ok(false);
    }
    let bytes = if size == handoff.to_header_bytes {
        handoff.to_cut
    } else {
        handoff.from_cut
    };
    billing.set_workdir_cut(journal, key, native, bytes)?;
    Ok(true)
}

pub(super) fn reconcile_for_launch(
    billing: &Billing,
    journal: &Path,
    key: &str,
    native: &str,
    recorded: &str,
) -> Result<(), Error> {
    if reconcile(billing, journal, key, native)?
        && thalamus_harness_pi::session_file::read_header(journal)
            .is_some_and(|header| header["cwd"] == recorded)
    {
        // The record already names the journal's folder, and the byte offset
        // separating imported replies from local replies matches the file.
        fs::remove_file(journal.with_file_name(HANDOFF))?;
    }
    Ok(())
}

/// Publish the new offset of the imported history before the new file is visible.
/// Otherwise the usage reader could count the last imported reply as new.
fn write_handoff(
    billing: &Billing,
    journal: &Path,
    key: &str,
    native: &str,
    handoff: &Handoff,
) -> Result<(), Error> {
    let parent = journal.parent().ok_or("Pi journal has no directory")?;
    let path = parent.join(HANDOFF);
    private_fs::regular_file_at(&path)?;
    let mut temp = private_fs::temp_file_in(parent)?;
    serde_json::to_writer(&mut temp, handoff)?;
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|why| why.error)?;
    billing_roots::sync_directory(parent)?;
    billing.set_workdir_cut(journal, key, native, handoff.to_cut)?;
    Ok(())
}

fn rewrite(
    billing: &Billing,
    journal: &Path,
    key: &str,
    native: &str,
    cwd: &str,
) -> Result<FolderPlacement, Error> {
    let mut has_handoff = reconcile(billing, journal, key, native)?;
    let (header, mut reader) = read_header(journal)?;
    let mut changed = header.clone();
    pi_header(&header, cwd)
        .map_err(|why| why.message)?
        .apply(&mut changed);
    if changed.len() > MAX_HEADER {
        return Err("the rewritten working directory does not fit in Pi's journal header".into());
    }
    if changed != header {
        if let Some(padding) = header.len().checked_sub(changed.len()) {
            let close = changed
                .iter()
                .rposition(|byte| *byte == b'}')
                .ok_or("Pi header has no closing brace")?;
            changed.splice(close..close, std::iter::repeat_n(b' ', padding));
        }
        let parent = journal.parent().ok_or("Pi journal has no directory")?;
        let mut temp = private_fs::temp_file_in(parent)?;
        temp.write_all(&changed)?;
        io::copy(&mut reader, &mut temp)?;
        temp.as_file().sync_all()?;
        drop(reader);
        let (from, to) = (header.len() as u64, changed.len() as u64);
        if to > from {
            if let Some(from_cut) = billing.workdir_cut(journal, key, native)? {
                let to_cut = from_cut
                    .checked_add(to - from)
                    .ok_or("Pi billing cut overflow")?;
                write_handoff(
                    billing,
                    journal,
                    key,
                    native,
                    &Handoff {
                        from_header_bytes: from,
                        to_header_bytes: to,
                        from_cut,
                        to_cut,
                    },
                )?;
                has_handoff = true;
            }
        }
        // Replacing rather than editing the inode makes the usage reader reread from byte zero.
        if let Err(why) = temp.persist(journal) {
            if has_handoff {
                reconcile(billing, journal, key, native)?;
            }
            return Err(why.error.into());
        }
        billing_roots::sync_directory(parent)?;
    }
    let after_commit = has_handoff.then(|| {
        let marker = journal.with_file_name(HANDOFF);
        Box::new(move || {
            if let Err(why) = fs::remove_file(marker) {
                tracing::warn!(target: "pi_hosted", %why, "could not remove the chat's billing handoff");
            }
        }) as Box<dyn FnOnce() + Send>
    });
    Ok(FolderPlacement {
        place: None,
        journal_header_bytes: Some(changed.len() as u64),
        after_commit,
    })
}

impl Supervisor {
    pub(crate) fn rewrite_journal_workdir(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        cwd: &str,
    ) -> Result<FolderPlacement, Error> {
        rewrite(&self.billing, journal, key, native, cwd)
    }
}

#[cfg(test)]
#[path = "workdir/tests.rs"]
mod tests;
