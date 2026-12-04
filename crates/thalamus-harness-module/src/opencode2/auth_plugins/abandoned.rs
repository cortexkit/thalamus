//! Reap abandoned private sign-in checks without touching the shared server.

use std::{fs, io, path::Path};
use thalamus_holder::{
    holders_dir,
    record::{self, Absence},
};

pub(super) const PREFIX: &str = "auth-plugin-check-";

pub(super) fn reap(root: &Path) -> io::Result<()> {
    let dirs = match fs::read_dir(root) {
        Ok(dirs) => dirs,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for dir in dirs {
        let result = dir.and_then(|entry| {
            let name = entry.file_name();
            if !name.to_str().is_some_and(|name| name.starts_with(PREFIX))
                || !entry.file_type()?.is_dir()
            {
                return Ok(());
            }
            reap_one(&entry.path())
        });
        if let Err(error) = result {
            tracing::warn!(target: "opencode2", %error, "could not clean an abandoned sign-in check");
        }
    }
    Ok(())
}

fn reap_one(root: &Path) -> io::Result<()> {
    let holders = holders_dir(root);
    let path = record::record_path(&holders, super::super::held::HOST_ID);
    // The holder cannot start its keeper until the module records it and releases the
    // startup pipe. A check interrupted before that record was written has no server.
    // An unreadable record, unlike a missing one, is not evidence of absence.
    if record::read_record(&path)?.is_none_or(|found| {
        found.host_id == super::super::held::HOST_ID && record::absence(&found) == Absence::Gone
    }) {
        fs::remove_dir_all(root)?;
    }
    Ok(())
}
