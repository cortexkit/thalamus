use super::{io_error, DoorError, Fragment};
use crate::agent_data::receive::spool;
use crate::agent_streams::{journal, producer::Head, restore::held};
use serde_json::{Map, Value};
use std::io::Seek;
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

pub fn rebuild_file(
    directory: &Path,
    spool: NamedTempFile,
    row: &Fragment,
    head: &Head,
) -> Result<NamedTempFile, DoorError> {
    verify_binding(row, head)?;
    held::rebuild_file(reader(&spool)?, row.start, directory, head).map_err(restore_error)
}

/// Visit each surviving native record in chat order. The disk spool keeps the latest
/// bytes for a record without changing its original position.
pub fn visit_records(
    directory: &Path,
    spool: NamedTempFile,
    row: &Fragment,
    head: &Head,
    mut visit: impl FnMut(Value) -> Result<(), DoorError>,
) -> Result<(), DoorError> {
    verify_binding(row, head)?;
    let (_, records) = held::rebuild_records(
        reader(&spool)?,
        directory,
        head,
        false,
        None,
        Some(row.start),
    )
    .map_err(restore_error)?;
    drop(spool);
    let mut render_error = None;
    let result = spool::lock(&records).visit(&mut 0, usize::MAX, |record| {
        let body = serde_json::from_slice(record)
            .map_err(|_| DoorError::new("unavailable", "a native record is not JSON"));
        match body.and_then(&mut visit) {
            Ok(()) => Ok(()),
            Err(error) => {
                render_error = Some(error);
                Err(crate::agent_data::receive::failed(
                    "unavailable",
                    "could not display a record",
                ))
            }
        }
    });
    if let Some(error) = render_error {
        return Err(error);
    }
    result
        .map(|_| ())
        .map_err(|why| DoorError::new(why.code.as_str(), why.message))
}

pub fn rebuild_journal(
    directory: &Path,
    spool: NamedTempFile,
    row: &Fragment,
    head: &Head,
) -> Result<(PathBuf, Map<String, Value>), DoorError> {
    verify_binding(row, head)?;
    let (info, records) = held::rebuild_records(
        reader(&spool)?,
        directory,
        head,
        true,
        None,
        Some(row.start),
    )
    .map_err(restore_error)?;
    drop(spool);
    let file = directory.join("journal.db");
    let facts = journal::write::private_tables(&file, &info, &mut spool::lock(&records))
        .map_err(|why| DoorError::new(why.code, why.message))?;
    Ok((file, facts))
}

fn reader(spool: &NamedTempFile) -> Result<std::fs::File, DoorError> {
    let mut raw = spool.reopen().map_err(io_error)?;
    raw.rewind().map_err(io_error)?;
    Ok(raw)
}

fn verify_binding(row: &Fragment, head: &Head) -> Result<(), DoorError> {
    let valid = row.header.as_ref().is_some_and(|header| {
        header.get("v").and_then(Value::as_u64) == Some(1)
            && header.get("session").and_then(Value::as_str) == Some(&head.session_ref)
            && header.get("harness").and_then(Value::as_str) == Some(&head.harness)
    });
    if valid {
        Ok(())
    } else {
        Err(DoorError::new(
            "held_stream_identity",
            "the part is bound to another chat or format",
        ))
    }
}

fn restore_error((code, message): (String, String)) -> DoorError {
    DoorError::new(&code, message)
}
