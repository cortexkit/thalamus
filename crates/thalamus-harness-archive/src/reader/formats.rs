//! The names of the formats that a part's files are in.
//!
//! A part's head names each format that its session's records need, and a reader refuses a part
//! with a name that it doesn't know. A chat can only go to a runner that knows all the names of
//! its parts, so they are said before it moves (the runner contract's `sealed_history.formats`).

use std::path::Path;

use broca_records::floor::{
    KNOWN_FEATURES, SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2, SESSION_STORAGE_FEATURE,
};
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::{open, HeadError};
use broca_session_store::session::{PartError, PartSession};

use super::part_folders;
use crate::store::Files;
use crate::{ArchiveError, DeploymentKey, SealedPart};

/// Every format name that this version can read in a part, whichever module wrote the part.
pub fn readable_formats() -> Vec<String> {
    KNOWN_FEATURES
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

/// Every format name that sealing with this version can give a part of this module. Which of them
/// a part gets depends on its messages.
pub fn written_formats() -> Vec<String> {
    vec![
        SEALED_IMPORT_FEATURE.to_owned(),
        SEALED_IMPORT_FEATURE_V2.to_owned(),
    ]
}

/// The format names that the head of `part`'s session has. One of them can be unknown to this
/// version, which then can't open the part. `data` is this module's own data folder. Reads the
/// head and nothing else.
pub async fn part_formats(
    data: &Path,
    keys: &DeploymentKey,
    part: &SealedPart,
) -> Result<Vec<String>, ArchiveError> {
    let session = PartSession::of(&part.locator, &part.incarnation)?;
    for folder in part_folders(data, &part.store) {
        let stored = Files::new(&folder).read_head(session.addr()).await;
        let Some((stored, _)) = stored.map_err(|_| PartError::Io)? else {
            continue;
        };
        let (head, _) = open(&stored, keys).map_err(|error| match error {
            HeadError::NotLoaded | HeadError::NoKey => PartError::KeyUnavailable,
            _ => PartError::Damaged,
        })?;
        let incarnation = head.incarnation.0.iter();
        let incarnation: String = incarnation.map(|byte| format!("{byte:02x}")).collect();
        if !session.is_of(&head.triple) || incarnation != session.incarnation() {
            return Err(PartError::Mismatch.into());
        }
        // A head without a name has records of the first format only.
        return Ok(match head.features.is_empty() {
            true => vec![SESSION_STORAGE_FEATURE.to_owned()],
            false => head.features,
        });
    }
    Err(PartError::Missing.into())
}
