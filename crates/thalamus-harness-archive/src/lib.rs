//! A chat's closed messages, kept in the sealed session format that Model Runner uses.
//!
//! A chat can run on several harnesses, one after the other. The messages that the model no
//! longer works with are *closed*: they are written once into sealed files, and every runner
//! reads them from there. The messages in use stay with the harness that runs the chat.
//!
//! A chat's closed messages are an ordered list of parts, which the runner contract names
//! ([`SealedPart`]). A part is one session in the sealed format. Only the module that created it
//! writes it, and only while that module runs the chat. Afterwards it never changes. The other
//! module opens it with the same library, by its reference alone.
//!
//! Message numbers, message ids, `§N§` numbers and call keys are the chat's own. Sealing,
//! reading back and changing the harness never change them.

use broca_neutral::ConvertError;
use broca_session_store::session::PartError;

mod reader;
mod store;
mod stored;
pub use broca_neutral::{Medium, MediumBytes, NeutralMessage, ResultForm, ResultItem, ResultPlace};
pub use broca_records::floor::{SESSIONS_FORMAT, SESSIONS_FORMAT_NAME};
pub use broca_session_store::keys::DeploymentKey;
pub use broca_session_store::session::format_number;
pub use cortexkit_role_llm_runner::sealed::{SealedPart, SealedThrough};
pub use reader::{
    display_row, open_part, part_folders, part_formats, part_name, read_row, readable_formats,
    written_formats, ClosedMedium, ClosedRow, Numbered, Reader,
};
pub use store::{
    add_key, locator_address, no_keys, part_address, Contents, PartFile, PartName, Standing, Store,
    Writer, MAX_STEP_MESSAGES, REPLACED_KEPT_MS,
};
pub use stored::normalize;

/// One closed message, with everything a reader can ask for later. After the harness's own copy
/// has been deleted, what is missing here is lost. Reasoning text stays readable, but signatures
/// and encrypted reasoning are not kept: closed messages are never sent to a model again.
///
/// It is the shared message, and some of it means more here:
///
/// - Every message has a `tag_base`. In a stretch of the chat whose numbers are lost it is the
///   highest number that the stretch can have used: nothing after it may get one of those again.
/// - Every call in the `facts` names the runner that recorded it (`call_carrier`). Other runners
///   read a sealed file too, so a missing name wouldn't mean the runner that wrote it.
/// - Reasoning that stood only beside a reply (the contract's `display_reasoning`) is ordinary
///   reasoning here, without a signature. Before a harness's own copy may be deleted, such a block
///   needs a mark in the sealed file, so that `session.entries` can leave it out.
pub type ClosedMessage = NeutralMessage;

/// The name under which this module's parts travel, and its module id.
pub const HARNESSES: &str = "thalamus-harness";
/// The same for Model Runner.
pub const MODEL_RUNNER: &str = "broca";

#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    /// The key hasn't arrived from the vault yet, or the vault can't be reached.
    #[error("the key for sealed history isn't available")]
    KeyUnavailable,
    /// Another writer changed the part. The caller opens it again before it goes on.
    #[error("another writer changed the sealed history")]
    Fenced,
    /// The files of a part that is being written don't hold what they must.
    #[error("the sealed history can't be written on: {0}")]
    Unreadable(String),
    /// A sealed part can't be opened, or doesn't hold what its reference says.
    #[error("the sealed part can't be read: {0}")]
    Part(PartError),
    /// These messages can't be stored without losing something, or a stored one has a form that
    /// this version doesn't know.
    #[error("message {ordinal} can't be sealed: {reason}")]
    Unsupported { ordinal: u64, reason: String },
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl ArchiveError {
    /// Why a part can't be read, as the runner contract names it (`sealed_part_unreadable`).
    pub fn reason(&self) -> &'static str {
        match self {
            Self::KeyUnavailable => PartError::KeyUnavailable,
            Self::Io(_) | Self::Fenced => PartError::Io,
            Self::Unreadable(_) => PartError::Damaged,
            Self::Unsupported { .. } => PartError::Unsupported,
            Self::Part(error) => *error,
        }
        .reason()
    }

    /// Whether the same read can succeed later without anyone changing the part.
    pub fn passes(&self) -> bool {
        matches!(self, Self::KeyUnavailable | Self::Io(_) | Self::Fenced)
    }
}

impl From<PartError> for ArchiveError {
    fn from(error: PartError) -> Self {
        match error {
            PartError::KeyUnavailable => Self::KeyUnavailable,
            PartError::Io => Self::Io(std::io::Error::other("a file of the sealed part")),
            error => Self::Part(error),
        }
    }
}

impl From<ConvertError> for ArchiveError {
    fn from(error: ConvertError) -> Self {
        match error {
            ConvertError::Unsupported { ordinal, reason } => Self::Unsupported { ordinal, reason },
            ConvertError::Media { error, .. } => Self::Io(error),
        }
    }
}

pub(crate) fn unsupported(ordinal: u64, reason: impl Into<String>) -> ArchiveError {
    ArchiveError::Unsupported {
        ordinal,
        reason: reason.into(),
    }
}
