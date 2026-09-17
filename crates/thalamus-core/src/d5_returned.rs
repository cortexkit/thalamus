//! Observed output coordinates, separate from the source and CE1 preimage types.
//!
//! Transport callers must retain every message and block in actual array order,
//! using returned metadata and canonical bytes before gateway marker changes.
//! Constructing this view gives no preservation verdict; the store evaluates it
//! only when accepting a carry proof. Ingress assignments are not output evidence.

use crate::d5_protocol::{BlockIndex, BlockKind, Mid, Ordinal, Role};

/// One actual returned message. Its position is its index in the supplied slice.
/// Missing stamps stay visible so carry validation can refuse, rather than skip.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReturnedMessageViewV1 {
    pub harness_id: Option<Mid>,
    pub ordinal: Option<Ordinal>,
    pub synthetic: bool,
    pub role: Role,
    pub blocks: Vec<ReturnedBlockV1>,
}

/// Canonical bytes of one observed block, in the returned message's block order.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReturnedBlockV1 {
    /// Actual zero-based block position, checked against slice order by the store.
    pub index: BlockIndex,
    pub kind: BlockKind,
    pub bytes: Vec<u8>,
}
