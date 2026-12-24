//! Thalamus's internal move participant.

use crate::agent_streams::ContainerNaming;
use cortexkit_role_agent_data::{
    self as role,
    describe::{sync_class, DescribeReply, Formats, Store},
    errors::{ErrorBody, RefusalCode},
    request::Request,
    Op,
};
use serde_json::Value;
use subc_protocol::Principal;

pub mod bounded;
pub(crate) mod cuts;
pub(crate) mod export;
pub(crate) mod fences;
pub mod freeze;
pub mod receive;

/// The agent-data service uses a session reference to find its Engram backup when
/// transferring the session to another computer.
pub const STREAM_NAMING: ContainerNaming = ContainerNaming::SessionRef;

pub const REF_KINDS: [(&str, &str); 4] = [
    (crate::runner::host::OPENCODE2, "opencode2-session"),
    (crate::runner::host::PI, "pi-session"),
    (crate::runner::host::CLAUDE_CODE, "claude-code-session"),
    (crate::runner::host::ANTIGRAVITY, "antigravity-session"),
];
/// The ref kind a harness's sessions move under.
pub(crate) fn ref_kind(harness: &str) -> Option<&'static str> {
    REF_KINDS
        .iter()
        .find(|(name, _)| *name == harness)
        .map(|(_, kind)| *kind)
}

pub(crate) fn ref_harness(ref_kind: &str) -> Option<&'static str> {
    REF_KINDS
        .iter()
        .find(|(_, kind)| *kind == ref_kind)
        .map(|(harness, _)| *harness)
}

/// The format string a move names for a conversation, both a prepared item's `format`
/// and an entry of `describe`'s formats: `<harness>/<harness version>/<frame version>`,
/// such as `opencode2/2.4.3/1`. The harness version is the one recorded with the
/// conversation; the frame version is the stream layout ([`FRAME_VERSION`]).
///
/// [`FRAME_VERSION`]: crate::agent_streams::frame::FRAME_VERSION
pub fn format(harness: &str, version: &str, frame: impl std::fmt::Display) -> String {
    format!("{harness}/{version}/{frame}")
}

/// What Entorhinal may ask of this participant. `external` is false because a Claude
/// Code conversation travels inside the Engram stream like every other harness; no host
/// program ships any part of it separately. `archive` is true because `release` also
/// accepts an archive target and enforces it like a hand-off to another holder.
/// `formats` names what this computer writes and reads ([`receive::formats`]). A ref kind
/// is declared only when it has a write format there, so a move this computer can't host
/// is refused when Entorhinal compares ref kinds, before the source freezes anything.
pub(crate) fn describe(formats: Formats) -> DescribeReply {
    DescribeReply::new(
        REF_KINDS
            .iter()
            .filter(|(_, kind)| formats.writes.contains_key(*kind))
            .map(|(_, kind)| (*kind).into())
            .collect(),
        [
            ("conversation", sync_class::AGENT),
            ("runner_rows", sync_class::AGENT),
            ("credentials", sync_class::MACHINE_LOCAL),
            ("plugin_folders", sync_class::MACHINE_LOCAL),
            ("routing_state", sync_class::MACHINE_LOCAL),
            ("payer_records", sync_class::MACHINE_LOCAL),
        ]
        .into_iter()
        .map(|(name, class)| Store::new(name, class))
        .collect(),
        false,
    )
    .with_archive(true)
    .with_formats(formats)
}

pub fn admit(principal: Option<&Principal>) -> Result<(), ErrorBody> {
    if let Some(Principal::Reserved { module_id }) = principal {
        if role::caller_admitted(&format!("reserved:{module_id}")) {
            return Ok(());
        }
    }
    Err(ErrorBody::new(
        RefusalCode::CallerForbidden,
        "agent-data is for the daemon-stamped Entorhinal principal only",
    ))
}

pub fn decode(body: &[u8]) -> Result<Request, ErrorBody> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        method: String,
        params: Value,
    }

    let envelope: Envelope = serde_json::from_slice(body)
        .map_err(|error| ErrorBody::new(RefusalCode::InvalidRequest, error.to_string()))?;
    Request::decode(&envelope.method, &envelope.params)
}

pub fn unavailable(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, message)
}

pub(crate) fn unsupported(op: Op) -> ErrorBody {
    // Unavailable is retryable on purpose: a later build serves this operation.
    unavailable(format!(
        "{} is not supported by this build yet",
        op.method()
    ))
}

pub fn value(result: impl serde::Serialize) -> Value {
    serde_json::to_value(result).expect("agent-data replies serialize")
}
