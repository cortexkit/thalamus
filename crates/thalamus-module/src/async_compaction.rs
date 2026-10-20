//! Transport-independent asynchronous compaction for the Claude Code gateway.
//!
//! The gateway remains responsible for its immutable ingest, admitted tag bytes,
//! served-byte replay and Anthropic binding controls. This adapter deliberately
//! disables engine tag rendering; a view never allocates or re-renders a tag.

pub mod bus;
pub mod deadline;
pub mod provider;
mod session;

pub use session::{Error, Provider, Session, NAMESPACE};
pub use thalamus_runner_core::compaction::contract;

pub const SERIALIZER_PROFILE: &str = "anthropic-messages";

/// Check the compaction provider's operations and message encoding before Setup.
/// Requiring the Anthropic schema prevents replacements in another harness's JSON
/// format from reaching the gateway's byte-preserving message codec.
pub fn check_describe(value: &serde_json::Value) -> Result<(), Error> {
    contract::describe::check_describe(value).map_err(|problems| {
        Error(
            problems
                .iter()
                .map(|p| p.name())
                .collect::<Vec<_>>()
                .join(","),
        )
    })?;
    if !value["serializer_profiles"]
        .as_array()
        .is_some_and(|profiles| {
            profiles
                .iter()
                .any(|p| p.as_str() == Some(SERIALIZER_PROFILE))
        })
    {
        return Err(Error(
            "compaction_unavailable: missing anthropic-messages serializer profile".into(),
        ));
    }
    Ok(())
}

pub fn check_setup_echo(value: &serde_json::Value) -> Result<(), Error> {
    if value["serializer_profile"].as_str() != Some(SERIALIZER_PROFILE) {
        return Err(Error(
            "compaction_unavailable: setup serializer_profile mismatch".into(),
        ));
    }
    Ok(())
}
