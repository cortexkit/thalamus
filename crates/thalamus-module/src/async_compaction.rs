//! Transport-independent asynchronous compaction for the Claude Code gateway.
//!
//! The gateway remains responsible for its immutable ingest, admitted tag bytes,
//! served-byte replay and Anthropic binding controls. This adapter deliberately
//! disables engine tag rendering; a view never allocates or re-renders a tag.

pub mod admission;
pub mod bus;
pub mod deadline;
pub mod model;
pub mod provider;
mod session;

pub use session::{
    Binding, Error, Guidance, Provider, RecoveryFloors, Session, SetupFailure, SetupRefusal,
    MIGRATIONS, NAMESPACE,
};
pub use thalamus_runner_core::compaction::contract;

pub const SERIALIZER_PROFILE: &str = "anthropic-messages";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeTrigger {
    Auto,
    Manual,
    Plugin,
}
impl NativeTrigger {
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value {
            "auto" => Ok(Self::Auto),
            "manual" => Ok(Self::Manual),
            "plugin" => Ok(Self::Plugin),
            _ => Err(Error("unsupported native compaction trigger".into())),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyCause {
    Request,
    Ceiling,
    NativeCompact { trigger: NativeTrigger },
}
impl ApplyCause {
    pub fn lifts_signed_deferral(self) -> bool {
        self != Self::Request
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Ceiling => "ceiling",
            Self::NativeCompact {
                trigger: NativeTrigger::Auto,
            } => "native_compact_auto",
            Self::NativeCompact {
                trigger: NativeTrigger::Manual,
            } => "native_compact_manual",
            Self::NativeCompact {
                trigger: NativeTrigger::Plugin,
            } => "native_compact_plugin",
        }
    }
}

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
    let describe: contract::describe::RoleDescribe = serde_json::from_value(value.clone())
        .map_err(|_| Error("compaction_unavailable: malformed role.describe".into()))?;
    crate::reminders::templates_from_describe(value).map_err(Error)?;
    let unmet: Vec<_> = describe
        .runner_groups
        .iter()
        .filter(|group| {
            ![
                "compaction",
                "transcript_reads",
                "tags",
                "delivery_order",
                "send_status",
            ]
            .contains(&group.as_str())
        })
        .cloned()
        .collect();
    if !unmet.is_empty() {
        return Err(Error(format!(
            "compaction_unavailable: unmet_runner_groups: {}",
            unmet.join(",")
        )));
    }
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
