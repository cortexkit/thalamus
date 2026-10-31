//! Transport and OpenCode adaptation for the runner's asynchronous compaction engine.
//!
//! The provider contract and durable view decisions live in runner-core. This module
//! owns the claim-check transport; neither the bus nor the provider rewrites host history.
pub mod client;
// Test-only capture of the model input the runner rendered at each step, for the
// conformance kit; see the module's doc.
pub mod consumer;
#[cfg(feature = "runner-crash-hooks")]
pub(crate) mod model_capture;
pub mod opencode;
pub(crate) mod pi;
pub mod publisher;
pub mod service;
pub mod source;

pub use thalamus_runner_core::compaction::contract;

/// A provider binds this harness on runner-role routes, including transcript reads;
/// the native harness used to compute the session reference remains `opencode`.
pub const RUNNER_BIND_HARNESS: &str = "runner";

/// The plan-item param naming the schema of a `session.read` entry's `message`
/// (llm-runner CONTRACT §4.4), which the runner declares on Setup.
pub const SERIALIZER_PROFILE_PARAM: &str = "serializer_profile";
/// An OpenCode session's entries are OpenCode 1 messages as OpenCode stores them, the
/// profile the step-transform and compaction contracts name `opencode-aisdk`.
pub const SERIALIZER_PROFILE: &str = "opencode-aisdk";
/// A Pi session's entries are Pi's own session-file entries, the profile the contracts
/// name `pi`.
pub const PI_SERIALIZER_PROFILE: &str = "pi";

/// The serializer profile a session's Setup declares, chosen by the native harness
/// stored with the session. None for a harness this runner doesn't serve entries for.
pub fn serializer_profile(harness: &str) -> Option<&'static str> {
    match harness {
        "opencode" => Some(SERIALIZER_PROFILE),
        "pi" => Some(PI_SERIALIZER_PROFILE),
        _ => None,
    }
}
