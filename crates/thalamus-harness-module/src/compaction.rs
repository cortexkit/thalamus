//! Routes to provider modules, and what the runner reads from each host's stored
//! messages: OpenCode 1 messages (`opencode`), OpenCode 2 rows (`opencode2`) and Pi
//! journal rows (`pi`).
pub mod client;
pub mod opencode;
pub(crate) mod pi;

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
/// An OpenCode 2 session's entries are its messages as OpenCode 2's HTTP API serves them,
/// the profile the contracts name `opencode-v2`.
pub const OPENCODE2_SERIALIZER_PROFILE: &str = "opencode-v2";
/// A Claude Code session's entries are the messages of its model requests, as Claude Code
/// sent them, the profile the contracts name `anthropic-messages`.
pub const ANTHROPIC_SERIALIZER_PROFILE: &str =
    cortexkit_role_llm_runner::serializer_profile::ANTHROPIC_MESSAGES;

/// The serializer profile a session's Setup declares, chosen by the native harness
/// stored with the session. None for a harness this runner doesn't serve entries for.
pub fn serializer_profile(harness: &str) -> Option<&'static str> {
    match harness {
        "opencode" => Some(SERIALIZER_PROFILE),
        "pi" => Some(PI_SERIALIZER_PROFILE),
        "opencode2" => Some(OPENCODE2_SERIALIZER_PROFILE),
        crate::claude_code::HARNESS => Some(ANTHROPIC_SERIALIZER_PROFILE),
        _ => None,
    }
}
