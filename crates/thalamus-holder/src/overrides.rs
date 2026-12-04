//! The test-only holder override, `THALAMUS_TEST_HOLDER_OVERRIDE`.
//!
//! Tests set it to a JSON object to stop a held host's launch at a chosen point:
//! - `pause_at`: a named point of the launch. The process that reaches it writes
//!   `paused-<point>` (holding its pid) into `marker_dir` and waits there until the test
//!   creates `resume-<point>`, so the test can kill a chosen process at that point. Module
//!   points: `module:after_spawn` (the holder runs, no record yet), `module:after_record`
//!   (the first record is written, the holder not yet released). Holder points:
//!   `holder:before_keeper_record` (the keeper runs, unrecorded),
//!   `holder:after_keeper_record` (recorded, the host not yet forked),
//!   `holder:after_host_capture` (the host forked and waiting, unrecorded),
//!   `holder:after_host_record` (recorded, not yet let go to run), `holder:after_start`
//!   (the host let go to run; the holder not yet serving, so no instance can attach and
//!   the orphan bound hasn't started), `holder:attachment_closing` (an attachment's
//!   connection has closed; the holder hasn't yet written it what was queued for it, nor
//!   detached it).
//! - `marker_dir`: where pause markers go, and where the test resumes a paused process.
//! - `orphan_ms`: the orphan bound in place of [`super::process::ORPHAN_BOUND`].
//! - `event_buffer`: how many host events the holder keeps, in place of
//!   [`super::process::EVENT_BUFFER`].
//! - `event_buffer_bytes`: the retained event bytes, in place of
//!   [`super::process::EVENT_BUFFER_BYTES`]. The newest event is always kept.
//! - `hello_wait_ms` and `reask_ms`: a module start's wait for a holder's answer and its
//!   interval for asking an Unknown holder again, in place of [`super::HELLO_WAIT`] and
//!   [`super::REASK_EVERY`] (read by the module, not the holder).
//! - `hello_plugin_protocols`: plugin protocols the holder reports in use when it answers
//!   a `hello`, beside its record's, as if a plugin had negotiated them after the start's
//!   `describe` (read by the holder). A module that can't serve them leaves the host
//!   Unknown and unattached.
//! - `serves_holder_protocols`, `serves_keeper_protocols` and `serves_plugin_protocols`:
//!   the protocols the module serves, in place of this build's, so a test can run a module
//!   that can't serve what its holders speak (read by the module).
//! - `watcher_panics`: the holder's watcher panics on its first pass, as an unexpected
//!   fault would (read by the holder).
//!
//! Only builds with debug assertions or the `test-support` feature read it; a release build
//! has none of this code, so production never honours the variable.

use serde::Deserialize;
use std::path::PathBuf;

// Read only by builds with debug assertions or the `test-support` feature.
#[cfg(any(debug_assertions, feature = "test-support"))]
pub const VARIABLE: &str = "THALAMUS_TEST_HOLDER_OVERRIDE";

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Override {
    // Windows test builds accept the same override keys, but only Unix holders
    // use the request recorder, grant witness, and evidence arming settings.
    #[cfg(all(feature = "test-support", debug_assertions))]
    #[serde(default)]
    #[cfg_attr(windows, allow(dead_code))]
    pub host_request_recorder: Option<PathBuf>,
    #[cfg(all(feature = "test-support", debug_assertions))]
    #[serde(default)]
    #[cfg_attr(windows, allow(dead_code))]
    pub instance_grant_witness: Option<PathBuf>,
    #[cfg(all(feature = "test-support", debug_assertions))]
    #[serde(default)]
    #[cfg_attr(windows, allow(dead_code))]
    pub evidence_arming: Option<String>,
    #[cfg_attr(not(any(debug_assertions, feature = "test-support")), allow(dead_code))]
    #[serde(default)]
    pub pause_at: Option<String>,
    #[cfg_attr(not(any(debug_assertions, feature = "test-support")), allow(dead_code))]
    #[serde(default)]
    pub marker_dir: Option<PathBuf>,
    #[serde(default)]
    pub orphan_ms: Option<u64>,
    #[serde(default)]
    pub event_buffer: Option<usize>,
    #[serde(default)]
    pub event_buffer_bytes: Option<usize>,
    #[serde(default)]
    pub hello_wait_ms: Option<u64>,
    #[serde(default)]
    pub reask_ms: Option<u64>,
    #[serde(default)]
    pub hello_plugin_protocols: Option<Vec<String>>,
    #[serde(default)]
    pub serves_holder_protocols: Option<Vec<String>>,
    #[serde(default)]
    pub serves_keeper_protocols: Option<Vec<String>>,
    #[serde(default)]
    pub serves_plugin_protocols: Option<Vec<String>>,
    #[serde(default)]
    pub watcher_panics: bool,
}

/// The override this process runs under, read once.
#[cfg(any(debug_assertions, feature = "test-support"))]
pub fn get() -> &'static Override {
    static OVERRIDE: std::sync::OnceLock<Override> = std::sync::OnceLock::new();
    OVERRIDE.get_or_init(|| match std::env::var(VARIABLE) {
        Ok(text) => serde_json::from_str(&text)
            .unwrap_or_else(|error| panic!("{VARIABLE} is not a holder override: {error}")),
        Err(_) => Override::default(),
    })
}

#[cfg(not(any(debug_assertions, feature = "test-support")))]
pub fn get() -> &'static Override {
    static NONE: Override = Override {
        #[cfg(all(feature = "test-support", debug_assertions))]
        host_request_recorder: None,
        #[cfg(all(feature = "test-support", debug_assertions))]
        instance_grant_witness: None,
        #[cfg(all(feature = "test-support", debug_assertions))]
        evidence_arming: None,
        pause_at: None,
        marker_dir: None,
        orphan_ms: None,
        event_buffer: None,
        event_buffer_bytes: None,
        hello_wait_ms: None,
        reask_ms: None,
        hello_plugin_protocols: None,
        serves_holder_protocols: None,
        serves_keeper_protocols: None,
        serves_plugin_protocols: None,
        watcher_panics: false,
    };
    &NONE
}

#[cfg(all(test, not(all(feature = "test-support", debug_assertions))))]
#[test]
fn evidence_fields_are_not_accepted_without_debug_test_support() {
    for field in [
        "host_request_recorder",
        "instance_grant_witness",
        "evidence_arming",
    ] {
        assert!(
            serde_json::from_str::<Override>(&format!(r#"{{"{field}":"fixture"}}"#)).is_err(),
            "{field} was accepted without debug test-support"
        );
    }
}

/// Stop at `point` when the override names it: write its marker, then wait until the test
/// creates `resume-<point>` beside it (or for good, with no marker folder).
pub fn pause(point: &str) {
    #[cfg(any(debug_assertions, feature = "test-support"))]
    {
        let found = get();
        if found.pause_at.as_deref() == Some(point) {
            let name = point.replace(':', "-");
            let Some(dir) = &found.marker_dir else {
                loop {
                    std::thread::park();
                }
            };
            let _ = std::fs::write(
                dir.join(format!("paused-{name}")),
                std::process::id().to_string(),
            );
            while !dir.join(format!("resume-{name}")).exists() {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
    #[cfg(not(any(debug_assertions, feature = "test-support")))]
    let _ = point;
}
