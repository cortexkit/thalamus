//! The runner (`thalamus_harness_runner::runner`), and the tests that drive it on the
//! module's real hosts, which stay in the module because they need those hosts.
pub use thalamus_harness_runner::runner::*;

/// The runner's stand-in host, whose fixtures here build their runners with the module's
/// real content adapters and move hosts, as they did before the runner had its own crate
/// ([`crate::runner_assembly::use_for_stand_in`]).
// It stands in for the runner's own `stand_in`, which the glob above also brings in, so
// the module's tests reach these fixtures by the path they always used.
#[cfg(test)]
#[allow(hidden_glob_reexports)]
pub(crate) mod stand_in {
    pub(crate) use thalamus_harness_runner::runner::stand_in::*;

    pub(crate) fn fixture() -> Fixture {
        crate::runner_assembly::use_for_stand_in();
        thalamus_harness_runner::runner::stand_in::fixture()
    }

    pub(crate) fn fixture_for(harness: &'static str) -> Fixture {
        crate::runner_assembly::use_for_stand_in();
        thalamus_harness_runner::runner::stand_in::fixture_for(harness)
    }

    pub(crate) fn fixture_for_harness_move(harness: &'static str, target: &'static str) -> Fixture {
        crate::runner_assembly::use_for_stand_in();
        thalamus_harness_runner::runner::stand_in::fixture_for_harness_move(harness, target)
    }
}

// The imports the runner's own module had, which the tests below take through `use super::*`.
#[cfg(test)]
#[allow(unused_imports)]
use {
    crate::native_tools::{Provider, Registration},
    cortexkit_role_llm_runner::run::interrupt_reasons::{
        HOST_EXITED, HOST_INTERRUPTED, RUNNER_CRASH, RUNNER_SHUTDOWN,
    },
    serde::{Deserialize, Serialize},
    serde_json::{json, Map, Value},
    std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    },
    subc_protocol::{scope::ScopeStamp, BindIdentity, Principal},
    thalamus_harness::{
        contract::{DeliveryId, SessionHandle},
        ledger::ReceiptChange,
    },
};

#[cfg(test)]
pub(crate) mod model_change_samples;
#[cfg(test)]
pub(crate) mod output_ref_samples;
#[cfg(test)]
pub(crate) mod stopped_usage_samples;
#[cfg(test)]
pub(crate) mod test_saved_reset_real;
#[cfg(test)]
pub(crate) mod test_tool_versions_real;
#[cfg(test)]
mod tests_claude_code;
#[cfg(test)]
mod tests_claude_code_real;
#[cfg(test)]
pub(crate) mod tests_opencode2_real;
#[cfg(test)]
pub(crate) mod turn_reference_samples;
// Runner test modules that live in the module (src/runner_tests.rs), re-exported under
// `crate::runner` so the module's other tests reach them by their old `runner::` names.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(crate) use crate::runner_tests::runner_daemon_upgrade_tests as daemon_upgrade_tests;
#[cfg(test)]
pub(crate) use crate::runner_tests::runner_tests_call_yield as tests_call_yield;
#[cfg(test)]
pub(crate) use crate::runner_tests::runner_tests_held_calls as tests_held_calls;
#[cfg(test)]
pub(crate) mod tests_message_hooks_real;
#[cfg(test)]
mod tests_pi_head_input;
#[cfg(test)]
mod tests_pi_history;
#[cfg(test)]
mod tests_pi_identity;
#[cfg(test)]
mod tests_pi_step_cost;
#[cfg(test)]
pub(crate) mod tests_post_tool_real;
#[cfg(test)]
pub(crate) mod tests_pre_tool_real;
#[cfg(test)]
pub(crate) mod tests_ride_receipt;
#[cfg(test)]
pub(crate) mod tests_saved_output_real;
#[cfg(test)]
mod tests_server_fallback;

/// Compare each earlier message as sent, without normalizing its JSON or comparing
/// request-level framing that follows the messages. Cache markers are left out: every
/// request puts them on its own newest messages, and the provider's cache ignores them.
#[cfg(test)]
pub(crate) fn assert_request_message_prefix(before: &str, after: &str) {
    #[derive(Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        messages: Vec<&'a serde_json::value::RawValue>,
    }
    let before: Request<'_> = serde_json::from_str(before).unwrap();
    let after: Request<'_> = serde_json::from_str(after).unwrap();
    assert!(!before.messages.is_empty());
    assert!(after.messages.len() > before.messages.len());
    let unmarked = |message: &str| {
        let mut left = message.to_owned();
        while let Some(start) = left.find(r#","cache_control":{"#) {
            let end = start
                + left[start..]
                    .find('}')
                    .expect("a marker has no nested object");
            left.replace_range(start..=end, "");
        }
        left
    };
    for (old, new) in before.messages.iter().zip(after.messages) {
        assert_eq!(unmarked(old.get()), unmarked(new.get()));
    }
}

pub mod export {
    pub use thalamus_harness_runner::runner::export::*;
    #[cfg(test)]
    mod tests_opencode2_real;
}

pub mod import {
    pub use thalamus_harness_runner::runner::import::*;
    #[cfg(test)]
    mod tests_real;
}

pub mod fork {
    pub use thalamus_harness_runner::runner::fork::*;
    pub mod pi {
        pub use thalamus_harness_runner::runner::fork::pi::*;
        #[cfg(test)]
        #[path = "../../../pi_head/fork/tests.rs"]
        mod tests;
    }
}
