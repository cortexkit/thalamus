//! Turn native model order into the provider's view of one step.

use cortexkit_role_tool_provider::call::CallStep;
use sha2::{Digest, Sha256};

use crate::runner::host::{ModelToolCall, ToolPosition};
use crate::runner::store::tool_call_records::CallState;

/// A sibling known to be going to this provider, and whether its result is durable.
pub(crate) enum Sibling {
    Other,
    Pending,
    Done,
}

pub(crate) struct RecordedSibling {
    pub provider: String,
    pub state: CallState,
    pub dispatched: bool,
    pub answered: bool,
}

pub(crate) fn head_sibling(
    provider: &str,
    call: &ModelToolCall,
    record: Option<RecordedSibling>,
    planned_provider: impl FnOnce() -> Option<String>,
) -> Sibling {
    if let Some(record) = record {
        return if record.provider != provider || (!record.dispatched && !record.state.open()) {
            // A record is prepared before a route is opened. A failure at that gate
            // has an outcome, but was never sent to any provider.
            Sibling::Other
        } else if record.answered {
            Sibling::Done
        } else {
            // In particular, a held call from an earlier module instance still waits
            // for its provider's result. The restart itself is not a result.
            Sibling::Pending
        };
    }
    if !call.refused && planned_provider().as_deref() == Some(provider) {
        Sibling::Pending
    } else {
        Sibling::Other
    }
}

pub(crate) fn for_provider(
    position: &ToolPosition,
    mut sibling: impl FnMut(&ModelToolCall) -> Sibling,
) -> CallStep {
    let mid = &position.message_id;
    let message_id = if !mid.is_empty()
        && mid.len() <= 256
        && mid.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        mid.clone()
    } else {
        format!("step:{:x}", Sha256::digest(mid.as_bytes()))
    };
    let mut earlier = Vec::new();
    let mut done = Vec::new();
    for (index, call) in (0..position.index).zip(&position.earlier) {
        match sibling(call) {
            Sibling::Other => {}
            Sibling::Pending => earlier.push(index),
            Sibling::Done => {
                earlier.push(index);
                done.push(index);
            }
        }
    }
    CallStep::new(message_id, position.index, earlier, done)
}

#[cfg(any(test, feature = "test-seams"))]
pub mod tests {
    use super::*;
    use serde_json::json;

    pub const CALLS: &[(&str, &str)] = &[
        ("complete", "read"),
        ("routed", "read"),
        ("refused", "read"),
        ("held_across_restart", "read"),
        ("unknown_outcome", "read"),
        ("not_yet_sent", "read"),
        ("later", "read"),
    ];

    pub fn arguments(id: &str) -> serde_json::Value {
        if id == "routed" {
            json!({"machine":"remote"})
        } else {
            json!({})
        }
    }

    pub fn assert_sibling_step(position: ToolPosition) {
        let destination = "files";
        let step = for_provider(&position, |call| {
            let record = match call.id.as_str() {
                "complete" => Some((CallState::Tombstone, true, true)),
                "held_across_restart" => Some((CallState::Held, true, false)),
                "unknown_outcome" => Some((CallState::Done, true, false)),
                "refused" => Some((CallState::Done, false, false)),
                _ => None,
            }
            .map(|(state, dispatched, answered)| RecordedSibling {
                provider: destination.into(),
                state,
                dispatched,
                answered,
            });
            head_sibling(destination, call, record, || {
                assert_eq!(call.name, "read");
                Some(
                    if call.arguments["machine"] == "remote" {
                        "remote-files"
                    } else {
                        destination
                    }
                    .into(),
                )
            })
        });
        assert_eq!(
            step,
            CallStep::new(&position.message_id, 6, vec![0, 3, 4, 5], vec![0])
        );
        assert!(step.validate().is_ok());
    }

    #[test]
    fn step_uses_a_stable_token_only_for_unrepresentable_message_ids() {
        let position = |mid: &str| ToolPosition {
            message_id: mid.into(),
            index: 0,
            earlier: Vec::new(),
        };
        let encode = |mid| for_provider(&position(mid), |_| unreachable!());
        assert_eq!(encode("msg_1").message_id, "msg_1");
        assert_eq!(encode("a résumé").message_id, encode("a résumé").message_id);
        assert_ne!(encode("a résumé").message_id, encode("b résumé").message_id);
        assert!(encode("a résumé").validate().is_ok());
    }
}
