//! A descent hint uses only the messages that match in both reads, in their shared prefix.
//! Message ids alone do not attest that inherited host bytes stayed identical.
use super::contract::digest::content_digest;
use super::contract::notice::NoticeDescent;
use serde_json::Value;

pub struct ReadEntry {
    pub ordinal: u64,
    /// The message value returned in this session.read entry.
    pub message: Value,
}

/// Hash exactly the value that `session.read` returns in each entry's `message` field.
pub fn message_digest(message: &Value) -> String {
    content_digest(message)
}

/// Inputs are complete lineages in ordinal order, never a page or suffix. A gap
/// stops the hint rather than asserting descent across an unobserved message.
pub fn shared_prefix(
    lineage_id: &str,
    old: &[ReadEntry],
    new: &[ReadEntry],
) -> Option<NoticeDescent> {
    let mut prefix: Option<NoticeDescent> = None;
    for (old, new) in old.iter().zip(new) {
        if old.ordinal != new.ordinal
            || prefix
                .as_ref()
                .is_some_and(|p| p.through_ordinal.checked_add(1) != Some(old.ordinal))
        {
            break;
        }
        let digest = message_digest(&old.message);
        if digest != message_digest(&new.message) {
            break;
        }
        prefix = Some(NoticeDescent::new(lineage_id, old.ordinal, digest));
    }
    prefix
}

pub struct Descent<'a> {
    pub lineage_id: &'a str,
    pub old: &'a [ReadEntry],
    pub new: &'a [ReadEntry],
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn message_digest_matches_compaction_provider_async_vector() {
        let message = json!({
            "role": "user",
            "content": [{"type": "text", "text": "Fix the parser."}]
        });
        assert_eq!(
            message_digest(&message),
            "efc959960e9c3392a28c897f298ca6651073d4d263c7f241eb7956ed87267fc1"
        );
    }

    #[test]
    fn changed_message_stops_descent_even_when_a_later_message_matches() {
        let old = vec![
            ReadEntry {
                ordinal: 0,
                message: json!({"role":"user","content":{"a":1,"b":2}}),
            },
            ReadEntry {
                ordinal: 1,
                message: json!({"role":"assistant","content":"old"}),
            },
            ReadEntry {
                ordinal: 2,
                message: json!({"role":"assistant","content":"same"}),
            },
        ];
        let new = vec![
            ReadEntry {
                ordinal: 0,
                message: json!({"content":{"b":2,"a":1},"role":"user"}),
            },
            ReadEntry {
                ordinal: 1,
                message: json!({"role":"assistant","content":"changed"}),
            },
            ReadEntry {
                ordinal: 2,
                message: json!({"role":"assistant","content":"same"}),
            },
        ];
        let prefix = shared_prefix("old", &old, &new).unwrap();
        assert_eq!(prefix.through_ordinal, 0);
        assert_eq!(prefix.through_digest, message_digest(&old[0].message));
        assert!(shared_prefix("old", &old[1..], &new[1..]).is_none());
        assert!(shared_prefix("old", &[], &new).is_none());
    }
}
