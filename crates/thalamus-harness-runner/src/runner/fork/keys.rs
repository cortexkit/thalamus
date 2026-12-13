//! A fork's routing keys (llm-runner `fork_answer.routing_keys`): its conversation key and
//! each attempt's admission id, `fork:` followed by the lowercase hex SHA-256 of the
//! RFC 8785 serialization of a small object.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// `fork:` and the hex SHA-256 of `value`'s RFC 8785 serialization. The objects hashed
/// here hold only strings and one non-negative integer, whose RFC 8785 form is compact
/// JSON with members sorted by name; each object below is written in that order, so the
/// text is the same whether or not serde_json keeps insertion order.
fn key(value: &Value) -> String {
    let digest = Sha256::digest(value.to_string().as_bytes());
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("fork:{hex}")
}

/// The fork's `conversation_key`: 69 characters whatever the head's key.
pub(crate) fn conversation_key(fork_id: &str, head_key: &str) -> String {
    key(&json!({"fork_id": fork_id, "head_key": head_key}))
}

/// The `admission_id` of attempt `attempt` of ask `ask_id` on fork `fork_id`.
pub(crate) fn admission_id(fork_id: &str, ask_id: &str, attempt: u64) -> String {
    key(&json!({"ask_id": ask_id, "attempt": attempt, "fork_id": fork_id}))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keys are the contract's: a hash of exactly the RFC 8785 text, computed here
    /// from the text written out by hand, and 69 characters even for a 256-character
    /// head key. A key derived from any other serialization (another member order,
    /// whitespace, the attempt as a string) differs.
    #[test]
    fn fork_routing_keys_hash_the_rfc_8785_text() {
        let hash = |text: &str| {
            let digest = Sha256::digest(text.as_bytes());
            let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("fork:{hex}")
        };
        let head = "h".repeat(256);
        let conversation = conversation_key("fork_1", &head);
        assert_eq!(
            conversation,
            hash(&format!(r#"{{"fork_id":"fork_1","head_key":"{head}"}}"#))
        );
        assert_eq!(conversation.len(), 69);
        assert_eq!(
            admission_id("fork_1", "ask \"1\"", 2),
            hash(r#"{"ask_id":"ask \"1\"","attempt":2,"fork_id":"fork_1"}"#)
        );
        assert_ne!(
            admission_id("fork_1", "a", 2),
            hash(r#"{"ask_id":"a","attempt":"2","fork_id":"fork_1"}"#)
        );
        assert_ne!(
            admission_id("fork_1", "a", 1),
            admission_id("fork_1", "a", 2)
        );
    }
}
