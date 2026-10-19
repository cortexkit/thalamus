//! A fork hint is derived only from the common prefix of complete read entries.
//! Message ids alone do not attest that inherited host bytes stayed identical.
use super::contract::digest::content_digest;
use super::contract::notice::NoticeDescent;
use serde_json::Value;

pub struct ReadEntry {
    pub ordinal: u64,
    /// The full session.read entry, not only its opaque host body.
    pub entry: Value,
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
        let digest = content_digest(&old.entry);
        if digest != content_digest(&new.entry) {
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
    fn changed_entry_stops_descent_even_when_a_later_entry_matches() {
        let old = vec![
            ReadEntry {
                ordinal: 0,
                entry: json!({"mid":"m0","body":{"a":1,"b":2}}),
            },
            ReadEntry {
                ordinal: 1,
                entry: json!({"mid":"m1","body":"old"}),
            },
            ReadEntry {
                ordinal: 2,
                entry: json!({"mid":"m2","body":"same"}),
            },
        ];
        let new = vec![
            ReadEntry {
                ordinal: 0,
                entry: json!({"body":{"b":2,"a":1},"mid":"m0"}),
            },
            ReadEntry {
                ordinal: 1,
                entry: json!({"mid":"m1","body":"changed"}),
            },
            ReadEntry {
                ordinal: 2,
                entry: json!({"mid":"m2","body":"same"}),
            },
        ];
        let prefix = shared_prefix("old", &old, &new).unwrap();
        assert_eq!(prefix.through_ordinal, 0);
        assert_eq!(prefix.through_digest, content_digest(&old[0].entry));
        assert!(shared_prefix("old", &old[1..], &new[1..]).is_none());
        assert!(shared_prefix("old", &[], &new).is_none());
    }
}
