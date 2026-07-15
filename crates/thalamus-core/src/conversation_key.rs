//! The canonical conversation key — the ONE scope key every per-conversation store
//! is keyed on, and the value `session.resolve` returns.
//!
//! Under one Claude Code `session_id`, a parent conversation and each of its Task
//! subagents are DISTINCT conversations that must not share compaction state, and a
//! `/clear` (or a native auto-compaction) starts a fresh lineage that must not
//! collide with the old one's durable state. This function composes the three
//! discriminating components — `session_id`, the subagent `agent_id` (absent for a
//! parent), and the lineage `epoch` — into one opaque string used identically at
//! every key site (mid-sidecar, usage, effects, and the Magic Context bind) and
//! returned by `session.resolve`. Because it is one function, those sites cannot drift.
//!
//! Encoding (the invariants are load-bearing, not cosmetic):
//!   - `session_id` is ALWAYS the leftmost component and the delimiter is a SUFFIX
//!     separator, never a prefix — magic-context reserves a `mc-historian:` prefix
//!     for its own self-recursion exemption, so a wire key must never begin with a
//!     synthesized prefix.
//!   - The delimiter is `U+241F` (SYMBOL FOR UNIT SEPARATOR), which is outside the
//!     charset of every component (session_id is `[A-Za-z0-9._-]`, agent_id is hex),
//!     so no component can contain it and the parse is unambiguous.
//!   - A PARENT at epoch 0 (never switched) encodes as the BARE `session_id` — so an
//!     existing conversation with no subagents and no `/clear` binds BYTE-IDENTICALLY
//!     to the pre-composite scheme. This backward-compat no-op is a hard requirement:
//!     the rekey ships on a live-dogfooded leg and must not disrupt warm caches.
//!   - A SUBAGENT ALWAYS carries all three components (even epoch 0), giving it three
//!     delimiter-separated parts versus a parent's one or two. That part-count gap is
//!     what prevents a collision between a parent-at-epoch-N `{sid}⟟{N}` and a
//!     subagent — an agent_id that happened to be all-decimal-digits could otherwise
//!     equal a numeric epoch and collapse the two.

/// The component delimiter: U+241F SYMBOL FOR UNIT SEPARATOR. Chosen because it is
/// outside every component's charset (session_id `[A-Za-z0-9._-]`, agent_id hex),
/// so it can never appear inside a component.
pub const KEY_DELIM: char = '\u{241f}';

/// Compose the canonical conversation key from its components.
///
/// `agent_id` is `None` for a parent turn, `Some(hex)` for a subagent. `epoch` is
/// the lineage-switch counter (0 = never switched). The encoding is:
///   - parent, epoch 0        → `{session_id}`                        (bare, back-compat)
///   - parent, epoch N>0      → `{session_id}⟟{N}`
///   - subagent (any epoch)   → `{session_id}⟟{agent_id}⟟{epoch}`     (always 3 parts)
pub fn conversation_key(session_id: &str, agent_id: Option<&str>, epoch: u64) -> String {
    match agent_id {
        None if epoch == 0 => session_id.to_string(),
        None => format!("{session_id}{KEY_DELIM}{epoch}"),
        Some(agent_id) => format!("{session_id}{KEY_DELIM}{agent_id}{KEY_DELIM}{epoch}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parent_epoch_zero_is_bare_session_id() {
        // The backward-compat no-op: an existing never-switched, no-subagent
        // conversation must key byte-identically to the pre-composite scheme.
        assert_eq!(conversation_key("53fa73e8-abc", None, 0), "53fa73e8-abc");
    }

    #[test]
    fn parent_switched_appends_epoch() {
        assert_eq!(
            conversation_key("53fa73e8-abc", None, 1783420151972),
            "53fa73e8-abc\u{241f}1783420151972"
        );
    }

    #[test]
    fn subagent_always_three_parts_even_at_epoch_zero() {
        assert_eq!(
            conversation_key("53fa73e8-abc", Some("a4668d5e43e7bd62d"), 0),
            "53fa73e8-abc\u{241f}a4668d5e43e7bd62d\u{241f}0"
        );
    }

    #[test]
    fn session_id_is_always_leftmost() {
        // Every form begins with the raw session_id, so a reserved wire prefix
        // (e.g. magic-context's `mc-historian:`) can never be spoofed by the key.
        for key in [
            conversation_key("sid", None, 0),
            conversation_key("sid", None, 5),
            conversation_key("sid", Some("ab12"), 0),
            conversation_key("sid", Some("ab12"), 5),
        ] {
            assert!(
                key.starts_with("sid"),
                "key must start with session_id: {key}"
            );
        }
    }

    #[test]
    fn no_collision_between_parent_epoch_and_all_digit_agent_id() {
        // The part-count gap is the anti-collision guarantee: a parent at epoch N is
        // 2 parts; a subagent is 3 parts. Even an all-decimal agent_id that equals a
        // numeric epoch cannot collapse the two, because the subagent form keeps its
        // trailing epoch component.
        let parent_n = conversation_key("sid", None, 1234567890123456);
        let subagent_digit_id = conversation_key("sid", Some("1234567890123456"), 0);
        assert_ne!(parent_n, subagent_digit_id);
        assert_eq!(parent_n.matches(KEY_DELIM).count(), 1);
        assert_eq!(subagent_digit_id.matches(KEY_DELIM).count(), 2);
    }

    #[test]
    fn distinct_subagents_get_distinct_keys() {
        let a = conversation_key("sid", Some("a4668d5e"), 0);
        let b = conversation_key("sid", Some("ab31d7e1"), 0);
        assert_ne!(a, b);
    }

    #[test]
    fn same_conversation_different_epoch_are_distinct() {
        // A /clear (epoch bump) produces a key MC has never seen → fresh lineage.
        assert_ne!(
            conversation_key("sid", None, 0),
            conversation_key("sid", None, 1783420151972)
        );
    }
}
