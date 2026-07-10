//! Guidance system-block prepend (cutover 1).
//!
//! magic-context serves a foundational context-management guidance block (the
//! OpenCode five-tool primary guidance, or a reduce-less variant). The gateway
//! prepends it as the LEADING block of the outbound request's top-level `system`
//! field, so it rides inside Claude Code's existing last-block `cache_control` marker
//! for free (no new marker, no cap pressure). This is a WIRE property applied
//! uniformly to every forwarded request (fold / passthrough / degrade alike) — a
//! health-dependent presence would oscillate the system field's bytes on every
//! transform-health flip (a cache-bust), so guidance is a stable property of the wire,
//! not of the transform.
//!
//! Two pieces live here:
//!   - [`GuidanceProvider`]: the seam the module implements (it owns the subc
//!     consumer + the per-session read-once cache); core stays subc-free (see the
//!     crate invariant that `thalamus-core` never depends on subc). The provider is a
//!     frozen-state read: guidance is resolved (fetched + frozen) as step 0 of the
//!     transform's `apply`, BEFORE the first submit builds its render_config — the
//!     `g` member and the prepended bytes must come from the same frozen value for
//!     the session's whole lifetime, or the mid-session render_config change would
//!     force a spurious hard fold. By the time the forward path asks for the prepend
//!     block, the state is already frozen (or frozen-none).
//!   - [`prepend_system_block`]: the pure byte operation — locate the top-level
//!     `system` array and insert a block as its first element, byte-preserving every
//!     other byte (so Claude Code's own system blocks + their markers stay verbatim).
//!
//! NOTE (tracked cleanup): the escape-aware JSON scanning below is a focused
//! re-derivation of the same primitive in `byte_splice.rs`. byte_splice retires at
//! cutover 2 (full-array apply); when it does, the escape-aware scanner should be
//! unified into one shared primitive here rather than left duplicated. It is
//! deliberately NOT shared now to avoid refactoring the live splice path during a
//! coordinated deploy window.

use async_trait::async_trait;

/// The guidance seam. The module implementation fetches `guidance.get` once per
/// session, freezes the rendered block for the session's lifetime, and returns it
/// here; a first-turn fetch failure yields `None` for the session's lifetime
/// (deterministic, logged — never oscillates presence within a session).
#[async_trait]
pub trait GuidanceProvider: Send + Sync {
    /// The guidance block (a single Anthropic `system` content block, already
    /// serialized as a JSON object like `{"type":"text","text":"…"}`) to prepend for
    /// this session, or `None` when no guidance applies (unavailable this session, or
    /// not configured). The returned bytes MUST be a complete JSON object with no
    /// surrounding whitespace or comma.
    ///
    /// This RESOLVES (fetches + freezes on the session's first touch) so that a cold
    /// non-compactable request — one that never runs the transform's `apply` — still
    /// freezes and prepends guidance, keeping the `system` field byte-stable across a
    /// session's whole lifetime (no absent→present mid-session flip). The freeze is
    /// idempotent and keyed on the bare wire `session_id`; the transform's `apply`
    /// resolves the SAME frozen value for its render_config `g` member. `project_root`
    /// only shapes the fetch's bind identity (guidance content is profile-level).
    async fn system_prefix_block(
        &self,
        session_id: &str,
        project_root: Option<&str>,
    ) -> Option<Vec<u8>>;
}

/// Whether `body`'s top-level `system` is a prependable array (the shared predicate
/// that gates BOTH the transform's render_config `g` member and the proxy's wire
/// prepend, so the two can never disagree about whether a session carries guidance).
/// A string / absent / unparseable `system` is not prependable — guidance is off for
/// that request, and the `g` member must be `"0"` to match.
pub fn has_prependable_system(body: &[u8]) -> bool {
    locate_system_array_open(body).is_some()
}

/// The outcome of a prepend attempt.
#[derive(Debug, PartialEq, Eq)]
pub enum PrependOutcome {
    /// The block was inserted; carries the new body bytes.
    Prepended(Vec<u8>),
    /// The request's `system` field is not a block array (a string, absent, or the
    /// body is not a JSON object) — guidance is skipped, forward the body untouched.
    /// This is the fail-safe path: never malform the field to force guidance in.
    Skipped,
}

/// Insert `block` as the FIRST element of the top-level `system` array in `body`,
/// preserving every other byte. Returns [`PrependOutcome::Skipped`] (fail-safe) when
/// `system` is absent, is not an array, or the body is not a well-formed top-level
/// JSON object. `block` must be a complete JSON object (no leading/trailing comma or
/// whitespace); the result is `"system":[<block>,<existing…>]`.
///
/// Escape-aware: the top-level `system` key is located with explicit string/escape
/// scanning so a `system`-looking key inside a string value elsewhere never matches
/// and brackets/quotes inside strings never confuse structure.
pub fn prepend_system_block(body: &[u8], block: &[u8]) -> PrependOutcome {
    match locate_system_array_open(body) {
        Some(open) => {
            // `open` is the index of the `[` that opens the system array. Insert the
            // block + a comma immediately after it. If the array is EMPTY (`[]`), the
            // trailing comma would be invalid, so handle that by inserting without the
            // comma when the next non-ws byte is `]`.
            let after_open = open + 1;
            let mut i = after_open;
            while i < body.len() && body[i].is_ascii_whitespace() {
                i += 1;
            }
            let empty_array = body.get(i) == Some(&b']');
            let mut out = Vec::with_capacity(body.len() + block.len() + 1);
            out.extend_from_slice(&body[..after_open]);
            out.extend_from_slice(block);
            if !empty_array {
                out.push(b',');
            }
            out.extend_from_slice(&body[after_open..]);
            PrependOutcome::Prepended(out)
        }
        None => PrependOutcome::Skipped,
    }
}

/// Locate the byte offset of the `[` opening the top-level `system` array, or `None`
/// when `system` is absent / not an array / the body is not a top-level object.
fn locate_system_array_open(body: &[u8]) -> Option<usize> {
    let mut s = Scan { bytes: body, pos: 0 };
    s.skip_ws();
    if s.byte()? != b'{' {
        return None;
    }
    s.pos += 1;
    loop {
        s.skip_ws();
        match s.byte()? {
            b'}' => return None, // end of object, no system key
            b'"' => {}
            _ => return None, // malformed — fail-safe skip
        }
        let key = s.read_string()?;
        s.skip_ws();
        if s.byte()? != b':' {
            return None;
        }
        s.pos += 1;
        s.skip_ws();
        let value_start = s.pos;
        if key == "system" {
            // The value must be an array for a prepend to apply.
            return if body.get(value_start) == Some(&b'[') {
                Some(value_start)
            } else {
                None // string / object / absent → skip (fail-safe)
            };
        }
        s.skip_value()?;
        s.skip_ws();
        match s.byte()? {
            b',' => s.pos += 1,
            b'}' => return None,
            _ => return None,
        }
    }
}

/// A minimal escape-aware JSON byte scanner (see the tracked-cleanup note above).
struct Scan<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Scan<'a> {
    fn byte(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.byte() {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    /// Read a JSON string starting at the opening quote; returns its decoded-enough
    /// content for key comparison (escapes are consumed but not fully decoded — key
    /// matching only needs the common case, and any `\`-containing key simply won't
    /// equal "system"). Leaves `pos` just past the closing quote.
    fn read_string(&mut self) -> Option<String> {
        if self.byte()? != b'"' {
            return None;
        }
        self.pos += 1;
        let start = self.pos;
        while let Some(b) = self.byte() {
            match b {
                b'\\' => {
                    // Skip the escape and the escaped byte (a `system` key never
                    // contains an escape, so an escaped key is correctly != "system").
                    self.pos += 2;
                }
                b'"' => {
                    let content = &self.bytes[start..self.pos];
                    self.pos += 1;
                    return std::str::from_utf8(content).ok().map(str::to_string);
                }
                _ => self.pos += 1,
            }
        }
        None // unterminated
    }

    /// Skip one JSON value (string/object/array/scalar) with balanced containers,
    /// respecting strings so brackets/quotes inside strings do not affect depth.
    fn skip_value(&mut self) -> Option<()> {
        match self.byte()? {
            b'"' => {
                self.read_string()?;
                Some(())
            }
            b'{' | b'[' => self.skip_container(),
            _ => self.skip_scalar(),
        }
    }

    fn skip_container(&mut self) -> Option<()> {
        let open = self.byte()?;
        let close = if open == b'{' { b'}' } else { b']' };
        self.pos += 1;
        let mut depth = 1usize;
        while let Some(b) = self.byte() {
            match b {
                b'"' => {
                    self.read_string()?;
                    continue;
                }
                x if x == open => depth += 1,
                x if x == close => {
                    depth -= 1;
                    if depth == 0 {
                        self.pos += 1;
                        return Some(());
                    }
                }
                _ => {}
            }
            self.pos += 1;
        }
        None // unbalanced
    }

    fn skip_scalar(&mut self) -> Option<()> {
        while let Some(b) = self.byte() {
            if matches!(b, b',' | b'}' | b']') || b.is_ascii_whitespace() {
                break;
            }
            self.pos += 1;
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOCK: &[u8] = br#"{"type":"text","text":"GUIDANCE"}"#;

    fn prepended(body: &str) -> String {
        match prepend_system_block(body.as_bytes(), BLOCK) {
            PrependOutcome::Prepended(v) => String::from_utf8(v).unwrap(),
            PrependOutcome::Skipped => panic!("expected Prepended, got Skipped for {body}"),
        }
    }

    fn is_skipped(body: &str) -> bool {
        matches!(
            prepend_system_block(body.as_bytes(), BLOCK),
            PrependOutcome::Skipped
        )
    }

    #[test]
    fn prepends_into_a_block_array_system() {
        let out = prepended(r#"{"model":"m","system":[{"type":"text","text":"cc0"}],"messages":[]}"#);
        // Guidance block is first, original block preserved after it, valid JSON.
        assert_eq!(
            out,
            r#"{"model":"m","system":[{"type":"text","text":"GUIDANCE"},{"type":"text","text":"cc0"}],"messages":[]}"#
        );
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn prepends_when_system_is_last_key() {
        let out = prepended(r#"{"messages":[],"system":[{"type":"text","text":"cc0"}]}"#);
        assert!(out.contains(r#""system":[{"type":"text","text":"GUIDANCE"},{"type":"text","text":"cc0"}]"#));
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn empty_system_array_gets_block_without_trailing_comma() {
        let out = prepended(r#"{"system":[],"messages":[]}"#);
        assert_eq!(out, r#"{"system":[{"type":"text","text":"GUIDANCE"}],"messages":[]}"#);
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn string_system_is_skipped_fail_safe() {
        // Real small/odd requests send system as a string; never malform it.
        assert!(is_skipped(r#"{"system":"you are helpful","messages":[]}"#));
    }

    #[test]
    fn absent_system_is_skipped() {
        assert!(is_skipped(r#"{"model":"m","messages":[]}"#));
    }

    #[test]
    fn non_object_body_is_skipped() {
        assert!(is_skipped(r#"[1,2,3]"#));
        assert!(is_skipped(r#""just a string""#));
    }

    #[test]
    fn system_looking_key_inside_a_string_value_does_not_match() {
        // A prior value containing `"system":[` inside a STRING must not be mistaken
        // for the real key. The real system here is a STRING → must Skip, proving the
        // scanner did not latch onto the decoy inside the messages string.
        let body = r#"{"messages":[{"role":"user","content":"look: \"system\":[fake]"}],"system":"real-string"}"#;
        assert!(is_skipped(body), "must not match a system-looking key inside a string");
    }

    #[test]
    fn brackets_and_quotes_inside_strings_do_not_confuse_scanning() {
        // A value before `system` full of structural chars inside strings must be
        // skipped correctly so the real system array is still found.
        let body = r#"{"note":"a ] } [ { \" mess","system":[{"type":"text","text":"cc0"}]}"#;
        let out = prepended(body);
        assert!(out.contains(r#""text":"GUIDANCE""#));
        assert!(out.contains(r#""text":"cc0""#));
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn escaped_system_key_is_treated_as_absent() {
        // A key that decodes to system-with-an-escape is not the literal "system"
        // key; fail-safe skip rather than a wrong match.
        assert!(is_skipped(r#"{"sys\u0074em":[{"type":"text"}],"other":1}"#));
    }

    #[test]
    fn prependability_predicate_matches_prepend_outcome_exactly() {
        // The proxy uses `has_prependable_system` to decide whether to resolve + prepend
        // guidance on a request; it MUST agree exactly with whether `prepend_system_block`
        // actually inserts, for every shape — else the proxy would resolve guidance for a
        // request the prepend then silently skips (wasted fetch), or vice versa. (This is
        // NOT tied to the render_config `g` member, which is session-sticky and decoupled
        // from per-request system shape — see the transform's apply.)
        let cases = [
            r#"{"system":[{"type":"text","text":"cc0"}],"messages":[]}"#, // array → both on
            r#"{"system":[],"messages":[]}"#,                             // empty array → both on
            r#"{"system":"you are helpful","messages":[]}"#,             // string → both off
            r#"{"model":"m","messages":[]}"#,                            // absent → both off
            r#"[1,2,3]"#,                                                // non-object → both off
            r#"{"sys\u0074em":[{"type":"text"}]}"#,                     // escaped key → both off
        ];
        for body in cases {
            let predicate = has_prependable_system(body.as_bytes());
            let prepends = matches!(
                prepend_system_block(body.as_bytes(), BLOCK),
                PrependOutcome::Prepended(_)
            );
            assert_eq!(
                predicate, prepends,
                "predicate/prepend disagree for {body} (g-member vs wire desync risk)"
            );
        }
    }
}
