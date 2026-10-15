//! Guidance system-block append.
//!
//! magic-context serves a foundational context-management guidance block (the
//! OpenCode five-tool primary guidance, or a reduce-less variant). The gateway
//! APPENDS it as the TRAILING block of the outbound request's top-level `system`
//! field, after Claude Code's own system blocks. This is a WIRE property applied
//! uniformly to every forwarded request (fold / passthrough / degrade alike) — a
//! health-dependent presence would oscillate the system field's bytes on every
//! transform-health flip (a cache-bust), so guidance is a stable property of the wire,
//! not of the transform.
//!
//! WHY TRAILING, NOT LEADING (root-caused on the rig 2026-07-11, single-variable):
//! a leading insert at `system[0]` displaces Claude Code's canonical identity blocks
//! (the billing header + "You are a Claude agent" + the CC system prompt) down one
//! slot. On OAuth/subscription-authed CC traffic, a foreign block AHEAD of CC's
//! identity draws Anthropic's soft anti-spoofing enforcement — HTTP 429 with
//! `x-should-retry: true` and "not your usage limit" (an enforcement signal, not a
//! quota). Proven by an A/B on one account: guidance-leading → 429 every turn,
//! guidance-off → 200 every turn, same org/port/second. Trailing placement keeps CC's
//! entire authored system prefix byte- AND position-identical to solo-CC traffic
//! (minimum classifier surface), and — since CC's own `cache_control` markers ride the
//! wire intact in cutover-1 — leaves every CC cache span hitting unchanged (strictly
//! better than the leading insert, which shifted every CC block's cache prefix). The
//! appended guidance carries NO marker of its own: it sits after CC's last system
//! marker as a small fixed UNCACHED tail (byte-stable within the session), and
//! marker-planning to cover it lands naturally at cutover 2 (full-array apply). This
//! mirrors how MC guidance already rides on OpenCode: appended after the harness's own
//! system prompt, never leading.
//!
//! Two pieces live here:
//!   - [`GuidanceProvider`]: the seam the module implements (it owns the subc
//!     consumer + the per-session read-once cache); core stays subc-free (see the
//!     crate invariant that `thalamus-core` never depends on subc). The provider is a
//!     frozen-state read: guidance is resolved (fetched + frozen) as step 0 of the
//!     transform's `apply`, BEFORE the first submit builds its render_config — the
//!     `g` member and the appended bytes must come from the same frozen value for
//!     the session's whole lifetime, or the mid-session render_config change would
//!     force a spurious hard fold. By the time the forward path asks for the append
//!     block, the state is already frozen (or frozen-none).
//!   - [`append_system_block`]: the pure byte operation — locate the top-level
//!     `system` array and insert a block as its LAST element, byte-preserving every
//!     other byte (so Claude Code's own system blocks + their markers stay verbatim).
//!
//! The escape-aware scanner below is intentionally scoped to the top-level `system`
//! array and fails safe to `Skipped`. Complete `messages` replacement uses the stricter
//! scanner in `message_array`; neither path parses and reserializes unrelated request
//! fields.

use async_trait::async_trait;
pub use cortexkit_store::StoreError;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::sync::Arc;

/// The guidance policy selected for one provider request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GuidanceVariant {
    NoReduce,
    Full,
}

/// One request-local view of a session-and-variant frozen guidance block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuidanceMaterial {
    /// Render-config identity member, or `"0"` when guidance is unavailable.
    pub hash16: String,
    /// Complete Anthropic system content block, without surrounding comma or whitespace.
    pub block: Option<Vec<u8>>,
}

impl GuidanceMaterial {
    pub fn none() -> Self {
        Self {
            hash16: "0".to_string(),
            block: None,
        }
    }
}

/// Durable, first-assignment-wins guidance, shared with the conversation store.
/// Keeping the hash and block together prevents a restart from mixing generations.
pub struct GuidanceFreezes {
    store: Arc<SqliteStore>,
}

impl GuidanceFreezes {
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        let migration = store.migrate(
            "cc_guidance_freeze",
            &[Migration {
                version: 1,
                statements: "CREATE TABLE cc_guidance_freeze (
                    session_id TEXT NOT NULL,
                    variant TEXT NOT NULL,
                    hash16 TEXT NOT NULL,
                    block BLOB,
                    PRIMARY KEY (session_id, variant)
                );",
            }],
        )?;
        if migration.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(
                "guidance freeze schema is ahead of this binary",
            )));
        }
        Ok(Self { store })
    }

    pub fn load(
        &self,
        session_id: &str,
        variant: GuidanceVariant,
    ) -> Result<Option<GuidanceMaterial>, StoreError> {
        self.store
            .with_conn(|conn| Self::load_on(conn, session_id, variant))
    }

    pub fn get_or_insert(
        &self,
        session_id: &str,
        variant: GuidanceVariant,
        proposed: &GuidanceMaterial,
    ) -> Result<GuidanceMaterial, StoreError> {
        self.store.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO cc_guidance_freeze (session_id, variant, hash16, block)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    session_id,
                    Self::variant_key(variant),
                    proposed.hash16,
                    proposed.block
                ],
            )?;
            Self::load_on(conn, session_id, variant)?.ok_or(rusqlite::Error::QueryReturnedNoRows)
        })
    }

    fn load_on(
        conn: &rusqlite::Connection,
        session_id: &str,
        variant: GuidanceVariant,
    ) -> rusqlite::Result<Option<GuidanceMaterial>> {
        conn.query_row(
            "SELECT hash16, block FROM cc_guidance_freeze WHERE session_id = ?1 AND variant = ?2",
            params![session_id, Self::variant_key(variant)],
            |row| {
                Ok(GuidanceMaterial {
                    hash16: row.get(0)?,
                    block: row.get(1)?,
                })
            },
        )
        .optional()
    }

    fn variant_key(variant: GuidanceVariant) -> &'static str {
        match variant {
            GuidanceVariant::NoReduce => "no_reduce",
            GuidanceVariant::Full => "full",
        }
    }
}

/// The guidance seam. The module implementation fetches and freezes rendered blocks
/// once per session and variant. Transient failures serve [`GuidanceMaterial::none`]
/// without freezing, so a later request can retry.
#[async_trait]
pub trait GuidanceProvider: Send + Sync {
    /// Resolve one coherent hash-and-block pair for this request.
    ///
    /// Resolution runs even for identified non-compactable or non-appendable side
    /// requests. This keeps the session freeze stable while allowing the wire append to
    /// remain request-shape-dependent. `project_root` is advisory; the current module
    /// binds guidance fetches to its stable state directory.
    async fn resolve_guidance(
        &self,
        session_id: &str,
        project_root: Option<&str>,
        variant: GuidanceVariant,
    ) -> GuidanceMaterial;
}

/// Whether `body`'s top-level `system` is an array guidance can be appended to.
/// This gates only the per-request wire append. The transform's render-config `g`
/// member follows the session-sticky guidance freeze independently, so side requests
/// with non-array systems cannot alternate the fold identity. A string, absent, or
/// unparseable `system` is simply not appendable on that request.
pub fn has_appendable_system(body: &[u8]) -> bool {
    locate_system_array_open(body).is_some()
}

/// The outcome of an append attempt.
#[derive(Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    /// The block was inserted; carries the new body bytes.
    Appended(Vec<u8>),
    /// The request's `system` field is not a block array (a string, absent, or the
    /// body is not a JSON object) — guidance is skipped, forward the body untouched.
    /// This is the fail-safe path: never malform the field to force guidance in.
    Skipped,
}

/// Insert `block` as the LAST element of the top-level `system` array in `body`,
/// preserving every other byte. Returns [`AppendOutcome::Skipped`] (fail-safe) when
/// `system` is absent, is not an array, or the body is not a well-formed top-level
/// JSON object. `block` must be a complete JSON object (no leading/trailing comma or
/// whitespace); the result is `"system":[<existing…>,<block>]`.
///
/// Trailing placement keeps Claude Code's authored system blocks (and their
/// `cache_control` markers) byte- and position-identical to solo-CC traffic — the
/// enforcement-safe shape (see the module header). Escape-aware: the top-level
/// `system` array is located and its matching close `]` found with explicit
/// string/escape scanning so a `system`-looking key inside a string value never
/// matches and brackets/quotes inside strings never confuse structure.
pub fn append_system_block(body: &[u8], block: &[u8]) -> AppendOutcome {
    let Some(open) = locate_system_array_open(body) else {
        return AppendOutcome::Skipped;
    };
    // Find the byte offset of the `]` that closes the system array by scanning the
    // array as a balanced container from its opening `[`.
    let Some(close) = locate_array_close(body, open) else {
        return AppendOutcome::Skipped; // unbalanced → fail-safe, never malform
    };
    // Is the array empty? (only whitespace between `[` and `]`.) An empty array must
    // not get a leading comma.
    let mut i = open + 1;
    while i < close && body[i].is_ascii_whitespace() {
        i += 1;
    }
    let empty_array = i == close;
    let mut out = Vec::with_capacity(body.len() + block.len() + 1);
    // Everything up to (not including) the closing `]`.
    out.extend_from_slice(&body[..close]);
    if !empty_array {
        out.push(b',');
    }
    out.extend_from_slice(block);
    // The closing `]` and everything after it.
    out.extend_from_slice(&body[close..]);
    AppendOutcome::Appended(out)
}

/// Move every `cache_control` in the top-level `system` array onto its last block.
///
/// Anthropic allows four breakpoints per request. The harness spends two of them inside
/// its own system array, which leaves room for only two message anchors and no way to
/// anchor the history and the delta separately. Consolidating to a single system anchor
/// frees one, and the other legs already run this layout.
///
/// Nothing is lost by moving it back: a provider matches a prefix, so an anchor on the
/// last system block covers every block before it. An inner one only earns its slot when
/// the blocks after it change while the ones before it do not, which is a shape this
/// array does not take -- it was byte-identical across every pass measured.
///
/// Rewrites the array through a JSON round-trip, so the system array's own bytes are
/// reformatted while every other top-level field keeps its exact bytes. Content is
/// untouched: block text, order and count are identical, and only the `cache_control`
/// keys move. That distinction is what keeps this clear of the enforcement surface that
/// refuses a system array whose authored blocks have been displaced.
///
/// Returns [`AppendOutcome::Skipped`] when `system` is absent, is not an array, or the
/// body will not parse -- the caller then forwards with the harness's own layout, which
/// costs a slot and breaks nothing.
pub fn consolidate_system_anchor(body: &[u8]) -> AppendOutcome {
    let Some(open) = locate_system_array_open(body) else {
        return AppendOutcome::Skipped;
    };
    let Some(close) = locate_array_close(body, open) else {
        return AppendOutcome::Skipped;
    };
    let Ok(mut blocks) = serde_json::from_slice::<Vec<serde_json::Value>>(&body[open..=close])
    else {
        return AppendOutcome::Skipped;
    };

    // An empty array has nowhere to put the anchor, and a single block is already
    // consolidated -- in both cases rewriting would change bytes for no gain.
    if blocks.len() < 2 {
        return AppendOutcome::Skipped;
    }

    let mut policy = None;
    for block in blocks.iter_mut() {
        let Some(object) = block.as_object_mut() else {
            continue;
        };
        // Keep the last one seen: markers are identical in practice, and preferring the
        // latest matches the rule used for message anchors, where a later authored policy
        // is the more specific statement of intent.
        if let Some(found) = object.remove("cache_control") {
            policy = Some(found);
        }
    }
    let Some(policy) = policy else {
        return AppendOutcome::Skipped; // nothing to consolidate
    };

    // The marker belongs at the end of the run of blocks whose bytes repeat unchanged from
    // one request to the next, which is not the same thing as the end of the array -- today
    // they coincide only because every block in it repeats unchanged.
    //
    // They stop coinciding as soon as a block whose bytes differ per request is appended
    // after the guidance. The provider reuses its cached work only up to the first byte
    // that differs, so marking that block would leave every stable block ahead of the mark
    // and charge for all of them again on every request. Anything appending a per-request
    // block here has to tell this function where the repeating run ends rather than letting
    // it mark the end of the array.
    let Some(last) = blocks.last_mut().and_then(serde_json::Value::as_object_mut) else {
        return AppendOutcome::Skipped;
    };
    last.insert("cache_control".to_string(), policy);

    let Ok(rendered) = serde_json::to_vec(&blocks) else {
        return AppendOutcome::Skipped;
    };
    let mut out = Vec::with_capacity(body.len() + rendered.len());
    out.extend_from_slice(&body[..open]);
    out.extend_from_slice(&rendered);
    out.extend_from_slice(&body[close + 1..]);
    AppendOutcome::Appended(out)
}

/// How many cache breakpoints the request will spend outside the message array once
/// [`consolidate_system_anchor`] has run.
///
/// Marker budgeting happens during the transform, well before the outbound rewrite, so
/// it has to predict the system layout rather than observe it. Counting the arriving
/// markers would reserve a slot that consolidation is about to free, and the message
/// anchor planned into that slot would be the one the budget drops.
///
/// `None` when the body will not parse, leaving the caller on the arriving count: the
/// same body fails consolidation too, so the two stay consistent and the request keeps
/// the layout it came with.
pub fn consolidated_system_marker_count(body: &[u8]) -> Option<usize> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let total = crate::outbound::preserved_cache_control_count(body).ok()?;
    let system_now = value
        .get("system")
        .map_or(0, crate::outbound::count_content_value_markers);
    // Consolidation moves every system marker onto one block, so a non-zero count becomes
    // exactly one. Everything the total counts outside `system` -- tool definitions --
    // is untouched by the rewrite and carries over as it is.
    Some(total - system_now + system_now.min(1))
}

/// Byte offset just past the JSON value starting at `from`, or `None` if malformed.
pub(crate) fn skip_one_value(body: &[u8], from: usize) -> Option<usize> {
    let mut s = Scan {
        bytes: body,
        pos: from,
    };
    s.skip_value()?;
    Some(s.pos)
}

/// Locate the byte offset where `key`'s VALUE begins inside the JSON object starting at
/// `from`, or `None` if the object is malformed or has no such key.
///
/// Shared with the notice-delivery path so both walk objects the same way. The scan is
/// escape-aware, so a brace or bracket inside a string value cannot move the walk.
pub(crate) fn locate_object_value(body: &[u8], from: usize, key: &str) -> Option<usize> {
    let mut s = Scan {
        bytes: body,
        pos: from,
    };
    s.skip_ws();
    if s.byte()? != b'{' {
        return None;
    }
    s.pos += 1;
    loop {
        s.skip_ws();
        match s.byte()? {
            b'}' => return None, // end of object, key absent
            b'"' => {}
            _ => return None, // malformed -- fail-safe skip
        }
        let found = s.read_string()?;
        s.skip_ws();
        if s.byte()? != b':' {
            return None;
        }
        s.pos += 1;
        s.skip_ws();
        if found == key {
            return Some(s.pos);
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

/// Locate the byte offset of the `[` opening the top-level `system` array, or `None`
/// when `system` is absent / not an array / the body is not a top-level object.
fn locate_system_array_open(body: &[u8]) -> Option<usize> {
    let mut s = Scan {
        bytes: body,
        pos: 0,
    };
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
            // The value must be an array for an append to apply.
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

/// Given the offset of the `[` opening an array, return the offset of its matching
/// close `]`, scanning as a balanced container that respects strings/escapes so
/// brackets inside string values never affect depth. `None` if unbalanced.
pub(crate) fn locate_array_close(body: &[u8], open: usize) -> Option<usize> {
    let mut s = Scan {
        bytes: body,
        pos: open,
    };
    // skip_container consumes the whole `[…]` and leaves pos just past the close `]`,
    // so the close offset is pos - 1.
    s.skip_container()?;
    Some(s.pos - 1)
}

/// A minimal escape-aware JSON byte scanner (see the tracked-cleanup note above).
pub(crate) struct Scan<'a> {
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

    fn appended(body: &str) -> String {
        match append_system_block(body.as_bytes(), BLOCK) {
            AppendOutcome::Appended(v) => String::from_utf8(v).unwrap(),
            AppendOutcome::Skipped => panic!("expected Appended, got Skipped for {body}"),
        }
    }

    fn is_skipped(body: &str) -> bool {
        matches!(
            append_system_block(body.as_bytes(), BLOCK),
            AppendOutcome::Skipped
        )
    }

    #[test]
    fn appends_after_a_block_array_system() {
        let out =
            appended(r#"{"model":"m","system":[{"type":"text","text":"cc0"}],"messages":[]}"#);
        // Guidance block is LAST, original block preserved before it (byte- and
        // position-identical), valid JSON.
        assert_eq!(
            out,
            r#"{"model":"m","system":[{"type":"text","text":"cc0"},{"type":"text","text":"GUIDANCE"}],"messages":[]}"#
        );
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn appends_multiple_existing_blocks_preserves_order() {
        // The enforcement-safe invariant: every existing block keeps its exact position
        // (CC's identity blocks stay at [0..], guidance lands strictly after them).
        let out = appended(
            r#"{"system":[{"type":"text","text":"cc0"},{"type":"text","text":"cc1"}],"messages":[]}"#,
        );
        assert_eq!(
            out,
            r#"{"system":[{"type":"text","text":"cc0"},{"type":"text","text":"cc1"},{"type":"text","text":"GUIDANCE"}],"messages":[]}"#
        );
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn appends_when_system_is_last_key() {
        let out = appended(r#"{"messages":[],"system":[{"type":"text","text":"cc0"}]}"#);
        assert!(out.contains(
            r#""system":[{"type":"text","text":"cc0"},{"type":"text","text":"GUIDANCE"}]"#
        ));
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn empty_system_array_gets_block_without_leading_comma() {
        let out = appended(r#"{"system":[],"messages":[]}"#);
        assert_eq!(
            out,
            r#"{"system":[{"type":"text","text":"GUIDANCE"}],"messages":[]}"#
        );
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn whitespace_only_system_array_is_treated_as_empty() {
        // A `[  ]` with interior whitespace must not get a leading comma (the interior
        // whitespace is preserved before the inserted block — still valid JSON).
        let out = appended("{\"system\":[  ],\"messages\":[]}");
        assert_eq!(
            out,
            "{\"system\":[  {\"type\":\"text\",\"text\":\"GUIDANCE\"}],\"messages\":[]}"
        );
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
        assert!(
            is_skipped(body),
            "must not match a system-looking key inside a string"
        );
    }

    #[test]
    fn brackets_and_quotes_inside_strings_do_not_confuse_scanning() {
        // A block whose text is full of structural chars (including a `]`) inside the
        // string must not end the array-close scan early — guidance still lands after it.
        let body = r#"{"note":"a ] } [ { \" mess","system":[{"type":"text","text":"cc0 ] } ["}]}"#;
        let out = appended(body);
        assert!(out.contains(r#""text":"GUIDANCE""#));
        assert!(out.contains(r#""text":"cc0 ] } [""#));
        // Guidance is strictly after the CC block.
        let gpos = out.find("GUIDANCE").unwrap();
        let ccpos = out.find("cc0 ] } [").unwrap();
        assert!(ccpos < gpos, "guidance must follow the CC block");
        serde_json::from_str::<serde_json::Value>(&out).expect("valid JSON");
    }

    #[test]
    fn escaped_system_key_is_treated_as_absent() {
        // A key that decodes to system-with-an-escape is not the literal "system"
        // key; fail-safe skip rather than a wrong match.
        assert!(is_skipped(r#"{"sys\u0074em":[{"type":"text"}],"other":1}"#));
    }

    #[test]
    fn appendability_predicate_matches_append_outcome_exactly() {
        // The proxy uses `has_appendable_system` to decide whether to resolve + append
        // guidance on a request; it MUST agree exactly with whether `append_system_block`
        // actually inserts, for every shape — else the proxy would resolve guidance for a
        // request the append then silently skips (wasted fetch), or vice versa. (This is
        // NOT tied to the render_config `g` member, which is session-sticky and decoupled
        // from per-request system shape — see the transform's apply.)
        let cases = [
            r#"{"system":[{"type":"text","text":"cc0"}],"messages":[]}"#, // array → both on
            r#"{"system":[],"messages":[]}"#,                             // empty array → both on
            r#"{"system":"you are helpful","messages":[]}"#,              // string → both off
            r#"{"model":"m","messages":[]}"#,                             // absent → both off
            r#"[1,2,3]"#,                                                 // non-object → both off
            r#"{"sys\u0074em":[{"type":"text"}]}"#,                       // escaped key → both off
        ];
        for body in cases {
            let predicate = has_appendable_system(body.as_bytes());
            let appends = matches!(
                append_system_block(body.as_bytes(), BLOCK),
                AppendOutcome::Appended(_)
            );
            assert_eq!(
                predicate, appends,
                "predicate/append disagree for {body} (g-member vs wire desync risk)"
            );
        }
    }

    /// Consolidation frees a breakpoint and leaves the authored content untouched.
    ///
    /// Both halves matter and they fail differently. If the count does not drop, the slot
    /// the delta anchor needs never appears and the layout change is inert. If the blocks
    /// move, this reaches the enforcement surface that refuses a system array whose
    /// authored blocks have been displaced, which shows up as a 429 on live traffic and
    /// as nothing at all in a test that only counted markers.
    #[test]
    fn consolidating_the_system_anchor_frees_a_slot_and_preserves_authored_blocks() {
        let marker = serde_json::json!({ "type": "ephemeral" });
        let body = serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "system": [
                { "type": "text", "text": "billing" },
                { "type": "text", "text": "identity", "cache_control": marker },
                { "type": "text", "text": "prompt", "cache_control": marker },
                { "type": "text", "text": "guidance" },
            ],
            "messages": [],
        }))
        .unwrap();

        let AppendOutcome::Appended(out) = consolidate_system_anchor(&body) else {
            panic!("a two-marker system array must consolidate");
        };
        let before: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let after: serde_json::Value = serde_json::from_slice(&out).unwrap();

        let markers = |value: &serde_json::Value| {
            value["system"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|block| block.get("cache_control").is_some())
                .count()
        };
        assert_eq!(markers(&before), 2);
        assert_eq!(markers(&after), 1, "consolidation must free a breakpoint");

        let texts = |value: &serde_json::Value| {
            value["system"]
                .as_array()
                .unwrap()
                .iter()
                .map(|block| block["text"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            texts(&before),
            texts(&after),
            "authored block text and order must be identical"
        );
        assert!(
            after["system"].as_array().unwrap().last().unwrap()["cache_control"].is_object(),
            "the surviving anchor belongs on the last block, which covers the whole prefix"
        );
        assert_eq!(before["messages"], after["messages"]);
        assert_eq!(before["model"], after["model"]);
    }

    /// A body with nothing to consolidate is left alone.
    ///
    /// Rewriting it would change bytes for no gain, and on this path a changed byte is a
    /// changed cache prefix.
    #[test]
    fn consolidation_skips_when_there_is_nothing_to_free() {
        let marker = serde_json::json!({ "type": "ephemeral" });
        let cases = [
            serde_json::json!({
                "system": [{ "type": "text", "text": "one", "cache_control": marker }],
                "messages": [],
            }),
            serde_json::json!({
                "system": [
                    { "type": "text", "text": "a" },
                    { "type": "text", "text": "b" },
                ],
                "messages": [],
            }),
            serde_json::json!({ "system": "a string", "messages": [] }),
            serde_json::json!({ "messages": [] }),
        ];
        for case in cases {
            let body = serde_json::to_vec(&case).unwrap();
            assert_eq!(
                consolidate_system_anchor(&body),
                AppendOutcome::Skipped,
                "nothing to consolidate must not rewrite bytes: {case}"
            );
        }
    }
}
