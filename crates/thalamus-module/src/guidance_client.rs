//! Module-side guidance resolution + per-session freeze (cutover 1).
//!
//! magic-context serves a foundational context-management guidance block via a
//! `guidance.get` op on the bound ToolProvider route. This type fetches it ONCE per
//! wire session, freezes the rendered block + its content-hash for the session's
//! lifetime, and serves both:
//!   - the frozen `hash16` — the `g` member of the render_config the transform submits
//!     (so magic-context's fold discipline sees guidance adoption as one coordinated
//!     transition), read by [`SubcTransform`] in `apply`;
//!   - the frozen block bytes — prepended to the outbound `system` field on the core
//!     forward path via the [`GuidanceProvider`] seam.
//!
//! Both reads MUST return the SAME frozen value for a session's whole lifetime, or the
//! render_config `g` member and the prepended bytes would disagree turn-over-turn and
//! bust the prompt cache. The freeze is keyed on the bare wire `session_id` (available
//! at BOTH call sites — the composite lineage key is not visible on the core forward
//! path), and it is idempotent: the first turn resolves and freezes, every later turn
//! reads. A first-turn fetch failure freezes LIFETIME-NONE (no guidance for this
//! session, retried next session) so presence never oscillates within a session — the
//! absent→present mid-session flip is structurally impossible.
//!
//! The FETCH is the only guidance path that talks to subc; it lives here in the module
//! (core stays subc-free). [`GuidanceProvider::system_prefix_block`] is a pure read of
//! the frozen map — it never fetches, so a non-compactable request that never ran
//! `apply` simply has no frozen entry and gets no guidance (correct: guidance is a
//! property of the agentic conversation, not of one-off side-requests).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::GuidanceProvider;

/// The guidance variant to request. `no_reduce` = the four-tool block
/// (memory/search/expand/note) with `ctx_reduce` and the §N§ tagging omitted — the
/// coherent Claude Code gateway surface before the U1 tail-reclaim flip. At U1 this
/// switches to `full` and the resulting content_hash flip forces one coordinated fold.
const GUIDANCE_VARIANT: &str = "no_reduce";

/// A resolved-and-frozen guidance record for one session.
#[derive(Debug, Clone)]
struct Frozen {
    /// The block bytes to prepend (a complete JSON `system` content object), or `None`
    /// when this session has no guidance (fetch failed at the first turn, or the
    /// response was empty/malformed). `None` freezes for the session's lifetime.
    block: Option<Vec<u8>>,
    /// The render_config `g` member: the first 16 hex chars of the content hash, or
    /// `"0"` when there is no guidance. Frozen with `block`.
    hash16: String,
}

impl Frozen {
    fn none() -> Self {
        Self {
            block: None,
            hash16: "0".to_string(),
        }
    }
}

/// Fetches + freezes guidance per session, and serves the frozen block to core via
/// [`GuidanceProvider`]. Cheap to clone the `Arc`; the transform and the proxy hold the
/// SAME instance so the freeze the transform performs is the one the proxy prepends.
pub struct GuidanceCache {
    consumer: Arc<SubcConsumer>,
    module_id: String,
    harness: String,
    /// Per-session frozen state. `Mutex` (not held across the fetch await) guards a
    /// read-once map: miss → drop lock → fetch → re-lock → insert-if-absent (first
    /// writer wins, so a rare concurrent first-turn still yields ONE frozen value).
    frozen: Mutex<HashMap<String, Arc<Frozen>>>,
}

impl GuidanceCache {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        module_id: impl Into<String>,
        harness: impl Into<String>,
    ) -> Self {
        Self {
            consumer,
            module_id: module_id.into(),
            harness: harness.into(),
            frozen: Mutex::new(HashMap::new()),
        }
    }

    /// Resolve (fetch + freeze on first call) the guidance for `session_id`, returning
    /// the frozen `g` member (the render_config hash16, or `"0"` for no guidance).
    /// Idempotent for the session's lifetime. `project_root` is used only to build the
    /// bind identity for the fetch (guidance content is profile-level, not
    /// project-specific, but the route bind requires a well-formed identity).
    ///
    /// Called by the transform's `apply` at step 0, BEFORE it builds the render_config,
    /// so the `g` member returned here and the block the core forward path later
    /// prepends (via [`GuidanceProvider`]) come from this one frozen value.
    pub async fn resolve_frozen(&self, session_id: &str, project_root: Option<&str>) -> String {
        self.resolve_frozen_record(session_id, project_root)
            .await
            .hash16
            .clone()
    }

    /// Resolve (fetch + freeze on first call) and return the whole frozen record. The
    /// single resolve path shared by the transform (which takes `.hash16` for `g`) and
    /// the proxy provider (which takes `.block` to prepend), so the two never diverge.
    /// Idempotent per session; insert-if-absent so concurrent first-turns converge on
    /// one value.
    async fn resolve_frozen_record(
        &self,
        session_id: &str,
        project_root: Option<&str>,
    ) -> Arc<Frozen> {
        if let Some(hit) = self.get_cached(session_id) {
            return hit;
        }
        // Miss: fetch outside the lock. A fetch failure freezes lifetime-none.
        let frozen = match self.fetch(session_id, project_root).await {
            Some(f) => Arc::new(f),
            None => Arc::new(Frozen::none()),
        };
        // Insert-if-absent: first writer wins so concurrent first-turns converge.
        let mut map = match self.frozen.lock() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        Arc::clone(map.entry(session_id.to_string()).or_insert(frozen))
    }

    fn get_cached(&self, session_id: &str) -> Option<Arc<Frozen>> {
        let map = match self.frozen.lock() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        map.get(session_id).map(Arc::clone)
    }

    /// Fetch guidance.get for one session. Returns `Some(Frozen)` with a block on a
    /// well-formed non-empty response, `None` on any failure/empty (→ lifetime-none).
    /// Parsing is deliberately fail-safe: any schema drift or missing field yields
    /// `None` (no guidance) rather than a malformed prepend — the worst case is a
    /// session runs guidance-less, never a corrupt system field.
    async fn fetch(&self, session_id: &str, project_root: Option<&str>) -> Option<Frozen> {
        let resp = match self
            .fetch_variant_raw(session_id, project_root, GUIDANCE_VARIANT)
            .await
        {
            Some(r) => r,
            None => {
                // The transport call itself failed (route unbound / MC down) — distinct
                // from a well-formed response we reject below. Logged so a guidance-OFF
                // session is diagnosable (a healthy freeze is silent).
                eprintln!(
                    "thalamus guidance freeze: guidance.get fetch failed for session (guidance OFF this session)"
                );
                return None;
            }
        };
        match parse_guidance_response(&resp) {
            Some(f) => Some(f),
            None => {
                // MC answered but the body did not yield a usable block (missing/short
                // content_hash, empty bytes, or a schema this build cannot use). Log the
                // reason + a bounded head of the raw bytes so the exact drift is visible
                // without a rebuild — this is the difference between "guidance silently
                // OFF" being a 1-look diagnosis vs a multi-round hunt.
                let head: String = String::from_utf8_lossy(&resp).chars().take(240).collect();
                eprintln!(
                    "thalamus guidance freeze: guidance.get response REJECTED (guidance OFF this session); raw head: {head}"
                );
                None
            }
        }
    }

    /// Fetch one guidance variant and return the RAW response bytes (or `None` on any
    /// transport failure). Used by the freeze path (via [`fetch`]) and by the
    /// deploy-gate smoke, which fetches two variants to assert magic-context honors the
    /// `variant` field.
    pub async fn fetch_variant_raw(
        &self,
        session_id: &str,
        project_root: Option<&str>,
        variant: &str,
    ) -> Option<Vec<u8>> {
        let body = serde_json::to_vec(&serde_json::json!({
            "kind": "guidance.get",
            "session_id": session_id,
            "variant": variant,
        }))
        .ok()?;
        let identity = BindIdentity {
            project_root: project_root.map(std::path::PathBuf::from).unwrap_or_default(),
            harness: self.harness.clone(),
            session: session_id.to_string(),
        };
        let target = RouteTarget::ToolProvider {
            module_id: self.module_id.clone(),
        };
        match self
            .consumer
            .call(target, identity, body, CallOptions::default())
            .await
        {
            Ok(bytes) => Some(bytes),
            Err(e) => {
                // Surface the transport/route error (route_unbound / session_mismatch /
                // module error) instead of swallowing it — the exact code is what tells
                // whether the guidance route bound and matched the session. project_root
                // is logged too since an empty/wrong root is a common bind-reject cause.
                eprintln!(
                    "thalamus guidance.get call failed (variant={variant}, session={session_id}, root={:?}): {e}",
                    project_root
                );
                None
            }
        }
    }
}

/// The default guidance variant (the reduce-less Claude Code gateway surface pre-U1).
pub const DEFAULT_VARIANT: &str = GUIDANCE_VARIANT;

#[async_trait]
impl GuidanceProvider for GuidanceCache {
    /// Resolve (fetch + freeze on the session's first touch) and return the frozen
    /// block for `session_id`. Resolving here — not a pure cache read — is what lets a
    /// cold non-compactable request (one that never runs the transform's `apply`) still
    /// freeze + carry guidance, so the `system` field never flips absent→present
    /// mid-session. Idempotent: a later `apply` (or another forward) reads the SAME
    /// frozen value. Shares the exact resolve path the transform uses, so the render
    /// config `g` member and this block come from one freeze.
    async fn system_prefix_block(
        &self,
        session_id: &str,
        project_root: Option<&str>,
    ) -> Option<Vec<u8>> {
        self.resolve_frozen_record(session_id, project_root)
            .await
            .block
            .clone()
    }
}

/// The outcome of the deploy-gate guidance smoke (cutover 1, unit 5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuidanceSmoke {
    /// Both variants returned, their content differs, and the reduce-less variant
    /// carries no `ctx_reduce` / tag-sigil substring — guidance-prepend is safe to
    /// activate.
    Pass,
    /// A defect: the two variants are identical (a stale magic-context that ignores the
    /// `variant` field), or the reduce-less variant leaked a reduce directive. Carries
    /// the reason. Guidance-prepend must NOT activate; the value leg is otherwise fine
    /// (guidance is additive — absence is safe).
    Fail(String),
}

/// Classify the deploy-gate smoke from the two variants' RAW response bytes.
/// `full` and `no_reduce` are the raw `guidance.get` responses. Pure over the bytes so
/// it is unit-testable without a live route.
///
/// Asserts (endorsed by magic-context + SUBCONSCIOUS):
///   - the two variants' `content_hash` (or, absent that, their `bytes`) DIFFER — a
///     stale binary that ignores `variant` returns identical content;
///   - the `no_reduce` variant's `bytes` contain no `ctx_reduce` / §-sigil substring —
///     a second independent enforcement of the model-facing coherence invariant.
pub fn classify_guidance_smoke(full: &[u8], no_reduce: &[u8]) -> GuidanceSmoke {
    let full_v: serde_json::Value = match serde_json::from_slice(full) {
        Ok(v) => v,
        Err(e) => return GuidanceSmoke::Fail(format!("full variant unparseable: {e}")),
    };
    let nr_v: serde_json::Value = match serde_json::from_slice(no_reduce) {
        Ok(v) => v,
        Err(e) => return GuidanceSmoke::Fail(format!("no_reduce variant unparseable: {e}")),
    };
    // Distinguisher: prefer content_hash, fall back to bytes.
    let full_id = variant_identity(&full_v);
    let nr_id = variant_identity(&nr_v);
    match (full_id, nr_id) {
        (Some(a), Some(b)) if a == b => {
            return GuidanceSmoke::Fail(
                "full and no_reduce variants are identical (stale magic-context ignores `variant`)"
                    .to_string(),
            )
        }
        (None, _) | (_, None) => {
            return GuidanceSmoke::Fail("a variant response carried no bytes/content_hash".to_string())
        }
        _ => {}
    }
    // Coherence: the reduce-less variant must not mention ctx_reduce or the §N§ sigil.
    if let Some(text) = nr_v.get("bytes").and_then(|b| b.as_str()) {
        if text.contains("ctx_reduce") || text.contains('§') {
            return GuidanceSmoke::Fail(
                "no_reduce variant leaked a ctx_reduce/§-sigil substring".to_string(),
            );
        }
    }
    // FREEZE-SUCCESS GUARANTEE: the smoke must not pass unless the `no_reduce` variant
    // (the one the per-session freeze actually consumes) parses into a usable block via
    // the SAME path the freeze uses. Without this, the differ/coherence checks above can
    // pass on a response the freeze then rejects (e.g. a missing/short/non-hex
    // `content_hash`, which `variant_identity` tolerates via its `bytes` fallback but
    // `parse_guidance_response` requires) — guidance would be silently OFF on the wire
    // while the smoke reports green. Running the real parse here makes smoke-pass ⟹
    // freeze-success by construction.
    if parse_guidance_response(no_reduce).is_none() {
        return GuidanceSmoke::Fail(
            "no_reduce variant does not parse into a usable guidance block (freeze would reject \
             it — likely a missing/short/non-hex content_hash); guidance would be silently OFF"
                .to_string(),
        );
    }
    GuidanceSmoke::Pass
}

/// A variant's distinguishing identity: its `content_hash` if present, else its raw
/// `bytes` text. `None` when neither is present.
fn variant_identity(v: &serde_json::Value) -> Option<String> {
    if let Some(h) = v.get("content_hash").and_then(|h| h.as_str()) {
        return Some(format!("h:{h}"));
    }
    v.get("bytes").and_then(|b| b.as_str()).map(|t| format!("b:{t}"))
}

/// Parse a guidance.get response into a `Frozen`. Contract (magic-context, source-
/// confirmed): a JSON object `{ ok: true, bytes, hash, content_hash }` where:
///   - `bytes` is the RAW guidance text (a plain string, NOT a JSON block — the
///     text-block wrap below builds a valid `system` block around it). It INCLUDES a
///     frozen per-session date line.
///   - `content_hash` is sha256_hex of the guidance text WITHOUT the date line — the
///     deliberate render_config `g` seed, so midnight (a new date line) does NOT rotate
///     the render_config and bust the cache. We take `content_hash[..16]` for `g`.
///   - `hash` is sha256 of the full served bytes (date line included) — NOT used for
///     `g` (it would rotate at midnight).
///
/// Fail-safe: returns `None` (→ lifetime-none for the session) on empty `bytes` or an
/// absent/short `content_hash`. There is no `ok:false` shape — failures come back as
/// typed CallErrors (handled at the fetch site), so a malformed body here is treated as
/// no-guidance. `content_hash` CANNOT be missing in the real shape, so its absence is a
/// structural surprise → no guidance (never a date-folding fallback derivation, which
/// would rotate `g` nightly).
fn parse_guidance_response(resp: &[u8]) -> Option<Frozen> {
    let v: serde_json::Value = serde_json::from_slice(resp).ok()?;
    // Absent `ok` is tolerated (treated ok-implied); the load-bearing gate is a
    // non-empty `bytes` plus a well-formed `content_hash`.
    if v.get("ok") == Some(&serde_json::Value::Bool(false)) {
        return None;
    }
    let text = v.get("bytes").and_then(|b| b.as_str())?;
    if text.is_empty() {
        return None;
    }
    // `content_hash` (date-independent) seeds `g`. Missing/short → no guidance, never a
    // fallback that would fold the date line into `g`. The value is MC-controlled, so
    // validate the leading 16 chars are ASCII hex before slicing — a multibyte char at
    // byte 16 would make `content_hash[..16]` panic on a non-char-boundary, and a
    // non-hex `g` member would be a malformed render_config. Slicing 16 ASCII bytes is
    // always a valid char boundary.
    let content_hash = v.get("content_hash").and_then(|h| h.as_str())?;
    let hash16: String = content_hash.chars().take(16).collect();
    if hash16.len() != 16 || !hash16.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let block = serde_json::to_vec(&serde_json::json!({
        "type": "text",
        "text": text,
    }))
    .ok()?;
    Some(Frozen {
        block: Some(block),
        hash16,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ok_response_with_content_hash() {
        let resp = br#"{"ok":true,"bytes":"GUIDANCE TEXT","content_hash":"abcdef0123456789ffff"}"#;
        let f = parse_guidance_response(resp).expect("should parse");
        assert_eq!(f.hash16, "abcdef0123456789");
        // serde_json serializes object keys in sorted (BTreeMap) order — `text`
        // before `type` — which is deterministic, exactly what cache stability needs.
        let block = String::from_utf8(f.block.unwrap()).unwrap();
        assert_eq!(block, r#"{"text":"GUIDANCE TEXT","type":"text"}"#);
    }

    #[test]
    fn absent_content_hash_yields_none_never_date_folding_fallback() {
        // content_hash cannot be missing in the real shape; its absence is a structural
        // surprise → no guidance. Critically NOT a sha256(bytes) fallback, which would
        // fold the frozen date line into g and rotate render_config at midnight.
        let resp = br#"{"ok":true,"bytes":"GUIDANCE TEXT WITH DATE"}"#;
        assert!(parse_guidance_response(resp).is_none());
    }

    #[test]
    fn short_content_hash_yields_none() {
        assert!(parse_guidance_response(br#"{"ok":true,"bytes":"x","content_hash":"short"}"#).is_none());
    }

    #[test]
    fn non_char_boundary_content_hash_does_not_panic(){
        // Oracle HIGH #4: an MC-controlled content_hash with a multibyte char at byte
        // 16 would panic `content_hash[..16]` on a non-char-boundary. Guard: we take
        // 16 CHARS and require all ASCII hex, so this is rejected (no guidance), never
        // a panic. 15 ASCII + a 2-byte 'é' → byte 16 is mid-char.
        let resp = r#"{"ok":true,"bytes":"x","content_hash":"0123456789abcdeé0000"}"#.as_bytes();
        assert!(parse_guidance_response(resp).is_none());
    }

    #[test]
    fn non_hex_content_hash_yields_none() {
        // A well-formed-length but non-hex hash would make a malformed render_config g
        // member → reject.
        assert!(parse_guidance_response(
            br#"{"ok":true,"bytes":"x","content_hash":"zzzzzzzzzzzzzzzz0000"}"#
        )
        .is_none());
    }

    #[test]
    fn non_ok_response_yields_none() {
        assert!(parse_guidance_response(br#"{"ok":false,"bytes":"x"}"#).is_none());
    }

    #[test]
    fn empty_or_absent_bytes_yields_none() {
        assert!(parse_guidance_response(br#"{"ok":true,"bytes":"","content_hash":"abcdef0123456789"}"#).is_none());
        assert!(parse_guidance_response(br#"{"ok":true}"#).is_none());
    }

    #[test]
    fn schema_drift_is_fail_safe_none() {
        // Garbage / unexpected shapes never panic and never yield a block.
        assert!(parse_guidance_response(br#"not json"#).is_none());
        assert!(parse_guidance_response(br#"[1,2,3]"#).is_none());
        assert!(parse_guidance_response(br#"{"unexpected":"shape"}"#).is_none());
    }

    #[test]
    fn frozen_none_has_zero_g_member() {
        assert_eq!(Frozen::none().hash16, "0");
        assert!(Frozen::none().block.is_none());
    }

    // A valid 16+ ASCII-hex content_hash (what the freeze requires). Distinct per
    // variant so the differ check passes.
    const HASH_A: &str = "aaaa1111bbbb2222cccc";
    const HASH_B: &str = "1111aaaa2222bbbb3333";

    #[test]
    fn smoke_passes_when_variants_differ_and_no_reduce_is_clean() {
        // `full` legitimately carries ctx_reduce + the §N§ sigil (non-ASCII → string
        // literal, not a byte literal); only the no_reduce variant must be clean. Both
        // carry a valid content_hash so the freeze-success guarantee is satisfied.
        let full = format!(
            r#"{{"ok":true,"bytes":"full guidance with ctx_reduce and §N§","content_hash":"{HASH_A}"}}"#
        );
        let no_reduce = format!(
            r#"{{"ok":true,"bytes":"reduce-less guidance, four tools only","content_hash":"{HASH_B}"}}"#
        );
        assert_eq!(
            classify_guidance_smoke(full.as_bytes(), no_reduce.as_bytes()),
            GuidanceSmoke::Pass
        );
    }

    #[test]
    fn smoke_fails_when_variants_identical() {
        // Stale magic-context ignores `variant` → identical content_hash.
        let same = format!(r#"{{"ok":true,"bytes":"same","content_hash":"{HASH_A}"}}"#);
        match classify_guidance_smoke(same.as_bytes(), same.as_bytes()) {
            GuidanceSmoke::Fail(msg) => assert!(msg.contains("identical")),
            other => panic!("expected Fail, got {other:?}"),
        }
    }

    #[test]
    fn smoke_fails_when_no_reduce_leaks_reduce_directive() {
        let full = format!(r#"{{"ok":true,"bytes":"full","content_hash":"{HASH_A}"}}"#);
        // no_reduce distinct hash but leaks ctx_reduce → coherence violation.
        let no_reduce =
            format!(r#"{{"ok":true,"bytes":"uses ctx_reduce here","content_hash":"{HASH_B}"}}"#);
        match classify_guidance_smoke(full.as_bytes(), no_reduce.as_bytes()) {
            GuidanceSmoke::Fail(msg) => assert!(msg.contains("ctx_reduce")),
            other => panic!("expected Fail, got {other:?}"),
        }
    }

    #[test]
    fn smoke_fails_when_no_reduce_leaks_sigil() {
        let full = format!(r#"{{"ok":true,"bytes":"full text here","content_hash":"{HASH_A}"}}"#);
        let no_reduce =
            format!(r#"{{"ok":true,"bytes":"tag like §3§ leaked","content_hash":"{HASH_B}"}}"#);
        match classify_guidance_smoke(full.as_bytes(), no_reduce.as_bytes()) {
            GuidanceSmoke::Fail(msg) => assert!(msg.contains("sigil")),
            other => panic!("expected Fail, got {other:?}"),
        }
    }

    #[test]
    fn smoke_fails_when_no_reduce_lacks_content_hash_the_freeze_would_reject() {
        // THE FALSE-PASS BUG (found live on the rig): variants that DIFFER by bytes but
        // carry NO content_hash pass the differ/coherence checks, yet the freeze
        // requires content_hash → guidance silently OFF on the wire. The freeze-success
        // guarantee must fail the smoke here so a rebuild/repoint is forced, not a
        // vacuous green.
        let full = br#"{"ok":true,"bytes":"full variant text"}"#;
        let no_reduce = br#"{"ok":true,"bytes":"reduce-less text"}"#;
        match classify_guidance_smoke(full, no_reduce) {
            GuidanceSmoke::Fail(msg) => {
                assert!(msg.contains("usable guidance block") || msg.contains("content_hash"))
            }
            other => panic!("expected Fail (freeze would reject), got {other:?}"),
        }
    }
}
