//! Module-side guidance resolution and per-session freeze.
//!
//! magic-context serves a foundational context-management guidance block through the
//! bound ToolProvider route. The proxy resolves one [`GuidanceMaterial`] per identified
//! request before planning. That single value supplies both the request-local `g` hash
//! submitted to the transform and the block appended to the provider-bound `system`
//! array, so one request cannot observe mismatched guidance states.
//!
//! Each variant freezes independently under the bare wire `session_id`, which is available
//! before composite lineage resolution. The first usable response freezes that variant's
//! rendered block and content hash for the session lifetime. A definitive absence freezes
//! only that variant to none. Transport, route, and other transient failures do not freeze
//! a value, allowing a later request to retry without making the current request internally
//! inconsistent.
//!
//! Fetching is the only guidance path that talks to subc, so it remains in this module
//! while core stays subc-free. Request wire evidence selects the variant before resolution;
//! appendability also prevents an unusable full-guidance selection.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::guidance::{GuidanceFreezes, StoreError};
use thalamus_core::{GuidanceMaterial, GuidanceProvider, GuidanceVariant};

const NO_REDUCE_VARIANT: &str = "no_reduce";
const FULL_VARIANT: &str = "full";

fn guidance_request_body(session_id: &str, variant: &str) -> Option<Vec<u8>> {
    let tool_present = match variant {
        FULL_VARIANT => true,
        NO_REDUCE_VARIANT => false,
        _ => return None,
    };
    serde_json::to_vec(&serde_json::json!({
        "kind": "guidance.get",
        "session_id": session_id,
        "serializer_profile": "claude-code-anthropic",
        "tool_present": tool_present,
        "variant": variant,
    }))
    .ok()
}

fn variant_name(variant: GuidanceVariant) -> &'static str {
    match variant {
        GuidanceVariant::NoReduce => NO_REDUCE_VARIANT,
        GuidanceVariant::Full => FULL_VARIANT,
    }
}

type Frozen = GuidanceMaterial;

/// The outcome of one guidance resolution attempt — the distinction that decides
/// whether the result may be FROZEN for the session's lifetime.
enum FetchOutcome {
    /// magic-context returned a usable guidance block. Freeze it.
    Block(Frozen),
    /// magic-context answered DEFINITIVELY that this profile/session has no guidance
    /// (a well-formed response that yields no block). Freeze lifetime-none — stable and
    /// correct, guidance genuinely does not apply.
    DefinitiveNone,
    /// A TRANSIENT failure — a transport-class `CallError` (module warming / target
    /// unavailable / timeout / route error / not-sent). Do NOT freeze: leave the
    /// session unfrozen so the next identified request retries. This is what lets
    /// guidance self-heal after a magic-context deploy bounce instead of silently
    /// degrading every session whose first turn landed during the bounce. A later
    /// successful freeze changes the guidance bytes once, then holds them stable.
    Transient,
}

/// Fetches + freezes guidance per session, and serves the frozen block to core via
/// [`GuidanceProvider`]. Cheap to clone the `Arc`; the proxy resolves the whole material
/// once per request, then supplies its hash to the transform and its block to the append.
pub struct GuidanceCache {
    consumer: Arc<SubcConsumer>,
    module_id: String,
    harness: String,
    /// The stable bind root for every `guidance.get` call, a directory guaranteed to
    /// exist (the module's `state_dir`). guidance.get is purely `(session_id, variant)`
    /// keyed on magic-context's side (project_root is never read there, verified at
    /// source; on_bind mints no durable state for the root), so the bind root is only a
    /// `route.open` validity formality. Using a stable existing root rather than the wire
    /// request's transient `project_root`, which is `None` on a session's small first
    /// turns, is what makes the freeze succeed on the first touch: a `None`/nonexistent
    /// root makes route.open reject `invalid_project_root`, which previously froze the
    /// session lifetime-none. The bind SESSION stays the real conversation session (the
    /// frozen-date row keys on it); only the root is stabilized.
    bind_root: String,
    /// Per-session frozen state. `Mutex` (not held across the fetch await) guards a
    /// read-once map: miss → drop lock → fetch → re-lock → insert-if-absent (first
    /// writer wins, so a rare concurrent first-turn still yields ONE frozen value). A
    /// key is inserted ONLY for a positive block or a definitive-none; a transient
    /// failure leaves the key ABSENT so the next touch re-attempts.
    frozen: Mutex<HashMap<(String, GuidanceVariant), Arc<Frozen>>>,
    durable: GuidanceFreezes,
}

impl GuidanceCache {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        module_id: impl Into<String>,
        harness: impl Into<String>,
        bind_root: impl Into<String>,
        durable: GuidanceFreezes,
    ) -> Self {
        Self {
            consumer,
            module_id: module_id.into(),
            harness: harness.into(),
            bind_root: bind_root.into(),
            frozen: Mutex::new(HashMap::new()),
            durable,
        }
    }

    /// Resolve (fetch + freeze on first call) and return the whole frozen record. The
    /// single resolve path shared by the transform (which takes `.hash16` for `g`) and
    /// the proxy (which passes `.hash16` to the transform and appends `.block`), so the
    /// two values never diverge.
    /// Idempotent per session; insert-if-absent so concurrent first-turns converge on
    /// one value.
    async fn resolve_frozen_record(
        &self,
        session_id: &str,
        variant: GuidanceVariant,
    ) -> Arc<Frozen> {
        match resolve_record(
            &self.frozen,
            &self.durable,
            session_id,
            variant,
            self.fetch(session_id, variant),
        )
        .await
        {
            Ok(frozen) => frozen,
            Err(error) => {
                // Do not fetch a new generation or cache a value that was not pinned.
                // A later request retries storage instead of making the failure permanent.
                tracing::warn!(target: "guidance", ?error, "guidance freeze storage unavailable");
                Arc::new(Frozen::none())
            }
        }
    }

    /// Fetch guidance.get for one session and CLASSIFY the outcome (block /
    /// definitive-none / transient) — the distinction that decides whether the result
    /// may be frozen. A transport failure and an unparseable body are BOTH transient
    /// (retry next touch); only an explicit well-formed empty-guidance response is a
    /// definitive-none. This is what makes guidance self-heal after an mc bounce rather
    /// than silently freezing lifetime-none on the first turn that lands during it.
    async fn fetch(&self, session_id: &str, variant: GuidanceVariant) -> FetchOutcome {
        let resp = match self
            .fetch_variant_raw(session_id, variant_name(variant))
            .await
        {
            Some(r) => r,
            None => {
                // The call itself failed (route error / MC warming / timeout / not-sent /
                // a module error frame) — none of these is a definitive "no guidance"
                // answer, so do not freeze; retry on the next identified request. The
                // specific CallError is logged by fetch_variant_raw.
                return FetchOutcome::Transient;
            }
        };
        // magic-context answered. A usable block freezes; an explicit empty-guidance
        // answer is a definitive-none (freeze, stable); anything else (drift: missing/
        // short content_hash, unexpected shape) is treated as TRANSIENT — a
        // well-formed-but-unusable body is not a definitive "no guidance" answer, so we
        // retry (and a permanent drift is caught by the deploy-gate smoke, never
        // shipping). Loud either way.
        if let Some(f) = parse_guidance_response(&resp) {
            return FetchOutcome::Block(f);
        }
        if is_definitive_no_guidance(&resp) {
            return FetchOutcome::DefinitiveNone;
        }
        let head: String = String::from_utf8_lossy(&resp).chars().take(240).collect();
        tracing::warn!(
            target: "guidance",
            "freeze deferred, response unusable, retrying next turn; raw head: {head}"
        );
        FetchOutcome::Transient
    }

    /// Fetch one guidance variant and return the RAW response bytes, or `None` when the
    /// call FAILED (a transport/route error or a module error frame — a transient class,
    /// never a definitive answer). Used by the freeze path (via [`fetch`]) and by the
    /// deploy-gate smoke. Binds to the cache's STABLE `bind_root` (not the request's
    /// transient project_root) so route.open always succeeds.
    pub async fn fetch_variant_raw(&self, session_id: &str, variant: &str) -> Option<Vec<u8>> {
        let body = guidance_request_body(session_id, variant)?;
        let identity = BindIdentity::new(
            std::path::PathBuf::from(&self.bind_root),
            self.harness.clone(),
            session_id.to_string(),
        );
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
                // Failed calls leave the session's guidance unfrozen, so a later
                // request can fetch it again. Startup retries may repeat the same
                // error while Magic Context's store is opening. Log call details at
                // debug; the smoke retry task warns when guidance turns off or on.
                tracing::debug!(
                    target: "guidance",
                    "guidance.get call failed (variant={variant}, session={session_id}, root={}): {e}",
                    self.bind_root
                );
                None
            }
        }
    }
}

/// Map a fetch outcome to `(value_to_serve, should_freeze)`. Pure so the freeze policy
/// is unit-testable without a live route:
///   - `Block`          → serve the block, FREEZE (final for the session).
///   - `DefinitiveNone` → serve none, FREEZE (final; guidance genuinely doesn't apply).
///   - `Transient`      → serve none THIS turn, do NOT freeze (retry next turn).
///
/// The served `none` value is byte-identical whether frozen (DefinitiveNone) or not
/// (Transient), so a session that starts during an mc bounce and freezes a block the
/// next turn takes exactly ONE designed HARD (none → block), never two.
fn freeze_decision(outcome: FetchOutcome) -> (Arc<Frozen>, bool) {
    match outcome {
        FetchOutcome::Block(f) => (Arc::new(f), true),
        FetchOutcome::DefinitiveNone => (Arc::new(Frozen::none()), true),
        FetchOutcome::Transient => (Arc::new(Frozen::none()), false),
    }
}

async fn resolve_record(
    frozen: &Mutex<HashMap<(String, GuidanceVariant), Arc<Frozen>>>,
    durable: &GuidanceFreezes,
    session_id: &str,
    variant: GuidanceVariant,
    fetch: impl std::future::Future<Output = FetchOutcome>,
) -> Result<Arc<Frozen>, StoreError> {
    let key = (session_id.to_string(), variant);
    {
        let mut map = frozen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(hit) = map.get(&key) {
            return Ok(Arc::clone(hit));
        }
        if let Some(stored) = durable.load(session_id, variant)? {
            let stored = Arc::new(stored);
            map.insert(key, Arc::clone(&stored));
            return Ok(stored);
        }
    }
    // Fetch outside the lock, then check again: a concurrent resolve may have pinned
    // a value while this request awaited a transient or a different generation.
    settle_resolution(frozen, durable, session_id, variant, fetch.await)
}

fn settle_resolution(
    frozen: &Mutex<HashMap<(String, GuidanceVariant), Arc<Frozen>>>,
    durable: &GuidanceFreezes,
    session_id: &str,
    variant: GuidanceVariant,
    outcome: FetchOutcome,
) -> Result<Arc<Frozen>, StoreError> {
    let (serve, should_freeze) = freeze_decision(outcome);
    let mut map = match frozen.lock() {
        Ok(map) => map,
        Err(poisoned) => poisoned.into_inner(),
    };
    let key = (session_id.to_string(), variant);
    if let Some(hit) = map.get(&key) {
        return Ok(Arc::clone(hit));
    }
    if !should_freeze {
        return Ok(serve);
    }
    let stored = Arc::new(durable.get_or_insert(session_id, variant, &serve)?);
    map.insert(key, Arc::clone(&stored));
    Ok(stored)
}

/// Whether a well-formed guidance.get response is an explicit "no guidance for this
/// profile/session" answer — the ONLY body-level outcome that may freeze lifetime-none
/// (a definitive answer, stable). `ok:false` or an explicit empty-guidance flag qualify;
/// everything else (drift / unexpected shape) is treated as transient and retried.
fn is_definitive_no_guidance(resp: &[u8]) -> bool {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(resp) else {
        return false;
    };
    // An explicit ok:false is a definitive answer. (magic-context's current contract
    // returns typed errors for failures rather than ok:false, so this is a
    // forward-compatible belt: if MC ever returns an explicit "no guidance" body, honor
    // it as definitive rather than retrying forever.)
    v.get("ok") == Some(&serde_json::Value::Bool(false))
}

/// The default guidance variant (the reduce-less Claude Code gateway surface pre-U1).
pub const DEFAULT_VARIANT: &str = NO_REDUCE_VARIANT;

#[async_trait]
impl GuidanceProvider for GuidanceCache {
    /// Resolve (fetch + freeze on the session's first touch) and return the frozen
    /// block for `session_id`. Resolving here — not a pure cache read — is what lets a
    /// cold non-compactable request (one that never runs the transform's `apply`) still
    /// freeze + carry guidance, so the `system` field never flips absent→present
    /// mid-session. Idempotent: a later `apply` (or another forward) reads the SAME
    /// frozen value. Shares the exact resolve path the transform uses, so the render
    /// config `g` member and this block come from one freeze.
    async fn resolve_guidance(
        &self,
        session_id: &str,
        _project_root: Option<&str>,
        variant: GuidanceVariant,
    ) -> GuidanceMaterial {
        // project_root is intentionally ignored: guidance binds to the cache's stable
        // `bind_root`, not the request's transient root (see `bind_root`).
        let frozen = self.resolve_frozen_record(session_id, variant).await;
        GuidanceMaterial {
            hash16: frozen.hash16.clone(),
            block: frozen.block.clone(),
        }
    }
}

/// The outcome of the deploy-gate guidance smoke (cutover 1, unit 5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuidanceSmoke {
    /// Both variants returned, their content differs, and the reduce-less variant
    /// carries no `ctx_reduce` / tag-sigil substring, so guidance append is safe to
    /// activate.
    Pass,
    /// A defect: the two variants are identical (a stale magic-context that ignores the
    /// `variant` field), or the reduce-less variant leaked a reduce directive. Carries
    /// the reason. Guidance append must not activate until a later smoke passes;
    /// configured turns needing full guidance are refused meanwhile.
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
            return GuidanceSmoke::Fail(
                "a variant response carried no bytes/content_hash".to_string(),
            )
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
    if parse_guidance_response(full).is_none() {
        return GuidanceSmoke::Fail(
            "full variant does not parse into a usable guidance block (active requests would \
             fail closed)"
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
    v.get("bytes")
        .and_then(|b| b.as_str())
        .map(|t| format!("b:{t}"))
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
/// Fail-safe: returns `None` on empty `bytes` or an absent/short `content_hash`. The
/// fetch classifier distinguishes an explicit definitive-none response from malformed
/// output, which stays transient and retries. `content_hash` cannot be missing in the
/// healthy shape, so its absence never falls back to a date-bearing derivation that would
/// rotate `g` nightly.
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

    pub(super) struct StoreFixture {
        root: std::path::PathBuf,
        descriptor: cortexkit_store::StorageDescriptor,
    }

    impl StoreFixture {
        pub(super) fn new() -> Self {
            let root = thalamus_core::test_scratch_dir("guidance-freeze");
            std::fs::create_dir_all(&root).unwrap();
            let descriptor = cortexkit_store::StorageDescriptor {
                module_id: "thalamus".into(),
                storage_namespace: "thalamus".into(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: root.join("store.db").to_string_lossy().into_owned(),
                },
            };
            Self { root, descriptor }
        }

        pub(super) fn open(&self) -> Arc<cortexkit_store::SqliteStore> {
            Arc::new(cortexkit_store::open_sqlite(&self.descriptor).unwrap())
        }
    }

    impl Drop for StoreFixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[tokio::test]
    async fn durable_guidance_restart_replays_exact_pair_without_fetch() {
        let fixture = StoreFixture::new();
        let expected = GuidanceMaterial {
            hash16: "0123456789abcdef".into(),
            block: Some(br#"{ "type":"text", "text":"old\n\u00e9" }"#.to_vec()),
        };
        {
            let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
            let frozen = Mutex::new(HashMap::new());
            let first = resolve_record(&frozen, &durable, "s", GuidanceVariant::Full, async {
                FetchOutcome::Block(expected.clone())
            })
            .await
            .unwrap();
            assert_eq!(*first, expected);
            assert_eq!(
                durable.load("s", GuidanceVariant::Full).unwrap(),
                Some(expected.clone())
            );
        }
        let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
        let frozen = Mutex::new(HashMap::new());
        let restarted = resolve_record(&frozen, &durable, "s", GuidanceVariant::Full, async {
            panic!("a stored key must not fetch a newer generation")
        })
        .await
        .unwrap();
        assert_eq!(*restarted, expected);
    }

    #[tokio::test]
    async fn durable_guidance_transient_stores_nothing_and_generation_is_first_assignment() {
        let fixture = StoreFixture::new();
        let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
        let frozen = Mutex::new(HashMap::new());
        let transient = resolve_record(&frozen, &durable, "s", GuidanceVariant::Full, async {
            FetchOutcome::Transient
        })
        .await
        .unwrap();
        assert_eq!(*transient, GuidanceMaterial::none());
        assert!(frozen.lock().unwrap().is_empty());
        assert_eq!(durable.load("s", GuidanceVariant::Full).unwrap(), None);
        let old = GuidanceMaterial {
            hash16: "1111111111111111".into(),
            block: Some(b"old".to_vec()),
        };
        let new = GuidanceMaterial {
            hash16: "2222222222222222".into(),
            block: Some(b"new".to_vec()),
        };
        settle_resolution(
            &frozen,
            &durable,
            "s",
            GuidanceVariant::Full,
            FetchOutcome::Block(old.clone()),
        )
        .unwrap();
        assert_eq!(
            durable
                .get_or_insert("s", GuidanceVariant::Full, &new)
                .unwrap(),
            old
        );
        assert_eq!(
            *resolve_record(&frozen, &durable, "s", GuidanceVariant::Full, async {
                panic!("publishing a generation does not invalidate frozen keys")
            })
            .await
            .unwrap(),
            old
        );
        assert_eq!(
            *resolve_record(
                &frozen,
                &durable,
                "new-session",
                GuidanceVariant::Full,
                async { FetchOutcome::Block(new.clone()) }
            )
            .await
            .unwrap(),
            new
        );
        assert_eq!(
            *resolve_record(&frozen, &durable, "s", GuidanceVariant::NoReduce, async {
                FetchOutcome::DefinitiveNone
            })
            .await
            .unwrap(),
            GuidanceMaterial::none()
        );
        assert_eq!(
            durable.load("s", GuidanceVariant::NoReduce).unwrap(),
            Some(GuidanceMaterial::none())
        );
        drop(durable);
        let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
        assert_eq!(
            *resolve_record(
                &Mutex::new(HashMap::new()),
                &durable,
                "s",
                GuidanceVariant::NoReduce,
                async { panic!("definitive none also survives a restart") }
            )
            .await
            .unwrap(),
            GuidanceMaterial::none()
        );
    }

    #[test]
    fn durable_guidance_refuses_store_ahead_schema() {
        let fixture = StoreFixture::new();
        let store = fixture.open();
        store.migrate("cc_guidance_freeze", &[cortexkit_store::Migration {
            version: 1,
            statements: "CREATE TABLE cc_guidance_freeze (session_id TEXT, variant TEXT, hash16 TEXT, block BLOB);",
        }, cortexkit_store::Migration { version: 2, statements: "SELECT 1;" }]).unwrap();
        let error = GuidanceFreezes::from_shared(store)
            .err()
            .expect("ahead schema refused");
        assert!(format!("{error:?}").contains("guidance freeze schema is ahead"));
    }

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
        assert!(
            parse_guidance_response(br#"{"ok":true,"bytes":"x","content_hash":"short"}"#).is_none()
        );
    }

    #[test]
    fn non_char_boundary_content_hash_does_not_panic() {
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
        assert!(parse_guidance_response(
            br#"{"ok":true,"bytes":"","content_hash":"abcdef0123456789"}"#
        )
        .is_none());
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

    #[test]
    fn freeze_decision_only_freezes_definitive_outcomes() {
        // SUBC pin 1 (frozen-is-final substrate) + pin 2 (transient-turn bytes): a Block
        // and a DefinitiveNone FREEZE; a Transient does NOT. The served-none value is
        // identical for DefinitiveNone and Transient (block:None, hash16:"0"), so a
        // later-turn freeze is one HARD, never two.
        let block = Frozen {
            block: Some(b"{\"type\":\"text\",\"text\":\"g\"}".to_vec()),
            hash16: "0123456789abcdef".to_string(),
        };
        let (v, freeze) = freeze_decision(FetchOutcome::Block(block));
        assert!(freeze && v.block.is_some(), "Block freezes with its block");

        let (v, freeze) = freeze_decision(FetchOutcome::DefinitiveNone);
        assert!(freeze, "DefinitiveNone freezes (stable lifetime-none)");
        assert!(v.block.is_none() && v.hash16 == "0");

        let (v, freeze) = freeze_decision(FetchOutcome::Transient);
        assert!(!freeze, "Transient does NOT freeze (retry next turn)");
        assert!(
            v.block.is_none() && v.hash16 == "0",
            "transient-turn served value is byte-identical to definitive-none (no append, no placeholder)"
        );
    }

    #[test]
    fn only_explicit_ok_false_is_definitive_no_guidance() {
        // The freeze may cache lifetime-none ONLY on a definitive answer. An explicit
        // ok:false qualifies; a transport failure, an unparseable body, or a drifted
        // shape must NOT (they are transient → retried, so guidance self-heals after an
        // mc bounce instead of silently freezing off for the session's life).
        assert!(is_definitive_no_guidance(br#"{"ok":false}"#));
        assert!(is_definitive_no_guidance(
            br#"{"ok":false,"reason":"no guidance for profile"}"#
        ));
        // NOT definitive → transient:
        assert!(!is_definitive_no_guidance(br#"{"ok":true,"bytes":"x"}"#));
        assert!(!is_definitive_no_guidance(br#"not json"#));
        assert!(!is_definitive_no_guidance(br#"{"unexpected":"shape"}"#));
        assert!(!is_definitive_no_guidance(b""));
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
    fn guidance_request_carries_surface_signal_coherent_with_variant() {
        let full: serde_json::Value =
            serde_json::from_slice(&guidance_request_body("s", FULL_VARIANT).unwrap()).unwrap();
        assert_eq!(full["serializer_profile"], "claude-code-anthropic");
        assert_eq!(full["tool_present"], true);
        assert_eq!(full["variant"], FULL_VARIANT);

        let no_reduce: serde_json::Value =
            serde_json::from_slice(&guidance_request_body("s", NO_REDUCE_VARIANT).unwrap())
                .unwrap();
        assert_eq!(no_reduce["serializer_profile"], "claude-code-anthropic");
        assert_eq!(no_reduce["tool_present"], false);
        assert_eq!(no_reduce["variant"], NO_REDUCE_VARIANT);
        assert!(guidance_request_body("s", "unknown").is_none());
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
    fn smoke_fails_when_full_lacks_content_hash_the_freeze_would_reject() {
        let full = br#"{"ok":true,"bytes":"full variant text"}"#;
        let no_reduce =
            format!(r#"{{"ok":true,"bytes":"reduce-less text","content_hash":"{HASH_B}"}}"#);
        match classify_guidance_smoke(full, no_reduce.as_bytes()) {
            GuidanceSmoke::Fail(msg) => assert!(msg.contains("full variant")),
            other => panic!("expected Fail (full freeze would reject), got {other:?}"),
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

#[cfg(test)]
mod concurrency_tests {
    use super::*;

    #[test]
    fn concurrent_transient_cannot_regress_an_already_frozen_block_to_g0() {
        let fixture = tests::StoreFixture::new();
        let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
        let frozen = Mutex::new(HashMap::new());
        let expected = settle_resolution(
            &frozen,
            &durable,
            "session",
            GuidanceVariant::NoReduce,
            FetchOutcome::Block(Frozen {
                block: Some(br#"{"type":"text","text":"guidance"}"#.to_vec()),
                hash16: "0123456789abcdef".to_string(),
            }),
        )
        .unwrap();
        let late_transient = settle_resolution(
            &frozen,
            &durable,
            "session",
            GuidanceVariant::NoReduce,
            FetchOutcome::Transient,
        )
        .unwrap();

        assert_eq!(late_transient.hash16, expected.hash16);
        assert_eq!(late_transient.block, expected.block);
    }

    #[test]
    fn variants_freeze_independently_for_one_session() {
        let fixture = tests::StoreFixture::new();
        let durable = GuidanceFreezes::from_shared(fixture.open()).unwrap();
        let frozen = Mutex::new(HashMap::new());
        let no_reduce = settle_resolution(
            &frozen,
            &durable,
            "session",
            GuidanceVariant::NoReduce,
            FetchOutcome::Block(Frozen {
                block: Some(b"no-reduce".to_vec()),
                hash16: "0000000000000001".to_string(),
            }),
        )
        .unwrap();
        let full = settle_resolution(
            &frozen,
            &durable,
            "session",
            GuidanceVariant::Full,
            FetchOutcome::Block(Frozen {
                block: Some(b"full".to_vec()),
                hash16: "0000000000000002".to_string(),
            }),
        )
        .unwrap();

        assert_ne!(no_reduce.hash16, full.hash16);
        assert_eq!(frozen.lock().unwrap().len(), 2);
    }
}
