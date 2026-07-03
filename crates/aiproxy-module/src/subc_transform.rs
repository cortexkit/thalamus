//! `SubcTransform` — the real transform seam: a subc consumer route to the
//! external compaction transform (magic-context), behind aiproxy-core's
//! `Transform` trait.
//!
//! This is the integration-milestone shape: it opens a consumer route to the
//! magic-context ToolProvider, sends the request payload, and maps the managed
//! call result onto a `TransformOutcome` that aiproxy-core's degrade decision
//! (`decide_forward`) consumes. The `CallError` variants matter:
//!
//! - `NotSent` — the request never left → treat as Unavailable (degrade); no risk
//!   of a double-applied transform.
//! - `OutcomeUnknown` — the request may have been processed but no response was
//!   seen → Unavailable. Safe to degrade: the transform module never consumes its
//!   own output (it re-derives from the raw input + durable state every pass), so
//!   discarding this turn's result is indistinguishable from steady state.
//! - `Module` — the transform handler returned an Error frame → Unavailable (a
//!   clean transform failure degrades, never fails the turn).
//!
//! At the integration milestone the downstream transform is a byte-passthrough
//! stand-in (a mock magic-context that echoes the request), so a successful call
//! returns the bytes to forward directly. At the value milestone this method's
//! body becomes `decode → MC transform → encode(render)`; the `Transform` trait
//! and every caller are unchanged (the swap is internal here).

use std::sync::Arc;

use aiproxy_core::{Transform, TransformInput, TransformOutcome};
use async_trait::async_trait;
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

/// The harness label stamped into the downstream BindIdentity for CC traffic.
const HARNESS_CLAUDE_CODE: &str = "claude-code";

/// A transform backed by a subc consumer route to the compaction transform.
pub struct SubcTransform {
    consumer: Arc<SubcConsumer>,
    /// The route target: the magic-context transform ToolProvider.
    module_id: String,
    call_opts: CallOptions,
}

impl SubcTransform {
    /// Build a transform over an existing consumer, targeting `module_id`'s
    /// ToolProvider surface (e.g. "magic-context").
    pub fn new(consumer: Arc<SubcConsumer>, module_id: impl Into<String>) -> Self {
        Self {
            consumer,
            module_id: module_id.into(),
            call_opts: CallOptions::default(),
        }
    }

    fn target(&self) -> RouteTarget {
        RouteTarget::ToolProvider {
            module_id: self.module_id.clone(),
        }
    }

    fn identity(&self, input: &TransformInput) -> BindIdentity {
        BindIdentity {
            // project_root is the SCOPE component; when the request carried no
            // working-directory line, fall back to an empty path (the transform
            // keys per-session, project_root scopes memory — an absent scope is
            // valid for a non-compactable sub-request).
            project_root: input
                .project_root
                .as_deref()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            harness: HARNESS_CLAUDE_CODE.to_string(),
            session: input.session_id.clone(),
        }
    }
}

#[async_trait]
impl Transform for SubcTransform {
    async fn apply(&self, input: &TransformInput) -> TransformOutcome {
        let result = self
            .consumer
            .call(
                self.target(),
                self.identity(input),
                input.body.clone(),
                self.call_opts.clone(),
            )
            .await;
        match result {
            // A successful call returns the transform's decision bytes. At the
            // integration milestone (byte-passthrough stand-in) these are the
            // bytes to forward; Rewritten is the honest outcome (the transform
            // returned bytes for us to forward). At the value milestone the decode
            // → MC → render path produces these bytes.
            Ok(bytes) => TransformOutcome::Rewritten(bytes),
            // Every failure mode degrades (never fails the turn). NotSent and
            // OutcomeUnknown are both safe to discard (see module docs); a Module
            // error is a clean transform failure that also degrades.
            Err(CallError::NotSent(e)) => {
                TransformOutcome::Unavailable(format!("transform route not sent: {e}"))
            }
            Err(CallError::OutcomeUnknown(e)) => {
                TransformOutcome::Unavailable(format!("transform outcome unknown: {e}"))
            }
            Err(CallError::Module(err)) => TransformOutcome::Unavailable(format!(
                "transform returned error: {} — {}",
                err.code, err.message
            )),
        }
    }
}
