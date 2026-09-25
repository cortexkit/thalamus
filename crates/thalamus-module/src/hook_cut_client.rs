//! `session.fold_boundary` over the daemon route the transform uses.
//!
//! The compaction-cut endpoint lives in the core crate, which does not know the wire
//! transport; this is the transport half. It asks Magic Context which message its served
//! compartments cover through, for the exact conversation key the transform request
//! carries as `session_id`, and binds the route the same way the transform does so the
//! call reaches the same session state.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::hook_cut::{fold_boundary_request, parse_fold_boundary};
use thalamus_core::{FoldBoundary, FoldBoundarySource};

use crate::subc_transform::HARNESS_CLAUDE_CODE;

/// How long a cut may wait for the boundary. Claude Code is holding a compaction open
/// while the hook waits, and a decline is always safe, so this is short.
const FOLD_BOUNDARY_TIMEOUT: Duration = Duration::from_secs(10);

/// Asks Magic Context for a conversation's fold boundary.
pub struct SubcFoldBoundary {
    consumer: Arc<SubcConsumer>,
    module_id: String,
    /// The bind root when the last pass carried no project root. Magic Context refuses a
    /// bind to a directory that does not exist, and this one always does.
    fallback_root: PathBuf,
}

impl SubcFoldBoundary {
    pub fn new(consumer: Arc<SubcConsumer>, module_id: String, fallback_root: PathBuf) -> Self {
        Self {
            consumer,
            module_id,
            fallback_root,
        }
    }
}

#[async_trait]
impl FoldBoundarySource for SubcFoldBoundary {
    async fn fold_boundary(
        &self,
        conversation_key: &str,
        project_root: Option<&str>,
    ) -> Result<FoldBoundary, String> {
        let body = serde_json::to_vec(&fold_boundary_request(conversation_key))
            .map_err(|e| format!("encode session.fold_boundary request: {e}"))?;
        let identity = BindIdentity::new(
            project_root
                .map(PathBuf::from)
                .unwrap_or_else(|| self.fallback_root.clone()),
            HARNESS_CLAUDE_CODE.to_string(),
            conversation_key.to_string(),
        );
        let target = RouteTarget::ToolProvider {
            module_id: self.module_id.clone(),
        };
        let options = CallOptions {
            timeout: FOLD_BOUNDARY_TIMEOUT,
            ..CallOptions::default()
        };
        let call = self.consumer.call(target, identity, body, options);
        match tokio::time::timeout(FOLD_BOUNDARY_TIMEOUT, call).await {
            Ok(Ok(bytes)) => parse_fold_boundary(&bytes),
            Ok(Err(CallError::Module(error))) => Err(format!("{}: {}", error.code, error.message)),
            Ok(Err(error)) => Err(format!("session.fold_boundary call failed: {error}")),
            Err(_) => Err(format!(
                "session.fold_boundary gave no answer within {FOLD_BOUNDARY_TIMEOUT:?}"
            )),
        }
    }
}
