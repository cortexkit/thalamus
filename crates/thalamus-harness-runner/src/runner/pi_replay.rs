use serde::{Deserialize, Serialize};

/// A durable successor-turn intent. Record the run assignment before clearing Pi,
/// then record that the clear was verified before prompting.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Replay {
    pub run: String,
    pub members: Vec<String>,
    pub cleared: bool,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub retries: std::collections::BTreeSet<String>,
}
