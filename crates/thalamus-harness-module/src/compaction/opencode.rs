//! The one OpenCode 1 message rule the runner still applies: which rows were OpenCode's
//! native compaction records, for the run facts of an entry read the OpenCode 1 way.
//! No live host stores this form any more.
use serde_json::Value;

/// OpenCode's native compaction records: the user message carrying a `compaction`
/// part and the assistant summary answering it. The runner writes them as host
/// bookkeeping; they are never transcript entries, read entries or tagged parts.
pub fn marker(message: &Value) -> bool {
    message["info"]["summary"] == true
        || message["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"))
}
