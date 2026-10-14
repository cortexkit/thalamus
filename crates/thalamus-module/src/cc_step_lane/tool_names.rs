//! Resolve tool names once per source snapshot instead of decoding the history
//! backwards for every result. The newest valid name wins, as in the reverse scan.

use std::collections::HashMap;

use thalamus_core::mid::cc_step_state::SourceMessage;

use super::message_cache::MessageCache;

pub(super) fn index(
    sources: &[SourceMessage],
    cache: &mut MessageCache,
) -> HashMap<String, String> {
    let mut names = HashMap::new();
    for source in sources.iter().rev() {
        let Ok(message) = cache.parse(&source.ingest) else {
            continue;
        };
        let Some(blocks) = message.value["content"].as_array() else {
            continue;
        };
        for block in blocks.iter().filter(|block| block["type"] == "tool_use") {
            if let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str()) {
                names
                    .entry(id.to_string())
                    .or_insert_with(|| name.to_string());
            }
        }
    }
    names
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn source(value: Value) -> SourceMessage {
        let bytes = serde_json::to_vec(&value).unwrap();
        SourceMessage::native(0, bytes.clone(), bytes)
    }

    fn reverse_scan(sources: &[SourceMessage], id: &str) -> Option<String> {
        sources.iter().rev().find_map(|source| {
            let value: Value = serde_json::from_slice(&source.ingest).ok()?;
            value["content"].as_array()?.iter().find_map(|block| {
                (block["type"] == "tool_use" && block["id"] == id)
                    .then(|| block["name"].as_str().map(str::to_string))
                    .flatten()
            })
        })
    }

    #[test]
    fn index_matches_reverse_scan_and_changed_history() {
        let mut cache = MessageCache::default();
        let mut sources = vec![
            source(
                json!({"role":"assistant","content":[{"type":"tool_use","id":"t","name":"old"},{"type":"tool_use","id":"other","name":"kept"}]}),
            ),
            source(json!({"role":"user","content":"large result"})),
            source(
                json!({"role":"assistant","content":[{"type":"tool_use","id":"t","name":null},{"type":"tool_use","id":"t","name":"new"},{"type":"tool_use","id":"t","name":"duplicate"}]}),
            ),
        ];
        for changed in [false, true] {
            if changed {
                sources[2] = source(
                    json!({"role":"assistant","content":[{"type":"tool_use","id":"t","name":"edited"}]}),
                );
                sources.remove(0);
            }
            let names = index(&sources, &mut cache);
            for id in ["t", "other", "missing"] {
                assert_eq!(names.get(id).cloned(), reverse_scan(&sources, id));
            }
            assert_eq!(
                names.get("t").map(String::as_str),
                Some(if changed { "edited" } else { "new" })
            );
        }
    }
}
