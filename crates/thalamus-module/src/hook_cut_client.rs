//! Prepare raw Claude Code snapshots for the compaction.step adapter. Magic Context
//! transport and request/lineage correlation belong to the role client. A gateway
//! choosing a fold boundary itself would bypass the provider's exact endpoint.

use crate::cc_step_codec::{ingest_request, StepMessage};

#[derive(Debug, Clone)]
pub struct PreparedSnapshot {
    pub prefix: Vec<Vec<u8>>,
    pub sources: Vec<StepMessage>,
}

/// `prefix_count` comes from the durable installed hook record, never from an
/// inferred summary marker. Prove that prefix through CutJournal recovery before
/// admitting new sources, so synthetic text never becomes original ingest. The
/// native `ingest_request` codec strips cache_control directives in observed_messages;
/// changing cache markers must not change identity or signed-block byte spelling.
pub fn pinned_snapshot(
    body: &[u8],
    prefix_count: usize,
    pins: &[StepMessage],
) -> Result<PreparedSnapshot, String> {
    let messages = observed_messages(body)?;
    if prefix_count > messages.len() || messages.len() - prefix_count != pins.len() {
        return Err("snapshot pin count mismatch".into());
    }
    if !pins
        .iter()
        .zip(&messages[prefix_count..])
        .all(|(source, bytes)| source.message.get().as_bytes() == bytes)
    {
        return Err("snapshot source bytes mismatch".into());
    }
    Ok(PreparedSnapshot {
        prefix: messages[..prefix_count].to_vec(),
        sources: pins.to_vec(),
    })
}

pub fn observed_messages(body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    ingest_request(body)
        .map_err(|e| e.to_string())
        .map(|messages| {
            messages
                .iter()
                .map(|m| m.raw().get().as_bytes().to_vec())
                .collect()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_provenance_and_gateway_ids_survive_cut() {
        let raw = br#"{"messages":[{"role":"user","content":"head"},{"role":"assistant","content":[{ "type":"thinking", "thinking":"secret", "signature":"signed\\u0041" },{"type":"text","text":"tail","cache_control":{"type":"ephemeral"}}]}]}"#;
        let bytes = observed_messages(raw).unwrap();
        let source = StepMessage {
            mid: "ccs-stable".into(),
            ordinal: 27,
            message: serde_json::value::RawValue::from_string(
                String::from_utf8(bytes[1].clone()).unwrap(),
            )
            .unwrap(),
        };
        let prepared = pinned_snapshot(raw, 1, std::slice::from_ref(&source)).unwrap();
        assert_eq!(prepared.sources[0].mid, "ccs-stable");
        assert_eq!(prepared.sources[0].ordinal, 27);
        assert_eq!(prepared.sources[0].message.get(), source.message.get());
        assert_eq!(prepared.prefix, vec![bytes[0].clone()]);
        let spelling = prepared.sources[0].message.get();
        assert!(spelling.contains(
            r#"{ "type":"thinking", "thinking":"secret", "signature":"signed\\u0041" }"#
        ));
        assert!(!spelling.contains("cache_control"));
    }

    #[test]
    fn changed_or_missing_pins_decline() {
        let body = br#"{"messages":[{"role":"user","content":"new"}]}"#;
        let old = br#"{"role":"user","content":"old"}"#.to_vec();
        let pin = StepMessage {
            mid: "ccs-old".into(),
            ordinal: 0,
            message: serde_json::value::RawValue::from_string(String::from_utf8(old).unwrap())
                .unwrap(),
        };
        assert!(pinned_snapshot(body, 0, &[pin]).is_err());
        assert!(pinned_snapshot(body, 0, &[]).is_err());
        assert!(pinned_snapshot(body, 2, &[]).is_err());
    }
}
