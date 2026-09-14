//! Receipt-marker scanning for observed native successor messages.
//!
//! This scanner reports what is present in the first user message. It does not
//! decide whether a request is a compaction request and it does not infer delivery
//! evidence from marker presence.

use crate::d5_protocol::{
    BlockIdentity, BlockKind, Digest, Mid, ObservedMarker, OwnershipId, ReceiptId,
    RecognitionIdentity, RecognitionObservation, RecognitionToken, Role, ScanSource,
};
use crate::mid::AssignedMid;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

const MARKER_PREFIX: &str = "mc-d5:";
const MARKER_BYTES_WITH_LEADING_SPACE: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptScanOutcome {
    SingleMarker,
    NoMarker,
    NoCandidateBlock,
    MalformedMarker,
    DuplicateMarker,
    ConflictingMarkers,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptScan {
    pub outcome: ReceiptScanOutcome,
    pub scanned_identity: Option<BlockIdentity>,
    pub scanned_bytes_sha256: Option<Digest>,
    pub scanned_role: Option<Role>,
    pub scanned_kind: Option<BlockKind>,
    pub native_user_index: Option<u64>,
    pub scan_source: ScanSource,
    pub observed_markers: Vec<ObservedMarker>,
}

impl ReceiptScan {
    pub fn into_observation(
        self,
        may_have_replied: bool,
        ack: Option<OwnershipId>,
    ) -> RecognitionObservation {
        RecognitionObservation {
            scanned_identity: self.scanned_identity,
            scanned_bytes_sha256: self.scanned_bytes_sha256,
            scanned_role: self.scanned_role,
            scanned_kind: self.scanned_kind,
            native_user_index: self.native_user_index,
            scan_source: self.scan_source,
            observed_markers: self.observed_markers,
            may_have_replied,
            ack,
        }
    }
}

/// Scan direct scalar/text-block content in the first user message by user rank.
///
/// `assigned` is parallel to the provider message array. If the parallel identity
/// is absent, the scan reports no invented identity; the resulting observation is
/// deliberately metadata-incomplete and the authoritative peer can refuse it.
pub fn scan_receipt_markers(messages: &[Value], assigned: &[AssignedMid]) -> ReceiptScan {
    let Some((message_position, message)) = messages
        .iter()
        .enumerate()
        .find(|(_, message)| message.get("role").and_then(Value::as_str) == Some("user"))
    else {
        return ReceiptScan {
            outcome: ReceiptScanOutcome::NoCandidateBlock,
            scanned_identity: None,
            scanned_bytes_sha256: None,
            scanned_role: None,
            scanned_kind: None,
            native_user_index: None,
            scan_source: ScanSource::NoCandidateBlock,
            observed_markers: Vec::new(),
        };
    };

    let candidates = direct_text_candidates(message);
    if candidates.is_empty() {
        return ReceiptScan {
            outcome: ReceiptScanOutcome::NoCandidateBlock,
            scanned_identity: None,
            scanned_bytes_sha256: None,
            scanned_role: Some(Role::User),
            scanned_kind: None,
            native_user_index: Some(0),
            scan_source: ScanSource::NoCandidateBlock,
            observed_markers: Vec::new(),
        };
    }

    let mut observed = Vec::new();
    let mut first_marker_candidate = None;
    for (candidate_index, candidate) in candidates.iter().enumerate() {
        let markers = markers_in_text(candidate.text);
        if !markers.is_empty() && first_marker_candidate.is_none() {
            first_marker_candidate = Some(candidate_index);
        }
        observed.extend(markers);
    }

    let selected = &candidates[first_marker_candidate.unwrap_or(0)];
    let identity = assigned
        .get(message_position)
        .map(|assigned| BlockIdentity {
            mid: Mid::new(assigned.mid.clone()).expect("assigned MIDs are nonempty"),
            index: selected.block_index,
            ordinal: assigned.ordinal,
        });
    let valid = observed
        .iter()
        .filter_map(|marker| match marker {
            ObservedMarker::Valid { identity } => Some(identity),
            ObservedMarker::Malformed { .. } => None,
        })
        .collect::<Vec<_>>();
    let malformed = observed
        .iter()
        .any(|marker| matches!(marker, ObservedMarker::Malformed { .. }));
    let outcome = if valid.is_empty() {
        if malformed {
            ReceiptScanOutcome::MalformedMarker
        } else {
            ReceiptScanOutcome::NoMarker
        }
    } else if malformed {
        ReceiptScanOutcome::MalformedMarker
    } else if valid.len() == 1 {
        ReceiptScanOutcome::SingleMarker
    } else if valid.windows(2).all(|pair| pair[0] == pair[1]) {
        ReceiptScanOutcome::DuplicateMarker
    } else {
        ReceiptScanOutcome::ConflictingMarkers
    };

    ReceiptScan {
        outcome,
        scanned_identity: identity,
        scanned_bytes_sha256: Some(Digest::from_hash(&Sha256::digest(selected.text.as_bytes()))),
        scanned_role: Some(Role::User),
        scanned_kind: Some(BlockKind::Text),
        native_user_index: Some(0),
        scan_source: selected.source.clone(),
        observed_markers: observed,
    }
}

#[derive(Clone)]
struct TextCandidate<'a> {
    block_index: u64,
    text: &'a str,
    source: ScanSource,
}

fn direct_text_candidates(message: &Value) -> Vec<TextCandidate<'_>> {
    match message.get("content") {
        Some(Value::String(text)) => vec![TextCandidate {
            block_index: 0,
            text,
            source: ScanSource::DirectScalar,
        }],
        Some(Value::Array(blocks)) => blocks
            .iter()
            .enumerate()
            .filter_map(|(index, block)| {
                let object = block.as_object()?;
                (object.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| object.get("text").and_then(Value::as_str))
                    .flatten()
                    .map(|text| TextCandidate {
                        block_index: index as u64,
                        text,
                        source: ScanSource::TextBlock,
                    })
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn markers_in_text(text: &str) -> Vec<ObservedMarker> {
    let bytes = text.as_bytes();
    let mut markers = Vec::new();
    let mut cursor = 0;
    while cursor + MARKER_PREFIX.len() <= bytes.len() {
        let Some(offset) = text[cursor..].find(MARKER_PREFIX) else {
            break;
        };
        let prefix = cursor + offset;
        let marker_start = prefix.checked_sub(1).filter(|index| bytes[*index] == b' ');
        if let Some(start) = marker_start {
            let end = start
                .saturating_add(MARKER_BYTES_WITH_LEADING_SPACE)
                .min(bytes.len());
            let token_continues = bytes
                .get(end)
                .is_some_and(|byte| byte.is_ascii_alphanumeric() || !byte.is_ascii());
            if end - start == MARKER_BYTES_WITH_LEADING_SPACE && !token_continues {
                if let Some(identity) = parse_valid_marker(&text[start..end]) {
                    markers.push(ObservedMarker::Valid { identity });
                    cursor = end;
                    continue;
                }
            }
        }
        let malformed_start = marker_start.unwrap_or(prefix);
        let end = malformed_start.saturating_add(64).min(bytes.len());
        markers.push(ObservedMarker::Malformed {
            token_prefix: String::from_utf8_lossy(&bytes[malformed_start..end]).into_owned(),
        });
        cursor = prefix + MARKER_PREFIX.len();
    }
    markers
}

fn parse_valid_marker(marker: &str) -> Option<RecognitionIdentity> {
    let bytes = marker.as_bytes();
    if bytes.len() != MARKER_BYTES_WITH_LEADING_SPACE
        || bytes.get(..7) != Some(b" mc-d5:")
        || bytes.get(43) != Some(&b':')
    {
        return None;
    }
    let receipt_id = marker.get(7..43)?;
    let token = marker.get(44..64)?;
    if !valid_lowercase_uuid(receipt_id) || !valid_recognition_token(token) {
        return None;
    }
    Some(RecognitionIdentity {
        receipt_id: ReceiptId::new(receipt_id).ok()?,
        recognition_token: RecognitionToken::new(token).ok()?,
    })
}

fn valid_lowercase_uuid(uuid: &str) -> bool {
    uuid.len() == 36
        && uuid.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')
            }
        })
}

fn valid_recognition_token(token: &str) -> bool {
    token.len() == 20
        && token
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'2'..=b'7'))
        && matches!(token.as_bytes().last(), Some(b'a' | b'q'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MARKER: &str = " mc-d5:12345678-1234-4abc-8def-123456789abc:abcdefghijklmnopqrsa";

    fn assigned(count: usize) -> Vec<AssignedMid> {
        (0..count)
            .map(|ordinal| AssignedMid {
                mid: format!("ccm-{ordinal}"),
                ordinal: ordinal as u64,
            })
            .collect()
    }

    #[test]
    fn d5_marker_scan_scalar_content_rank0_block0() {
        let messages = vec![json!({"role":"user","content":format!("continued{MARKER}")})];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::SingleMarker);
        assert_eq!(scan.scanned_identity.unwrap().index, 0);
        assert_eq!(scan.native_user_index, Some(0));
        assert_eq!(scan.scan_source, ScanSource::DirectScalar);
    }

    #[test]
    fn d5_marker_scan_first_user_array_rank0_block1() {
        let messages = vec![json!({
            "role":"user",
            "content":[
                {"type":"text","text":"reminder"},
                {"type":"text","text":format!("continued{MARKER}")}
            ]
        })];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::SingleMarker);
        assert_eq!(scan.scanned_identity.unwrap().index, 1);
        assert_eq!(scan.scan_source, ScanSource::TextBlock);
    }

    #[test]
    fn d5_marker_scan_rank_is_not_array_position() {
        let messages = vec![
            json!({"role":"assistant","content":"earlier"}),
            json!({"role":"user","content":format!("continued{MARKER}")}),
        ];
        let scan = scan_receipt_markers(&messages, &assigned(2));
        assert_eq!(scan.native_user_index, Some(0));
        assert_eq!(scan.scanned_identity.unwrap().mid.as_str(), "ccm-1");
    }

    #[test]
    fn d5_marker_scan_marker_only_in_later_user_refuses() {
        let messages = vec![
            json!({"role":"user","content":"first user without marker"}),
            json!({"role":"assistant","content":"middle"}),
            json!({"role":"user","content":format!("later{MARKER}")}),
        ];
        let scan = scan_receipt_markers(&messages, &assigned(3));
        assert_eq!(scan.outcome, ReceiptScanOutcome::NoMarker);
        assert!(scan.observed_markers.is_empty());
        assert_eq!(scan.scanned_identity.unwrap().mid.as_str(), "ccm-0");
    }

    #[test]
    fn d5_marker_scan_tool_result_is_never_scanned() {
        let messages = vec![json!({
            "role":"user",
            "content":[{"type":"tool_result","tool_use_id":"u1","content":MARKER}]
        })];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::NoCandidateBlock);
        assert_eq!(scan.scanned_role, Some(Role::User));
        assert_eq!(scan.native_user_index, Some(0));
        assert!(scan.observed_markers.is_empty());
    }

    #[test]
    fn d5_marker_scan_false_block0_record_refuses() {
        let messages = vec![json!({
            "role":"user",
            "content":[
                {"type":"text","text":"plain"},
                {"type":"text","text":format!("continued{MARKER}")}
            ]
        })];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_ne!(scan.scanned_identity.unwrap().index, 0);
    }

    #[test]
    fn d5_marker_scan_negative_shapes_are_truthful() {
        let duplicate = vec![json!({"role":"user","content":format!("{MARKER}{MARKER}")})];
        assert_eq!(
            scan_receipt_markers(&duplicate, &assigned(1)).outcome,
            ReceiptScanOutcome::DuplicateMarker
        );
        let malformed = vec![json!({"role":"user","content":"mc-d5:BAD"})];
        assert_eq!(
            scan_receipt_markers(&malformed, &assigned(1)).outcome,
            ReceiptScanOutcome::MalformedMarker
        );
        let absent: Vec<Value> = Vec::new();
        let scan = scan_receipt_markers(&absent, &[]);
        assert_eq!(scan.scan_source, ScanSource::NoCandidateBlock);
        assert_eq!(scan.scanned_role, None);
        assert_eq!(scan.native_user_index, None);
    }

    #[test]
    fn d5_marker_scan_duplicate_conflict_foreign_unsent_and_digest_controls() {
        let other = " mc-d5:87654321-4321-4cba-8fed-cba987654321:abcdefghijklmnopqrsq";
        let conflict = vec![json!({"role":"user","content":format!("{MARKER}{other}")})];
        let scan = scan_receipt_markers(&conflict, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::ConflictingMarkers);
        assert_eq!(scan.observed_markers.len(), 2);

        let foreign = vec![json!({"role":"user","content":format!("continued{other}")})];
        let scan = scan_receipt_markers(&foreign, &assigned(1));
        let ObservedMarker::Valid { identity } = &scan.observed_markers[0] else {
            panic!("foreign marker must still be truthfully reported as valid");
        };
        assert_ne!(
            identity.receipt_id.as_str(),
            "12345678-1234-4abc-8def-123456789abc"
        );
        let observed_digest = scan.scanned_bytes_sha256.clone().unwrap();
        assert_ne!(
            observed_digest,
            Digest::from_hash(&Sha256::digest(b"tampered"))
        );
        let observation = scan.into_observation(false, None);
        assert!(!observation.may_have_replied);
        assert!(observation.ack.is_none());
    }

    #[test]
    fn d5_marker_scan_overlong_token_is_malformed() {
        let messages = vec![json!({
            "role":"user",
            "content":format!("continued{MARKER}b")
        })];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::MalformedMarker);
        assert!(matches!(
            &scan.observed_markers[0],
            ObservedMarker::Malformed { token_prefix } if token_prefix.len() == 64
        ));
    }

    #[test]
    fn d5_marker_scan_complete_token_boundary() {
        let marker = MARKER;
        for continuation in ["B", "0", "é"] {
            let messages =
                [json!({"role":"user","content":format!("continued{marker}{continuation}")})];
            assert_eq!(
                scan_receipt_markers(&messages, &assigned(1)).outcome,
                ReceiptScanOutcome::MalformedMarker
            );
        }
        for delimiter in ["\n", ".", ",", "</summary>", ")"] {
            let messages =
                [json!({"role":"user","content":format!("continued{marker}{delimiter}")})];
            assert_eq!(
                scan_receipt_markers(&messages, &assigned(1)).outcome,
                ReceiptScanOutcome::SingleMarker
            );
        }
    }

    #[test]
    fn d5_marker_scan_digest_matches_pinned_r16_vector() {
        let messages = vec![json!({"role":"user","content":"ordinary successor text"})];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(
            scan.scanned_bytes_sha256.unwrap(),
            Digest::new("b5e985fc72446c6d4822c80b4f3c2f133cf0a1bf61a8a771cc0d996dbfc8b81b")
                .unwrap()
        );
    }

    #[test]
    fn d5_marker_scan_direct_text_position_other_than_one_is_valid() {
        let messages = vec![json!({
            "role":"user",
            "content":[
                {"type":"tool_result","tool_use_id":"u","content":"opaque"},
                {"type":"text","text":"plain one"},
                {"type":"thinking","thinking":"opaque","signature":"s"},
                {"type":"text","text":format!("continued{MARKER}")}
            ]
        })];
        let scan = scan_receipt_markers(&messages, &assigned(1));
        assert_eq!(scan.outcome, ReceiptScanOutcome::SingleMarker);
        assert_eq!(scan.scanned_identity.unwrap().index, 3);
    }
}
