//! A single byte basis for cold estimates and clean-response measurements.
use crate::UsageStore;
use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use serde_json::value::RawValue;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EstimateBasis {
    Measured,
    Cold,
}
impl EstimateBasis {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Measured => "measured",
            Self::Cold => "cold",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestEstimate {
    pub tokens: u64,
    pub counted_bytes: u64,
    pub basis: EstimateBasis,
}

struct Members;
impl<'de> Visitor<'de> for Members {
    type Value = Vec<(String, &'de RawValue)>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut fields = Vec::new();
        while let Some(pair) = map.next_entry()? {
            fields.push(pair);
        }
        Ok(fields)
    }
}
fn object(raw: &RawValue) -> Option<Vec<(String, &RawValue)>> {
    serde_json::Deserializer::from_str(raw.get())
        .deserialize_map(Members)
        .ok()
}
fn field<'a>(fields: &[(String, &'a RawValue)], name: &str) -> Option<&'a RawValue> {
    fields
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, v)| *v)
}
fn text_is(raw: Option<&RawValue>, expected: &str) -> bool {
    raw.and_then(|v| serde_json::from_str::<String>(v.get()).ok())
        .is_some_and(|v| v == expected)
}
fn payload_bytes(raw: &RawValue) -> Option<usize> {
    if raw.get().starts_with('{') {
        let fields = object(raw)?;
        let media =
            text_is(field(&fields, "type"), "image") || text_is(field(&fields, "type"), "document");
        let mut total = 0usize;
        if media {
            for (_, source) in fields.iter().filter(|(key, _)| key == "source") {
                if let Some(source) = object(source) {
                    if text_is(field(&source, "type"), "base64") {
                        for (_, data) in source.iter().filter(|(key, _)| key == "data") {
                            if data.get().starts_with('"') {
                                total = total.saturating_add(data.get().len().saturating_sub(2));
                            }
                        }
                    }
                }
            }
        }
        for (_, value) in fields {
            total = total.saturating_add(payload_bytes(value)?);
        }
        Some(total)
    } else if raw.get().starts_with('[') {
        let values: Vec<&RawValue> = serde_json::from_str(raw.get()).ok()?;
        values.into_iter().try_fold(0usize, |sum, value| {
            Some(sum.saturating_add(payload_bytes(value)?))
        })
    } else {
        Some(0)
    }
}

/// Count the exact request JSON bytes except image/document base64 data at any
/// depth. Text-source documents stay counted. Media have no invented token cost:
/// undercounting can reach Anthropic's overflow recovery, while overcounting can
/// refuse valid work forever without obtaining a new measurement.
pub fn counted_request_bytes(body: &[u8]) -> u64 {
    let payload = serde_json::from_slice::<&RawValue>(body)
        .ok()
        .and_then(payload_bytes)
        .unwrap_or(0);
    body.len().saturating_sub(payload) as u64
}
impl UsageStore {
    /// Both paths use counted_request_bytes. The measured ratio is from the last
    /// clean response; a cold session uses one token per four counted bytes,
    /// rounded down deliberately. Restarting a process makes its sessions cold.
    pub fn estimate_request(&self, key: &str, body: &[u8]) -> RequestEstimate {
        let counted_bytes = counted_request_bytes(body);
        match self.estimate_tokens_for(key, counted_bytes) {
            Some(tokens) => RequestEstimate {
                tokens,
                counted_bytes,
                basis: EstimateBasis::Measured,
            },
            None => RequestEstimate {
                tokens: counted_bytes / 4,
                counted_bytes,
                basis: EstimateBasis::Cold,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request(data: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({"model":"claude-sonnet-5-5","messages":[{"role":"user","content":[{"type":"text","text":"look"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":data}}]}]})).unwrap()
    }
    #[test]
    fn megabyte_screenshot_payload_does_not_inflate_cold_estimate() {
        let store = UsageStore::new();
        let empty = request("");
        let image = request(&"A".repeat(1024 * 1024));
        let before = store.estimate_request("s", &empty);
        let after = store.estimate_request("s", &image);
        assert_eq!(after, before);
        assert_eq!(after.basis, EstimateBasis::Cold);
    }
    #[test]
    fn nested_images_and_pdf_payloads_are_excluded_but_text_documents_are_counted() {
        let empty=br#"{"messages":[{"content":[{"type":"tool_result","content":[{"type":"image","source":{"type":"base64","data":""}},{"type":"document","source":{"type":"base64","data":""}},{"type":"document","source":{"type":"text","data":"text stays"}}]}]}]}"#;
        let full = String::from_utf8(empty.to_vec())
            .unwrap()
            .replacen("\"data\":\"\"", "\"data\":\"AAAA\"", 1)
            .replacen("\"data\":\"\"", "\"data\":\"BBBBBB\"", 1);
        assert_eq!(
            counted_request_bytes(empty),
            counted_request_bytes(full.as_bytes())
        );
        let text = full.replace("text stays", "a much longer text document stays counted");
        assert_eq!(
            counted_request_bytes(text.as_bytes()) - counted_request_bytes(full.as_bytes()),
            ("a much longer text document stays counted".len() - "text stays".len()) as u64
        );
    }
    #[test]
    fn cold_estimate_never_exceeds_total_json_bytes_divided_by_four() {
        let store = UsageStore::new();
        for body in [
            b"{}".as_slice(),
            b"{\"text\":\"abc\"}",
            request(&"A".repeat(1024 * 1024)).as_slice(),
        ] {
            assert!(store.estimate_request("s", body).tokens <= body.len() as u64 / 4);
        }
    }
    #[test]
    fn measured_text_then_screenshot_uses_the_same_counted_byte_basis() {
        let text = serde_json::json!({"model":"claude-sonnet-5-5","messages":[{"role":"user","content":[{"type":"text","text":"explain this code ".repeat(200)}]}]});
        let body = serde_json::to_vec(&text).unwrap();
        let store = UsageStore::new();
        store.record_with_counted_bytes(
            "s",
            crate::TransformUsage {
                current_total_input_tokens: 1000,
                context_limit_tokens: 200000,
            },
            1,
            1,
            true,
            Some(counted_request_bytes(&body)),
        );
        let before = store.estimate_request("s", &body);
        let mut screenshot = text;
        screenshot["messages"][0]["content"].as_array_mut().unwrap().push(serde_json::json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"A".repeat(1024*1024)}}));
        let after = store.estimate_request("s", &serde_json::to_vec(&screenshot).unwrap());
        assert_eq!(after.basis, EstimateBasis::Measured);
        assert!(after.tokens >= before.tokens);
        assert!(
            after.tokens <= before.tokens + 2000,
            "base64 must not be priced as prompt text"
        );
    }
    #[test]
    fn first_clean_response_replaces_the_cold_ratio() {
        let store = UsageStore::new();
        let body = request("");
        assert_eq!(
            store.estimate_request("s", &body).basis,
            EstimateBasis::Cold
        );
        let response=b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":128,\"cache_read_input_tokens\":64,\"cache_creation_input_tokens\":32,\"output_tokens\":2}}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        store.record_from_response(
            "s",
            response,
            None,
            1,
            crate::usage_store::ObservedPass {
                context_limit_tokens: 200000,
                counted_bytes: Some(counted_request_bytes(&body)),
                causality: crate::UsageRecordCausality {
                    sequence: 1,
                    idle_at_begin: true,
                },
            },
        );
        let estimate = store.estimate_request("s", &body);
        assert_eq!(estimate.basis, EstimateBasis::Measured);
        assert_eq!(estimate.tokens, 224);
    }
    #[tokio::test]
    async fn decision_log_records_cold_and_measured_basis() {
        let store = UsageStore::new();
        let body = request("");
        let (_, row) = crate::decision_log::timing::capture(async {
            crate::decision_log::timing::activate();
            crate::decision_log::timing::estimate(store.estimate_request("s", &body));
        })
        .await;
        assert_eq!(row.unwrap().estimate_basis.as_deref(), Some("cold"));
        store.record_with_counted_bytes(
            "s",
            crate::TransformUsage {
                current_total_input_tokens: 100,
                context_limit_tokens: 200000,
            },
            1,
            1,
            true,
            Some(counted_request_bytes(&body)),
        );
        let (_, row) = crate::decision_log::timing::capture(async {
            crate::decision_log::timing::activate();
            crate::decision_log::timing::estimate(store.estimate_request("s", &body));
        })
        .await;
        let row = row.unwrap();
        assert_eq!(row.estimate_basis.as_deref(), Some("measured"));
        assert_eq!(row.est_tokens, Some(100));
    }
}
