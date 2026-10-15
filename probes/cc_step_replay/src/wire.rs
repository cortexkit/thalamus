//! Remove request-local cache markers using the gateway's byte-preserving codec.
//! Re-serializing parsed JSON would hide changes to escapes and signed thinking.
#![allow(dead_code)]
use serde_json::value::RawValue;

#[derive(Debug)]
pub struct CodecError(pub String);

pub enum PathStep<'a> {
    Member(&'a str),
    Index(usize),
}

impl From<serde_json::Error> for CodecError {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

#[path = "../../../crates/thalamus-module/src/cc_step_codec/raw.rs"]
mod raw;

pub fn messages(body: &str) -> Vec<String> {
    let fields = raw::object(body).unwrap();
    let messages: Vec<&RawValue> =
        serde_json::from_str(raw::field(&fields, "messages").unwrap().get()).unwrap();
    messages
        .iter()
        .map(|m| raw::strip_message(m.get()).unwrap())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn paired_fixtures_match_gateway_splice_and_transport_strip() {
        let pairs: Vec<Value> =
            serde_json::from_str(include_str!("../fixtures/paired.json")).unwrap();
        assert_eq!(pairs.len(), 5);
        for pair in pairs {
            let original = pair["original"].as_str().unwrap();
            let served = pair["served"].as_str().unwrap();
            let actual = raw::splice_admission_tag(
                original,
                pair["part_index"].as_u64().unwrap() as usize,
                pair["number"].as_u64().unwrap(),
            )
            .unwrap();
            assert_eq!(actual, served, "{}", pair["name"]);
            let input = pair["wire"].as_str().unwrap_or(served);
            assert_eq!(
                messages(&format!("{{\"messages\":[{input}]}}")),
                vec![served]
            );
        }
    }
}
