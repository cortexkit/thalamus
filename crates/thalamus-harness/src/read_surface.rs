//! Host-history read errors, usage, and raw argument annotations.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadError {
    NotAdmitted,
    SessionGone,
    TransportUnavailable,
    Unsupported,
    InvalidLimit,
    EntryTooLarge,
}

/// Internal annotation on decoded host history only. The raw field is captured before
/// decoding objects into `Value`, which would discard key order and number spelling.
pub const RAW_INPUT: &str = "__ck_host_history_input";
pub const RAW_ARGUMENTS: &str = "__ck_host_history_arguments";
pub fn decode_host_history(bytes: &[u8]) -> Result<serde_json::Value, serde_json::Error> {
    use serde_json::{value::RawValue, Value};
    fn decode(raw: &RawValue) -> Result<Value, serde_json::Error> {
        match raw.get().as_bytes().first() {
            Some(b'{') => {
                let fields: std::collections::BTreeMap<String, Box<RawValue>> =
                    serde_json::from_str(raw.get())?;
                let mut result = serde_json::Map::new();
                for (name, value) in fields {
                    let annotation = match name.as_str() {
                        "input" => Some(RAW_INPUT),
                        "arguments" => Some(RAW_ARGUMENTS),
                        _ => None,
                    };
                    if let Some(annotation) = annotation {
                        result.insert(annotation.into(), Value::String(value.get().into()));
                    }
                    if name != RAW_INPUT && name != RAW_ARGUMENTS {
                        result.insert(name, decode(&value)?);
                    }
                }
                Ok(Value::Object(result))
            }
            Some(b'[') => {
                let values: Vec<Box<RawValue>> = serde_json::from_str(raw.get())?;
                values
                    .iter()
                    .map(|raw| decode(raw))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Value::Array)
            }
            _ => serde_json::from_str(raw.get()),
        }
    }
    // Validate once with serde's recursion limit before recursively walking raw spans.
    let _: Value = serde_json::from_slice(bytes)?;
    let raw: Box<RawValue> = serde_json::from_slice(bytes)?;
    decode(&raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_host_history_preserves_argument_source() {
        let raw = "{ \"z\": 1, \"a\": [2] }";
        let host = decode_host_history(format!("{{\"arguments\":{raw}}}").as_bytes()).unwrap();
        assert_eq!(host[RAW_ARGUMENTS].as_str(), Some(raw));
    }
}
