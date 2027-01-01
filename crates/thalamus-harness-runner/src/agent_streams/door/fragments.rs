use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

#[derive(Debug, Deserialize)]
pub struct FragmentPage {
    pub rows: Vec<Fragment>,
    #[serde(rename = "nextAfter")]
    pub next_after: Value,
}

#[derive(Debug, Deserialize)]
pub struct Fragment {
    #[serde(rename = "sessionRef")]
    pub session_ref: String,
    pub part: String,
    #[serde(deserialize_with = "nullable")]
    pub lifetime: Option<String>,
    #[serde(deserialize_with = "nullable")]
    pub header: Option<Map<String, Value>>,
    pub start: u64,
    pub end: u64,
    pub digest: String,
    pub missing: MissingRange,
    pub reason: FragmentReason,
    #[serde(deserialize_with = "nullable")]
    pub held_since_ms: Option<u64>,
    pub readable: FragmentReadability,
}

#[derive(Debug, Deserialize)]
pub struct MissingRange {
    pub from: u64,
    #[serde(deserialize_with = "nullable")]
    pub to: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FragmentReason {
    UnprovenGap,
    UnexplainedStartInCloud,
    /// A reason that this version doesn't know.
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentReadability {
    Readable,
    NotBound,
    DeletionUnknown,
    /// Refused for a reason that this version doesn't know.
    Other(String),
}

impl FragmentReadability {
    pub fn refusal(&self) -> Option<&str> {
        use cortexkit_role_llm_runner::kept_parts::codes;
        match self {
            Self::Readable => None,
            Self::NotBound => Some(codes::NOT_BOUND),
            Self::DeletionUnknown => Some(codes::DELETION_UNKNOWN),
            Self::Other(code) => Some(code),
        }
    }
}

impl<'de> Deserialize<'de> for FragmentReadability {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use cortexkit_role_llm_runner::kept_parts::codes;
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Readable {
            Flag(bool),
            Refusal { code: String },
        }
        match Readable::deserialize(deserializer)? {
            Readable::Flag(true) => Ok(Self::Readable),
            Readable::Flag(false) => Err(serde::de::Error::custom("unreadable parts have a code")),
            Readable::Refusal { code } => Ok(match code.as_str() {
                codes::NOT_BOUND => Self::NotBound,
                codes::DELETION_UNKNOWN => Self::DeletionUnknown,
                _ => Self::Other(code),
            }),
        }
    }
}

// An explicit null is different from an omitted field in a malformed row.
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}

pub(super) fn is_part_id(text: &str) -> bool {
    text.len() == 32 && super::unhex(text).is_some()
}

#[cfg(test)]
mod tests;
