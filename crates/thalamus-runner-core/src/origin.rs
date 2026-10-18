//! Who a message came from, and what kind of content a part holds.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Where a message came from, recorded once per message at the runner's first ingest.
///
/// The wire spelling is `person`, `owner_send`, `peer`, `wake`, `tool_result`,
/// `module:<id>` or `synthetic`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Origin {
    /// Typed by the person.
    Person,
    /// Sent into the session by the session's owner.
    OwnerSend,
    /// A message from a peer agent.
    Peer,
    /// A wake delivered to the session.
    Wake,
    /// The result of a tool call.
    ToolResult,
    /// Injected by a module, such as a reminder; the string is that module's id
    /// (`module:<id>` on the wire).
    Module(String),
    /// Written by the runner itself.
    Synthetic,
}

/// Text that is not one of the origin spellings, or a `module:` origin with no id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidOrigin(pub String);

impl fmt::Display for InvalidOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid message origin {:?}", self.0)
    }
}

impl std::error::Error for InvalidOrigin {}

impl Origin {
    /// A module origin. The id is required: an origin that names no module would not
    /// say who put the words there.
    pub fn module(id: impl Into<String>) -> Result<Self, InvalidOrigin> {
        let id = id.into();
        if id.is_empty() {
            return Err(InvalidOrigin("module:".into()));
        }
        Ok(Self::Module(id))
    }

    pub fn parse(text: &str) -> Result<Self, InvalidOrigin> {
        Ok(match text {
            "person" => Self::Person,
            "owner_send" => Self::OwnerSend,
            "peer" => Self::Peer,
            "wake" => Self::Wake,
            "tool_result" => Self::ToolResult,
            "synthetic" => Self::Synthetic,
            other => match other.strip_prefix("module:") {
                Some(id) => Self::module(id)?,
                None => return Err(InvalidOrigin(other.to_string())),
            },
        })
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Person => f.write_str("person"),
            Self::OwnerSend => f.write_str("owner_send"),
            Self::Peer => f.write_str("peer"),
            Self::Wake => f.write_str("wake"),
            Self::ToolResult => f.write_str("tool_result"),
            Self::Module(id) => write!(f, "module:{id}"),
            Self::Synthetic => f.write_str("synthetic"),
        }
    }
}

impl TryFrom<String> for Origin {
    type Error = InvalidOrigin;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::parse(&text)
    }
}

impl From<Origin> for String {
    fn from(origin: Origin) -> Self {
        origin.to_string()
    }
}

/// What a part holds, as the runner names it. Open, because runners for different
/// hosts have different part types, but never empty.
///
/// The kinds runners use today are the associated constants: [`PartKind::TEXT`],
/// [`PartKind::TOOL_CALL`], [`PartKind::TOOL_RESULT`], [`PartKind::REASONING`] and
/// [`PartKind::MEDIA`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PartKind(String);

/// An empty part kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidPartKind;

impl fmt::Display for InvalidPartKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("part kind is empty")
    }
}

impl std::error::Error for InvalidPartKind {}

impl PartKind {
    /// Text the person, a peer or the model wrote.
    pub const TEXT: &'static str = "text";
    /// A tool call the model made.
    pub const TOOL_CALL: &'static str = "tool_call";
    /// What a tool returned.
    pub const TOOL_RESULT: &'static str = "tool_result";
    /// The model's reasoning or thinking.
    pub const REASONING: &'static str = "reasoning";
    /// An image, file or other media attachment.
    pub const MEDIA: &'static str = "media";

    pub fn new(kind: impl Into<String>) -> Result<Self, InvalidPartKind> {
        let kind = kind.into();
        if kind.is_empty() {
            return Err(InvalidPartKind);
        }
        Ok(Self(kind))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PartKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for PartKind {
    type Error = InvalidPartKind;

    fn try_from(kind: String) -> Result<Self, Self::Error> {
        Self::new(kind)
    }
}

impl From<PartKind> for String {
    fn from(kind: PartKind) -> Self {
        kind.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_round_trip_their_wire_spelling() {
        for (origin, text) in [
            (Origin::Person, "person"),
            (Origin::OwnerSend, "owner_send"),
            (Origin::Peer, "peer"),
            (Origin::Wake, "wake"),
            (Origin::ToolResult, "tool_result"),
            (Origin::module("reminders").unwrap(), "module:reminders"),
            (Origin::module("a:b").unwrap(), "module:a:b"),
            (Origin::Synthetic, "synthetic"),
        ] {
            assert_eq!(origin.to_string(), text);
            assert_eq!(Origin::parse(text), Ok(origin.clone()));
            let json = serde_json::to_string(&origin).unwrap();
            assert_eq!(json, format!("\"{text}\""));
            assert_eq!(serde_json::from_str::<Origin>(&json).unwrap(), origin);
        }
        for text in ["", "module:", "Person", "user", "module"] {
            assert!(Origin::parse(text).is_err(), "{text:?} parsed");
        }
        assert!(serde_json::from_str::<Origin>("\"module:\"").is_err());
    }

    #[test]
    fn part_kinds_are_open_but_never_empty() {
        assert_eq!(PartKind::new(PartKind::TEXT).unwrap().as_str(), "text");
        assert_eq!(PartKind::new("patch").unwrap().to_string(), "patch");
        assert_eq!(PartKind::new(""), Err(InvalidPartKind));
        assert!(serde_json::from_str::<PartKind>("\"\"").is_err());
    }
}
