//! What kind of content a part holds.

use std::fmt;

/// What a part holds, as the runner names it. Open, because runners for different
/// hosts have different part types, but never empty.
///
/// The kinds runners use today are the associated constants: [`PartKind::TEXT`],
/// [`PartKind::TOOL_CALL`], [`PartKind::TOOL_RESULT`], [`PartKind::REASONING`] and
/// [`PartKind::MEDIA`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_kinds_are_open_but_never_empty() {
        assert_eq!(PartKind::new(PartKind::TEXT).unwrap().as_str(), "text");
        assert_eq!(PartKind::new("patch").unwrap().to_string(), "patch");
        assert_eq!(PartKind::new(""), Err(InvalidPartKind));
    }
}
