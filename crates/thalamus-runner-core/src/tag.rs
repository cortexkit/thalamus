//! The tag value and its canonical rendering.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The marker on both sides of a tag number.
const MARK: char = '§';

/// One runner tag: a positive number, naming one part within one lineage.
///
/// Serialized as the bare number, which is how the side-table row carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct Tag(u64);

/// A tag number of zero, or text that is not exactly one canonical `§N§`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidTag(pub String);

impl fmt::Display for InvalidTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid tag {:?}", self.0)
    }
}

impl std::error::Error for InvalidTag {}

impl Tag {
    /// A tag with this number. Numbering starts at 1, so zero is refused.
    pub fn new(number: u64) -> Result<Self, InvalidTag> {
        if number == 0 {
            return Err(InvalidTag("0".into()));
        }
        Ok(Self(number))
    }

    pub fn number(self) -> u64 {
        self.0
    }

    /// Read a tag written exactly as `§N§`, with no leading zeros, sign or spaces,
    /// so each tag has one spelling and two different texts never name one part.
    pub fn parse(text: &str) -> Result<Self, InvalidTag> {
        let invalid = || InvalidTag(text.to_string());
        let digits = text
            .strip_prefix(MARK)
            .and_then(|rest| rest.strip_suffix(MARK))
            .ok_or_else(invalid)?;
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        let number: u64 = digits.parse().map_err(|_| invalid())?;
        if number.to_string() != digits {
            return Err(invalid());
        }
        Self::new(number).map_err(|_| invalid())
    }
}

impl fmt::Display for Tag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{MARK}{}{MARK}", self.0)
    }
}

impl TryFrom<u64> for Tag {
    type Error = InvalidTag;

    fn try_from(number: u64) -> Result<Self, Self::Error> {
        Self::new(number)
    }
}

impl From<Tag> for u64 {
    fn from(tag: Tag) -> Self {
        tag.0
    }
}

/// The text with its tag in front: `§N§ ` followed by the text, unchanged.
///
/// These are the bytes the Claude Code gateway's admission splice inserts after a
/// text carrier's opening quote, so a part rendered by any runner reads the same.
/// The text is not inspected: a text that already starts with something tag-shaped
/// still gets the prefix, exactly as the gateway does. A runner rendering a counted
/// part under the computed rules uses the contract's `render_counted_text`, which
/// also strips leading tag notation; this is the splice's own byte form.
pub fn render(text: &str, tag: Tag) -> String {
    format!("{tag} {text}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(number: u64) -> Tag {
        Tag::new(number).unwrap()
    }

    #[test]
    fn render_is_the_canonical_prefix_and_deterministic() {
        assert_eq!(render("hello", tag(1)), "§1§ hello");
        assert_eq!(render("", tag(12)), "§12§ ");
        assert_eq!(render("   indented", tag(13)), "§13§    indented");
        assert_eq!(
            render("§14§ already looks tagged", tag(14)),
            "§14§ §14§ already looks tagged"
        );
        assert_eq!(
            render("日本語 café 🚀", tag(u64::MAX)).as_bytes(),
            format!("§{}§ 日本語 café 🚀", u64::MAX).as_bytes()
        );
        for _ in 0..3 {
            assert_eq!(render("same", tag(7)), render("same", tag(7)));
        }
    }

    #[test]
    fn tags_parse_only_in_canonical_form() {
        assert_eq!(Tag::parse("§42§"), Ok(tag(42)));
        assert_eq!(tag(42).to_string(), "§42§");
        for text in [
            "§0§",
            "§042§",
            "§§",
            "42",
            "§42",
            "42§",
            "§ 42§",
            "§42§ ",
            "§+4§",
            "§-4§",
            "§４２§",
            "§99999999999999999999§",
        ] {
            assert!(Tag::parse(text).is_err(), "{text:?} parsed");
        }
        assert!(Tag::new(0).is_err());
    }

    #[test]
    fn tag_serializes_as_its_number_and_refuses_zero() {
        // serde_json is only a dev-dependency, used here to pin the wire form.
        assert_eq!(serde_json::to_string(&tag(9)).unwrap(), "9");
        assert_eq!(serde_json::from_str::<Tag>("9").unwrap(), tag(9));
        assert!(serde_json::from_str::<Tag>("0").is_err());
    }
}
