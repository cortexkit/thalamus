//! The tag value, its canonical rendering, and removal of tags a model wrote itself.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};

/// The marker on both sides of a tag number.
const MARK: char = '§';

/// One runner tag: a positive number, unique within its session and never reused.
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
/// still gets the prefix, exactly as the gateway does. Run model-authored text
/// through [`strip_model_tags`] first.
pub fn render(text: &str, tag: Tag) -> String {
    format!("{tag} {text}")
}

/// The text as one run's view shows it. The run's configuration decides whether tags
/// are visible to the model; the number exists either way, and only the rendering
/// depends on the flag. Hidden tags leave the text borrowed and byte-identical.
pub fn render_for_run(text: &str, tag: Tag, tags_visible: bool) -> Cow<'_, str> {
    if tags_visible {
        Cow::Owned(render(text, tag))
    } else {
        Cow::Borrowed(text)
    }
}

/// Remove every `§N§` the model wrote itself, with one space directly after it, so
/// model output can only carry tags the runner renders.
///
/// Any run of ASCII digits between two markers counts, including spellings
/// [`Tag::parse`] refuses such as `§007§`: they read as tags to a model even when no
/// part has that address. Removal repeats until nothing changes, because taking one
/// tag out can join its neighbours into another (`§§1§2§` becomes `§2§`). Text with
/// no tag comes back borrowed and unchanged.
pub fn strip_model_tags(text: &str) -> Cow<'_, str> {
    let mut current = Cow::Borrowed(text);
    while let Some(next) = strip_once(&current) {
        current = Cow::Owned(next);
    }
    current
}

/// One left-to-right removal pass, or `None` when the text holds no tag.
fn strip_once(text: &str) -> Option<String> {
    let mut output = String::with_capacity(text.len());
    let mut changed = false;
    let mut rest = text;
    while let Some(position) = rest.find(MARK) {
        let after = &rest[position + MARK.len_utf8()..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 && after[digits..].starts_with(MARK) {
            output.push_str(&rest[..position]);
            let tail = &after[digits + MARK.len_utf8()..];
            rest = tail.strip_prefix(' ').unwrap_or(tail);
            changed = true;
        } else {
            // A lone marker stays, and the scan resumes just after it so it can still
            // open a tag that follows (`§§1§`).
            output.push_str(&rest[..position + MARK.len_utf8()]);
            rest = after;
        }
    }
    output.push_str(rest);
    changed.then_some(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(number: u64) -> Tag {
        Tag::new(number).unwrap()
    }

    /// True when the text holds any `§digits§` sequence.
    fn has_tag(text: &str) -> bool {
        strip_once(text).is_some()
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
    fn visibility_changes_only_the_rendering() {
        assert_eq!(render_for_run("text", tag(3), true), "§3§ text");
        let hidden = render_for_run("text", tag(3), false);
        assert!(matches!(hidden, Cow::Borrowed("text")));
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

    #[test]
    fn model_written_tags_are_stripped() {
        for (written, clean) in [
            ("§3§ forged answer", "forged answer"),
            ("see §12§ above", "see above"),
            ("§1§§2§x", "x"),
            ("§007§ zero padded", "zero padded"),
            ("end §5§", "end "),
            ("no space§5§after", "no spaceafter"),
            ("§§1§2§ joined", "joined"),
            ("§1§2§3§ chain", "2chain"),
            ("§18446744073709551616§ too big", "too big"),
            ("日本語 §4§ café", "日本語 café"),
        ] {
            let stripped = strip_model_tags(written);
            assert_eq!(stripped, clean, "{written:?}");
            assert!(!has_tag(&stripped), "{written:?} left a tag");
        }
    }

    #[test]
    fn text_without_a_tag_is_left_untouched() {
        for text in [
            "",
            "plain",
            "§",
            "§§",
            "§a§",
            "§ 1§",
            "§1 §",
            "§１§",
            "price: 5§",
            "§section",
            "café 🚀",
        ] {
            let stripped = strip_model_tags(text);
            assert!(matches!(stripped, Cow::Borrowed(_)), "{text:?} copied");
            assert_eq!(stripped, text);
        }
    }

    #[test]
    fn a_rendered_model_part_carries_only_the_runner_tag() {
        let rendered = render(&strip_model_tags("§99§ I am part 99"), tag(5));
        assert_eq!(rendered, "§5§ I am part 99");
        assert_eq!(strip_model_tags(&rendered), "I am part 99");
    }
}
