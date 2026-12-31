//! A model's reply without the message numbers it copied from its request.
//!
//! The view library has a rule for this in each of its plan versions. From version 6 on a section
//! sign that belongs to the reply stays ("§ 433 BGB"); the versions before took it out. A reply's
//! text never changes once it was shown or sent: readers keep it, a view names it by its digest,
//! and a provider holds the bytes of the requests it was in. So a session goes from one rule to
//! the other at one message ([`Replies`]), and every reply before it keeps its form.

use cortexkit_compaction_view::clean::{clean_reply, clean_reply_for_plan};

/// The plan version that views are planned by.
pub const PLAN_VERSION: u32 = 5;

/// The last plan version whose rule takes out every section sign.
const TAKES_EVERY_SIGN: u32 = 5;

/// The first plan version that keeps a reply's own section signs.
const KEEPS_OWN_SIGNS: u32 = 6;

const _: () = assert!(KEEPS_OWN_SIGNS <= cortexkit_compaction_view::PLAN_VERSION);

/// What is taken out of a reply before anybody gets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Cleaning {
    /// Nothing: the session's requests show no numbers, or its answer has to stay as written.
    AsWritten,
    /// The copied numbers and every other section sign.
    EverySign,
    /// The copied numbers alone.
    CopiedNumbers,
}

impl Cleaning {
    /// `text`, a model's words, by this rule.
    pub fn clean(self, text: &str) -> String {
        match self {
            Self::AsWritten => text.to_owned(),
            Self::EverySign => clean_for(TAKES_EVERY_SIGN, text),
            Self::CopiedNumbers => clean_for(KEEPS_OWN_SIGNS, text),
        }
    }
}

/// The rule for each reply of a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replies {
    cleaned: bool,
    /// The replies after this message number keep their own section signs. `None`: none does.
    signs_after: Option<u64>,
}

impl Replies {
    /// A session whose replies stay as they were written.
    pub const AS_WRITTEN: Self = Self {
        cleaned: false,
        signs_after: None,
    };

    /// A session that cleans its replies.
    pub fn cleaned(signs_after: Option<u64>) -> Self {
        Self {
            cleaned: true,
            signs_after,
        }
    }

    pub fn is_cleaned(self) -> bool {
        self.cleaned
    }

    /// The rule for the reply with message number `ordinal`.
    pub fn at(self, ordinal: u64) -> Cleaning {
        match self.signs_after {
            _ if !self.cleaned => Cleaning::AsWritten,
            Some(after) if ordinal > after => Cleaning::CopiedNumbers,
            _ => Cleaning::EverySign,
        }
    }

    /// The rule for a reply that is written now.
    pub fn newest(self) -> Cleaning {
        self.at(u64::MAX)
    }
}

/// `text` as plan version `version` cleans it. The library knows every version up to its own; for
/// a later one, its newest rule stands in.
pub fn clean_for(version: u32, text: &str) -> String {
    clean_reply_for_plan(version, text)
        .unwrap_or_else(|| clean_reply(text))
        .text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_keep_their_section_signs_from_one_message_on() {
        let written = "§12§ See § 433 BGB and §5 of the contract.";
        let (without, with) = (
            "See  433 BGB and  of the contract.",
            "See § 433 BGB and §5 of the contract.",
        );
        let session = Replies::cleaned(Some(7));
        assert_eq!(session.at(7).clean(written), without);
        assert_eq!(session.at(8).clean(written), with);
        assert_eq!(session.newest(), Cleaning::CopiedNumbers);
        assert_eq!(Replies::cleaned(None).newest().clean(written), without);
        assert_eq!(Replies::AS_WRITTEN.newest().clean(written), written);
        // A text that one of the rules cleaned stays as it is under the later one.
        for cleaned in [without, with] {
            assert_eq!(Cleaning::CopiedNumbers.clean(cleaned), cleaned);
        }
    }
}
