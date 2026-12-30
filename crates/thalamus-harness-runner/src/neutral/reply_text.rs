//! A model's reply without the message numbers it copied from its request.
//!
//! The view library has a rule for this in each of its plan versions. From version 6 on a section
//! sign that belongs to the reply stays ("§ 433 BGB"); the versions before took it out. A stored
//! reply is recognised by the digest of its cleaned text, and a request repeats the bytes that
//! were sent before. So a version of this module has to know a rule before the next one can write
//! by it and still be undone: this one writes by the earlier rule and reads both.

use cortexkit_compaction_view::clean::{clean_reply, clean_reply_for_plan};

/// The plan version that views are planned by and replies are cleaned by.
pub const PLAN_VERSION: u32 = 5;

/// The first plan version that keeps a reply's own section signs.
pub const KEEPS_SECTION_SIGNS: u32 = 6;

const _: () = assert!(KEEPS_SECTION_SIGNS <= cortexkit_compaction_view::PLAN_VERSION);

/// `text`, a model's words, as readers and the compaction provider get it.
pub fn clean(text: &str) -> String {
    clean_for(PLAN_VERSION, text)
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
    fn a_section_sign_goes_by_this_version_and_stays_by_the_next() {
        let written = "§12§ See § 433 BGB and §5 of the contract.";
        assert_eq!(clean(written), "See  433 BGB and  of the contract.");
        assert_eq!(
            clean_for(KEEPS_SECTION_SIGNS, written),
            "See § 433 BGB and §5 of the contract."
        );
    }
}
