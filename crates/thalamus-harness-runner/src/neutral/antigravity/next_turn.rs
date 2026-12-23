//! A Gemini model sometimes doesn't stop at the end of its answer. It goes on with the turn it
//! expects next and makes up a message from the other side, in the form the agent's requests
//! have: the role's name on a line, the message's number, the agent's `<USER_REQUEST>`.
//! Nobody sent such a message, and once one is in the chat, the model writes more of them.

/// Where a text ends as the model's own answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// All of it is the answer.
    Whole,
    /// Up to this byte. What follows could still become a made-up turn as more text comes.
    MaybeTo(usize),
    /// Up to this byte. A made-up turn follows.
    To(usize),
}

/// Look for a made-up turn in `text`. `from_start` says whether `text` starts a line.
pub fn answer_in(text: &str, from_start: bool) -> Answer {
    let first = from_start.then_some(0);
    let lines = first
        .into_iter()
        .chain(text.match_indices('\n').map(|(at, _)| at + 1));
    for line in lines {
        let end = text[..line].trim_end().len();
        match opens_a_turn(&text[line..]) {
            Some(true) => return Answer::To(end),
            Some(false) => {}
            None => return Answer::MaybeTo(end),
        }
    }
    // White space at the end can turn out to stand before a made-up turn.
    match text.trim_end().len() {
        end if end < text.len() => Answer::MaybeTo(end),
        _ => Answer::Whole,
    }
}

/// `reply` without a made-up turn after it.
pub fn without_next_turn(reply: &str) -> &str {
    match answer_in(reply, true) {
        Answer::To(end) => &reply[..end],
        Answer::Whole | Answer::MaybeTo(_) => reply,
    }
}

/// Whether `text` opens a turn of the other side; `None` while it is too short to say. The
/// wrapper alone isn't enough: a reply may write about it.
fn opens_a_turn(text: &str) -> Option<bool> {
    let mut rest = text.trim_start_matches([' ', '\t']);
    let mut role = false;
    if let Some(after) = literal(rest, "user")? {
        let line = after.trim_start_matches([' ', '\t', '\r']);
        let Some(next) = literal(line, "\n")? else {
            return Some(false);
        };
        rest = next.trim_start();
        role = true;
    }
    let mut number = false;
    if let Some(after) = literal(rest, "§")? {
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        let Some(next) = literal(&after[digits..], "§")? else {
            return Some(false);
        };
        rest = next.trim_start_matches([' ', '\t']);
        number = digits > 0;
    }
    if !role && !number {
        return Some(false);
    }
    Some(literal(rest, "<USER_REQUEST>")?.is_some())
}

/// `text` after `literal`, `Some(None)` when it starts otherwise, `None` when it ends inside
/// `literal`.
fn literal<'a>(text: &'a str, literal: &str) -> Option<Option<&'a str>> {
    match text.strip_prefix(literal) {
        Some(rest) => Some(Some(rest)),
        None if literal.starts_with(text) => None,
        None => Some(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_ends_where_the_model_writes_the_other_sides_turn() {
        for (reply, answer) in [
            (
                "§45833§ sent\nuser\n§45834§ <USER_REQUEST>\n<system-reminder>\nInbox",
                "§45833§ sent",
            ),
            ("sent\nuser\n <USER_REQUEST>\nPlease build it", "sent"),
            ("Done.\n\n§12§ <USER_REQUEST>\nNext", "Done."),
            ("one\ntwo\n\nuser \r\n\n<USER_REQUEST>", "one\ntwo"),
            ("user\n<USER_REQUEST>\nhi", ""),
        ] {
            assert_eq!(without_next_turn(reply), answer, "{reply:?}");
        }
    }

    #[test]
    fn a_reply_that_writes_about_such_a_turn_stays_whole() {
        for reply in [
            "The agent wraps a prompt in `<USER_REQUEST>`.",
            "It starts with\n<USER_REQUEST>\nand ends later",
            "Roles are\nuser\nassistant\n",
            "user\nname: <USER_REQUEST>",
            "the user\n<USER_REQUEST>",
            "§§ <USER_REQUEST>",
            "sent\nuser",
            "",
        ] {
            assert_eq!(without_next_turn(reply), reply);
        }
    }

    /// However the text is split, no byte of a made-up turn is let through, and a text that
    /// turns out to be the answer is only held for a while.
    #[test]
    fn what_could_become_a_turn_is_known_from_its_first_byte() {
        let answer = "First line.\nThe user\nsaid so.";
        let turn = "\nuser\n§45834§ <USER_REQUEST>";
        let whole = format!("{answer}{turn}");
        for end in (0..whole.len()).filter(|end| whole.is_char_boundary(*end)) {
            match answer_in(&whole[..end], true) {
                Answer::Whole => assert!(end <= answer.len(), "{:?}", &whole[..end]),
                Answer::MaybeTo(safe) => assert!(safe <= answer.len() && safe <= end),
                Answer::To(_) => panic!("{:?}", &whole[..end]),
            }
        }
        assert_eq!(answer_in(&whole, true), Answer::To(answer.len()));
        assert_eq!(answer_in("user\n<USER_REQUEST>", false), Answer::Whole);
    }
}
