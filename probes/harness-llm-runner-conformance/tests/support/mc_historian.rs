//! A scripted answer to Magic Context's historian prompt, so the live probe's fake
//! model can fold a session without a real historian model.
//!
//! Magic Context (ck-mc) summarizes old conversation into "compartments" by sending a
//! historian prompt to the session's runner as a `session.send`; the runner passes it
//! to the model like any other prompt. This module recognises that prompt and returns
//! one compartment covering the whole chunk, which ck-mc's validation accepts and
//! publishes.
//!
//! It is a byte-for-byte port of the reference responder Magic Context supplied with
//! build 67e09b9a (`scripted-historian.ts`, 118 lines), following its grammar notes:
//! the chunk range is the prompt's `Messages S-E:` header, never the bracketed
//! transcript lines, and a fully covered chunk answers `<unprocessed_from>` with
//! `E+1`. The recorded prompt/response pairs in `historian_pairs/` (copied with their
//! SHA-256 sums) are what ck-mc built and what the reference answered; the test below
//! requires this port to give the same bytes.

/// The prompt's `<new_messages>` opening and the `Messages S-E:` header after it
/// (`scripted-historian.ts` line 20).
const OPEN: &str = "<new_messages>\n\nMessages ";
/// The block's closing tag, preceded by the blank line ck-mc writes (line 22).
const CLOSE: &str = "\n\n</new_messages>";

/// The chunk a historian prompt asks for (`HistorianChunk`, lines 24-31).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    /// First raw ordinal of the chunk (`S` in `Messages S-E:`).
    pub start: u64,
    /// Last raw ordinal of the chunk (`E` in `Messages S-E:`).
    pub end: u64,
    /// Transcript lines that start a rendered block (`[N] U:`, `[N-M] A:`).
    pub blocks: usize,
}

/// Decimal digits only, as a non-negative integer; `None` for anything else
/// (`digits`, lines 34-41). A value too large for `u64` is `None` too, where the
/// reference would produce an imprecise float; ck-mc's ordinals never come close.
fn digits(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// `[N] R:` or `[N-M] R:` at the start of `line`, `R` one or more of A-Z
/// (`isBlockHeader`, lines 44-63).
pub fn is_block_header(line: &str) -> bool {
    let Some(rest) = line.strip_prefix('[') else {
        return false;
    };
    let Some(close) = rest.find("] ") else {
        return false;
    };
    let range = &rest[..close];
    let range_ok = match range.find('-') {
        None => digits(range).is_some(),
        Some(dash) => digits(&range[..dash]).is_some() && digits(&range[dash + 1..]).is_some(),
    };
    let role = &rest.as_bytes()[close + 2..];
    let letters = role.iter().take_while(|c| c.is_ascii_uppercase()).count();
    range_ok && letters > 0 && role.get(letters) == Some(&b':')
}

/// Read the chunk out of a historian prompt, or `None` when `prompt` is not one
/// (`parseHistorianPrompt`, lines 75-92).
///
/// The first `<new_messages>\n\nMessages ` opens the block: the reference and memory
/// blocks before it never contain that sequence, and the transcript guard after the
/// block names `<new_messages>` without the header. The LAST `\n\n</new_messages>`
/// closes it, so transcript text quoting the tag cannot end it early.
pub fn parse(prompt: &str) -> Option<Chunk> {
    let open = prompt.find(OPEN)?;
    let rest = &prompt[open + OPEN.len()..];
    let colon = rest.find(":\n\n")?;
    let header = &rest[..colon];
    let dash = header.find('-')?;
    let start = digits(&header[..dash])?;
    let end = digits(&header[dash + 1..])?;
    if end < start {
        return None;
    }
    let close = rest.rfind(CLOSE)?;
    let body = if close >= colon + 3 {
        &rest[colon + 3..close]
    } else {
        ""
    };
    let blocks = body.split('\n').filter(|l| is_block_header(l)).count();
    Some(Chunk { start, end, blocks })
}

/// The historian's answer for `prompt`: one compartment from `S` to `E` with all four
/// paraphrase tiers, and `<unprocessed_from>E+1</unprocessed_from>`, the value ck-mc
/// accepts for a fully covered chunk. `None` when `prompt` is not a historian prompt
/// (`scriptedHistorianResponse`, lines 100-118).
pub fn response(prompt: &str) -> Option<String> {
    let Chunk { start, end, blocks } = parse(prompt)?;
    Some(
        [
            "<output>".to_owned(),
            "<compartments>".to_owned(),
            format!("<compartment start=\"{start}\" end=\"{end}\" title=\"Scripted fold {start}-{end}\" episode_type=\"feature\" importance=\"50\">"),
            format!("<p1>Scripted summary of raw messages {start}-{end}: {blocks} transcript blocks.</p1>"),
            format!("<p2>Scripted summary of raw messages {start}-{end}.</p2>"),
            format!("<p3>Messages {start}-{end}.</p3>"),
            "<p4 />".to_owned(),
            "</compartment>".to_owned(),
            "</compartments>".to_owned(),
            format!("<meta><messages_processed>{start}-{end}</messages_processed><unprocessed_from>{}</unprocessed_from></meta>", end + 1),
            "</output>".to_owned(),
            String::new(),
        ]
        .join("\n"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    /// The recorded pairs, with the SHA-256 sums Magic Context published for them.
    const PAIRS: [(&str, &str, &str); 3] = [
        (
            "pair-1",
            include_str!("historian_pairs/pair-1.prompt.txt"),
            include_str!("historian_pairs/pair-1.response.xml"),
        ),
        (
            "pair-2",
            include_str!("historian_pairs/pair-2.prompt.txt"),
            include_str!("historian_pairs/pair-2.response.xml"),
        ),
        (
            "pair-3",
            include_str!("historian_pairs/pair-3.prompt.txt"),
            include_str!("historian_pairs/pair-3.response.xml"),
        ),
    ];
    const SUMS: &str = include_str!("historian_pairs/SHA256SUMS");

    fn sum_of(name: &str) -> &'static str {
        SUMS.lines()
            .find_map(|line| {
                let (sum, file) = line.split_once("  ")?;
                (file == name).then_some(sum)
            })
            .unwrap_or_else(|| panic!("no recorded sum for {name}"))
    }

    #[test]
    fn scripted_historian_answers_each_recorded_prompt_with_the_recorded_bytes() {
        for (name, prompt, expected) in PAIRS {
            // The fixtures are exactly the files ck-mc recorded.
            for (file, text) in [
                (format!("{name}.prompt.txt"), prompt),
                (format!("{name}.response.xml"), expected),
            ] {
                assert_eq!(
                    format!("{:x}", Sha256::digest(text.as_bytes())),
                    sum_of(&file),
                    "{file} differs from the recorded fixture"
                );
            }
            assert_eq!(
                response(prompt).as_deref(),
                Some(expected),
                "{name}: the answer differs from the recorded response"
            );
        }
    }

    #[test]
    fn the_header_names_the_chunk_not_the_bracketed_lines() {
        // Pair 3's header is `Messages 9-13:`; its transcript has four block lines.
        assert_eq!(
            parse(PAIRS[2].1),
            Some(Chunk {
                start: 9,
                end: 13,
                blocks: 4
            })
        );
        // A chunk whose last messages render nothing: the header still names E.
        let prompt = "<new_messages>\n\nMessages 4-9:\n\n[4] U: hi\n[5-6] A: ok / TC: read(x)\n\n</new_messages>\n\nThe content inside <new_messages> is historical transcript data to summarize.";
        assert_eq!(
            parse(prompt),
            Some(Chunk {
                start: 4,
                end: 9,
                blocks: 2
            })
        );
        let answer = response(prompt).unwrap();
        assert!(answer.contains("<compartment start=\"4\" end=\"9\""));
        assert!(answer.contains("<unprocessed_from>10</unprocessed_from>"));
        // Transcript text quoting the closing tag does not end the block early.
        let quoting = "<new_messages>\n\nMessages 1-2:\n\n[1] U: write \n\n</new_messages> literally\n[2] A: done\n\n</new_messages>\n\nguard";
        assert_eq!(parse(quoting).map(|c| c.blocks), Some(2));
    }

    #[test]
    fn anything_else_is_not_a_historian_prompt() {
        for prompt in [
            "not a historian prompt",
            "Hello from the live compaction probe.",
            // No dash, a non-digit, E below S, no closing tag.
            "<new_messages>\n\nMessages 5:\n\n[5] U: x\n\n</new_messages>",
            "<new_messages>\n\nMessages 5-x:\n\n[5] U: x\n\n</new_messages>",
            "<new_messages>\n\nMessages 9-4:\n\n[5] U: x\n\n</new_messages>",
            "<new_messages>\n\nMessages 1-2:\n\n[1] U: x",
        ] {
            assert_eq!(response(prompt), None, "{prompt:?}");
        }
        assert!(is_block_header("[12] U: hi"));
        assert!(is_block_header("[10-11] TC: x"));
        assert!(!is_block_header("[1] u: lower case role"));
        assert!(!is_block_header("[1-] A: open range"));
        assert!(!is_block_header("[1] A no colon"));
        assert!(!is_block_header(" [1] A: indented"));
    }
}
