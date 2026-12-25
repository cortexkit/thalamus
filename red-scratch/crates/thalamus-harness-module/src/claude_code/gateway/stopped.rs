//! Taking what a stop left behind out of a model request: the unfinished answer, and Claude
//! Code's sentence about the stop in the user message after it, which then goes out as the
//! messages it was merged from ([`crate::claude_code::journal::stopped`]).
use super::compaction::{spliced, split, walk};
use super::scan;
use crate::claude_code::journal::stopped::{Cut, Part};
use serde_json::Value;

/// `body` without what `cuts` name, by position among its messages; the bytes of everything
/// else stay.
pub(super) fn without_stops(body: &[u8], cuts: &[(usize, Cut)]) -> Result<Vec<u8>, String> {
    let (span, messages) = split(body)?;
    let mut kept = Vec::with_capacity(messages.len() + cuts.len());
    let mut cuts = cuts.iter().peekable();
    for (at, message) in messages.into_iter().enumerate() {
        match cuts.next_if(|(cut, _)| *cut == at) {
            Some((_, cut)) => {
                if cut.unfinished {
                    kept.pop();
                }
                for part in &cut.parts {
                    kept.push(part_of(&message, part)?);
                }
            }
            None => kept.push(message),
        }
    }
    spliced(body, &span, &kept)
}

/// The user message that `part` names of `message`.
fn part_of(message: &[u8], part: &Part) -> Result<Vec<u8>, String> {
    let fields = scan::object(message, &scan::root(message).map_err(walk)?).map_err(walk)?;
    let content = scan::member(&fields, "content")
        .filter(|content| scan::is_array(message, &content.value))
        .ok_or("a message with a stop's sentence has no blocks")?;
    let blocks = scan::array(message, &content.value).map_err(walk)?;
    let mut out = br#"{"role":"user","content":["#.to_vec();
    for (n, at) in part.blocks.iter().enumerate() {
        let block = blocks
            .get(*at)
            .ok_or("a message with a stop's sentence has fewer blocks than its rows")?;
        if n > 0 {
            out.push(b',');
        }
        let block = &message[block.clone()];
        if part.trims.contains(at) {
            out.extend(without_line_feed(block)?);
        } else {
            out.extend_from_slice(block);
        }
    }
    out.extend_from_slice(b"]}");
    Ok(out)
}

/// The text block `block` without the line feed at its end.
fn without_line_feed(block: &[u8]) -> Result<Vec<u8>, String> {
    let fields = scan::object(block, &scan::root(block).map_err(walk)?).map_err(walk)?;
    let text = scan::member(&fields, "text").ok_or("a merged text has no text")?;
    let own: Value = serde_json::from_slice(&block[text.value.clone()])
        .map_err(|_| "a merged text isn't one".to_owned())?;
    let own = own
        .as_str()
        .and_then(|text| text.strip_suffix('\n'))
        .ok_or("a merged text doesn't end in a line feed")?;
    let mut out = block[..text.value.start].to_vec();
    out.extend(Value::from(own).to_string().into_bytes());
    out.extend_from_slice(&block[text.value.end..]);
    Ok(out)
}

#[cfg(test)]
mod tests;
