//! What stands beside each message that a move after a border writes, taken from the source.
//!
//! The destination's file has no place for most of it, and dates what it has in its own way. So
//! the runner keeps the source's facts for the messages that came from them ([`MovedMessage`]),
//! and reads answer from there. A fact names its part by an id or by a position, and both are
//! others in the destination: the shares that the writers report say what each part became. A
//! fact about a part that wasn't carried has nothing to name any more and goes.
//!
//! One source message can have become several rows. A row that only holds the results of a
//! reply's calls gets what belongs to them: the notices that went out with them. Every other row
//! is a piece of the message (the runner contract's `sealed_history.split_messages`): it keeps
//! who wrote it and when, but a send names one message, so only the first piece keeps its keys.
//! A run ends once, so of all rows of an ended run only the last one says so.
//!
//! Reasoning without a signature that the destination can use isn't carried. The runner keeps its
//! words here for the apps ([`left_out`]).

use super::package::facts::{Slot, Told};
use super::sealed_list::Share;
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::store::moved_messages::{Beside, MovedMessage};
use crate::runner::thinking;
use crate::runner_snapshot::display::Delivery;
use cortexkit_role_llm_runner::attribution::HostFrame;
use cortexkit_role_llm_runner::harness_move::EntryFacts;
use cortexkit_role_llm_runner::read::DisplayReasoning;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

/// The source's messages in use, by their number in the chat.
pub(super) type Sources = BTreeMap<u64, Source>;

pub(super) struct Source {
    /// When the source's index says that the message was written.
    pub written_at: u64,
    /// [`Beside::results_at`] of a message that came here from another harness itself.
    pub results_at: Option<u64>,
    /// `None` for a message without facts.
    pub told: Option<Told>,
}

/// The rows of a move as the destination's harness will serve them, and what each took.
pub(super) struct Rows<'a> {
    pub harness: &'a str,
    pub rows: &'a [Value],
    pub shares: &'a [Vec<Share>],
}

/// What stands beside each row, in order. `sends` are the sends that wrote a row, by its id: the
/// texts of one message can come from several.
pub(super) fn of(
    rows: &Rows<'_>,
    sources: &Sources,
    sends: &BTreeMap<String, Vec<Delivery>>,
) -> Vec<MovedMessage> {
    let own: Vec<Option<&Share>> = rows.shares.iter().map(|shares| primary(shares)).collect();
    let results: Vec<_> = rows
        .rows
        .iter()
        .map(|row| results(rows.harness, row))
        .collect();
    let mut taken: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for (at, share) in own.iter().enumerate() {
        if let Some(ordinal) = share.and_then(|share| share.source.ordinal) {
            taken.entry(ordinal).or_default().push(at);
        }
    }
    let mut beside: Vec<Option<Beside>> = vec![None; rows.rows.len()];
    let written = |ordinal: Option<u64>| Some(sources.get(&ordinal?)?.written_at);
    let mut written: Vec<Option<u64>> = own
        .iter()
        .map(|share| written(share.and_then(|share| share.source.ordinal)))
        .collect();
    for (ordinal, at) in &taken {
        let Some(told) = told(sources, *ordinal) else {
            continue;
        };
        let has_parts = |at: usize| own[at].is_some_and(|share| !share.parts.is_empty());
        let divided = at.iter().any(|at| has_parts(*at));
        let (answers, pieces): (Vec<usize>, Vec<usize>) = at
            .iter()
            .partition(|at| divided && !has_parts(**at) && !results[**at].is_empty());
        let mut left_out = left_out(rows, &own, &pieces, told).into_iter();
        let changed = (pieces.len() > 1)
            .then(|| changed_rows(sends, pieces.iter().map(|at| mid(&rows.rows[*at]))))
            .flatten();
        for (nth, &at) in pieces.iter().enumerate() {
            let share = own[at].expect("the row has this source");
            let mut facts = piece(rows.harness, &rows.rows[at], share, told);
            if pieces.len() > 1 {
                if let Some(send) = sends.get(mid(&rows.rows[at])).and_then(|s| s.first()) {
                    sent_by(&mut facts, send);
                }
            }
            if nth > 0 {
                facts.send_id = None;
                facts.client_message_id = None;
            }
            let of_piece = |id: &&String| facts.tool_calls.iter().any(|c| c.tool_call_id == **id);
            let incomplete_calls = told.incomplete_calls.iter().filter(of_piece).cloned();
            let mut changed_by = std::mem::take(&mut facts.changed_by);
            if let Some(changed) = &changed {
                changed_by.clone_from(&changed[mid(&rows.rows[at])]);
            }
            let turn_end_word = facts.turn_end_word.take();
            beside[at] = Some(Beside {
                incomplete_calls: incomplete_calls.collect(),
                facts,
                turn_end_word,
                changed_by,
                results_at: rows.shares[at]
                    .iter()
                    .filter_map(|share| share.source.ordinal)
                    .find(|other| other != ordinal && !taken.contains_key(other))
                    .and_then(|results| Some(sources.get(&results)?.written_at)),
                left_out: left_out.next().unwrap_or_default(),
            });
        }
        for at in answers {
            let own = beside[at].get_or_insert_default();
            own.facts.run.clone_from(&told.facts.run);
            written[at] = sources[ordinal].results_at.or(written[at]);
        }
    }
    place_notices(rows, sources, &results, &mut beside);
    end_runs(sources, &mut beside);

    // A row that the move wrote on its own, such as the result of an interrupted call, was
    // written with the message before it.
    let mut last = written.iter().flatten().next().copied().unwrap_or_default();
    let dated = written.into_iter().map(|at| {
        last = at.unwrap_or(last);
        last
    });
    let dated: Vec<u64> = dated.collect();
    rows.rows
        .iter()
        .zip(dated)
        .zip(beside)
        .map(|((row, written_at), beside)| MovedMessage {
            mid: mid(row).to_owned(),
            written_at,
            beside,
        })
        .collect()
}

fn told(sources: &Sources, ordinal: u64) -> Option<&Told> {
    sources.get(&ordinal)?.told.as_ref()
}

fn mid(row: &Value) -> &str {
    row["id"].as_str().unwrap_or_default()
}

/// The message that a row is, or is a piece of. On a harness that stores a result with its call,
/// a row also names the message its calls' results came from.
fn primary(shares: &[Share]) -> Option<&Share> {
    shares
        .iter()
        .find(|share| !share.parts.is_empty())
        .or(shares.first())
}

/// The marks of the send that a piece's own text came from.
fn sent_by(facts: &mut EntryFacts, send: &Delivery) {
    facts.sender.clone_from(&send.sender);
    facts.send_id.clone_from(&send.send_id);
    facts.client_message_id.clone_from(&send.client_message_id);
    facts.speaks_for.clone_from(&send.marks.speaks_for);
    facts.notice = send.marks.notice;
    facts.keep = send.marks.keep;
}

/// The modules that changed the words of the rows `ids`, where the sends behind them say which:
/// a message of several sends can have been changed in one of them alone.
fn changed_rows<'a>(
    sends: &'a BTreeMap<String, Vec<Delivery>>,
    ids: impl Iterator<Item = &'a str>,
) -> Option<BTreeMap<&'a str, Vec<String>>> {
    let changed = |id: &str| -> Vec<String> {
        let sends = sends.get(id).cloned().unwrap_or_default();
        Delivery::stored(sends).1
    };
    let rows: BTreeMap<&str, Vec<String>> = ids.map(|id| (id, changed(id))).collect();
    rows.values().any(|by| !by.is_empty()).then_some(rows)
}

/// The facts of the piece that `row` is of the message `told` tells about.
fn piece(harness: &str, row: &Value, share: &Share, told: &Told) -> EntryFacts {
    let positions = positions(harness, row);
    // Where a part of the source stands in this row.
    let at = |part: &str| -> Option<u32> {
        let carried = share.parts.iter().find(|carried| carried.part == part)?;
        positions.get(&carried.to).copied()
    };
    let slot = |position: u32| match told.slots.get(position as usize)? {
        Slot::Part(part) => at(part),
        Slot::Result(..) => None,
    };
    let mut facts = told.facts.clone();
    facts.notices.clear();
    // The row has it once, beside the facts.
    facts.written_at = None;
    facts.host_parts.retain_mut(|mark| match at(&mark.part) {
        Some(position) => {
            mark.part = position.to_string();
            true
        }
        None => false,
    });
    facts.part_orders.retain_mut(|order| match at(&order.part) {
        Some(position) => {
            order.part = position.to_string();
            true
        }
        None => false,
    });
    // The contract lists every part of the message once, or none.
    let rising = |orders: &[cortexkit_role_llm_runner::read::PartOrder]| {
        let named = orders.iter().filter_map(|order| order.part.parse().ok());
        named.collect::<Vec<u32>>().windows(2).all(|p| p[0] < p[1])
    };
    if facts.part_orders.len() != positions.len() || !rising(&facts.part_orders) {
        facts.part_orders.clear();
    }
    facts.attribution = facts.attribution.take().and_then(|mut attribution| {
        attribution.part = slot(attribution.part)?;
        Some(attribution)
    });
    let frames = facts.host_frame.take().into_iter();
    let frames = frames.chain(facts.host_frames.take().into_iter().flatten());
    let frames: Vec<HostFrame> = frames
        .filter_map(|frame| {
            let part = slot(frame.part)?;
            // A frame counts the bytes of the text around the person's words.
            HostFrame::verified(part, &frame.code, text(harness, row, part)?)
        })
        .collect();
    facts.host_frames = (!frames.is_empty()).then_some(frames);
    facts
        .reasoning_summaries
        .retain_mut(|summary| match slot(summary.part) {
            Some(position) => {
                summary.part = position;
                true
            }
            None => false,
        });
    facts.file_names.retain_mut(|file| match slot(file.part) {
        Some(position) => {
            file.part = position;
            true
        }
        None => false,
    });
    // The facts follow the calls by position. If the destination renamed a call, its
    // facts name the new id but still say which runner gave the call its original key.
    let carried: Vec<_> = told
        .calls
        .iter()
        .map(|(part, _)| {
            let to = share.parts.iter().find(|carried| carried.part == *part)?;
            at(part)?;
            let id = if harness == OPENCODE2 {
                to.to
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| row["content"][index]["id"].as_str())
            } else {
                Some(to.to.as_str())
            };
            Some(id)
        })
        .collect();
    let repeated =
        |ids: &[&str], id: &str| ids.iter().filter(|known| **known == id).nth(1).is_some();
    let ids: Vec<_> = told
        .facts
        .tool_calls
        .iter()
        .map(|call| call.tool_call_id.as_str())
        .collect();
    let mut kept = carried.iter().copied();
    facts.tool_calls.retain_mut(|call| {
        let Some(id) = kept.next().flatten() else {
            return false;
        };
        if let Some(id) =
            id.filter(|id| *id != call.tool_call_id && repeated(&ids, &call.tool_call_id))
        {
            call.tool_call_id = id.to_owned();
        }
        true
    });
    let ids: Vec<_> = told
        .facts
        .tool_times
        .iter()
        .map(|time| time.tool_call_id.as_str())
        .collect();
    let mut kept = carried.iter().copied();
    facts.tool_times.retain_mut(|time| {
        let Some(id) = kept.next().flatten() else {
            return false;
        };
        if let Some(id) =
            id.filter(|id| *id != time.tool_call_id && repeated(&ids, &time.tool_call_id))
        {
            time.tool_call_id = id.to_owned();
        }
        true
    });
    // Antigravity gives the agent a name of its own for each of the plan's tools, and a read
    // says beside the call which tool it is.
    if harness == ANTIGRAVITY {
        let names = row["parts"].as_array().into_iter().flatten();
        let names = names.filter_map(|part| part["functionCall"]["name"].as_str());
        for (time, name) in facts.tool_times.iter_mut().zip(names) {
            if time.name.is_none() {
                time.name = crate::neutral::antigravity::plan_tool_name(name).map(str::to_owned);
            }
        }
    }
    facts
}

/// The reasoning of the message `told` tells about that none of its `pieces` has as a part, for
/// each piece. Each block stands on the piece with the part that followed it, before that part,
/// and behind everything else when none followed.
fn left_out(
    rows: &Rows<'_>,
    own: &[Option<&Share>],
    pieces: &[usize],
    told: &Told,
) -> Vec<Vec<DisplayReasoning>> {
    let mut left = vec![Vec::<DisplayReasoning>::new(); pieces.len()];
    if told.thoughts.is_empty() || pieces.is_empty() {
        return left;
    }
    // Where each part of the source went: its piece, and its place there.
    let mut places: HashMap<&str, (usize, u32)> = HashMap::new();
    // Antigravity has one text in a reply. When it joins several, no share names it.
    let mut joined = None;
    let mut end = (0, 0);
    for (nth, &at) in pieces.iter().enumerate() {
        let row = &rows.rows[at];
        let positions = positions(rows.harness, row);
        let carried = own[at].map_or(&[][..], |share| &share.parts);
        let carried: Vec<_> = carried
            .iter()
            .filter_map(|part| Some((part.part.as_str(), *positions.get(&part.to)?)))
            .collect();
        let unnamed = |at: &u32| {
            text(rows.harness, row, *at).is_some() && carried.iter().all(|(_, to)| to != at)
        };
        let blocks = blocks(rows.harness, row).len() as u32;
        joined = joined.or((0..blocks).find(unnamed).map(|at| (nth, at)));
        end = (nth, blocks);
        places.extend(carried.into_iter().map(|(part, to)| (part, (nth, to))));
    }
    // From the last part back: a block stands before the first of all parts that came after it.
    let mut following = vec![end; told.parts.len() + 1];
    for (at, (part, is_text)) in told.parts.iter().enumerate().rev() {
        let place = places.get(part.as_str()).copied();
        let place = place.or(joined.filter(|_| *is_text));
        following[at] = place.unwrap_or(end).min(following[at + 1]);
    }
    for thought in &told.thoughts {
        let carried = thought.part.as_deref();
        if carried.is_some_and(|part| places.contains_key(part)) {
            continue;
        }
        let (piece, before) = following[thought.before];
        let blocks = &mut left[piece];
        let name = thinking::left_out(blocks.len());
        blocks.push(DisplayReasoning::new(name, before, thought.text.as_str()));
    }
    left
}

/// Put each notice beside the row that holds the result it went out with.
fn place_notices(
    rows: &Rows<'_>,
    sources: &Sources,
    results: &[Vec<(&str, u32)>],
    beside: &mut [Option<Beside>],
) {
    // The row that each call of the source went to, and its part there.
    let mut calls: HashMap<(u64, &str), (usize, &str)> = HashMap::new();
    for (at, shares) in rows.shares.iter().enumerate() {
        for share in shares {
            for carried in &share.parts {
                if let Some(ordinal) = share.source.ordinal {
                    let part = (ordinal, carried.part.as_str());
                    calls.entry(part).or_insert((at, carried.to.as_str()));
                }
            }
        }
    }
    for (&ordinal, source) in sources {
        let Some(told) = &source.told else { continue };
        for notice in &told.facts.notices {
            let place = (|| {
                let named = match told.slots.get(notice.part as usize)? {
                    Slot::Part(part) => (ordinal, part.as_str()),
                    Slot::Result(call, id) => {
                        let own = &self::told(sources, *call)?.calls;
                        let (part, _) = own.iter().find(|(_, own)| own == id)?;
                        (*call, part.as_str())
                    }
                };
                let (row, to) = *calls.get(&named)?;
                if rows.harness == OPENCODE2 {
                    let position = positions(OPENCODE2, &rows.rows[row]).get(to).copied()?;
                    return Some((row, position));
                }
                self::told(sources, named.0)?
                    .calls
                    .iter()
                    .find(|(part, _)| part == named.1)?;
                // A model can use a call's id again later: the first result after the call is its.
                (row + 1..rows.rows.len()).find_map(|at| {
                    let found = results[at].iter().find(|(call, _)| *call == to)?;
                    Some((at, found.1))
                })
            })();
            let Some((row, position)) = place else {
                continue;
            };
            let mut notice = notice.clone();
            notice.part = position;
            let own = beside[row].get_or_insert_default();
            own.facts.notices.push(notice);
        }
    }
    for own in beside.iter_mut().flatten() {
        own.facts.notices.sort_by_key(|notice| notice.part);
    }
}

/// Mark the end of each ended run on its last row alone.
fn end_runs(sources: &Sources, beside: &mut [Option<Beside>]) {
    let told = sources.values().filter_map(|source| source.told.as_ref());
    let runs = told.filter_map(|told| told.facts.run.as_ref());
    let mut ended: HashSet<&str> = runs
        .filter(|run| run.is_final)
        .map(|run| run.run_id.as_str())
        .collect();
    for own in beside.iter_mut().rev().flatten() {
        if let Some(run) = &mut own.facts.run {
            run.is_final = ended.remove(run.run_id.as_str());
        }
    }
}

/// The blocks of `row` that a read counts, in order, each with the id its part has in
/// `session.entries` and its text. A block that is no part, such as a result that is stored apart
/// from its call, has no id.
fn blocks<'a>(harness: &str, row: &'a Value) -> Vec<(Option<String>, Option<&'a str>)> {
    let list = |value: &'a Value| value.as_array().map_or(&[][..], Vec::as_slice);
    let numbered = |blocks: &'a [Value], call: fn(&'a Value) -> Option<&'a str>| {
        let blocks = blocks.iter().enumerate();
        blocks
            .map(|(at, block)| {
                let id = call(block).map_or_else(|| at.to_string(), str::to_owned);
                (Some(id), block["text"].as_str())
            })
            .collect()
    };
    match harness {
        CLAUDE_CODE => {
            let message = &row["message"];
            let ids = crate::neutral::claude_code::part_ids(message);
            let text = |at: usize| match &message["content"] {
                Value::String(text) => Some(text.as_str()),
                content => content[at]["text"].as_str(),
            };
            let ids = ids.into_iter().enumerate();
            ids.map(|(at, id)| (id, text(at))).collect()
        }
        OPENCODE2 if row["type"] == "assistant" => numbered(list(&row["content"]), |_| None),
        OPENCODE2 => {
            let skills = list(&row["skills"]).iter().enumerate();
            let skills = skills.filter_map(|(at, skill)| {
                let text = skill["text"].as_str()?;
                Some((Some(format!("skill:{at}")), Some(text)))
            });
            let text = row["text"].as_str().filter(|text| !text.is_empty());
            let text = text.map(|text| (Some("text".to_owned()), Some(text)));
            let files = (0..list(&row["files"]).len()).map(|at| (Some(format!("file:{at}")), None));
            skills.chain(text).chain(files).collect()
        }
        ANTIGRAVITY => numbered(list(&row["parts"]), |part| {
            part["functionCall"]["id"].as_str()
        }),
        PI if row["message"]["role"] != "toolResult" => {
            numbered(list(&row["message"]["content"]), |block| {
                block["id"].as_str().filter(|_| block["type"] == "toolCall")
            })
        }
        _ => Vec::new(),
    }
}

/// Where each part of `row` stands among the blocks that a read counts, by its id in
/// `session.entries`.
pub(in crate::runner) fn positions(harness: &str, row: &Value) -> HashMap<String, u32> {
    let blocks = blocks(harness, row).into_iter().zip(0u32..);
    blocks.filter_map(|((id, _), at)| Some((id?, at))).collect()
}

fn text<'a>(harness: &str, row: &'a Value, at: u32) -> Option<&'a str> {
    blocks(harness, row).get(at as usize)?.1
}

/// The results that `row` stores apart from their calls: each call's id and the block. OpenCode
/// stores them with their calls.
fn results<'a>(harness: &str, row: &'a Value) -> Vec<(&'a str, u32)> {
    let id = |block: &'a Value| match harness {
        CLAUDE_CODE => block["tool_use_id"].as_str(),
        ANTIGRAVITY => block["functionResponse"]["id"].as_str(),
        _ => None,
    };
    if harness == PI {
        let message = &row["message"];
        let call = message["toolCallId"].as_str();
        let call = call.filter(|_| message["role"] == "toolResult");
        return call.map(|call| (call, 0)).into_iter().collect();
    }
    let blocks = row["message"]["content"]
        .as_array()
        .or(row["parts"].as_array());
    let blocks = blocks.into_iter().flatten().zip(0u32..);
    blocks
        .filter_map(|(block, at)| Some((id(block)?, at)))
        .collect()
}

#[cfg(test)]
mod tests;
