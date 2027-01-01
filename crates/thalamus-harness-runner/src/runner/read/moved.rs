//! Read rows of messages that a change of harness brought into this session. What the runner
//! kept beside such a message ([`MovedMessage`]) is the answer, never what this harness's file
//! or this session's records say about it.

use super::{store::moved_messages::Beside, DisplayToolTime, Entry, ReadOptions};
use crate::runner::cut_steps::INCOMPLETE;
use crate::runner::steer_rows::edge_marks;

/// Put `beside` on `entry`, as far as the read asks for it. `lists` says whether this runner
/// serves the frames of a message as a list.
pub(super) fn answer(entry: &mut Entry<'_>, beside: &Beside, options: ReadOptions, lists: bool) {
    let facts = beside.facts.clone();
    entry.delivered_as = facts.delivered_as;
    entry.tool_calls = facts.tool_calls;
    entry.run = facts.run;
    entry.changed_by.clone_from(&beside.changed_by);
    if options.rich_ui {
        entry.rich_ui = facts.rich_ui;
    }
    if options.reply_method || options.display_rows {
        entry.reply_method = facts.reply_method;
    }
    if facts.host_frames.is_some() {
        // The words inside the frame are a person's, also in a message that the harness itself
        // counts as another's.
        entry.role = "user";
    }
    if options.turn_end_word {
        if entry.role != "assistant" {
            entry.turn_end_word = None;
        } else if let Some(word) = &beside.turn_end_word {
            entry.turn_end_word = Some(word.clone());
        }
    }
    if options.display_facts || options.senders {
        entry.sender = facts.sender;
        entry.send_id = facts.send_id;
    }
    if options.display_facts || options.senders || options.marks {
        entry.speaks_for = facts.speaks_for;
        entry.notice = facts.notice;
        entry.keep = facts.keep;
    }
    if options.display_facts || options.display_rows {
        entry.runner_entry = facts.runner_entry;
    }
    if !options.display_facts {
        return;
    }
    entry.client_message_id = facts.client_message_id;
    entry.notices = facts.notices;
    entry.tool_times = tool_times(beside, facts.tool_times);
    entry.host_parts = facts.host_parts;
    entry.model_fallback = facts.model_fallback;
    entry.reply_model = facts.reply_model;
    entry.part_orders = facts.part_orders;
    entry.completed_at = facts.completed_at;
    entry.created_at = facts.created_at;
    entry.attribution = facts.attribution;
    entry.reasoning_summaries = facts.reasoning_summaries;
    entry.file_names = facts.file_names;
    let mut frames = facts.host_frames.unwrap_or_default();
    if frames.is_empty() {
        return;
    }
    let mut edges: Vec<_> = frames.iter().flat_map(edge_marks).collect();
    edges.append(&mut entry.host_parts);
    entry.host_parts = edges;
    if lists {
        entry.host_frames = frames;
    } else {
        entry.host_frame = Some(frames.remove(0));
    }
}

/// A read and an export use the same call facts, including the incomplete-arguments reason.
pub(super) fn tool_times(
    beside: &Beside,
    times: Vec<cortexkit_role_llm_runner::read::ToolTime>,
) -> Vec<DisplayToolTime> {
    times
        .into_iter()
        .map(|time| DisplayToolTime {
            reason: beside
                .incomplete_calls
                .contains(&time.tool_call_id)
                .then(|| INCOMPLETE.to_owned()),
            time,
        })
        .collect()
}
