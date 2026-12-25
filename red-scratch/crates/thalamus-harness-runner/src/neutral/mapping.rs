//! Numbered entries made from host rows, shared by live compaction and import.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};

use cortexkit_role_compaction::read::Entry;
use serde_json::Value;

use super::{antigravity, claude_code, number, opencode2, pi, Known, Unreadable};
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};

#[derive(Debug)]
pub enum MapError {
    Harness,
    Unreadable(Unreadable),
}

pub type MessageRanges = Vec<(String, Option<(u64, u64)>)>;

/// Map served rows and number their entries from `checkpoint`. Entries and ranges are
/// in transcript order; an entry with no numbered parts still has a range row (`None`).
pub fn map_numbered_rows<R: Borrow<Value>>(
    harness: &str,
    rows: &[R],
    known: &Known,
    first_ordinal: u64,
    checkpoint: u64,
) -> Result<(Vec<Entry>, MessageRanges), MapError> {
    let mapping = super::session::timing::span("map");
    let mut entries = match harness {
        OPENCODE2 => opencode2::entries(rows, first_ordinal, known),
        PI => pi::entries(rows, first_ordinal, known),
        CLAUDE_CODE => claude_code::entries(rows, first_ordinal, known),
        ANTIGRAVITY => antigravity::entries(rows, first_ordinal, known),
        _ => return Err(MapError::Harness),
    }
    .map_err(MapError::Unreadable)?;
    drop(mapping);
    let _numbering = super::session::timing::span("number");
    number(checkpoint, &mut entries);
    let ranges = entries
        .iter()
        .map(|entry| (entry.mid.clone(), tagged(entry)))
        .collect();
    Ok((entries, ranges))
}

/// The lowest and highest numbers of `entry`'s parts, when any is numbered.
pub fn tagged(entry: &Entry) -> Option<(u64, u64)> {
    let mut tags = entry.parts.iter().filter_map(|part| part.tag);
    let first = tags.next()?;
    Some(tags.fold((first, first), |(low, high), tag| {
        (low.min(tag), high.max(tag))
    }))
}

/// The host-side keys used to collect live and imported mapping facts.
pub struct RowFacts<'a>(pub(crate) &'a [&'a Value]);

impl<'a> RowFacts<'a> {
    pub(crate) fn mids(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.0.iter().filter_map(|row| row["id"].as_str())
    }

    fn encrypted(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.0
            .iter()
            .filter(|row| pi::has_encrypted_reasoning_api(row))
            .filter_map(|row| row["id"].as_str())
    }

    /// Gather the mapping facts whose applicability is set by intake boundaries.
    /// Live sessions look these ids up in the store; imported ones have brand-new boundaries.
    pub(crate) fn known<E>(
        &self,
        harness: &str,
        mids: &[&str],
        sized: impl FnOnce(&[&str]) -> Result<HashSet<String>, E>,
        sealed: impl FnOnce(&[&str]) -> Result<HashSet<String>, E>,
    ) -> Result<Known, E> {
        let media_sizes = sized(mids)?;
        let mut pi_encrypted = HashSet::new();
        if harness == PI {
            let encrypted = self.encrypted().collect::<Vec<_>>();
            if !encrypted.is_empty() {
                pi_encrypted = sealed(&encrypted)?;
            }
        }
        Ok(Known {
            media_sizes,
            pi_encrypted,
            ..Known::default()
        })
    }

    /// The time when each host wrote the reply, used to identify its request's view.
    pub(crate) fn replies(&self, harness: &str) -> Vec<(String, u64)> {
        self.0
            .iter()
            .filter_map(|row| {
                let at = match harness {
                    OPENCODE2 if row["type"] == "assistant" => &row["time"]["created"],
                    PI if row["type"] == "message" && row["message"]["role"] == "assistant" => {
                        &row["message"]["timestamp"]
                    }
                    CLAUDE_CODE if row["type"] == "message" && row["role"] == "assistant" => {
                        &row["time"]["created"]
                    }
                    _ => return None,
                };
                Some((row["id"].as_str()?.to_owned(), at.as_u64()?))
            })
            .collect()
    }
}

/// Prepare the mapping facts of a freshly admitted chat. `rows` are the source snapshot
/// in host order (on Pi, just the active path). Pi rows are put in served form before
/// mapping, so the entries and tool results agree on which content the model saw.
pub fn import_known(harness: &str, rows: &mut [Value]) -> Result<Known, MapError> {
    match harness {
        OPENCODE2 => {}
        PI => apply_pi_edits(rows).map_err(MapError::Unreadable)?,
        _ => return Err(MapError::Harness),
    }
    let refs = rows.iter().collect::<Vec<_>>();
    let facts = RowFacts(&refs);
    // At first intake the runner starts recording media sizes and encrypted Pi reasoning
    // from the first entry. There are no runner sends, requests or recorded views yet.
    let all = |ids: &[&str]| Ok::<_, MapError>(ids.iter().map(|&id| id.to_owned()).collect());
    let mut known = facts.known(harness, &facts.mids().collect::<Vec<_>>(), all, all)?;
    if harness == OPENCODE2 {
        for (index, row) in rows.iter().enumerate() {
            if !opencode2::omitted::settled_cut(row, index + 1 < rows.len()) {
                continue;
            }
            if let Some(mid) = row["id"].as_str() {
                let omitted: HashSet<_> = opencode2::omitted::replay_omissions(row)
                    .into_iter()
                    .enumerate()
                    .filter(|(_, omit)| *omit)
                    .map(|(index, _)| index.to_string())
                    .collect();
                if !omitted.is_empty() {
                    known.omitted.insert(mid.to_owned(), omitted);
                }
            }
        }
    }
    Ok(known)
}

fn apply_pi_edits(rows: &mut [Value]) -> Result<(), Unreadable> {
    use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
    let edits: HashMap<_, _> = rows
        .iter()
        .filter(|row| row["type"] == "context_edit")
        .filter_map(|row| {
            Some((
                row["targetId"].as_str()?.to_owned(),
                row["replacement"].clone(),
            ))
        })
        .collect();
    for row in rows {
        crate::runner::store::entry_codec::pi_delivery::unmark_entry(row);
        let Some(mid) = row["id"].as_str() else {
            continue;
        };
        let Some(replacement) = edits.get(mid) else {
            continue;
        };
        let edit = if replacement.is_null() {
            PiEdit::Removed
        } else {
            PiEdit::Replaced(replacement)
        };
        *row = pi_served_body(row, edit).map_err(|_| Unreadable {
            message: mid.to_owned(),
            reason: "invalid Pi context edit",
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
