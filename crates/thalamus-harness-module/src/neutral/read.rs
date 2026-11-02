//! `session.entries` (contract W5.4) over a session's numbered entries: the page a
//! compaction provider reads, in full or compact form, with where the transcript and
//! the applied view stand.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.

use std::collections::BTreeSet;

use ck_contract_draft::part::Part;
use ck_contract_draft::read::{Cursor, Detail, Entry, Head, ReadPage, ReadRequest, Select};
use ck_contract_draft::view::AppliedView;

/// Answer `request` from `entries`, the session's entries on the active path in
/// transcript order, numbered. `applied_view` is the view the runner renders with now.
///
/// `max_bytes` bounds a page read `after` an ordinal: entries are added while the page
/// stays within it, and `next_after` says where to continue. The page always holds at
/// least one entry when one matches, however large. A read of named messages or tags
/// returns every match, since the caller chose them.
pub fn read(
    entries: &[Entry],
    applied_view: Option<AppliedView>,
    request: &ReadRequest,
) -> ReadPage {
    let form = |entry: &Entry| match request.detail {
        Detail::Full => entry.clone(),
        Detail::Compact => Entry {
            parts: entry.parts.iter().map(Part::compact).collect(),
            ..entry.clone()
        },
    };
    let head = Head {
        newest: entries.last().map(|entry| Cursor {
            ordinal: entry.ordinal,
            mid: entry.mid.clone(),
            digest: entry.digest.clone(),
        }),
        applied_view,
    };
    let (page, next_after) = match &request.select {
        Select::After {
            after_ordinal,
            limit,
        } => {
            let start = entries
                .partition_point(|entry| after_ordinal.is_some_and(|after| entry.ordinal <= after));
            let mut page: Vec<Entry> = Vec::new();
            let mut bytes = 0u64;
            let mut next_after = None;
            for entry in &entries[start..] {
                let full = limit.is_some_and(|limit| page.len() as u64 >= limit);
                let formed = form(entry);
                let size = serde_json::to_vec(&formed).map_or(0, |bytes| bytes.len() as u64);
                let over = request
                    .max_bytes
                    .is_some_and(|max| !page.is_empty() && bytes + size > max);
                if full || over {
                    next_after = page.last().map(|entry| entry.ordinal);
                    break;
                }
                bytes += size;
                page.push(formed);
            }
            (page, next_after)
        }
        Select::Mids { mids } => {
            let wanted: BTreeSet<&str> = mids.iter().map(String::as_str).collect();
            let page = entries
                .iter()
                .filter(|entry| wanted.contains(entry.mid.as_str()))
                .map(form)
                .collect();
            (page, None)
        }
        Select::Tags { tags } => {
            let wanted: BTreeSet<u64> = tags.iter().copied().collect();
            let page = entries
                .iter()
                .filter(|entry| {
                    entry
                        .parts
                        .iter()
                        .any(|part| part.tag.is_some_and(|tag| wanted.contains(&tag)))
                })
                .map(form)
                .collect();
            (page, None)
        }
    };
    ReadPage {
        entries: page,
        next_after,
        head,
    }
}

#[cfg(test)]
mod tests;
