//! `session.entries` (contract W5.4) over a session's numbered entries: the page a
//! compaction provider reads, in full or compact form, with where the transcript and
//! the applied view stand.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.

use std::collections::BTreeSet;

use cortexkit_role_compaction::read::{Cursor, Detail, Entry, Head, ReadPage, ReadRequest, Select};
use cortexkit_role_compaction::view::AppliedView;

use super::counts::{carries_counts, Counting};

/// The most entries one page read `after` an ordinal holds, whatever the read asks for.
/// Setup states it to the provider with [`PAGE_MAX_BYTES`] ([`page_limits`]).
pub const PAGE_MAX_ENTRIES: u64 = 512;

/// The most bytes of entries one page read `after` an ordinal holds, whatever the read
/// asks for; a single larger entry still goes alone. It leaves room for the rest of the
/// reply inside one daemon frame.
pub const PAGE_MAX_BYTES: u64 = 1 << 20;

/// The page ceilings every Setup states (`limits.page`, contract W5.1). The runner owns
/// them: they bound what one read costs it, however long the session's history is.
pub fn page_limits() -> cortexkit_role_compaction::setup::Limits {
    use cortexkit_role_compaction::setup::{Limits, PageLimits};
    Limits::new().with_page(
        PageLimits::new()
            .with_max_entries(PAGE_MAX_ENTRIES)
            .with_max_bytes(PAGE_MAX_BYTES),
    )
}

/// `request` with the page ceilings applied (contract W5.4, "Page ceiling"): a read
/// `after` an ordinal gets at most [`PAGE_MAX_ENTRIES`] entries and [`PAGE_MAX_BYTES`]
/// bytes, and a smaller count or size it asks for itself stays. The provider continues
/// from the page's `next_after`. A read of named messages or tags is returned unchanged:
/// its caller chose what it holds.
pub fn within_page_limits(mut request: ReadRequest) -> ReadRequest {
    if let Select::After { limit, .. } = &mut request.select {
        *limit = Some(limit.map_or(PAGE_MAX_ENTRIES, |asked| asked.min(PAGE_MAX_ENTRIES)));
        request.max_bytes = Some(
            request
                .max_bytes
                .map_or(PAGE_MAX_BYTES, |asked| asked.min(PAGE_MAX_BYTES)),
        );
    }
    request
}

pub(super) fn form(
    entry: &Entry,
    detail: &Detail,
    counting: Option<&Counting<'_>>,
    speaks_for: bool,
) -> Entry {
    let mut formed = match detail {
        Detail::Full => entry.clone(),
        Detail::Compact => super::compact(entry),
    };
    super::speaks_for_as_declared(&mut formed, speaks_for);
    if let Some(counting) = counting {
        counting.add(entry, &mut formed);
    }
    formed
}

/// Answer `request` from `entries`, the session's entries on the active path in
/// transcript order, numbered. `applied_view` is the view the runner renders with now.
/// With `counting`, the page's entries get their token counts, and a page carrying any
/// names their family. `speaks_for` is whether the provider declared entry attribution
/// at its last Setup: without it the page's entries leave out whose words they carry
/// ([`super::speaks_for_as_declared`]), before their sizes are weighed.
///
/// `max_bytes` bounds a page read `after` an ordinal: entries are added while the page
/// stays within it, and `next_after` says where to continue. The page always holds at
/// least one entry when one matches, however large. A read of named messages or tags
/// returns every match, since the caller chose them.
///
/// This function applies only the bounds `request` carries. The callers that answer a
/// provider pass the request through [`within_page_limits`] first.
pub fn read(
    entries: &[Entry],
    applied_view: Option<AppliedView>,
    request: &ReadRequest,
    counting: Option<&Counting<'_>>,
    speaks_for: bool,
) -> ReadPage {
    let form = |entry: &Entry| form(entry, &request.detail, counting, speaks_for);
    let mut head = Head::new();
    if let Some(entry) = entries.last() {
        head = head.with_newest(Cursor::new(
            entry.ordinal,
            entry.mid.clone(),
            entry.digest.clone(),
        ));
    }
    if let Some(view) = applied_view {
        head = head.with_applied_view(view);
    }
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
        // `serve` refuses a selector this runner doesn't know before reading.
        _ => (Vec::new(), None),
    };
    // A reader drops counts that come without their family.
    let family = counting
        .filter(|_| page.iter().any(carries_counts))
        .map(Counting::family);
    let mut page = ReadPage::new(page, head);
    if let Some(family) = family {
        page = page
            .with_token_family(family.label.clone())
            .with_token_family_exact(family.exact);
    }
    match next_after {
        Some(after) => page.with_next_after(after),
        None => page,
    }
}

#[cfg(test)]
mod tests;
