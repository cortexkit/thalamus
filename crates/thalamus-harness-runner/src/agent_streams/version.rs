//! The version of the OpenCode server that wrote a stream, for a restore that must not give a
//! newer server's messages to an older one.
//!
//! A stream's header names the server that began it. When another version writes on, the
//! producer notes it in the stream ([`note`]) and remembers the note beside the cursor.
//! The note is a `record_remove` frame that removes nothing: readers from before the notes
//! read only its `ids` and pass over it.

use super::cursor::Cursor;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use serde_json::json;
use std::cmp::Ordering;

/// A version that nothing states.
pub(super) const UNKNOWN: &str = "unknown";

pub(super) fn note(version: &str) -> Vec<u8> {
    json!({"ids": [], "host_version": version})
        .to_string()
        .into_bytes()
}

/// The version that a `record_remove` payload notes.
pub(super) fn noted(payload: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Note {
        host_version: Option<String>,
    }
    serde_json::from_slice::<Note>(payload).ok()?.host_version
}

fn compare(left: &str, right: &str) -> Option<Ordering> {
    let numbers = |version: &str| -> Option<Vec<u64>> {
        let release = version.split(['-', '+']).next()?;
        release.split('.').map(|part| part.parse().ok()).collect()
    };
    if left == right {
        return Some(Ordering::Equal);
    }
    let (mut left, mut right) = (numbers(left)?, numbers(right)?);
    let len = left.len().max(right.len());
    left.resize(len, 0);
    right.resize(len, 0);
    Some(left.cmp(&right))
}

/// The newer of the version found so far and `next`.
pub(super) fn newest(found: Option<String>, next: String) -> String {
    match found {
        Some(found) if compare(&found, &next) == Some(Ordering::Greater) => found,
        _ => next,
    }
}

/// Whether a server of version `running` may take in what a server of version `wrote` wrote.
pub(super) fn admits(running: &str, wrote: &str) -> bool {
    wrote == UNKNOWN || compare(wrote, running).is_some_and(|order| order != Ordering::Greater)
}

/// Whether the stream that `cursor` stands at the end of must say that `running` writes it
/// now. `since_snapshot` bytes ago the newest snapshot began, and what stood before it is
/// trimmed.
pub(super) fn needs_note(
    store: &SqliteStore,
    cursor: &Cursor,
    since_snapshot: u64,
    running: &str,
) -> Result<bool, crate::Error> {
    let last: Option<(i64, String)> = store.with_read(|conn| {
        conn.query_row(
            "SELECT stream_end, version FROM harness_runner_stream_version WHERE session_ref=?1",
            [&cursor.session_ref],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
    })?;
    Ok(match last {
        Some((end, version)) => {
            let end = u64::try_from(end).unwrap_or(0);
            let held = end <= cursor.end && end > cursor.end.saturating_sub(since_snapshot);
            !held || version != running
        }
        None => cursor.host_version != running,
    })
}

/// Remember that the stream up to `end` says that `version` writes it.
pub(super) fn remember(
    store: &SqliteStore,
    session: &str,
    end: u64,
    version: &str,
) -> Result<(), crate::Error> {
    store.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_stream_version(session_ref, stream_end, version)
             VALUES (?1, ?2, ?3) ON CONFLICT(session_ref) DO UPDATE SET
             stream_end=excluded.stream_end, version=excluded.version",
            params![session, end as i64, version],
        )
    })?;
    Ok(())
}

#[cfg(test)]
#[test]
fn a_stream_goes_only_to_a_server_that_is_not_older() {
    for (running, wrote, admitted) in [
        ("2.6.4", "2.6.4", true),
        ("2.6.4", "2.6.1", true),
        ("2.10.0", "2.9.9", true),
        ("2.6.4", "2.6.7", false),
        ("2.6", "2.6.1", false),
        ("2.6.4", "local", false),
        ("local", "local", true),
        ("2.6.4", UNKNOWN, true),
    ] {
        assert_eq!(admits(running, wrote), admitted, "{running} {wrote}");
    }
    assert_eq!(newest(Some("2.6.7".into()), "2.6.4".into()), "2.6.7");
    assert_eq!(newest(Some("2.6.1".into()), "2.6.4".into()), "2.6.4");
}
