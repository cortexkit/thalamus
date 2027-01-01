//! Carry what the runner's cut left out of a tool result (llm-runner §11.3.1) across an
//! OpenCode 2 ↔ Claude Code move.
//!
//! A source result's counts are read where the source's own intake keeps them: an
//! OpenCode 2 result under its call's durable key, a Claude Code result under the stored
//! message and display part its intake bound. The move's mappers then name the one
//! destination result each counted source result became, and the private move spool
//! keeps that association apart from the native transcript. Publication writes the
//! destination's rows in the shape the destination's own display reads: an OpenCode 2
//! result by its call key alone, a Claude Code result by its call key plus the message
//! and part that hold it. Nothing is guessed: a result whose destination can't be named
//! exactly refuses the move, and a result with no recorded counts gets no row.

use super::super::{call_identity, store};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use serde_json::Value;
use std::collections::BTreeMap;

/// The counts recorded for the results one source message holds, by where the source's
/// adapter finds each result in that message: an OpenCode 2 tool item's part, or a
/// Claude Code result block's display part key.
pub type SourceCuts = BTreeMap<String, Bound>;

/// One source result's recorded counts, and the durable key of the call they belong to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    pub call_key: String,
    pub cut: ResultCut,
}

/// A counted result the forward mapper wrote into a Claude Code tool-results entry: the
/// model's call id and the position of its `tool_result` block in that entry's content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappedCut {
    pub call_id: String,
    pub block: usize,
    pub cut: ResultCut,
}

/// Rows erased per write when a move's destination-only rows are removed.
const ERASE_PAGE: i64 = 128;

/// One destination result a move carries counts to, as the spool keeps it and the
/// destination stores it: `(call key, message, part, lines omitted, bytes omitted)`.
/// Message and part are present only for a destination whose display finds a result by
/// where it is stored (Claude Code).
pub type CarriedCut = (String, Option<String>, Option<String>, u64, u64);

/// Whether an OpenCode 2 tool item holds a finished result the forward mapper carries.
fn finished(item: &Value) -> bool {
    matches!(
        item["state"]["status"].as_str(),
        Some("completed" | "error")
    )
}

/// Whether OpenCode 2 message `message` holds a finished tool result, so that reading its
/// calls' counts can find any.
pub(super) fn has_finished_tools(message: &Value) -> bool {
    message["content"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["type"] == "tool" && finished(item))
    })
}

/// The counts recorded for the finished results OpenCode 2 message `message` holds in its
/// tool items, by part. As in other reads, the first key tried is the one the call's original
/// runner gave it. A result the provider ran itself has no runner count.
pub(super) fn opencode_cuts(
    tx: &store::Tx<'_>,
    keys: &call_identity::CallKeys,
    message: &Value,
) -> rusqlite::Result<Result<SourceCuts, String>> {
    let items: Vec<_> = message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, item)| item["type"] == "tool")
        .collect();
    let keyed = keys.of_message(&call_identity::index_of(tx), message)?;
    if keyed.len() != items.len() {
        return Ok(Err(
            "the source's tool items changed while reading their keys".into(),
        ));
    }
    let mut found = SourceCuts::new();
    let uses = key_uses(keyed.iter().filter_map(|(_, key)| key.as_ref()))?;
    for ((position, item), (_, keyed)) in items.into_iter().zip(&keyed) {
        let Some(keyed) = keyed.as_ref() else {
            continue;
        };
        if item["executed"] == true || !finished(item) {
            continue;
        }
        let mut key = None;
        let cut = keyed.recorded(|candidate| {
            // A count under a shared key doesn't say which result was cut. Leave out
            // that count rather than guess; both stored results still move.
            if uses[candidate] != 1 {
                return Ok(None);
            }
            Ok(tx
                .result_cut(candidate)?
                .inspect(|_| key = Some(candidate.to_owned())))
        })?;
        if let (Some(cut), Some(call_key)) = (cut, key) {
            found.insert(position.to_string(), Bound { call_key, cut });
        }
    }
    Ok(Ok(found))
}

/// How many calls in one reply could find a count under each key they try.
pub(in crate::runner) fn key_uses<'a>(
    keys: impl Iterator<Item = &'a call_identity::Keyed>,
) -> rusqlite::Result<BTreeMap<String, usize>> {
    let mut uses = BTreeMap::new();
    for keys in keys {
        let mut tried = std::collections::BTreeSet::new();
        keys.recorded::<()>(|key| {
            if tried.insert(key.to_owned()) {
                *uses.entry(key.to_owned()).or_default() += 1;
            }
            Ok(None)
        })?;
    }
    Ok(uses)
}

/// The counts a Claude Code source's intake bound to stored message `mid`'s result parts,
/// by display part key, with the call key each was bound under. One indexed lookup. `Err`
/// names a part bound to two calls: which call's counts it shows can't be told.
pub(super) fn claude_cuts(
    tx: &store::Tx<'_>,
    mid: &str,
) -> rusqlite::Result<Result<SourceCuts, String>> {
    let mut query = tx.tx.prepare_cached(
        "SELECT result_part,call_key,lines_omitted,bytes_omitted FROM harness_runner_tool_result
         INDEXED BY harness_runner_tool_result_by_part
         WHERE session_ref=?1 AND result_mid=?2 AND lines_omitted IS NOT NULL",
    )?;
    let count = |row: &rusqlite::Row<'_>, at: usize| -> rusqlite::Result<usize> {
        usize::try_from(row.get::<_, i64>(at)?)
            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(at, i64::MIN))
    };
    let rows = query.query_map(rusqlite::params![tx.session_ref, mid], |row| {
        Ok((
            row.get::<_, String>(0)?,
            Bound {
                call_key: row.get(1)?,
                cut: ResultCut::new(count(row, 2)?, count(row, 3)?),
            },
        ))
    })?;
    let mut found = SourceCuts::new();
    for row in rows {
        let (part, bound) = row?;
        if found.insert(part.clone(), bound).is_some() {
            return Ok(Err(format!(
                "the source's result part {part} of {mid} is bound to two calls' cut counts"
            )));
        }
    }
    Ok(Ok(found))
}

/// Write one page of a move's counted results into the destination's result table, in
/// the shape its display reads. Writing the same page again changes nothing, so a
/// retried publication can repeat it. A row the destination's own runner keeps for a
/// dispatched call is never overwritten.
pub(super) fn publish_page(tx: &store::Tx<'_>, page: &[CarriedCut]) -> rusqlite::Result<()> {
    let mut insert = tx.tx.prepare_cached(
        "INSERT INTO harness_runner_tool_result
           (session_ref,call_key,lines_omitted,bytes_omitted,result_mid,result_part)
         VALUES (?1,?2,?3,?4,?5,?6)
         ON CONFLICT(session_ref,call_key) DO UPDATE SET
           lines_omitted=excluded.lines_omitted, bytes_omitted=excluded.bytes_omitted,
           result_mid=excluded.result_mid, result_part=excluded.result_part
         WHERE harness_runner_tool_result.result_format IS NULL",
    )?;
    for (key, mid, part, lines, bytes) in page {
        insert.execute(rusqlite::params![
            tx.session_ref,
            key,
            crate::sqlite_integer::sql_i64(*lines)?,
            crate::sqlite_integer::sql_i64(*bytes)?,
            mid,
            part
        ])?;
    }
    Ok(())
}

/// Erase up to one page of the counts a move published into its still-unused destination:
/// rows with neither a dispatch proof nor a call record of the destination's own. Returns
/// how many went, so a caller repeats until none is left.
pub(super) fn erase_page(tx: &store::Tx<'_>) -> rusqlite::Result<usize> {
    tx.tx.execute(
        "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key IN
           (SELECT r.call_key FROM harness_runner_tool_result AS r
             WHERE r.session_ref=?1 AND r.result_format IS NULL AND r.lines_omitted IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM harness_runner_tool_call AS c
                               WHERE c.session_ref=r.session_ref AND c.call_key=r.call_key)
             LIMIT ?2)",
        rusqlite::params![tx.session_ref, ERASE_PAGE],
    )
}
