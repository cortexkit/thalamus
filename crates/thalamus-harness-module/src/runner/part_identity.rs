//! Retained part identities are transferred with a replacement session record,
//! never inferred later from the new positional addresses alone.
use crate::bridge::shim::Edit;
use rusqlite::Connection;
use serde_json::Value;
use thalamus_runner_core::compaction::store::{transfer_part_state, RetainedPart};

fn history(record: &Value) -> rusqlite::Result<Vec<Value>> {
    record["history"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|raw| {
            serde_json::from_str(raw.as_str().ok_or(rusqlite::Error::InvalidQuery)?)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
        })
        .collect()
}

fn crash_edits(record: &Value) -> rusqlite::Result<Vec<Edit>> {
    match &record["crash_edits"] {
        Value::Null => Ok(Vec::new()),
        edits => serde_json::from_value(edits.clone())
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e))),
    }
}

pub(super) fn replace(
    conn: &Connection,
    session: &str,
    old: &Value,
    new: &Value,
) -> rusqlite::Result<()> {
    let installed: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='runner_compaction_part_map')",
        [],
        |r| r.get(0),
    )?;
    if !installed {
        return Ok(());
    }
    let before = history(old)?;
    let after = history(new)?;
    // A record whose crash edits don't decode is refused rather than read as having
    // none: an empty list would quietly fall back to matching parts by position.
    let old_edits = crash_edits(old)?;
    let new_edits = crash_edits(new)?;
    let mut retained = Vec::new();
    for message in &after {
        let Some(previous) = before.iter().find(|p| {
            p["info"]["id"] == message["info"]["id"]
                && p["info"]["role"] == message["info"]["role"]
                && p["info"]["providerID"] == message["info"]["providerID"]
                && p["info"]["modelID"] == message["info"]["modelID"]
        }) else {
            continue;
        };
        let (Some(old_parts), Some(new_parts)) =
            (previous["parts"].as_array(), message["parts"].as_array())
        else {
            continue;
        };
        let removed: Vec<_> = new_edits
            .iter()
            .filter(|edit| !old_edits.contains(edit))
            .filter_map(|edit| match edit {
                Edit::RemovePart { mid, part } if *mid == message["info"]["id"] => {
                    Some(*part as usize)
                }
                _ => None,
            })
            .collect();
        let cut_parts: Vec<_> = old_parts
            .iter()
            .enumerate()
            .filter(|(at, _)| !removed.contains(at))
            .collect();
        let exact_cut =
            !removed.is_empty() && cut_parts.iter().map(|(_, part)| *part).eq(new_parts);
        for (next, part) in new_parts.iter().enumerate() {
            // When removing the recorded crash-edit positions leaves exactly the new
            // parts, their original positions are known even without native IDs.
            // Other replacements require a unique native ID, or an unchanged no-ID
            // part at the same position. Complete JSON equality includes provider
            // metadata, not merely the visible text.
            let original = if exact_cut {
                Some(cut_parts[next])
            } else if let Some(id) = part["id"].as_str().filter(|id| !id.is_empty()) {
                let candidates: Vec<_> = old_parts
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p["id"] == id)
                    .collect();
                (candidates.len() == 1 && new_parts.iter().filter(|p| p["id"] == id).count() == 1)
                    .then(|| candidates[0])
            } else {
                old_parts.get(next).map(|p| (next, p))
            };
            if let Some((prior, original)) = original {
                if original == part {
                    retained.push(RetainedPart {
                        mid: message["info"]["id"]
                            .as_str()
                            .ok_or(rusqlite::Error::InvalidQuery)?
                            .to_owned(),
                        old_part: prior.to_string(),
                        new_part: next.to_string(),
                    });
                }
            }
        }
    }
    let keep = before
        .iter()
        .zip(&after)
        .take_while(|(a, b)| a == b)
        .filter_map(|(a, _)| a["info"]["id"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    let old_lineage = old["lineage"]
        .as_str()
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let new_lineage = new["lineage"]
        .as_str()
        .ok_or(rusqlite::Error::InvalidQuery)?;
    transfer_part_state(conn, session, old_lineage, new_lineage, &retained)?;
    thalamus_runner_core::TagLedger::reset_lineage_in(
        conn,
        session,
        old_lineage,
        new_lineage,
        &keep,
    )?;
    Ok(())
}
