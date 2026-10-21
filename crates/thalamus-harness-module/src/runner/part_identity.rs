//! Retained part identities are transferred with a replacement session record,
//! never inferred later from the new positional addresses alone.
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
    let before_by_mid: std::collections::BTreeMap<_, _> = before
        .iter()
        .filter_map(|message| Some((message["info"]["id"].as_str()?, message)))
        .collect();
    let mut retained = Vec::new();
    for message in &after {
        let Some(previous) = message["info"]["id"]
            .as_str()
            .and_then(|id| before_by_mid.get(id).copied())
            .filter(|p| {
                p["info"]["role"] == message["info"]["role"]
                    && p["info"]["providerID"] == message["info"]["providerID"]
                    && p["info"]["modelID"] == message["info"]["modelID"]
            })
        else {
            continue;
        };
        let (Some(old_parts), Some(new_parts)) =
            (previous["parts"].as_array(), message["parts"].as_array())
        else {
            continue;
        };
        if previous != message
            && old_parts
                .iter()
                .chain(new_parts)
                .any(|part| part["id"].as_str().is_none_or(str::is_empty))
        {
            return Err(rusqlite::Error::InvalidQuery);
        }
        for (next, part) in new_parts.iter().enumerate() {
            // The ledger stores part indexes. Transfer state between old and new
            // positions only for a unique native ID and identical full part content.
            // An entirely unchanged legacy message can keep its original positions.
            let original = if let Some(id) = part["id"].as_str().filter(|id| !id.is_empty()) {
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
