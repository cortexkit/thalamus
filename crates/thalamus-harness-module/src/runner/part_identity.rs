//! Retained part identities are transferred with a replacement session record,
//! never inferred later from the new positional addresses alone.
use rusqlite::Connection;
use serde_json::Value;
use thalamus_runner_core::compaction::store::{transfer_part_state, RetainedPart};

fn window<'a>(rows: impl Iterator<Item = &'a str>) -> rusqlite::Result<Vec<Value>> {
    rows.map(|raw| {
        serde_json::from_str(raw).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
    })
    .collect()
}

pub(super) fn replace(
    conn: &Connection,
    session: &str,
    snapshot: &super::store::transcript::FullSnapshot,
    new_lineage: &str,
) -> rusqlite::Result<()> {
    let installed: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='runner_compaction_part_map')",
        [],
        |r| r.get(0),
    )?;
    if !installed {
        return Ok(());
    }
    // Compare bodies from snapshot.entries and snapshot.history, including when a
    // revert restores earlier content; do not use runner_compaction_part_map. An entry
    // with no body is one the harness no longer holds the same way, so nothing of it is
    // retained.
    let before = window(
        snapshot
            .entries
            .iter()
            .filter(|entry| !entry.raw.is_empty())
            .map(|entry| entry.raw.as_str()),
    )?;
    let after = window(snapshot.history.iter().map(String::as_str))?;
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
            // Strips are keyed by part index. Transfer them between old and new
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
    // Tag numbers need nothing carried: the new lineage computes its own.
    transfer_part_state(conn, session, &snapshot.lineage, new_lineage, &retained)?;
    Ok(())
}
