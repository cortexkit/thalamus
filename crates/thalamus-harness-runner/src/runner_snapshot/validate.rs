use super::*;
use crate::runner::store::Tx;
use std::collections::{HashMap, HashSet};

pub(super) fn idle(tx: &Transaction<'_>, reference: &str, record: &Value) -> Result<(), Error> {
    if !record["expired_at"].is_null() || !record["ended_reason"].is_null() {
        return Err(refuse("session_ended", reference));
    }
    if record["parked_recovery"] == true || record["restore_recovery"] == true {
        return Err(refuse("restore_repair_pending", reference));
    }
    let runner = Tx::detached(tx, reference);
    if !runner.runs_settled()? {
        return Err(refuse("run_active", reference));
    }
    if runner.has_unsettled_sends()? {
        return Err(refuse("send_queued", reference));
    }
    if runner.sources_in_flight()? || !runner.pending_call_mids()?.is_empty() {
        return Err(refuse("call_pending", reference));
    }
    if runner.owes_output_refs()? {
        return Err(refuse("output_refs_pending", reference));
    }
    for (code, sql) in [
        ("session_ended", "SELECT 1 FROM runner_retention WHERE session=?1 AND retired<>0"),
        ("call_pending", "SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND state IN ('dispatched','held')"),
        ("call_pending", "SELECT 1 FROM harness_runner_yielded_call WHERE session_ref=?1 AND noticed_at IS NULL"),
        // The empty invocation id stores the command policy, not an invocation.
        ("command_pending", "SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL"),
        ("transition_pending", "SELECT 1 FROM harness_runner_transition WHERE session_ref=?1 AND completed=0"),
    ] {
        if tx.query_row(sql, [reference], |_| Ok(())).optional()?.is_some() {
            return Err(refuse(code, reference));
        }
    }
    Ok(())
}

pub(super) fn dangling(table: &str, key: impl std::fmt::Debug) -> Error {
    refuse(
        "dangling_runner_state_reference",
        format!("{table} names missing {key:?}"),
    )
}

pub(super) fn document(tx: &Connection, snapshot: &Snapshot) -> Result<(), Error> {
    let record = Value::Object(snapshot.session.clone());
    session::check_members(&record)?;
    session::check_identity(&snapshot.session_ref, &snapshot.session)?;
    if session::portable(&record) != snapshot.session {
        return Err(invalid("snapshot session contains a receiver-local field"));
    }
    for (table, data) in &snapshot.tables {
        if !matches!(
            snapshot_treatment(table),
            Some(
                SnapshotTreatment::Keep
                    | SnapshotTreatment::Entry
                    | SnapshotTreatment::OutputContent
            )
        ) {
            return Err(invalid(format!("{table} does not travel")));
        }
        rows::check(tx, table, data)?;
    }
    if snapshot.version != expected_version(snapshot)? {
        return Err(invalid(
            "runner state version does not match its sealed parts, translated seed or landed rides",
        ));
    }
    if let Some(history) = &snapshot.sealed_history {
        cortexkit_role_llm_runner::sealed::check_parts(&history.earlier)
            .map_err(|error| invalid(format!("sealed_history.earlier: {error}")))?;
    }
    references(snapshot)?;
    output_refs(snapshot)?;
    display::validate(snapshot)
        .map_err(|error| named_json_error(error, "harness_runner_imported_display.facts"))?;
    Ok(())
}

pub(super) fn expected_version(snapshot: &Snapshot) -> Result<u64, Error> {
    let version = version_without_parts(snapshot)?;
    Ok(match snapshot.sealed_history {
        Some(_) => SEALED_HISTORY_VERSION,
        None => version,
    })
}

fn version_without_parts(snapshot: &Snapshot) -> Result<u64, Error> {
    let version = if snapshot.landed_rides.is_empty() {
        VERSION
    } else {
        LANDED_RIDES_VERSION
    };
    let Some(table) = snapshot.tables.get("runner_compaction_session") else {
        return Ok(version);
    };
    let column = table.column("views")?;
    for row in &table.rows {
        let Some(raw) = row.get(column).and_then(rows::Cell::text) else {
            continue;
        };
        let views: crate::neutral::views::Views = serde_json::from_str(raw)?;
        // When the messages came in use, the marker can stand after the newest message, or
        // nowhere, and the session has no numbering of a moved history. Without a border there
        // is then no message to name as the cut.
        let in_use = views.moved_in_use();
        let whole = in_use && views.border.is_none();
        let first = views.first_ordinal();
        if let Some(seed) = views.translated_seed {
            if (seed.cut.is_empty() && !whole)
                || seed.tail_mid.is_empty()
                || (!in_use && seed.tail_mid == seed.cut)
                || seed.tail_ordinal < first + u64::from(!in_use)
                || seed.tail_ordinal >= i64::MAX as u64
                || (!in_use
                    && views
                        .moved
                        .as_ref()
                        .is_none_or(|moved| moved.checkpoint < seed.tag_floor))
                || seed
                    .numbers
                    .is_some_and(|(low, high)| low == 0 || high < low)
            {
                return Err(invalid(
                    "translated runner state has an invalid cut, tail or numbering seed",
                ));
            }
            return Ok(if version == LANDED_RIDES_VERSION {
                version
            } else {
                TRANSLATED_SEED_VERSION
            });
        }
    }
    Ok(version)
}

fn named_json_error(error: Error, field: &str) -> Error {
    match error {
        Error::Json(_) => invalid(format!("{field} has an invalid JSON value")),
        error => error,
    }
}

fn output_refs(snapshot: &Snapshot) -> Result<(), Error> {
    let mut needed = HashMap::new();
    if let Some(sets) = snapshot.tables.get("harness_runner_output_ref_set") {
        let records = sets.column("records")?;
        for row in &sets.rows {
            let records: Vec<Value> =
                serde_json::from_str(row[records].text().unwrap_or_default())?;
            for record in records {
                if matches!(record["state"].as_str(), Some("resolved" | "held")) {
                    let digest = record["sha256"]
                        .as_str()
                        .ok_or_else(|| invalid("readable output reference has no digest"))?;
                    let bytes = record["bytes"]
                        .as_u64()
                        .ok_or_else(|| invalid("readable output reference has no size"))?;
                    if needed
                        .insert(digest.to_owned(), bytes)
                        .is_some_and(|prior| prior != bytes)
                    {
                        return Err(invalid("one output reference digest names different sizes"));
                    }
                }
            }
        }
    }
    if let Some(contents) = snapshot.tables.get("harness_runner_output_ref_content") {
        let digest = contents.column("sha256")?;
        let content = contents.column("content")?;
        for row in &contents.rows {
            let sha = row[digest].text().unwrap_or_default();
            let length = needed
                .remove(sha)
                .ok_or_else(|| invalid("unreferenced output snapshot content"))?;
            let rows::Cell::Blob { base64 } = &row[content] else {
                return Err(invalid("output snapshot content is not a blob"));
            };
            check_blob(base64, sha, length)?;
        }
    }
    if let Some(digest) = needed.keys().min() {
        return Err(dangling("harness_runner_output_ref_set", digest));
    }
    Ok(())
}

pub(super) fn check_blob(base64: &str, sha: &str, length: u64) -> Result<(), Error> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use sha2::{Digest, Sha256};
    let bytes = STANDARD
        .decode(base64)
        .map_err(|error| invalid(error.to_string()))?;
    if bytes.len() as u64 != length || format!("{:x}", Sha256::digest(&bytes)) != sha {
        return Err(invalid(
            "snapshot content does not match its digest and size",
        ));
    }
    Ok(())
}

fn references(snapshot: &Snapshot) -> Result<(), Error> {
    let tables = &snapshot.tables;
    let mut lineages = HashSet::new();
    if let Some(data) = tables.get("harness_runner_lineage") {
        let lineage = data.column("lineage")?;
        lineages.extend(data.rows.iter().filter_map(|row| row[lineage].text()));
    }
    let current = snapshot.session["lineage"].as_str().unwrap_or_default();
    if !lineages.contains(current) {
        return Err(dangling("harness_runner_session", current));
    }
    let mut windows = HashSet::new();
    let mut first_ordinal = None;
    if let Some(data) = tables.get("harness_runner_window") {
        let (lineage, first) = (data.column("lineage")?, data.column("first_ordinal")?);
        windows.extend(data.rows.iter().filter_map(|row| row[lineage].text()));
        first_ordinal = data
            .rows
            .iter()
            .find(|row| row[lineage].text() == Some(current))
            .and_then(|row| row[first].integer());
    }
    if !windows.contains(current) {
        return Err(dangling("harness_runner_session window", current));
    }

    let mut entries = HashSet::new();
    let mut ordinals = HashSet::new();
    let mut native_rides_mids = HashSet::new();
    if let Some(data) = tables.get("harness_runner_entry") {
        let (lineage, mid, ordinal, origin, raw) = (
            data.column("lineage")?,
            data.column("mid")?,
            data.column("ordinal")?,
            data.column("origin")?,
            data.column("raw")?,
        );
        for row in &data.rows {
            let line = row[lineage].text().unwrap_or_default();
            if !windows.contains(line) || !lineages.contains(line) {
                return Err(dangling("harness_runner_entry", line));
            }
            match (row[origin].text(), &row[raw]) {
                (Some("runner"), rows::Cell::Text(_)) | (Some("host"), rows::Cell::Null) => {}
                _ => return Err(invalid("only a runner-authored entry may carry a body")),
            }
            let mid = row[mid].text().unwrap_or_default();
            if !snapshot.landed_rides.is_empty()
                && line == current
                && row[origin].text() == Some("host")
            {
                native_rides_mids.insert(mid);
            }
            entries.insert((line, mid));
            ordinals.insert((line, row[ordinal].integer().unwrap_or_default()));
        }
    }
    for table in [
        "harness_runner_entry_part",
        "harness_runner_window_tag",
        "harness_runner_media",
    ] {
        if let Some(data) = tables.get(table) {
            let (line, mid) = (data.column("lineage")?, data.column("mid")?);
            for row in &data.rows {
                let key = (
                    row[line].text().unwrap_or_default(),
                    row[mid].text().unwrap_or_default(),
                );
                if !entries.contains(&key) {
                    return Err(dangling(table, key));
                }
            }
        }
    }
    if let Some(data) = tables.get("harness_runner_entry_media") {
        let (line, ordinal) = (data.column("lineage")?, data.column("ordinal")?);
        for row in &data.rows {
            let key = (
                row[line].text().unwrap_or_default(),
                row[ordinal].integer().unwrap_or_default(),
            );
            if !ordinals.contains(&key) {
                return Err(dangling("harness_runner_entry_media", key));
            }
        }
    }
    let mut index = HashMap::new();
    if let Some(data) = tables.get("harness_runner_message_index") {
        let (mid, ordinal) = (data.column("mid")?, data.column("ordinal")?);
        index.extend(
            data.rows
                .iter()
                .map(|row| (row[mid].text(), row[ordinal].integer())),
        );
    }
    // A window cut drops entry rows, not their assigned ordinals or the native history.
    rides::validate(snapshot, current, |mid| {
        native_rides_mids.contains(mid)
            || (!entries.contains(&(current, mid))
                && first_ordinal.is_some_and(|first| {
                    matches!(index.get(&Some(mid)), Some(Some(ordinal)) if *ordinal > 0 && *ordinal < first)
                }))
    })?;
    for (table, mid, ordinal) in [
        ("harness_runner_message_numbers", "mid", "ordinal"),
        (
            "harness_runner_signed_floor",
            "through_mid",
            "through_ordinal",
        ),
    ] {
        if let Some(data) = tables.get(table) {
            let (mid, ordinal) = (data.column(mid)?, data.column(ordinal)?);
            for row in &data.rows {
                let (mid, ordinal) = (row[mid].text(), row[ordinal].integer());
                if index.get(&mid) != Some(&ordinal) {
                    return Err(dangling(table, (mid, ordinal)));
                }
            }
        }
    }
    // Number ownership survives undo, and compaction facts survive window cuts;
    // their message ids need not have entries in the retained window.
    media::validate(snapshot, &entries)
        .map_err(|error| named_json_error(error, "harness_runner_imported_media.mids"))?;
    Ok(())
}
