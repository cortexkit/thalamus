use super::{
    app::{request_digest, unavailable, InstallView, INSTALL_VIEW},
    store,
};
use crate::{
    moved_view::Waiting,
    runner::{Refusal, Runner},
};
use cortexkit_role_compaction::{
    read::Entry,
    view::{EditOp, InsertAt, View},
};
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::BufReader,
};

#[cfg(any(test, feature = "test-seams"))]
pub mod tests;

type Reply = Result<Value, Refusal>;

pub(super) async fn serve(runner: &Runner, request: InstallView) -> Reply {
    let digest = request_digest(&request)?;
    let db = runner.store.cuts.db.clone();
    tokio::task::spawn_blocking(move || {
        db.with_conn_fenced(|tx| receipt(tx, request, &digest))
            .map_err(internal)?
    })
    .await
    .map_err(internal)?
}

pub(super) async fn page(runner: &Runner, list_id: String, offset: u64, limit: u64) -> Reply {
    runner.import_list_page(list_id, offset, limit).await
}

fn receipt(tx: &Transaction<'_>, request: InstallView, digest: &str) -> rusqlite::Result<Reply> {
    let key = request.request_key.clone();
    if store::key_conflicts(tx, INSTALL_VIEW, &key, digest)? {
        return Ok(Err(Refusal::new(
            "request_key_conflict",
            "this request key names a different import request",
            None,
        )));
    }
    let prior: Option<String> = tx
        .query_row(
            "SELECT reply FROM thalamus_import_receipt WHERE op=?1 AND request_key=?2",
            params![INSTALL_VIEW, key],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(prior) = prior {
        return serde_json::from_str(&prior).map_err(sql_error);
    }
    let reply = stage(tx, request)?;
    if match &reply {
        Ok(_) => true,
        Err(refusal) => matches!(
            refusal.code.as_str(),
            "already_adopted" | "checkpoint_mismatch" | "view_invalid"
        ),
    } {
        tx.execute(
            "INSERT INTO thalamus_import_receipt (op,request_key,request_digest,reply) VALUES (?1,?2,?3,?4)",
            params![INSTALL_VIEW, key, digest, serde_json::to_string(&reply).map_err(sql_error)?],
        )?;
    }
    Ok(reply)
}

fn stage(tx: &Transaction<'_>, request: InstallView) -> rusqlite::Result<Reply> {
    use crate::{runner::route_session_ref, sqlite_integer::read_optional_u64};
    let route = &request.session_id_new;
    let mut statement = tx.prepare(
        "SELECT session_ref_new, entries_path, tag_floor, tag_highest, view_receipt,
                NOT EXISTS (SELECT 1 FROM harness_runner_pending_import p WHERE p.session_ref=i.session_ref_new)
         FROM thalamus_import_installed i WHERE session_ref_new IN (?1,?2)",
    )?;
    let mut rows = statement.query(params![
        route_session_ref("opencode2", route),
        route_session_ref("pi", route)
    ])?;
    let Some(row) = rows.next()? else {
        return Ok(Err(Refusal::new(
            "not_installed",
            "the chat has not been installed",
            None,
        )));
    };
    let reference: String = row.get(0)?;
    let path: String = row.get(1)?;
    let floor = crate::sqlite_integer::read_u64(row, 2)?;
    let highest = read_optional_u64(row, 3)?;
    let prior: Option<String> = row.get(4)?;
    let adopted: bool = row.get(5)?;
    if rows.next()?.is_some() {
        return Err(corrupt(
            "the import route names more than one installed chat",
        ));
    }
    if adopted {
        return Ok(Err(Refusal::new(
            "already_adopted",
            "the installed chat has already been adopted",
            None,
        )));
    }
    let proposed = json!({"view":request.view,"tag_checkpoint":request.tag_checkpoint});
    if let Some(prior) = prior {
        let prior: Value = serde_json::from_str(&prior).map_err(sql_error)?;
        if prior == proposed {
            return Ok(Ok(json!({"installed":true})));
        }
        if prior["view"] != proposed["view"] {
            return Ok(Err(view_invalid(
                "different_view_installed",
                "a different view is already installed",
            )));
        }
    }
    let expected = highest.unwrap_or(floor);
    if request.tag_checkpoint != expected {
        return Ok(Err(Refusal::new(
            "checkpoint_mismatch",
            "the checkpoint does not match the installed chat",
            Some(json!({"expected":expected})),
        )));
    }
    let entries = numbered_entries(tx, &reference, &path, floor, highest)?;
    let waiting = serde_json::from_value::<Waiting>(proposed.clone())
        .ok()
        .filter(|waiting| waiting.view.verify() && names_list_messages(&waiting.view, &entries));
    let Some(waiting) = waiting else {
        return Ok(Err(view_invalid(
            "invalid_view",
            "the view is invalid for this import",
        )));
    };
    crate::runner_snapshot::stage_moved_view(tx, &reference, waiting).map_err(sql_error)?;
    tx.execute(
        "UPDATE thalamus_import_installed SET view_receipt=?2 WHERE session_ref_new=?1",
        params![
            reference,
            serde_json::to_string(&proposed).map_err(sql_error)?
        ],
    )?;
    Ok(Ok(json!({"installed":true})))
}

fn names_list_messages(view: &View, entries: &[Entry]) -> bool {
    let mids: HashSet<_> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    view.edits.iter().all(|edit| match &edit.op {
        EditOp::Cut { through } => mids.contains(through.as_str()),
        EditOp::Drop { mid, .. }
        | EditOp::Replace { mid, .. }
        | EditOp::Insert {
            at: InsertAt::Before(mid),
            ..
        } => mids.contains(mid.as_str()),
        EditOp::Insert { .. } => true,
        _ => false,
    })
}

pub(super) fn numbered_entries(
    conn: &rusqlite::Connection,
    reference: &str,
    path: &str,
    floor: u64,
    highest: Option<u64>,
) -> rusqlite::Result<Vec<Entry>> {
    let file = File::open(path).map_err(sql_error)?;
    let mut entries: Vec<Entry> =
        serde_json::from_reader(BufReader::new(file)).map_err(sql_error)?;
    let stored = store::ranges(conn, reference)?;
    crate::neutral::number(floor, &mut entries);
    let actual: BTreeMap<_, _> = entries
        .iter()
        .map(|entry| (entry.mid.clone(), crate::neutral::mapping::tagged(entry)))
        .collect();
    if actual != stored
        || actual.len() != entries.len()
        || actual.values().flatten().map(|(_, high)| *high).max() != highest
        || entries
            .iter()
            .zip(1..)
            .any(|(entry, ordinal)| entry.ordinal != ordinal)
    {
        return Err(corrupt(
            "renumbered import entries differ from the installed list ranges",
        ));
    }
    Ok(entries)
}

pub(super) fn view_invalid(reason: &str, message: &str) -> Refusal {
    Refusal::new("view_invalid", message, Some(json!({"reason":reason})))
}

pub(super) fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

pub(super) fn corrupt(message: &str) -> rusqlite::Error {
    sql_error(std::io::Error::other(message))
}

fn internal(error: impl std::fmt::Display) -> Refusal {
    tracing::warn!(%error, "could not read or stage the import view");
    unavailable()
}
