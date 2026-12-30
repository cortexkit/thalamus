//! A fork takes its origin's starting number, then earns reuse by proving its shared prefix.
use super::{blocking, Live, Store};
use crate::{
    personal::{admission::valid_id, profiles},
    runner::{
        person_store::{ForkBoundary, OpenCodeChat},
        route_session_ref, Runner,
    },
    Error,
};
use cortexkit_role_compaction::setup::ForkedFrom;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use std::{
    path::Path,
    sync::{atomic::Ordering, Arc},
};

#[derive(Clone)]
pub(in crate::personal) struct Origin {
    session: String,
    reference: String,
    boundary: Option<(String, bool)>,
}

pub(super) async fn prepare(
    runner: &Runner,
    db: &SqliteStore,
    reference: &str,
    live: &Live,
) -> Result<(), Error> {
    live.fork.get_or_try_init(|| async {
        let session = runner.session(reference).map_err(|refusal| refusal.message)?.ok_or("the fork isn't open")?;
        let chat = session.session.as_str();
        let native = live.store.chat_id();
        let Some(prefix) = chat.strip_suffix(native).filter(|prefix| prefix.ends_with('-')) else { return Ok(None) };
        let opencode = match &live.store {
            Store::OpenCode(open) => blocking(open, OpenCodeChat::info).await?,
            Store::Pi(_) => None,
        };
        live.side.store(opencode.as_ref().is_some_and(|info| info.side), std::sync::atomic::Ordering::Relaxed);
        let find = |candidate: String, boundary| {
            if candidate == chat || !candidate.strip_prefix(prefix).is_some_and(valid_id) {
                return Ok(None);
            }
            let origin = route_session_ref(&session.harness, &candidate);
            if runner.session(&origin).map_err(|refusal| refusal.message)?.is_none() {
                return Ok(None);
            }
            Ok::<_, Error>(Some(Origin { session: candidate, reference: origin, boundary }))
        };
        let existing = db.with_read(|conn| conn.query_row(
            "SELECT origin,boundary_mid,inclusive FROM personal_app_fork WHERE session=?1", [chat],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?)),
        ).optional())?;
        let origin = if let Some((origin, mid, inclusive)) = existing {
            // The row keeps the direct origin, even across a module restart or an app rename.
            Some(Origin {
                reference: route_session_ref(&session.harness, &origin),
                session: origin,
                boundary: mid.map(|mid| (mid, inclusive)),
            })
        } else {
            let found = match &live.store {
                Store::OpenCode(open) => {
                    if let Some(fork) = opencode.and_then(|info| info.fork) {
                        let boundary = match fork.boundary {
                            ForkBoundary::Before { message_id } => (message_id, false),
                            ForkBoundary::Through { message_id } => (message_id, true),
                        };
                        find(format!("{prefix}{}", fork.session_id), Some(boundary))?
                    } else {
                        let marker = blocking(open, OpenCodeChat::latest_compaction).await?;
                        match marker.and_then(|marker| marker.written_for) {
                            Some(id) => find(format!("{prefix}{id}"), None)?,
                            None => None,
                        }
                    }
                }
                Store::Pi(pi) => {
                    let file = pi.file().to_owned();
                    let parent = tokio::task::spawn_blocking(move || parent_file(&file)).await?;
                    let origin = parent.and_then(|parent| db.with_read(|conn| {
                        conn.query_row(
                            "SELECT session FROM personal_app_chat WHERE harness='pi' AND file=?1
                             AND substr(session, 1, length(?2))=?2 ORDER BY session LIMIT 1",
                            params![parent, prefix], |row| row.get::<_, String>(0),
                        ).optional()
                    }).transpose()).transpose()?;
                    match origin {
                        Some(id) => find(id, None)?,
                        None => match pi.copied_from().await? {
                            Some(id) => find(format!("{prefix}{id}"), None)?,
                            None => None,
                        },
                    }
                }
            };
            if let Some(origin) = &found {
                let (mid, inclusive) = origin.boundary.as_ref().map_or((None, false), |(mid, inclusive)| (Some(mid), *inclusive));
                db.with_conn_fenced(|conn| conn.execute(
                    "INSERT INTO personal_app_fork(session,origin,boundary_mid,inclusive) VALUES(?1,?2,?3,?4)",
                    params![chat, origin.session, mid, inclusive],
                ))?;
            }
            found
        };
        if let Some(origin) = &origin {
            runner.personal_fork_floor(reference, &origin.reference).await.map_err(|refusal| refusal.message)?;
        }
        Ok::<_, Error>(origin)
    }).await?;
    Ok(())
}

/// A retry of the same request is still the first request. The record also survives a restart
/// between the app's first request and its reply.
pub(in crate::personal) fn first_side_request(
    db: &SqliteStore,
    session: &str,
    request: Option<&str>,
) -> Result<bool, Error> {
    let Some(request) = request.filter(|request| valid_id(request)) else {
        return Ok(true);
    };
    Ok(db.with_conn_fenced(|conn| {
        conn.execute(
            "INSERT OR IGNORE INTO personal_app_side(session,first_request) VALUES(?1,?2)",
            params![session, request],
        )?;
        conn.query_row(
            "SELECT first_request=?2 FROM personal_app_side WHERE session=?1",
            params![session, request],
            |row| row.get(0),
        )
    })?)
}

fn parent_file(file: &Path) -> Option<String> {
    let header = thalamus_harness_pi::session_file::read_header(file)?;
    let parent = Path::new(header["parentSession"].as_str()?);
    let parent = if parent.is_absolute() {
        parent.to_owned()
    } else {
        file.parent()?.join(parent)
    };
    profiles::canonical(&parent)
        .ok()?
        .into_os_string()
        .into_string()
        .ok()
}

pub(in crate::personal) async fn verify(
    runner: &Arc<Runner>,
    db: &Arc<SqliteStore>,
    reference: &str,
    live: &Arc<Live>,
) -> Result<bool, Error> {
    let mut proof = None;
    if let Some(Some(origin)) = live.fork.get() {
        let chat = runner
            .session(reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("the fork isn't open")?
            .session;
        let (checked, found) = db.with_read(|conn| {
            conn.query_row(
                "SELECT checked,forked_from FROM personal_app_fork WHERE session=?1",
                [&chat],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<String>>(1)?)),
            )
        })?;
        proof = if checked {
            found
                .as_deref()
                .map(serde_json::from_str::<ForkedFrom>)
                .transpose()?
        } else {
            if !live.fork_check_running.swap(true, Ordering::AcqRel) {
                let (runner, db, reference, live, origin) = (
                    runner.clone(),
                    db.clone(),
                    reference.to_owned(),
                    live.clone(),
                    origin.clone(),
                );
                tokio::spawn(async move {
                    // A long shared prefix can outlast the app's first request. The first
                    // read of a Pi journal also follows parent IDs to find the active branch.
                    // Let the app send its own history while the comparison runs separately.
                    let _ = check(&runner, &db, &chat, &reference, &origin).await;
                    live.fork_check_running.store(false, Ordering::Release);
                });
            }
            return Ok(false);
        };
        if let Some(shared) = &proof {
            // An undo can remove the last shared message in either chat before a later Setup.
            let current =
                runner.first_on_line(reference, std::slice::from_ref(&shared.through.mid))?;
            let source = runner
                .first_on_line(&origin.reference, std::slice::from_ref(&shared.origin_mid))
                .ok()
                .flatten();
            if !matches!((current, source), (Some((_, ours)), Some((_, theirs))) if ours == theirs && ours == shared.through.ordinal)
            {
                proof = None;
            }
        }
    }
    runner
        .personal_fork_state(reference, proof, live.copied_marker())
        .await
        .map_err(|refusal| refusal.message)?;
    Ok(true)
}

async fn check(
    runner: &Runner,
    db: &SqliteStore,
    chat: &str,
    reference: &str,
    origin: &Origin,
) -> Result<(), Error> {
    let boundary = origin
        .boundary
        .as_ref()
        .map(|(mid, inclusive)| (mid.as_str(), *inclusive));
    let started = std::time::Instant::now();
    let proof = match runner
        .personal_fork_prefix(reference, &origin.reference, boundary)
        .await
    {
        Ok(comparison) => {
            tracing::debug!(target: "personal", rows = comparison.rows, elapsed_ms = started.elapsed().as_millis(), "checked the prefix shared by a fork and its origin");
            comparison.proof
        }
        Err(_) => None,
    };
    let stored = proof.as_ref().map(serde_json::to_string).transpose()?;
    db.with_conn_fenced(|conn| {
        conn.execute(
            "UPDATE personal_app_fork SET checked=1,forked_from=?2 WHERE session=?1 AND origin=?3",
            params![chat, stored, origin.session],
        )
    })?;
    Ok(())
}
