//! Preparation of an import before the caller creates anything for it.
//!
//! `import.prepare` reads and checks the source chat exactly as an install would, and
//! seals the result in a private staging folder without writing the destination. Its
//! reply names the sealed snapshot by an opaque id that expires an hour later.
//! `import.install` with that id publishes the snapshot without reading the source again;
//! `import.discard` releases an unused one. All work on one source chat, including the
//! cleanup of expired preparations, holds that source's [`Gate`].

use super::{
    blocking, busy, clean, cleanup, deleted, exactly_one, internal, key_reply, opencode1,
    opencode2, preflight, prepare, running, store_reply, stored_reply, Claim, Destination, Digests,
    Gate, Prepared, Reply,
};
use crate::{
    runner::{
        import::{
            app::{
                request_digest, unavailable, valid_prepare_id, Harness, Install, Prepare, PREPARE,
            },
            store,
        },
        move_hosts::MoveHosts,
        Refusal, Runner,
    },
    sqlite_integer::{read_optional_u64, read_u64, sql_i64},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// How long a ready preparation may wait for its install, from when it was sealed.
pub const LIFETIME_MS: u64 = 60 * 60 * 1000;
/// The most preparations one cleanup pass ends or cleans.
pub const CLEANUP_BATCH: u32 = 64;
/// The time between cleanup passes after the first one at start.
pub const CLEANUP_EVERY: Duration = Duration::from_secs(5 * 60);

/// The id of the preparation a prepare request makes. It is derived from the request's
/// digest, so a retry of the same request names the same staging folder, and it can't
/// collide with the folder of an older install, which is named by a bare digest.
pub fn prepare_id(digest: &str) -> String {
    format!(
        "prep_{:x}",
        Sha256::digest(format!("{PREPARE}\n{digest}").as_bytes())
    )
}

pub fn gone() -> Refusal {
    Refusal::new("prepare_gone", "prepare the source chat again", None)
}

pub fn mismatch() -> Refusal {
    Refusal::new(
        "prepare_mismatch",
        "the prepared chat does not match this install",
        None,
    )
}

/// The staging folder of preparation `id`. A stored id is checked again here, so a row
/// that doesn't hold one of our ids never names a path to remove.
fn staging(root: &Path, id: &str) -> Option<PathBuf> {
    valid_prepare_id(id).then(|| root.join("imports").join("staging").join(id))
}

/// A stored preparation, as an install sees it.
pub(super) struct Found {
    import_id: String,
    harness: String,
    session: String,
    tag_floor: u64,
    state: String,
    expires_at_ms: Option<u64>,
    sealed: Option<(Digests, String)>,
}

impl Found {
    /// Whether `request` names the source, import and floor this preparation was made for.
    pub(super) fn binds(&self, request: &Install, harness: &str) -> bool {
        self.import_id == request.import_id
            && self.harness == harness
            && self.session == request.source.session
            && self.tag_floor == request.tag_floor
    }

    /// Only unused preparations can expire or be discarded; a taken one still has an install.
    pub(super) fn is_gone(&self, now: u64) -> bool {
        self.state == "gone"
            || (self.state == "ready" && self.expires_at_ms.is_some_and(|expires| now >= expires))
    }

    /// What an install that has no claim yet may do with this preparation at `now`.
    pub(super) fn claimable(self, now: u64) -> Claim {
        match (self.state.as_str(), self.expires_at_ms, self.sealed) {
            ("ready", Some(expires), Some((digests, fingerprint))) if now < expires => {
                Claim::FromPreparation(digests, fingerprint)
            }
            // Expired, discarded, abandoned, or already taken by another install.
            _ => Claim::Answer(Err(gone())),
        }
    }
}

pub(super) fn lookup(conn: &Connection, id: &str) -> rusqlite::Result<Option<Found>> {
    conn.query_row(
        "SELECT import_id, harness, session, tag_floor, state, expires_at_ms, image_sha256,
                list_sha256, entries_sha256, ranges_sha256, fingerprint
         FROM thalamus_import_preparation WHERE prepare_id=?1",
        [id],
        |row| {
            let state: String = row.get(4)?;
            let sealed = if state == "ready" {
                Some((
                    Digests {
                        image: row.get(6)?,
                        list: row.get(7)?,
                        entries: row.get(8)?,
                        ranges: row.get(9)?,
                    },
                    row.get(10)?,
                ))
            } else {
                None
            };
            Ok(Found {
                import_id: row.get(0)?,
                harness: row.get(1)?,
                session: row.get(2)?,
                tag_floor: read_u64(row, 3)?,
                state,
                expires_at_ms: read_optional_u64(row, 5)?,
                sealed,
            })
        },
    )
    .optional()
}

/// Whether an unexpired preparation of the source is waiting for its install.
pub(super) fn waiting(
    conn: &Connection,
    harness: &str,
    session: &str,
    now: u64,
) -> rusqlite::Result<bool> {
    // The `state IN` term repeats the live index's condition, so the lookup uses it.
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM thalamus_import_preparation
            WHERE harness=?1 AND session=?2 AND state IN ('preparing', 'ready')
              AND state='ready' AND expires_at_ms > ?3)",
        params![harness, session, sql_i64(now)?],
        |row| row.get(0),
    )
}

/// Hand a ready preparation to the install `request`, in the same transaction that
/// creates its claim, already prepared with the sealed digests. From here the snapshot
/// belongs to that claim: discard and expiry leave it alone, and a retry of the same
/// install finishes it from the same staging folder.
pub(super) fn transfer(
    runner: &Runner,
    request: &Install,
    dest: &Destination,
    digest: &str,
    digests: &Digests,
    fingerprint: &str,
) -> Result<Option<Value>, Refusal> {
    let id = request.prepare_id.as_deref().ok_or_else(unavailable)?;
    runner
        .store
        .write("", |tx| {
            if let Some(reply) = key_reply(tx.tx, &request.request_key, digest)? {
                return Ok(reply.map(Some));
            }
            exactly_one(tx.tx.execute(
                "UPDATE thalamus_import_preparation SET state='claimed', install_key=?2
                 WHERE prepare_id=?1 AND state='ready'",
                params![id, request.request_key],
            )?)?;
            tx.tx.execute(
                "INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest,
                    session_ref_new, phase, image_sha256, list_sha256, entries_sha256,
                    ranges_sha256, fingerprint)
                 VALUES (?1,?2,?3,?4,?5,'prepared',?6,?7,?8,?9,?10)",
                params![
                    dest.harness,
                    request.source.session,
                    request.request_key,
                    digest,
                    dest.reference,
                    digests.image,
                    digests.list,
                    digests.entries,
                    digests.ranges,
                    fingerprint
                ],
            )?;
            Ok(Ok(None))
        })
        .map_err(internal)?
}

pub(in crate::runner::import) async fn serve(runner: &Runner, request: Prepare) -> Reply {
    let location = match request.source.harness {
        Harness::Opencode2 => crate::runner::import::list::opencode2::location(),
        Harness::Pi => crate::runner::import::list::pi::location(),
    };
    serve_from(runner, request, location, runner.move_hosts.clone(), || {}).await
}

enum Begin {
    Answer(Reply),
    /// Prepare, after cleaning the staging of these earlier preparations of the source.
    Run(Vec<String>),
}

/// Read, check and seal the source as an install would, into this preparation's own
/// staging folder. Nothing outside that folder is written.
///
/// A chat of OpenCode 1 has to be converted first, which can take minutes. That work goes on
/// by itself, and this call and each identical one answers how far it is ([`running`]).
pub async fn serve_from(
    runner: &Runner,
    request: Prepare,
    location: Option<PathBuf>,
    hosts: Arc<dyn MoveHosts>,
    before_check: impl FnOnce() + Send + 'static,
) -> Reply {
    sql_i64(request.tag_floor).map_err(|_| Refusal::invalid("tag_floor"))?;
    let root = runner.harness_move_root.get().ok_or_else(unavailable)?;
    root.to_str().ok_or_else(unavailable)?;
    let digest = request_digest(&request)?;
    let id = prepare_id(&digest);
    if let Some(reply) = running::ask(runner, &request.request_key, &digest).await {
        return reply;
    }
    let native = &request.source.session;
    let harness = request.source.harness.name();
    let gate = Gate::for_request(runner, &request.source)?;
    if let Some(reply) = runner
        .store
        .read("", |tx| replayed(tx.tx, &request.request_key, &digest))
        .map_err(internal)?
    {
        return reply;
    }
    if let Err(missing) = runner.check_import_program(harness).await {
        // A repeat of a request that was answered before the program went gets its answer.
        let answered = runner
            .store
            .read("", |tx| {
                if let Some(reply) = replayed(tx.tx, &request.request_key, &digest)? {
                    return Ok(Some(reply));
                }
                Ok(store::source_deleted(tx.tx, harness, native)?
                    .then(|| Err(super::deleted::busy())))
            })
            .map_err(internal)?;
        return answered.unwrap_or(Err(missing));
    }
    let dest = Destination::preparing(
        root,
        &request.source,
        &id,
        super::deletions(runner, &request.source)?,
    );
    let now = runner.now();
    let begun = runner
        .store
        .write("", |tx| begin(tx.tx, &request, &dest, &digest, &id, now))
        .map_err(internal)?;
    let ended = match begun {
        Begin::Answer(reply) => return reply,
        Begin::Run(ended) => ended,
    };
    let (mut gate, _) = clean_staging(runner, root, gate, ended).await?;
    let mut opencode1_store = None;
    if let (Harness::Opencode2, Some(location)) = (request.source.harness, location.as_deref()) {
        // The same source checks as an install's: see `install::serve_from`.
        if let Err(refusal) = opencode2::resolve(location, root) {
            return fail(runner, &request, &dest, &digest, &id, refusal);
        }
        let (store, chat) = (location.to_owned(), native.clone());
        let is_source;
        (gate, is_source) = blocking(gate, move || opencode1::is_source(&store, &chat)).await?;
        match is_source {
            Ok(true) => opencode1_store = Some(location.to_owned()),
            Ok(false) => {}
            Err(refusal) => return fail(runner, &request, &dest, &digest, &id, refusal),
        }
    }
    if let Err(refusal) = preflight(runner, hosts.as_ref(), root, &dest).await {
        return fail(runner, &request, &dest, &digest, &id, refusal);
    }
    if let Some(store) = opencode1_store {
        let work = opencode1::Work {
            hosts,
            dest: dest.clone(),
            root: root.clone(),
            store,
            native: native.clone(),
            floor: request.tag_floor,
            line: runner.import_conversions.clone(),
        };
        let (key, this, repeat) = (
            request.request_key.clone(),
            runner.self_ref.clone(),
            digest.clone(),
        );
        running::start(runner, &key, &repeat, move |job, stop| async move {
            let (_gate, outcome) = opencode1::run(gate, work, job, stop, before_check).await?;
            match this.upgrade() {
                Some(runner) => finish(&runner, &request, &dest, &digest, &id, outcome),
                None => running::stopped(),
            }
        });
        let reply = running::ask(runner, &key, &repeat).await;
        return reply.unwrap_or_else(running::stopped);
    }
    let (stage, root, hosts, native, floor) = (
        dest.clone(),
        root.clone(),
        hosts.clone(),
        native.clone(),
        request.tag_floor,
    );
    let (_gate, outcome) = blocking(gate, move || {
        let location = location.as_deref();
        let sealed = prepare(
            hosts.as_ref(),
            &stage,
            &root,
            location,
            &native,
            floor,
            before_check,
        )?;
        // The chat can go on in OpenCode 1 meanwhile, which OpenCode 2's tables don't show.
        if let Some(store) = location.filter(|_| stage.harness == "opencode2") {
            if opencode1::is_source(store, &native)? {
                return Err(super::source_changed());
            }
        }
        Ok(sealed)
    })
    .await?;
    finish(runner, &request, &dest, &digest, &id, outcome)
}

/// Record the sealed snapshot and the reply that names it, or stop the preparation. The
/// caller still holds the source's gate.
fn finish(
    runner: &Runner,
    request: &Prepare,
    dest: &Destination,
    digest: &str,
    id: &str,
    outcome: Result<(Prepared, Value), Refusal>,
) -> Reply {
    let (prepared, fingerprint) = match outcome {
        Ok(outcome) => outcome,
        Err(refusal) => return fail(runner, request, dest, digest, id, refusal),
    };
    let expires = runner.now().saturating_add(LIFETIME_MS);
    let reply: Reply = Ok(json!({"prepared": {"prepare_id": id, "expires_at_ms": expires}}));
    let digests = &prepared.digests;
    let ready = runner.store.write("", |tx| {
        exactly_one(tx.tx.execute(
            "UPDATE thalamus_import_preparation SET state='ready', expires_at_ms=?2,
                image_sha256=?3, list_sha256=?4, entries_sha256=?5, ranges_sha256=?6,
                fingerprint=?7
             WHERE prepare_id=?1 AND state='preparing'",
            params![
                id,
                sql_i64(expires)?,
                digests.image,
                digests.list,
                digests.entries,
                digests.ranges,
                fingerprint.to_string()
            ],
        )?)?;
        store_reply(tx.tx, PREPARE, &request.request_key, digest, &reply)
    });
    if let Err(error) = ready {
        return fail(runner, request, dest, digest, id, internal(error));
    }
    reply
}

/// The stored reply to this same request, if it was answered already.
fn replayed(conn: &Connection, key: &str, digest: &str) -> rusqlite::Result<Option<Reply>> {
    if store::key_conflicts(conn, PREPARE, key, digest)? {
        return Ok(Some(Err(super::key_conflict())));
    }
    stored_reply(conn, PREPARE, key)
}

fn begin(
    conn: &Connection,
    request: &Prepare,
    dest: &Destination,
    digest: &str,
    id: &str,
    now: u64,
) -> rusqlite::Result<Begin> {
    let key = &request.request_key;
    if let Some(reply) = replayed(conn, key, digest)? {
        return Ok(Begin::Answer(reply));
    }
    let native = &request.source.session;
    if store::source_deleted(conn, dest.harness, native)? {
        return Ok(Begin::Answer(Err(super::deleted::busy())));
    }
    // A claim of either install flow already owns the source.
    let claim: Option<(String, String)> = conn
        .query_row(
            "SELECT session_ref_new, phase FROM thalamus_import_claim WHERE harness=?1 AND session=?2",
            params![dest.harness, native],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((reference, phase)) = claim {
        if phase != "installed" {
            return Ok(Begin::Answer(Err(busy())));
        }
        let refusal = super::already_installed(&reference);
        store_reply(conn, PREPARE, key, digest, &Err(refusal.clone()))?;
        return Ok(Begin::Answer(Err(refusal)));
    }
    // With the source's gate held, no other preparation of it is being written. One still
    // marked preparing was abandoned; a ready one that has expired is released here, so a
    // new preparation needn't wait for the cleanup pass.
    let mut statement = conn.prepare(
        "SELECT prepare_id, state, expires_at_ms FROM thalamus_import_preparation
         WHERE harness=?1 AND session=?2 AND state IN ('preparing', 'ready')",
    )?;
    let live = statement
        .query_map(params![dest.harness, native], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                read_optional_u64(row, 2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ended = Vec::new();
    for (other, state, expires) in live {
        if other == id {
            // This request's own earlier attempt, which never answered; it starts again.
            continue;
        }
        if state == "ready" && expires.is_some_and(|expires| now < expires) {
            return Ok(Begin::Answer(Err(busy())));
        }
        let why = if state == "ready" {
            "expired"
        } else {
            "abandoned"
        };
        end(conn, &other, why)?;
        ended.push(other);
    }
    // Register before anything is written to staging, so the cleanup pass finds the
    // folder of an attempt that stops part way. An earlier unanswered attempt with this
    // key has the same id: it never returned that id, so it may start again, with every
    // cleanup field reset. A retry time left by a failed removal would otherwise keep the
    // new preparation out of the expiry pass.
    exactly_one(conn.execute(
        "INSERT INTO thalamus_import_preparation
            (prepare_id, request_key, request_digest, import_id, harness, session, tag_floor, state)
         VALUES (?1,?2,?3,?4,?5,?6,?7,'preparing')
         ON CONFLICT (prepare_id) DO UPDATE SET state='preparing', ended=NULL, cleaned=0,
            expires_at_ms=NULL, image_sha256=NULL, list_sha256=NULL, entries_sha256=NULL,
            ranges_sha256=NULL, fingerprint=NULL, install_key=NULL, retry_at_ms=0
         WHERE state IN ('preparing', 'gone')",
        params![
            id,
            key,
            digest,
            request.import_id,
            dest.harness,
            native,
            sql_i64(request.tag_floor)?
        ],
    )?)?;
    Ok(Begin::Run(ended))
}

fn end(conn: &Connection, id: &str, why: &str) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE thalamus_import_preparation SET state='gone', ended=?2
         WHERE prepare_id=?1 AND state IN ('preparing', 'ready')",
        params![id, why],
    )
}

/// A preparation made before deletion still names the deleted copy's destination.
/// Keep its receipt and let the usual cleanup remove the unusable staging.
pub(super) fn invalidate(conn: &Connection, harness: &str, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE thalamus_import_preparation SET state='gone', ended='abandoned'
         WHERE harness=?1 AND session=?2 AND state IN ('preparing', 'ready')",
        params![harness, session],
    )?;
    Ok(())
}

/// Stop a preparation that didn't seal: remove its staging, then its row. A refusal that
/// a retry would get again is kept as the reply to this request key, as an install
/// keeps it. If the staging can't be removed the row stays, for the cleanup pass.
fn fail(
    runner: &Runner,
    request: &Prepare,
    dest: &Destination,
    digest: &str,
    id: &str,
    refusal: Refusal,
) -> Reply {
    clean(&dest.staging).map_err(internal)?;
    runner
        .store
        .write("", |tx| {
            tx.tx.execute(
                "DELETE FROM thalamus_import_preparation WHERE prepare_id=?1 AND state='preparing'",
                [id],
            )?;
            if matches!(
                refusal.code.as_str(),
                "not_found" | "unsupported" | "already_installed"
            ) {
                store_reply(
                    tx.tx,
                    PREPARE,
                    &request.request_key,
                    digest,
                    &Err(refusal.clone()),
                )?;
            }
            Ok(())
        })
        .map_err(internal)?;
    Err(refusal)
}

/// What a discard or cleanup pass did to one preparation.
#[derive(Debug, PartialEq)]
enum Retired {
    /// An install has taken it; nothing was changed.
    Claimed,
    /// It is gone, or its install has finished with it, and its staging still has to be
    /// removed.
    Clean,
    /// Nothing is left to do: it is gone and cleaned, or not yet due.
    Done,
}

/// End preparation `id` if it is unused and due: always on discard, on cleanup once it
/// has expired or was abandoned. The caller holds the source's gate, so a preparation
/// still marked preparing is not being written. A cleanup pass also takes the staging
/// of a claimed preparation once its install has released it; a discard never does.
fn retire(conn: &Connection, id: &str, discard: bool, now: u64) -> rusqlite::Result<Retired> {
    let row: Option<(String, Option<u64>, bool, bool)> = conn
        .query_row(
            "SELECT state, expires_at_ms, cleaned, released FROM thalamus_import_preparation
             WHERE prepare_id=?1",
            [id],
            |row| {
                Ok((
                    row.get(0)?,
                    read_optional_u64(row, 1)?,
                    row.get(2)?,
                    row.get(3)?,
                ))
            },
        )
        .optional()?;
    let Some((state, expires, cleaned, released)) = row else {
        return Ok(Retired::Done);
    };
    let why = match state.as_str() {
        "claimed" if !discard && released && !cleaned => return Ok(Retired::Clean),
        "claimed" => return Ok(Retired::Claimed),
        "gone" if cleaned => return Ok(Retired::Done),
        "gone" => return Ok(Retired::Clean),
        "preparing" => "abandoned",
        _ if discard => "discarded",
        _ if expires.is_some_and(|expires| expires <= now) => "expired",
        _ => return Ok(Retired::Done),
    };
    end(conn, id, why)?;
    Ok(Retired::Clean)
}

/// Mark the claimed preparation `id` released by its install `key`, in the transaction
/// that commits the install or refuses it for good: its staging is no longer needed and
/// the cleanup pass removes it if the removal right after this commit doesn't happen.
pub(super) fn release(conn: &Connection, id: &str, key: &str) -> rusqlite::Result<()> {
    exactly_one(conn.execute(
        "UPDATE thalamus_import_preparation SET released=1
         WHERE prepare_id=?1 AND state='claimed' AND install_key=?2",
        params![id, key],
    )?)
}

/// Remove the staging of preparation `id` after its install released it. A failure is
/// logged and left to the cleanup pass.
pub(super) async fn clean_released(runner: &Runner, root: &Path, gate: Gate, id: &str) {
    let _ = clean_staging(runner, root, gate, vec![id.to_owned()]).await;
}

/// Remove the staging folders of the ended or released preparations `ids`, off the async
/// threads, and record each removal. A removal that fails is logged and not tried again
/// before a later pass, after the ones not tried yet, so folders that can't be removed
/// never hold up the others. Returns the gate and how many folders were removed.
async fn clean_staging(
    runner: &Runner,
    root: &Path,
    gate: Gate,
    ids: Vec<String>,
) -> Result<(Gate, usize), Refusal> {
    if ids.is_empty() {
        return Ok((gate, 0));
    }
    let root = root.to_owned();
    let (gate, outcomes) = blocking(gate, move || {
        ids.into_iter()
            .map(|id| {
                let removed = match staging(&root, &id).map(|path| clean(&path)) {
                    Some(Ok(())) => true,
                    Some(Err(error)) => {
                        tracing::warn!(%error, prepare_id = %id,
                            "an import preparation's staging was not removed; a later cleanup pass retries");
                        false
                    }
                    None => {
                        tracing::warn!(prepare_id = %id,
                            "an import preparation has an invalid id; its staging was not removed");
                        false
                    }
                };
                (id, removed)
            })
            .collect::<Vec<_>>()
    })
    .await?;
    let retry_at = runner
        .now()
        .saturating_add(CLEANUP_EVERY.as_millis() as u64);
    runner
        .store
        .write("", |tx| {
            for (id, removed) in &outcomes {
                if *removed {
                    tx.tx.execute(
                        "UPDATE thalamus_import_preparation SET cleaned=1
                         WHERE prepare_id=?1 AND (state='gone' OR released=1)",
                        [id],
                    )?;
                } else {
                    tx.tx.execute(
                        "UPDATE thalamus_import_preparation SET retry_at_ms=?2 WHERE prepare_id=?1",
                        params![id, sql_i64(retry_at)?],
                    )?;
                }
            }
            Ok(())
        })
        .map_err(internal)?;
    let removed = outcomes.iter().filter(|(_, removed)| *removed).count();
    Ok((gate, removed))
}

/// Release an unused preparation. Repeating it, or naming an id that is unknown,
/// expired or already released, answers `discarded: true`. Once an install has taken
/// the preparation nothing is changed and the answer is `discarded: false`.
///
/// Naming the key of the request instead of its preparation also stops a conversion that
/// still runs for it, and answers once nothing is left of it.
pub(in crate::runner::import) async fn discard_request(runner: &Runner, key: &str) -> Reply {
    running::discard(runner, key).await;
    let id: Option<String> = runner
        .store
        .read("", |tx| {
            tx.tx
                .query_row(
                    "SELECT prepare_id FROM thalamus_import_preparation WHERE request_key=?1",
                    [key],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(internal)?;
    match id {
        Some(id) => discard(runner, &id).await,
        None => Ok(json!({"discarded": true})),
    }
}

/// [`discard_request`] by the preparation's id.
pub(in crate::runner::import) async fn discard(runner: &Runner, id: &str) -> Reply {
    if !valid_prepare_id(id) {
        return Err(Refusal::invalid("prepare_id"));
    }
    let root = runner.harness_move_root.get().ok_or_else(unavailable)?;
    let source = runner
        .store
        .read("", |tx| {
            tx.tx
                .query_row(
                    "SELECT harness, session FROM thalamus_import_preparation WHERE prepare_id=?1",
                    [id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()
        })
        .map_err(internal)?;
    let Some((harness, session)) = source else {
        return Ok(json!({"discarded": true}));
    };
    let gate = Gate::take(runner, &harness, &session)?;
    let now = runner.now();
    let retired = runner
        .store
        .write("", |tx| retire(tx.tx, id, true, now))
        .map_err(internal)?;
    match retired {
        Retired::Claimed => Ok(json!({"discarded": false})),
        Retired::Done => Ok(json!({"discarded": true})),
        Retired::Clean => {
            clean_staging(runner, root, gate, vec![id.to_owned()]).await?;
            Ok(json!({"discarded": true}))
        }
    }
}

impl Runner {
    /// One bounded cleanup pass: end the preparations that expired or were abandoned,
    /// remove the staging of ended or released preparations, retry removal of committed
    /// direct-install staging, and remove what deleted chats' imports left. Each staging
    /// queue is limited to [`CLEANUP_BATCH`] per pass; a source whose gate is held is
    /// skipped. Returns how many staging folders were cleaned.
    pub async fn clean_import_preparations(&self) -> usize {
        let Some(root) = self.harness_move_root.get() else {
            return 0;
        };
        let now = self.now();
        let due = self.store.read("", |tx| due(tx.tx, now));
        let due = match due {
            Ok(due) => due,
            Err(error) => {
                tracing::warn!(%error, "the import preparations to clean up were not listed");
                Vec::new()
            }
        };
        let mut cleaned = 0;
        for (id, harness, session) in due {
            let Ok(gate) = Gate::take(self, &harness, &session) else {
                continue;
            };
            match self.store.write("", |tx| retire(tx.tx, &id, false, now)) {
                Ok(Retired::Clean) => {}
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(%error, prepare_id = %id, "an import preparation was not ended");
                    continue;
                }
            }
            if let Ok((_, removed)) = clean_staging(self, root, gate, vec![id]).await {
                cleaned += removed;
            }
        }
        deleted::sweep(self).await;
        cleaned + cleanup::sweep(self, root, now).await
    }

    /// Run [`Self::clean_import_preparations`] once now and then every
    /// [`CLEANUP_EVERY`], until the future is dropped.
    pub async fn clean_import_preparations_periodically(&self) {
        loop {
            self.clean_import_preparations().await;
            tokio::time::sleep(CLEANUP_EVERY).await;
        }
    }
}

/// The preparations a cleanup pass looks at, each kind through the index on state,
/// cleaned, released, retry time and expiry: ready ones past expiry, ended ones and
/// released ones not cleaned whose retry time has come (oldest first), and ones left
/// preparing. At most [`CLEANUP_BATCH`] in all.
fn due(conn: &Connection, now: u64) -> rusqlite::Result<Vec<(String, String, String)>> {
    let now = sql_i64(now)?;
    let mut due = Vec::new();
    for condition in [
        "state='ready' AND cleaned=0 AND released=0 AND retry_at_ms=0 AND expires_at_ms <= ?1
         ORDER BY expires_at_ms",
        "state='gone' AND cleaned=0 AND released=0 AND retry_at_ms <= ?1 ORDER BY retry_at_ms",
        "state='claimed' AND cleaned=0 AND released=1 AND retry_at_ms <= ?1 ORDER BY retry_at_ms",
        "state='preparing' AND retry_at_ms <= ?1",
    ] {
        let left = CLEANUP_BATCH as usize - due.len();
        if left == 0 {
            break;
        }
        let mut statement = conn.prepare(&format!(
            "SELECT prepare_id, harness, session FROM thalamus_import_preparation
             WHERE {condition} LIMIT ?2"
        ))?;
        let rows = statement.query_map(params![now, left as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        for row in rows {
            due.push(row?);
        }
    }
    Ok(due)
}
