use super::{
    app::{request_digest, unavailable, valid_prepare_id, Harness, Install, Source, INSTALL},
    list::{Code, Unsupported},
    store,
};
use crate::{
    move_sessions::session_ref,
    neutral::mapping::{import_known, map_numbered_rows, MapError, MessageRanges},
    private_fs,
    runner::{move_hosts::MoveHosts, Refusal, Runner},
    runner_snapshot::stage_import,
    sqlite_integer::sql_i64,
    MODULE_ID,
};
use cortexkit_role_compaction::{
    part::{Part, PartBody},
    read::Entry,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[path = "install_cleanup.rs"]
mod cleanup;
#[path = "install_deleted.rs"]
mod deleted;
pub(crate) use deleted::is_gone;
pub(in crate::runner) use deleted::GONE;
#[path = "older_opencode2.rs"]
mod older_opencode2;
#[path = "install_opencode1.rs"]
mod opencode1;
#[path = "install_opencode2.rs"]
mod opencode2;
#[path = "install_pi.rs"]
pub mod pi;
#[path = "install_prepare.rs"]
pub mod prepared;
#[path = "install_running.rs"]
pub mod running;

#[cfg(any(test, feature = "test-seams"))]
pub use opencode1::{copy_for_test, free_bytes_for_test};

pub type Reply = Result<Value, Refusal>;

pub struct Gate {
    gates: Arc<Mutex<HashSet<String>>>,
    key: String,
    admission: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Gate {
    pub fn take(runner: &Runner, harness: &str, native: &str) -> Result<Self, Refusal> {
        let gates = runner.import_gate.clone();
        let key = format!("{harness}:{native}");
        if !gates.lock().unwrap().insert(key.clone()) {
            return Err(busy());
        }
        Ok(Self {
            gates,
            key,
            admission: None,
        })
    }

    fn for_request(runner: &Runner, source: &Source) -> Result<Self, Refusal> {
        match Self::take(runner, source.harness.name(), &source.session) {
            Ok(gate) => Ok(gate),
            Err(busy) => {
                let removing = runner
                    .store
                    .read("", |tx| {
                        store::source_deleted(tx.tx, source.harness.name(), &source.session)
                    })
                    .map_err(internal)?;
                Err(if removing { deleted::busy() } else { busy })
            }
        }
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.gates.lock().unwrap().remove(&self.key);
    }
}

#[derive(Clone)]
pub struct Destination {
    pub harness: &'static str,
    pub route: String,
    pub reference: String,
    native: String,
    source: Source,
    deletions: u64,
    imports: PathBuf,
    pub staging: PathBuf,
    list_id: String,
}

impl Destination {
    /// An install's destination. An install of a preparation publishes the snapshot
    /// sealed in that preparation's staging folder.
    pub fn new(root: &Path, request: &Install, digest: &str, deletions: u64) -> Self {
        let dest = Self::at(root, &request.source, digest, deletions);
        match &request.prepare_id {
            Some(id) => dest.staged_as(id),
            None => dest,
        }
    }

    /// A preparation's destination: only its staging folder is written.
    fn preparing(root: &Path, source: &Source, id: &str, deletions: u64) -> Self {
        Self::at(root, source, id, deletions).staged_as(id)
    }

    fn staged_as(mut self, id: &str) -> Self {
        debug_assert!(valid_prepare_id(id));
        self.staging = self.imports.join("staging").join(id);
        self
    }

    fn at(root: &Path, source: &Source, digest: &str, deletions: u64) -> Self {
        let native = native_at(source, deletions);
        let harness = source.harness.name();
        let route = route_for(source.harness, &native);
        let reference = session_ref(MODULE_ID, harness, &route);
        let imports = root.join("imports");
        Self {
            harness,
            route,
            reference,
            native,
            source: source.clone(),
            deletions,
            staging: imports.join("staging").join(digest),
            imports,
            list_id: format!("imp_{digest}"),
        }
    }

    pub fn list(&self) -> PathBuf {
        self.imports.join(format!("{}.json", self.list_id))
    }

    pub fn entries(&self) -> PathBuf {
        self.imports.join(format!("{}.entries.json", self.list_id))
    }

    pub fn image(&self) -> PathBuf {
        self.staging.join("image")
    }
}

fn route_for(harness: Harness, native: &str) -> String {
    match harness {
        Harness::Opencode2 => native.to_owned(),
        Harness::Pi => pi::route(native).unwrap_or_else(|| native.to_owned()),
    }
}

fn native_at(source: &Source, deletions: u64) -> String {
    // A chat that the person named needs an id that is its own among all chats here: Pi keeps such
    // a name apart only within one project folder.
    let named = matches!(source.harness, Harness::Pi) && pi::route(&source.session).is_none();
    if deletions == 0 && !named {
        return source.session.clone();
    }
    let mut hash = Sha256::new();
    hash.update(b"thalamus.import.destination.v1\0");
    hash.update(source.harness.name().as_bytes());
    hash.update([0]);
    hash.update(deletions.to_be_bytes());
    hash.update(source.session.as_bytes());
    let digest = hash.finalize();
    match source.harness {
        // OpenCode 2.6.7 uses `ses_` followed by 12 hex and 14 base-62 characters.
        Harness::Opencode2 => format!("ses_{:x}", digest)[..30].to_owned(),
        Harness::Pi => uuid::Builder::from_custom_bytes(digest[..16].try_into().unwrap())
            .into_uuid()
            .to_string(),
    }
}

/// Start with the recorded deletion count, then skip any unclaimed route that an older
/// build already retired. The caller holds the source's gate throughout.
fn deletions(runner: &Runner, source: &Source) -> Result<u64, Refusal> {
    let harness = source.harness.name();
    let spent = |conn: &Connection, count| {
        let route = route_for(source.harness, &native_at(source, count));
        store::spent_destination(conn, &session_ref(MODULE_ID, harness, &route))
    };
    let (count, skip) = runner
        .store
        .read("", |tx| {
            let count = store::deletions(tx.tx, harness, &source.session)?;
            Ok((count, spent(tx.tx, count)?))
        })
        .map_err(internal)?;
    if !skip {
        return Ok(count);
    }
    runner
        .store
        .write("", |tx| {
            let prior = store::deletions(tx.tx, harness, &source.session)?;
            let mut next = prior;
            while spent(tx.tx, next)? {
                next += 1;
                sql_i64(next)?;
            }
            if next != prior {
                store::remember_deletions(tx.tx, harness, &source.session, next)?;
                prepared::invalidate(tx.tx, harness, &source.session)?;
            }
            Ok(next)
        })
        .map_err(internal)
}

pub struct Digests {
    pub image: String,
    pub list: String,
    entries: String,
    ranges: String,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    folder: String,
    list_bytes: u64,
    ranges: MessageRanges,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    opencode_marker: Option<opencode2::ImportMarker>,
}

impl Manifest {
    fn highest(&self) -> Option<u64> {
        self.ranges
            .iter()
            .rev()
            .find_map(|(_, tags)| tags.map(|(_, high)| high))
    }
}

pub struct Prepared {
    manifest: Manifest,
    pub digests: Digests,
}

pub enum Claim {
    NewOrClaimed,
    Prepared(Digests),
    /// A ready preparation that this install may take: its sealed digests and the
    /// source fingerprint it was checked against. Nothing is claimed yet.
    FromPreparation(Digests, String),
    /// An OpenCode 2 install without a preparation whose own claim was taken but never
    /// sealed: nothing was staged for good or sent to OpenCode. The claim and its staging
    /// are removed and the install is refused, so a prepared install of the chat can start.
    Release,
    Answer(Reply),
}

pub(super) async fn serve(runner: &Runner, request: Install) -> Reply {
    let location = match request.source.harness {
        Harness::Opencode2 => super::list::opencode2::location(),
        Harness::Pi => super::list::pi::location(),
    };
    serve_from(runner, request, location, runner.move_hosts.clone(), || {}).await
}

pub async fn serve_from(
    runner: &Runner,
    request: Install,
    location: Option<PathBuf>,
    hosts: Arc<dyn MoveHosts>,
    before_check: impl FnOnce() + Send + 'static,
) -> Reply {
    sql_i64(request.tag_floor).map_err(|_| Refusal::invalid("tag_floor"))?;
    if request
        .prepare_id
        .as_deref()
        .is_some_and(|id| !valid_prepare_id(id))
    {
        return Err(Refusal::invalid("prepare_id"));
    }
    let root = runner.harness_move_root.get().ok_or_else(unavailable)?;
    root.to_str().ok_or_else(unavailable)?;
    let digest = request_digest(&request)?;
    let gate = Gate::for_request(runner, &request.source)?;
    let harness = request.source.harness.name();
    if let Some(reply) = runner
        .store
        .read("", |tx| key_reply(tx.tx, &request.request_key, &digest))
        .map_err(internal)?
    {
        return reply;
    }
    if let Err(missing) = runner.check_import_program(harness).await {
        // A repeat of a request that was answered before the program went gets its answer.
        let answered = runner
            .store
            .read("", |tx| {
                if let Some(reply) = key_reply(tx.tx, &request.request_key, &digest)? {
                    return Ok(Some(reply));
                }
                Ok(
                    store::source_deleted(tx.tx, harness, &request.source.session)?
                        .then(|| Err(deleted::busy())),
                )
            })
            .map_err(internal)?;
        return answered.unwrap_or(Err(missing));
    }
    let dest = Destination::new(root, &request, &digest, deletions(runner, &request.source)?);
    let now = runner.now();
    let claim = runner
        .store
        .write("", |tx| claim(tx.tx, &request, &dest, &digest, now))
        .map_err(internal)?;
    let native = &request.source.session;
    let (mut gate, prepared, retry) = match claim {
        Claim::Answer(reply) => return reply,
        Claim::Release => return abandon(runner, &request, &dest, &digest, needs_preparation()),
        Claim::Prepared(digests) => {
            let stage = dest.clone();
            let (gate, prepared) = blocking(gate, move || load_prepared(&stage, digests)).await?;
            (gate, prepared?, true)
        }
        Claim::FromPreparation(digests, fingerprint) => {
            // Check the whole sealed snapshot, its image too, before anything is claimed
            // or written to the host. The source itself is never read again.
            let stage = dest.clone();
            let (gate, prepared) = blocking(gate, move || load_sealed(&stage, digests)).await?;
            let prepared = prepared?;
            // An existing destination doesn't show that this preparation was installed:
            // the install is refused and the preparation stays unused.
            if let Err(refusal) = preflight(runner, hosts.as_ref(), root, &dest).await {
                return refuse_unclaimed(runner, &request, &digest, refusal);
            }
            if let Some(reply) = prepared::transfer(
                runner,
                &request,
                &dest,
                &digest,
                &prepared.digests,
                &fingerprint,
            )? {
                return Ok(reply);
            }
            (gate, prepared, false)
        }
        Claim::NewOrClaimed => {
            if let (Harness::Opencode2, Some(location)) =
                (request.source.harness, location.as_deref())
            {
                // `location` is the OpenCode database the person's chats are imported from.
                // It must exist and must not be the database of Thalamus's own OpenCode
                // server: that server already hosts its chats, so one of them taken as a
                // source would look like an occupied import destination. Either way the
                // install stops here and reports the source as not found.
                if let Err(refusal) = opencode2::resolve(location, root) {
                    return abandon(runner, &request, &dest, &digest, refusal);
                }
            }
            if let Err(refusal) = preflight(runner, hosts.as_ref(), root, &dest).await {
                return abandon(runner, &request, &dest, &digest, refusal);
            }
            let (stage, root, hosts, native, floor) = (
                dest.clone(),
                root.clone(),
                hosts.clone(),
                native.clone(),
                request.tag_floor,
            );
            let (gate, outcome) = blocking(gate, move || {
                prepare(
                    hosts.as_ref(),
                    &stage,
                    &root,
                    location.as_deref(),
                    &native,
                    floor,
                    before_check,
                )
            })
            .await?;
            let (prepared, fingerprint) = match outcome {
                Ok(outcome) => outcome,
                Err(refusal) => return abandon(runner, &request, &dest, &digest, refusal),
            };
            if let Err(error) = mark_prepared(runner, &request, &prepared.digests, &fingerprint) {
                return abandon(runner, &request, &dest, &digest, error);
            }
            (gate, prepared, false)
        }
    };

    // Admission may have claimed this route while the source was read. Only take
    // its gate now, with the source closed, before making its native chat visible.
    gate.admission = Some(runner.send_gate(&dest.reference).await);
    if runner
        .store
        .read("", |tx| occupied(tx.tx, &dest.reference))
        .map_err(internal)?
    {
        return give_up(runner, &request, &dest, &digest, gate, destination_exists()).await;
    }
    let prepared = Arc::new(prepared);
    let (gate, outcome) = install_image(hosts, root, &dest, gate, &prepared, retry).await?;
    if let Err(refusal) = outcome {
        // A Pi collision can be decided even after preparation. Every uncertain host
        // outcome keeps the prepared image, so retries never use newer source bytes.
        return if refusal.code == "already_installed" {
            give_up(runner, &request, &dest, &digest, gate, refusal).await
        } else {
            Err(refusal)
        };
    }
    let reply = match commit(runner, &request, &dest, &digest, &prepared) {
        Err(refusal) if refusal.code == "already_installed" => {
            return give_up(runner, &request, &dest, &digest, gate, refusal).await;
        }
        reply => reply?,
    };
    match &request.prepare_id {
        // The commit released the preparation, so a removal that fails here is retried
        // by the cleanup pass.
        Some(id) => prepared::clean_released(runner, root, gate, id).await,
        None => {
            let _ =
                cleanup::clean_committed(runner, root, gate, &digest, dest.harness, native).await;
        }
    }
    Ok(reply)
}

/// Commit a definitive refusal before removing the prepared staging, so a retry can
/// still finish the install if the transaction fails, or replay the refusal if it commits.
async fn give_up(
    runner: &Runner,
    request: &Install,
    dest: &Destination,
    digest: &str,
    gate: Gate,
    refusal: Refusal,
) -> Reply {
    let root = runner.harness_move_root.get().ok_or_else(unavailable)?;
    let native = &request.source.session;
    let now = runner.now();
    runner
        .store
        .write("", |tx| {
            exactly_one(tx.tx.execute(
                "DELETE FROM thalamus_import_claim WHERE request_key=?1 AND request_digest=?2
                 AND harness=?3 AND session=?4 AND phase='prepared'",
                params![request.request_key, digest, dest.harness, native],
            )?)?;
            if let Some(id) = &request.prepare_id {
                prepared::release(tx.tx, id, &request.request_key)?;
            } else {
                tx.tx.execute(
                    "INSERT INTO thalamus_import_pending_cleanup
                        (digest, harness, session, retry_at_ms, refusal_key) VALUES (?1,?2,?3,?4,?5)",
                    params![digest, dest.harness, native, sql_i64(now)?, request.request_key],
                )?;
            }
            receipt_reply(tx.tx, &request.request_key, digest, &Err(refusal.clone()))
        })
        .map_err(internal)?;
    match &request.prepare_id {
        Some(id) => prepared::clean_released(runner, root, gate, id).await,
        None => {
            let _ =
                cleanup::clean_committed(runner, root, gate, digest, dest.harness, native).await;
        }
    }
    Err(refusal)
}

// Keep the gate in the worker until it stops touching staging, even if the request
// future is dropped while the blocking work is running.
async fn blocking<T: Send + 'static>(
    gate: Gate,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(Gate, T), Refusal> {
    tokio::task::spawn_blocking(move || (gate, work()))
        .await
        .map_err(internal)
}

pub fn claim(
    conn: &Connection,
    request: &Install,
    dest: &Destination,
    digest: &str,
    now: u64,
) -> rusqlite::Result<Claim> {
    let key = &request.request_key;
    if let Some(reply) = key_reply(conn, key, digest)? {
        return Ok(Claim::Answer(reply));
    }
    if store::source_deleted(conn, dest.harness, &request.source.session)? {
        return Ok(Claim::Answer(Err(deleted::busy())));
    }
    let prior = conn.query_row(
        "SELECT request_key, session_ref_new, phase, image_sha256, list_sha256, entries_sha256, ranges_sha256
         FROM thalamus_import_claim WHERE harness=?1 AND session=?2",
        params![dest.harness, request.source.session], |row| {
            let owner: String = row.get(0)?;
            let session: String = row.get(1)?;
            let phase: String = row.get(2)?;
            if phase == "installed" {
                Ok(Claim::Answer(Err(already_installed(&session))))
            } else if owner != *key {
                Ok(Claim::Answer(Err(busy())))
            } else if phase == "prepared" {
                Ok(Claim::Prepared(Digests {
                    image: row.get(3)?, list: row.get(4)?, entries: row.get(5)?, ranges: row.get(6)?,
                }))
            } else {
                Ok(Claim::NewOrClaimed)
            }
        },
    ).optional()?;
    // An OpenCode 2 install must name a preparation. An older build that reads the
    // source itself would, after a rollback, finish this build's unfinished claim of
    // that kind by checking only the chat's OpenCode id, and so could take an unrelated
    // chat with the same id for the import. It can't finish a claim taken from a
    // preparation. A retry may still finish a claim that an earlier build sealed
    // without one, with the checks every retry makes before it is published.
    if request.prepare_id.is_none() && dest.harness == "opencode2" {
        return Ok(match prior {
            Some(sealed @ Claim::Prepared(_)) => sealed,
            Some(Claim::NewOrClaimed) => Claim::Release,
            _ => Claim::Answer(Err(needs_preparation())),
        });
    }
    // An install of a preparation names it before anything else about the source is
    // answered, unless this request already holds the source's claim. That claim was
    // taken from the preparation, so it is finished even after the preparation expires.
    let preparation = match (&request.prepare_id, &prior) {
        (Some(_), Some(Claim::Prepared(_))) => None,
        (Some(id), _) => match prepared::lookup(conn, id)? {
            None => return Ok(Claim::Answer(Err(prepared::gone()))),
            Some(found) if !found.binds(request, dest.harness) => {
                return Ok(Claim::Answer(Err(prepared::mismatch())))
            }
            Some(found) if found.is_gone(now) => return Ok(Claim::Answer(Err(prepared::gone()))),
            Some(found) => Some(found),
        },
        (None, _) => None,
    };
    if let Some(prior) = prior {
        if let Claim::Answer(Err(refusal)) = &prior {
            if refusal.code == "already_installed" {
                receipt_reply(conn, key, digest, &Err(refusal.clone()))?;
            }
        }
        if request.prepare_id.is_some() && matches!(prior, Claim::NewOrClaimed) {
            // A claim taken from a preparation is created prepared, so this key's
            // unprepared claim belongs to the other flow; the digests differ and the
            // conflict check above refused it. Refuse rather than read the source.
            return Err(sql_error(io::Error::other(
                "an install of a preparation found an unprepared claim",
            )));
        }
        return Ok(prior);
    }
    if let Some(found) = preparation {
        return Ok(found.claimable(now));
    }
    // The older flow reads the source itself. While an unexpired preparation of the
    // source waits for its install, that install is the one to finish.
    if prepared::waiting(conn, dest.harness, &request.source.session, now)? {
        return Ok(Claim::Answer(Err(busy())));
    }
    conn.execute(
        "INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest, session_ref_new, phase)
         VALUES (?1,?2,?3,?4,?5,'claimed')",
        params![dest.harness, request.source.session, key, digest, dest.reference],
    )?;
    Ok(Claim::NewOrClaimed)
}

fn key_conflict() -> Refusal {
    Refusal::new(
        "request_key_conflict",
        "this request key names a different import request",
        None,
    )
}

/// A conflict or replay must be decided in the transaction that would use the key.
fn key_reply(conn: &Connection, key: &str, digest: &str) -> rusqlite::Result<Option<Reply>> {
    if store::key_conflicts(conn, INSTALL, key, digest)? {
        return Ok(Some(Err(key_conflict())));
    }
    stored_reply(conn, INSTALL, key)
}

/// The reply stored for `op`'s `key`, replayed as it was first sent.
pub(super) fn stored_reply(
    conn: &Connection,
    op: &str,
    key: &str,
) -> rusqlite::Result<Option<Reply>> {
    let receipt: Option<String> = conn
        .query_row(
            "SELECT reply FROM thalamus_import_receipt WHERE op=?1 AND request_key=?2",
            params![op, key],
            |row| row.get(0),
        )
        .optional()?;
    receipt
        .map(|receipt| serde_json::from_str(&receipt).map_err(sql_error))
        .transpose()
}

fn receipt_reply(
    conn: &Connection,
    key: &str,
    digest: &str,
    reply: &Reply,
) -> rusqlite::Result<()> {
    store_reply(conn, INSTALL, key, digest, reply)
}

fn store_reply(
    conn: &Connection,
    op: &str,
    key: &str,
    digest: &str,
    reply: &Reply,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_import_receipt (op, request_key, request_digest, reply) VALUES (?1,?2,?3,?4)",
        params![op, key, digest, serde_json::to_string(reply).map_err(sql_error)?],
    )?;
    Ok(())
}

/// Answer an install of a preparation that stopped before it took the preparation.
/// An occupied destination is final for this request, as in the older flow; the
/// preparation itself is left as it was.
fn refuse_unclaimed(runner: &Runner, request: &Install, digest: &str, refusal: Refusal) -> Reply {
    if refusal.code != "already_installed" {
        return Err(refusal);
    }
    runner
        .store
        .write("", |tx| {
            let key = &request.request_key;
            if let Some(reply) = key_reply(tx.tx, key, digest)? {
                return Ok(reply);
            }
            let reply = Err(refusal);
            receipt_reply(tx.tx, key, digest, &reply)?;
            Ok(reply)
        })
        .map_err(internal)?
}

/// A session reference already held by a chat, a tombstone or a move cannot be installed.
fn occupied(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                            UNION ALL SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1
                            UNION ALL SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1
                            UNION ALL SELECT 1 FROM runner_move_receive WHERE session_ref=?1
                            UNION ALL SELECT 1 FROM runner_move_freeze WHERE session_ref=?1
                            UNION ALL SELECT 1 FROM thalamus_import_installed WHERE session_ref_new=?1)",
        [reference],
        |row| row.get(0),
    )
}

async fn preflight(
    runner: &Runner,
    hosts: &dyn MoveHosts,
    root: &Path,
    dest: &Destination,
) -> Result<(), Refusal> {
    if runner
        .store
        .read("", |tx| occupied(tx.tx, &dest.reference))
        .map_err(internal)?
    {
        return Err(destination_exists());
    }
    let exists = match dest.harness {
        "pi" => pi::exists(
            &hosts
                .import_pi_path(root, &dest.reference)
                .map_err(host_unavailable)?,
        )?,
        _ => {
            check_previous_opencode(hosts, dest).await?;
            hosts.opencode_session(&dest.native).await?.is_some()
        }
    };
    if exists {
        Err(destination_exists())
    } else {
        Ok(())
    }
}

async fn check_previous_opencode(hosts: &dyn MoveHosts, dest: &Destination) -> Result<(), Refusal> {
    // The usual case is the most recent copy. Check older identities too: a restored
    // OpenCode database can bring back rows from an earlier import.
    for generation in (0..dest.deletions).rev() {
        let previous = native_at(&dest.source, generation);
        if hosts.import_destination_has_rows(&previous).await? {
            return Err(deleted::busy());
        }
    }
    Ok(())
}

pub fn mark_prepared(
    runner: &Runner,
    request: &Install,
    digests: &Digests,
    fingerprint: &Value,
) -> Result<(), Refusal> {
    runner
        .store
        .write("", |tx| {
            let changed = tx.tx.execute(
                "UPDATE thalamus_import_claim SET phase='prepared', image_sha256=?2,
                    list_sha256=?3, entries_sha256=?4, ranges_sha256=?5, fingerprint=?6
             WHERE request_key=?1 AND phase='claimed'",
                params![
                    request.request_key,
                    digests.image,
                    digests.list,
                    digests.entries,
                    digests.ranges,
                    fingerprint.to_string()
                ],
            )?;
            exactly_one(changed)
        })
        .map_err(internal)
}

fn abandon(
    runner: &Runner,
    request: &Install,
    dest: &Destination,
    digest: &str,
    refusal: Refusal,
) -> Reply {
    clean(&dest.staging).map_err(internal)?;
    runner
        .store
        .write("", |tx| {
            tx.tx.execute(
                "DELETE FROM thalamus_import_claim WHERE request_key=?1 AND phase<>'installed'",
                [&request.request_key],
            )?;
            if matches!(
                refusal.code.as_str(),
                "not_found" | "unsupported" | "already_installed"
            ) {
                receipt_reply(tx.tx, &request.request_key, digest, &Err(refusal.clone()))?;
            }
            Ok(())
        })
        .map_err(internal)?;
    Err(refusal)
}

fn commit(
    runner: &Runner,
    request: &Install,
    dest: &Destination,
    digest: &str,
    prepared: &Prepared,
) -> Reply {
    let Manifest {
        folder,
        list_bytes,
        ranges,
        ..
    } = &prepared.manifest;
    let highest = prepared.manifest.highest();
    let installed_at = (runner.clock)();
    let list_path = dest.list();
    let entries_path = dest.entries();
    let list_path = list_path.to_str().ok_or_else(unavailable)?;
    let entries_path = entries_path.to_str().ok_or_else(unavailable)?;
    let native = &request.source.session;
    let reply = Ok(json!({"installed": {
        "harness": dest.harness, "session_id_new": dest.route, "session_ref_new": dest.reference,
        "native_session": native, "tag_floor": request.tag_floor, "tag_highest": highest,
        "list": {"served_by": "destination", "id": dest.list_id, "messages": ranges.len(),
                 "bytes": list_bytes, "sha256": prepared.digests.list}
    }}));
    let committed = runner.store.write("", |tx| {
        if occupied(tx.tx, &dest.reference)? {
            return Ok(Err(destination_exists()));
        }
        stage_import(tx.tx, &dest.reference, dest.harness, &dest.route, installed_at).map_err(sql_error)?;
        tx.tx.execute(
            "INSERT INTO thalamus_import_installed
             (session_ref_new, harness, session, native_session, folder, list_id, list_path,
              entries_path, bytes, sha256, tag_floor, tag_highest, installed_at_ms)
              VALUES (?1,?2,?3,?13,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![dest.reference, dest.harness, native, folder, dest.list_id, list_path,
                entries_path, sql_i64(*list_bytes)?, prepared.digests.list, sql_i64(request.tag_floor)?,
                highest.map(sql_i64).transpose()?, sql_i64(installed_at)?, dest.native],
        )?;
        let mut insert = tx.tx.prepare(
            "INSERT INTO thalamus_import_range (session_ref_new, mid, low, high) VALUES (?1,?2,?3,?4)",
        )?;
        for (mid, range) in ranges {
            let (low, high) = range.unzip();
            insert.execute(params![dest.reference, mid, low.map(sql_i64).transpose()?, high.map(sql_i64).transpose()?])?;
        }
        exactly_one(tx.tx.execute(
            "UPDATE thalamus_import_claim SET phase='installed' WHERE request_key=?1 AND phase='prepared'",
            [&request.request_key],
        )?)?;
        if let Some(id) = &request.prepare_id {
            prepared::release(tx.tx, id, &request.request_key)?;
        } else {
            cleanup::enqueue(tx.tx, digest, dest.harness, native, installed_at)?;
        }
        receipt_reply(tx.tx, &request.request_key, digest, &reply)?;
        Ok(reply)
    }).map_err(internal)?;
    if committed.is_ok() {
        runner.store.note_installed_import(&dest.reference);
    }
    committed
}

fn exactly_one(count: usize) -> rusqlite::Result<()> {
    if count == 1 {
        Ok(())
    } else {
        Err(rusqlite::Error::QueryReturnedNoRows)
    }
}

fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

struct Snapshot {
    folder: String,
    rows: CapturedRows,
    check: Box<dyn FnOnce() -> Result<Value, Refusal>>,
    opencode_marker: Option<opencode2::ImportMarker>,
}

#[derive(Default)]
struct CapturedRows {
    values: Vec<Value>,
    opencode: Option<opencode2::Source>,
}

#[derive(Serialize)]
struct SealedList<'a> {
    messages: Vec<ListRow<'a>>,
    newest: Option<Value>,
    source_runner_entries: bool,
    tag_floor: u64,
}

#[derive(Serialize)]
struct ListRow<'a> {
    entry: u64,
    mid: &'a str,
    source_mid: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pi: Option<pi::Descriptor<'a>>,
    numbers: Vec<Value>,
    parts: Vec<ListPart>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_parts: Option<Vec<Option<u64>>>,
}

#[derive(Serialize)]
struct ListPart {
    part: String,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    text_ordinal: Option<u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    empty: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    signed: bool,
    edit_id: String,
    digest: cortexkit_role_compaction::Digest,
}

impl ListPart {
    fn new(
        mid: &str,
        native_position: u64,
        draft_position: Option<u64>,
        part: &Part,
        signed: bool,
        native_kind: &str,
    ) -> Self {
        let (kind, empty, call_id) = match &part.body {
            PartBody::Text { text } => ("text", text.is_empty(), None),
            PartBody::Reasoning { .. } => ("reasoning", false, None),
            PartBody::Tool(tool) => ("tool_call", false, Some(tool.call_id.clone())),
            PartBody::File(_) => ("file", false, None),
            _ => (native_kind, false, None),
        };
        Self {
            part: match draft_position {
                Some(position) => format!("{mid}:{position}"),
                None => format!("{mid}:stored:{native_position}"),
            },
            kind: kind.into(),
            text_ordinal: None,
            empty,
            call_id,
            signed: kind == "reasoning" && signed,
            edit_id: part.id.clone(),
            digest: part.digest.clone(),
        }
    }
}

struct PartList {
    host_count: usize,
    draft_count: usize,
    kept: Vec<(Option<u64>, ListPart)>,
}

fn list_rows<'a>(
    harness: &str,
    captured: &'a CapturedRows,
    entries: &mut [Entry],
) -> Result<Vec<ListRow<'a>>, Refusal> {
    let mut rows = captured.values.iter().enumerate();
    let replay_models = captured
        .opencode
        .as_ref()
        .map(|source| source.replay_models(&captured.values));
    entries
        .iter_mut()
        .map(|entry| {
            // Both mappers keep transcript order but skip rows that are not entries.
            let (index, row) = rows
                .find(|(_, row)| row["id"] == entry.mid.as_str())
                .ok_or_else(|| unreadable(Some(entry.mid.clone())))?;
            let (pi, parts) = if let Some((source, models)) =
                captured.opencode.as_ref().zip(replay_models.as_ref())
            {
                (None, source.parts(row, entry, models[index])?)
            } else {
                debug_assert_eq!(harness, "pi");
                (Some(pi::descriptor(row)), pi::parts(row, entry)?)
            };
            listed_row(row, entry, pi, parts)
        })
        .collect()
}

fn listed_row<'a>(
    row: &'a Value,
    entry: &mut Entry,
    pi: Option<pi::Descriptor<'a>>,
    parts: PartList,
) -> Result<ListRow<'a>, Refusal> {
    let PartList {
        host_count,
        draft_count,
        kept,
    } = parts;
    let (positions, parts): (Vec<_>, Vec<_>) = kept.into_iter().unzip();
    let changed = positions.len() != host_count
        || positions.len() != draft_count
        || positions
            .iter()
            .copied()
            .ne((0..positions.len() as u64).map(Some));
    let numbers = entry
        .parts
        .iter_mut()
        .enumerate()
        .filter_map(|(part, content)| {
            content
                .tag
                .take()
                .map(|number| json!({"part":part, "number":number}))
        })
        .collect();
    let mid = row["id"]
        .as_str()
        .ok_or_else(|| unreadable(Some(entry.mid.clone())))?;
    Ok(ListRow {
        entry: entry.ordinal,
        mid,
        source_mid: mid,
        pi,
        numbers,
        parts,
        source_parts: changed.then_some(positions),
    })
}

/// Use the import's native part IDs, but take the ordinal and tags from live mapping.
pub(in crate::runner) fn own_list_row(
    row: &Value,
    entry: &mut Entry,
    opencode: Option<(&Value, Option<&str>, Vec<u64>)>,
) -> Result<Value, Refusal> {
    let (pi, parts) = if let Some((model, version, ordinals)) = opencode {
        (
            None,
            opencode2::own_parts(row, entry, model, version, ordinals)?,
        )
    } else {
        (Some(pi::descriptor(row)), pi::parts(row, entry)?)
    };
    serde_json::to_value(listed_row(row, entry, pi, parts)?).map_err(internal)
}

pub(in crate::runner) fn own_pi_descriptor(row: &Value) -> Result<Value, Refusal> {
    serde_json::to_value(pi::descriptor(row)).map_err(internal)
}

pub fn prepare(
    hosts: &dyn MoveHosts,
    dest: &Destination,
    root: &Path,
    location: Option<&Path>,
    native: &str,
    floor: u64,
    before_check: impl FnOnce(),
) -> Result<(Prepared, Value), Refusal> {
    clean(&dest.staging).map_err(internal)?;
    fs::create_dir_all(&dest.staging).map_err(internal)?;
    seal(hosts, dest, root, location, native, floor, before_check)
}

/// Read, check and seal the source chat into the staging folder, which exists and has no
/// sealed file yet.
fn seal(
    hosts: &dyn MoveHosts,
    dest: &Destination,
    root: &Path,
    location: Option<&Path>,
    native: &str,
    floor: u64,
    before_check: impl FnOnce(),
) -> Result<(Prepared, Value), Refusal> {
    let location = location.ok_or_else(unavailable)?;
    let image = dest.image();
    let Snapshot {
        folder,
        mut rows,
        check,
        opencode_marker,
    } = match dest.harness {
        "pi" => pi::snapshot(hosts, location, native, &dest.native, &image)?,
        // Numbered parts are sealed from the source snapshot. Only admit shapes that
        // the destination preserves without normalizing their part contents.
        _ => opencode2::snapshot(hosts, location, root, native, &dest.native, &image)?,
    };
    let known = import_known(dest.harness, &mut rows.values).map_err(map_error)?;
    let (mut entries, ranges) =
        map_numbered_rows(dest.harness, &rows.values, &known, 1, floor).map_err(map_error)?;
    let list = SealedList {
        messages: list_rows(dest.harness, &rows, &mut entries)?,
        newest: entries
            .last()
            .map(|entry| json!({"entry": entry.ordinal, "mid": entry.mid})),
        source_runner_entries: false,
        tag_floor: floor,
    };
    let (list_bytes, list) =
        write_json(&dest.staging.join("list.json"), &list).map_err(internal)?;
    drop(rows);
    let (_, entries) =
        write_json(&dest.staging.join("entries.json"), &entries).map_err(internal)?;
    let manifest = Manifest {
        folder,
        list_bytes,
        ranges,
        opencode_marker,
    };
    if manifest
        .highest()
        .is_some_and(|high| sql_i64(high).is_err())
    {
        return Err(Refusal::invalid("tag_floor"));
    }
    let (_, ranges) = write_json(&dest.staging.join("ranges.json"), &manifest).map_err(internal)?;
    let (image, _) = file_digest(&image).map_err(internal)?;
    before_check();
    let fingerprint = check()?;
    let digests = Digests {
        image,
        list,
        entries,
        ranges,
    };
    Ok((Prepared { manifest, digests }, fingerprint))
}

fn load_prepared(dest: &Destination, digests: Digests) -> Result<Prepared, Refusal> {
    let ranges =
        open_verified(&dest.staging.join("ranges.json"), &digests.ranges).map_err(internal)?;
    let manifest: Manifest = serde_json::from_reader(io::BufReader::new(ranges))
        .map_err(|_| internal("invalid import manifest"))?;
    if manifest
        .opencode_marker
        .as_ref()
        .is_some_and(|marker| !marker.valid())
    {
        return Err(internal("invalid OpenCode import marker"));
    }
    open_verified(&dest.staging.join("list.json"), &digests.list).map_err(internal)?;
    open_verified(&dest.staging.join("entries.json"), &digests.entries).map_err(internal)?;
    Ok(Prepared { manifest, digests })
}

/// [`load_prepared`] after checking the sealed image as well: the first publication of
/// a preparation's snapshot doesn't otherwise read the image back before it is placed.
fn load_sealed(dest: &Destination, digests: Digests) -> Result<Prepared, Refusal> {
    open_verified(&dest.image(), &digests.image).map_err(internal)?;
    load_prepared(dest, digests)
}

async fn install_image(
    hosts: Arc<dyn MoveHosts>,
    root: &Path,
    dest: &Destination,
    gate: Gate,
    prepared: &Arc<Prepared>,
    retry: bool,
) -> Result<(Gate, Result<(), Refusal>), Refusal> {
    if dest.harness == "pi" {
        let path = hosts
            .import_pi_path(root, &dest.reference)
            .map_err(host_unavailable)?;
        return publish(gate, dest, prepared, Some(path), retry).await;
    }

    let native = dest.native.as_str();
    let marker = prepared.manifest.opencode_marker.as_ref();
    let existing = if retry {
        hosts.opencode_session(native).await?
    } else {
        None
    };
    let gate = if let Some(info) = existing {
        // A session with the right native id might have arrived before our POST.
        // Only the marker from the sealed manifest can prove the import landed.
        if info["id"] != native || !marker.is_some_and(|marker| marker.matches(&info)) {
            return Err(unavailable());
        }
        gate
    } else {
        check_previous_opencode(hosts.as_ref(), dest).await?;
        let (gate, body) = if retry {
            let path = dest.image();
            let hash = prepared.digests.image.clone();
            blocking(gate, move || open_verified(&path, &hash)).await?
        } else {
            (gate, File::open(dest.image()))
        };
        let body = body.map_err(internal)?;
        let len = body.metadata().map_err(internal)?.len();
        // A disconnected caller must not release the gate while its POST can
        // still commit. Leave the prepared claim for the next caller to finish.
        let post = hosts.clone();
        let (gate, result) = tokio::spawn(async move {
            let result = post.install_opencode(body, len).await;
            (gate, result)
        })
        .await
        .map_err(internal)?;
        let info = result?;
        if info["id"] != native {
            return Err(host_unavailable(
                "OpenCode 2 did not publish the imported session",
            ));
        }
        if marker.is_some_and(|marker| !marker.matches(&info)) {
            return Err(unavailable());
        }
        gate
    };

    // The marker proves ownership, not that the host kept every model entry.
    let sealed = Arc::clone(prepared);
    let native = native.to_owned();
    let (gate, verified) = blocking(gate, move || {
        hosts.verify_opencode_messages(&native, &sealed.manifest.ranges)
    })
    .await?;
    verified?;
    publish(gate, dest, prepared, None, retry).await
}

async fn publish(
    gate: Gate,
    dest: &Destination,
    prepared: &Prepared,
    pi_path: Option<PathBuf>,
    retry: bool,
) -> Result<(Gate, Result<(), Refusal>), Refusal> {
    let dest = dest.clone();
    let image = prepared.digests.image.clone();
    let list = prepared.digests.list.clone();
    let entries = prepared.digests.entries.clone();
    blocking(gate, move || {
        if let Some(pi_path) = pi_path {
            pi::place(&dest.image(), &pi_path, &image, retry)?;
        }
        publish_file(&dest.staging.join("list.json"), &dest.list(), &list).map_err(internal)?;
        publish_file(
            &dest.staging.join("entries.json"),
            &dest.entries(),
            &entries,
        )
        .map_err(internal)?;
        Ok(())
    })
    .await
}

fn publish_file(staged: &Path, final_path: &Path, expected: &str) -> io::Result<()> {
    match fs::hard_link(staged, final_path) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            open_verified(final_path, expected)?;
            Ok(())
        }
        result => result,
    }
}

fn write_json(path: &Path, value: &impl Serialize) -> io::Result<(u64, String)> {
    let file = File::create_new(path)?;
    let mut writer = io::BufWriter::new(file);
    serde_json::to_writer(&mut writer, value)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    let (hash, bytes) = file_digest(path)?;
    Ok((bytes, hash))
}

pub fn file_digest(path: &Path) -> io::Result<(String, u64)> {
    digest_file(&mut File::open(path)?)
}

fn digest_file(file: &mut File) -> io::Result<(String, u64)> {
    let mut hash = Sha256::new();
    let bytes = io::copy(file, &mut hash)?;
    Ok((format!("{:x}", hash.finalize()), bytes))
}

fn open_verified(path: &Path, expected: &str) -> io::Result<File> {
    use std::io::Seek;
    let mut file = File::open(path)?;
    if digest_file(&mut file)?.0 != expected {
        return Err(io::Error::other("import artifact checksum mismatch"));
    }
    file.rewind()?;
    Ok(file)
}

fn clean(path: &Path) -> io::Result<()> {
    // Staging is private; never follow a redirected directory out of it.
    if !private_fs::directory_chain(path)? {
        return Ok(());
    }
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn internal(error: impl std::fmt::Display) -> Refusal {
    tracing::warn!(%error, "could not install source chat");
    unavailable()
}

pub fn host_unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal::new("host_unavailable", &error.to_string(), None)
}

fn map_error(error: MapError) -> Refusal {
    match error {
        MapError::Unreadable(error) => unreadable(Some(error.message)),
        MapError::Harness => unavailable(),
    }
}

fn unsupported(detail: Unsupported) -> Refusal {
    Refusal::new(
        "unsupported",
        "the source chat cannot be imported",
        Some(json!(detail)),
    )
}

fn unreadable(entry: Option<String>) -> Refusal {
    unsupported(Unsupported {
        code: Code::Unreadable,
        entry,
    })
}

fn source_changed() -> Refusal {
    Refusal::new(
        "source_changed",
        "the source changed while it was read; retry the install",
        None,
    )
}

fn not_found() -> Refusal {
    Refusal::new("not_found", "the source chat was not found", None)
}

/// The refusal of an OpenCode 2 install that names no preparation.
pub fn needs_preparation() -> Refusal {
    Refusal::invalid("prepare_id")
}

fn busy() -> Refusal {
    Refusal::new(
        "busy",
        "an install of this source chat is in progress",
        None,
    )
}

pub fn destination_exists() -> Refusal {
    Refusal::new(
        "already_installed",
        "the destination is occupied",
        Some(json!({"session_ref":null, "reason":"destination_exists"})),
    )
}

pub fn already_installed(reference: &str) -> Refusal {
    Refusal::new(
        "already_installed",
        "the source chat has already been installed",
        Some(json!({"session_ref":reference})),
    )
}
