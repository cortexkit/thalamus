use super::{
    app::{request_digest, unavailable, Harness, Install, INSTALL},
    list::{Code, Unsupported},
    store,
};
use crate::{
    move_sessions::session_ref,
    neutral::mapping::{import_known, map_numbered_rows, MapError, MessageRanges},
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

#[path = "install_opencode2.rs"]
mod opencode2;
#[path = "install_pi.rs"]
mod pi;

type Reply = Result<Value, Refusal>;

struct Gate {
    gates: Arc<Mutex<HashSet<String>>>,
    key: String,
    admission: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Gate {
    fn take(runner: &Runner, harness: &str, native: &str) -> Result<Self, Refusal> {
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
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.gates.lock().unwrap().remove(&self.key);
    }
}

#[derive(Clone)]
struct Destination {
    harness: &'static str,
    route: String,
    reference: String,
    imports: PathBuf,
    staging: PathBuf,
    list_id: String,
}

impl Destination {
    fn new(root: &Path, request: &Install, digest: &str) -> Self {
        let native = &request.source.session;
        let (harness, route) = match request.source.harness {
            Harness::Opencode2 => ("opencode2", native.clone()),
            // An invalid UUID is still a source key, but cannot be installed.
            Harness::Pi => ("pi", pi::route(native).unwrap_or_else(|| native.clone())),
        };
        let reference = session_ref(MODULE_ID, harness, &route);
        let imports = root.join("imports");
        Self {
            harness,
            route,
            reference,
            staging: imports.join("staging").join(digest),
            imports,
            list_id: format!("imp_{digest}"),
        }
    }

    fn list(&self) -> PathBuf {
        self.imports.join(format!("{}.json", self.list_id))
    }

    fn entries(&self) -> PathBuf {
        self.imports.join(format!("{}.entries.json", self.list_id))
    }

    fn image(&self) -> PathBuf {
        self.staging.join("image")
    }
}

struct Digests {
    image: String,
    list: String,
    entries: String,
    ranges: String,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    folder: String,
    list_bytes: u64,
    ranges: MessageRanges,
}

impl Manifest {
    fn highest(&self) -> Option<u64> {
        self.ranges
            .iter()
            .rev()
            .find_map(|(_, tags)| tags.map(|(_, high)| high))
    }
}

struct Prepared {
    manifest: Manifest,
    digests: Digests,
}

enum Claim {
    NewOrClaimed,
    Prepared(Digests),
    Answer(Reply),
}

pub(super) async fn serve(runner: &Runner, request: Install) -> Reply {
    let location = match request.source.harness {
        Harness::Opencode2 => super::list::opencode2::location(),
        Harness::Pi => super::list::pi::location(),
    };
    serve_from(runner, request, location, runner.move_hosts.clone(), || {}).await
}

async fn serve_from(
    runner: &Runner,
    request: Install,
    location: Option<PathBuf>,
    hosts: Arc<dyn MoveHosts>,
    before_check: impl FnOnce() + Send + 'static,
) -> Reply {
    sql_i64(request.tag_floor).map_err(|_| Refusal::invalid("tag_floor"))?;
    let root = runner.harness_move_root.get().ok_or_else(unavailable)?;
    root.to_str().ok_or_else(unavailable)?;
    let digest = request_digest(&request)?;
    let dest = Destination::new(root, &request, &digest);
    let gate = Gate::take(runner, dest.harness, &request.source.session)?;
    let claim = runner
        .store
        .write("", |tx| claim(tx.tx, &request, &dest, &digest))
        .map_err(internal)?;
    let native = &request.source.session;
    let (mut gate, prepared, retry) = match claim {
        Claim::Answer(reply) => return reply,
        Claim::Prepared(digests) => {
            let stage = dest.clone();
            let (gate, prepared) = blocking(gate, move || load_prepared(&stage, digests)).await?;
            (gate, prepared?, true)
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
            if let Err(refusal) = preflight(runner, hosts.as_ref(), root, &dest, native).await {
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
        return abandon(runner, &request, &dest, &digest, destination_exists());
    }
    let (gate, outcome) = install_image(hosts, root, &dest, native, gate, &prepared, retry).await?;
    let _gate = gate;
    if let Err(refusal) = outcome {
        // A Pi collision can be decided even after preparation. Every uncertain host
        // outcome keeps the prepared image, so retries never use newer source bytes.
        return if refusal.code == "already_installed" {
            abandon(runner, &request, &dest, &digest, refusal)
        } else {
            Err(refusal)
        };
    }
    let reply = match commit(runner, &request, &dest, &digest, &prepared) {
        Err(refusal) if refusal.code == "already_installed" => {
            return abandon(runner, &request, &dest, &digest, refusal);
        }
        reply => reply?,
    };
    let _ = clean(&dest.staging).map_err(internal);
    Ok(reply)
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

fn claim(
    conn: &Connection,
    request: &Install,
    dest: &Destination,
    digest: &str,
) -> rusqlite::Result<Claim> {
    let key = &request.request_key;
    if store::key_conflicts(conn, INSTALL, key, digest)? {
        return Ok(Claim::Answer(Err(Refusal::new(
            "request_key_conflict",
            "this request key names a different import request",
            None,
        ))));
    }
    let receipt: Option<String> = conn
        .query_row(
            "SELECT reply FROM thalamus_import_receipt WHERE op=?1 AND request_key=?2",
            params![INSTALL, key],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(receipt) = receipt {
        return Ok(Claim::Answer(
            serde_json::from_str(&receipt).map_err(sql_error)?,
        ));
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
    if let Some(prior) = prior {
        if let Claim::Answer(Err(refusal)) = &prior {
            if refusal.code == "already_installed" {
                receipt_reply(conn, key, digest, &Err(refusal.clone()))?;
            }
        }
        return Ok(prior);
    }
    conn.execute(
        "INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest, session_ref_new, phase)
         VALUES (?1,?2,?3,?4,?5,'claimed')",
        params![dest.harness, request.source.session, key, digest, dest.reference],
    )?;
    Ok(Claim::NewOrClaimed)
}

fn receipt_reply(
    conn: &Connection,
    key: &str,
    digest: &str,
    reply: &Reply,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_import_receipt (op, request_key, request_digest, reply) VALUES (?1,?2,?3,?4)",
        params![INSTALL, key, digest, serde_json::to_string(reply).map_err(sql_error)?],
    )?;
    Ok(())
}

fn occupied(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                        UNION ALL SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1
                        UNION ALL SELECT 1 FROM runner_move_receive WHERE session_ref=?1
                        UNION ALL SELECT 1 FROM thalamus_import_installed WHERE session_ref_new=?1)",
        [reference], |row| row.get(0),
    )
}

async fn preflight(
    runner: &Runner,
    hosts: &dyn MoveHosts,
    root: &Path,
    dest: &Destination,
    native: &str,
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
        _ => hosts.opencode_session_exists(native).await?,
    };
    if exists {
        Err(destination_exists())
    } else {
        Ok(())
    }
}

fn mark_prepared(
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
             VALUES (?1,?2,?3,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![dest.reference, dest.harness, native, folder, dest.list_id, list_path,
                entries_path, sql_i64(*list_bytes)?, prepared.digests.list, sql_i64(request.tag_floor)?,
                highest.map(sql_i64).transpose()?, sql_i64(installed_at)?],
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
            let (
                pi,
                PartList {
                    host_count,
                    draft_count,
                    kept,
                },
            ) = if let Some((source, models)) =
                captured.opencode.as_ref().zip(replay_models.as_ref())
            {
                (None, source.parts(row, entry, models[index])?)
            } else {
                debug_assert_eq!(harness, "pi");
                (Some(pi::descriptor(row)), pi::parts(row, entry)?)
            };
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
        })
        .collect()
}

fn prepare(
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
    let location = location.ok_or_else(unavailable)?;
    let image = dest.image();
    let Snapshot {
        folder,
        mut rows,
        check,
    } = match dest.harness {
        "pi" => pi::snapshot(hosts, location, native, &image)?,
        // Only OpenCode 2.4.x and 2.5.x sources are admitted. If a writer version whose rows
        // the import route normalizes (such as 2.0.x) is admitted, the sealed part
        // digests must instead come from the installed rows.
        _ => opencode2::snapshot(hosts, location, root, native, &image)?,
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
    let manifest = serde_json::from_reader(io::BufReader::new(ranges)).map_err(internal)?;
    open_verified(&dest.staging.join("list.json"), &digests.list).map_err(internal)?;
    open_verified(&dest.staging.join("entries.json"), &digests.entries).map_err(internal)?;
    Ok(Prepared { manifest, digests })
}

async fn install_image(
    hosts: Arc<dyn MoveHosts>,
    root: &Path,
    dest: &Destination,
    native: &str,
    gate: Gate,
    prepared: &Prepared,
    retry: bool,
) -> Result<(Gate, Result<(), Refusal>), Refusal> {
    let pi_path = if dest.harness == "pi" {
        Some(
            hosts
                .import_pi_path(root, &dest.reference)
                .map_err(host_unavailable)?,
        )
    } else {
        if !retry || !hosts.opencode_session_exists(native).await? {
            let (gate, body) = if retry {
                let path = dest.image();
                let hash = prepared.digests.image.clone();
                blocking(gate, move || open_verified(&path, &hash)).await?
            } else {
                (gate, File::open(dest.image()))
            };
            let body = body.map_err(internal)?;
            let len = body.metadata().map_err(internal)?.len();
            let native = native.to_owned();
            // A disconnected caller must not release the gate while its POST can
            // still commit. Leave the prepared claim for the next caller to finish.
            let (gate, result) = tokio::spawn(async move {
                let result = hosts.install_opencode(&native, body, len).await;
                (gate, result)
            })
            .await
            .map_err(internal)?;
            result?;
            return publish(gate, dest, prepared, None, retry).await;
        }
        None
    };
    publish(gate, dest, prepared, pi_path, retry).await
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

fn file_digest(path: &Path) -> io::Result<(String, u64)> {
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
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn internal(error: impl std::fmt::Display) -> Refusal {
    tracing::warn!(%error, "could not install source chat");
    unavailable()
}

fn host_unavailable(error: impl std::fmt::Display) -> Refusal {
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

fn busy() -> Refusal {
    Refusal::new(
        "busy",
        "an install of this source chat is in progress",
        None,
    )
}

fn destination_exists() -> Refusal {
    Refusal::new(
        "already_installed",
        "the destination is occupied",
        Some(json!({"session_ref":null, "reason":"destination_exists"})),
    )
}

fn already_installed(reference: &str) -> Refusal {
    Refusal::new(
        "already_installed",
        "the source chat has already been installed",
        Some(json!({"session_ref":reference})),
    )
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        management::OpenModel,
        runner::{
            host::ModelsUnknown,
            move_hosts::{BeforeImport, ClaudeJournalFormat, OpenCodeMove, ScenarioCopy},
            stand_in::{fixture_for, owner, Fixture, StandInSession},
            store::harness_content::ContentLocator,
        },
    };
    use std::{
        io::Read,
        sync::atomic::{AtomicBool, Ordering},
    };
    use uuid::Uuid;

    pub(in crate::runner::import) const PI_ID: &str = "B41066F2-A457-4AF0-B448-84966AC0BAEB";
    pub(in crate::runner::import) const OC_ID: &str = "ses_00000000000000000000000000000001";

    #[derive(Default)]
    struct Hosts {
        posted: Mutex<Vec<String>>,
        lose_reply: AtomicBool,
    }

    #[async_trait::async_trait]
    impl MoveHosts for Hosts {
        fn has_opencode2(&self) -> bool {
            true
        }
        fn hydrate_opencode(
            &self,
            message: &str,
            parts: &[String],
        ) -> Result<String, crate::Error> {
            crate::runner_assembly::test_move_hosts().hydrate_opencode(message, parts)
        }
        async fn opencode_session_exists(&self, _: &str) -> Result<bool, Refusal> {
            Ok(!self.posted.lock().unwrap().is_empty())
        }
        async fn install_opencode(
            &self,
            _: &str,
            mut body: File,
            bytes: u64,
        ) -> Result<(), Refusal> {
            let mut json = String::new();
            body.read_to_string(&mut json).unwrap();
            assert_eq!(json.len() as u64, bytes);
            self.posted.lock().unwrap().push(json);
            if self.lose_reply.load(Ordering::SeqCst) {
                Err(host_unavailable("reply lost"))
            } else {
                Ok(())
            }
        }
        fn import_pi_path(&self, data: &Path, reference: &str) -> io::Result<PathBuf> {
            crate::runner_assembly::test_move_hosts().import_pi_path(data, reference)
        }

        fn import_pi_host_paths(
            &self,
            data: &Path,
            reference: &str,
        ) -> io::Result<crate::runner::host::PrivateHostPaths> {
            crate::runner_assembly::test_move_hosts().import_pi_host_paths(data, reference)
        }
        fn import_pi_rows(&self, path: &Path, native: &str) -> Result<Vec<Value>, String> {
            crate::runner_assembly::test_move_hosts().import_pi_rows(path, native)
        }
        fn pi_header(&self, path: &Path) -> Option<Value> {
            crate::runner_assembly::test_move_hosts().pi_header(path)
        }
        async fn opencode_limits(
            &self,
            _: &OpenModel,
            _: &str,
        ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
            unreachable!()
        }
        async fn import_opencode(
            &self,
            _: File,
            _: &OpenCodeMove<'_>,
            _: BeforeImport<'_>,
        ) -> Result<(), Refusal> {
            unreachable!()
        }
        async fn abort_opencode(&self, _: &OpenCodeMove<'_>) -> Result<(), Refusal> {
            unreachable!()
        }
        async fn copy_opencode_scenario(
            &self,
            _: Option<&ContentLocator>,
            _: &str,
        ) -> Result<ScenarioCopy, (&'static str, String)> {
            unreachable!()
        }
        fn opencode_default_agent(&self) -> &'static str {
            unreachable!()
        }
        fn claude_limits(&self, _: &OpenModel) -> Option<(u64, u64)> {
            unreachable!()
        }
        fn claude_session_file(&self, _: &Path, _: &Path, _: Uuid) -> PathBuf {
            unreachable!()
        }
        fn claude_journal_format(&self) -> ClaudeJournalFormat {
            unreachable!()
        }
        fn claude_message_hash(&self, _: &Value) -> String {
            unreachable!()
        }
        fn claude_transcript_message(&self, _: &str, _: &str, _: &Value, _: Option<u64>) -> Value {
            unreachable!()
        }
        fn claude_marker_text(&self, _: &str, _: u64) -> String {
            unreachable!()
        }
        fn claude_boundary_rows(&self, _: String) -> [String; 4] {
            unreachable!()
        }
        fn claude_model_tool_name<'a>(&self, _: &'a str) -> Option<&'a str> {
            unreachable!()
        }
        fn claude_has_model_reply(&self, _: &Path) -> Result<bool, String> {
            unreachable!()
        }
    }

    pub(in crate::runner::import) struct Rig {
        f: Fixture,
        location: PathBuf,
        hosts: Arc<Hosts>,
    }

    impl Rig {
        pub(in crate::runner::import) fn new() -> Self {
            Self::for_harness("opencode2")
        }

        pub(in crate::runner::import) fn for_harness(harness: &'static str) -> Self {
            let f = fixture_for(harness);
            f.runner.set_harness_move_root(f._dir.path().to_owned());
            Self {
                location: f._dir.path().join("opencode.db"),
                f,
                hosts: Arc::default(),
            }
        }

        pub(in crate::runner::import) fn root(&self) -> &Path {
            self.f._dir.path()
        }

        #[cfg(feature = "test-support")]
        pub(in crate::runner::import) fn recording_source(&self) -> Connection {
            opencode_source(&self.location)
        }

        #[cfg(feature = "test-support")]
        pub(in crate::runner::import) fn runner(&self) -> &Runner {
            &self.f.runner
        }

        fn restart(&mut self) {
            self.f.restart();
            self.f.runner.set_harness_move_root(self.root().to_owned());
        }

        fn dest(&self, request: &Install) -> Destination {
            Destination::new(self.root(), request, &request_digest(request).unwrap())
        }

        pub(in crate::runner::import) async fn serve(&self, request: Install) -> Reply {
            self.serve_check(request, || {}).await
        }

        async fn serve_check(
            &self,
            request: Install,
            check: impl FnOnce() + Send + 'static,
        ) -> Reply {
            serve_from(
                &self.f.runner,
                request,
                Some(self.location.clone()),
                self.hosts.clone(),
                check,
            )
            .await
        }

        fn begin(&self, request: &Install) -> Claim {
            self.f
                .runner
                .store
                .write("", |tx| {
                    claim(
                        tx.tx,
                        request,
                        &self.dest(request),
                        &request_digest(request).unwrap(),
                    )
                })
                .unwrap()
        }

        fn prepare(
            &self,
            request: &Install,
            before_check: impl FnOnce(),
        ) -> Result<(Prepared, Value), Refusal> {
            prepare(
                self.hosts.as_ref(),
                &self.dest(request),
                self.root(),
                Some(&self.location),
                &request.source.session,
                request.tag_floor,
                before_check,
            )
        }

        fn pi_destination(&self, request: &Install) -> PathBuf {
            self.hosts
                .import_pi_path(self.root(), &self.dest(request).reference)
                .unwrap()
        }

        fn receipts(&self) -> i64 {
            self.f
                .store
                .with_read(|conn| {
                    conn.query_row("SELECT count(*) FROM thalamus_import_receipt", [], |row| {
                        row.get(0)
                    })
                })
                .unwrap()
        }

        pub(in crate::runner::import) fn pi_source(&mut self, rows: &[Value]) -> PathBuf {
            self.location = self.root().join("sessions");
            let project = self.location.join("project");
            fs::create_dir_all(&project).unwrap();
            let path = project.join("journal.jsonl");
            let header = json!({"type":"session", "version":3, "id":PI_ID, "cwd":"/work", "timestamp":"2026-01-01T00:00:00Z"});
            let text: String = std::iter::once(&header)
                .chain(rows)
                .map(|row| format!("{row}\n"))
                .collect();
            fs::write(&path, text).unwrap();
            path
        }

        async fn assert_served_parts(&self, request: &Install, reply: &Value, rows: Vec<Value>) {
            use cortexkit_role_compaction::{
                read::{Detail, ReadRequest, Select},
                view::View,
            };

            let dest = self.dest(request);
            let list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
            let sealed: Vec<Entry> =
                serde_json::from_slice(&fs::read(dest.entries()).unwrap()).unwrap();
            self.f.host.sessions.lock().unwrap().insert(
                "installed host history".into(),
                StandInSession {
                    native: request.source.session.clone(),
                    rows,
                    ..StandInSession::default()
                },
            );
            self.f.host.compaction.store(true, Ordering::SeqCst);
            *self.f.host.limits.lock().unwrap() = Some((100_000, Some(10_000)));
            let mut binding = owner();
            binding.identity.harness = dest.harness.into();
            binding.identity.session = dest.route;
            binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
            binding.set_folder(if dest.harness == "pi" {
                "/work"
            } else {
                "/fixture/open-code"
            });
            let (model, provider) = if dest.harness == "pi" {
                ("claude-sonnet-5", "anthropic")
            } else {
                ("gpt-5.4", "openai")
            };

            let action = json!({"method":"import.install_view", "params":{
                "request_key":"view", "session_id_new":binding.identity.session,
                "view":View::seal(1, Vec::new()), "tag_checkpoint":reply["installed"]["tag_highest"],
            }});
            let action = super::super::app::decode(&serde_json::to_vec(&action).unwrap()).unwrap();
            super::super::app::serve(&self.f.runner, action, false)
                .await
                .unwrap();
            let mut plan = crate::runner::tests::worker_plan();
            plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
            self.f
                .call(
                    &binding,
                    "harness.host_start",
                    json!({
                        "send_id":"start", "plan":plan, "model":{"provider":provider,"model":model},
                    }),
                )
                .await
                .unwrap();

            binding.principal = Some(subc_protocol::Principal::Reserved {
                module_id: "magic-context".into(),
            });
            binding.role_versions = Some([("compaction-runner".into(), "v1".into())].into());
            let select = ReadRequest::new(
                Select::After {
                    after_ordinal: None,
                    limit: Some(50),
                },
                Detail::Full,
            );
            let reply = self
                .f
                .call(
                    &binding,
                    "session.entries",
                    serde_json::to_value(select).unwrap(),
                )
                .await
                .unwrap();
            let served: Vec<Entry> = serde_json::from_value(reply["entries"].clone()).unwrap();

            let messages = list["messages"].as_array().unwrap();
            assert_eq!(messages.len(), served.len());
            assert_eq!(messages.len(), sealed.len());
            for ((row, entry), sealed) in messages.iter().zip(served).zip(sealed) {
                assert_eq!(row["entry"], entry.ordinal);
                assert_eq!(row["mid"], entry.mid);
                let parts = row["parts"].as_array().unwrap();
                assert_eq!(parts.len(), entry.parts.len(), "{}", entry.mid);
                assert_eq!(parts.len(), sealed.parts.len(), "{}", entry.mid);
                let mut tags = Vec::new();
                for (index, ((descriptor, part), sealed)) in
                    parts.iter().zip(entry.parts).zip(sealed.parts).enumerate()
                {
                    assert_eq!(part.id, sealed.id, "{} part {index}", entry.mid);
                    assert_eq!(part.digest, sealed.digest, "{} part {index}", entry.mid);
                    assert_eq!(descriptor["edit_id"], part.id, "{} part {index}", entry.mid);
                    assert_eq!(
                        descriptor["digest"],
                        json!(part.digest),
                        "{} part {index}",
                        entry.mid
                    );
                    let kind = match part.body {
                        PartBody::Text { .. } => "text",
                        PartBody::Reasoning { .. } => "reasoning",
                        PartBody::File(_) => "file",
                        PartBody::Tool(tool) => {
                            assert_eq!(descriptor["call_id"], tool.call_id);
                            "tool_call"
                        }
                        _ => panic!("unexpected fixture part kind"),
                    };
                    assert_eq!(descriptor["kind"], kind, "{} part {index}", entry.mid);
                    if let Some(number) = part.tag {
                        tags.push(json!({"part":index,"number":number}));
                    }
                }
                assert_eq!(row["numbers"], json!(tags), "{}", entry.mid);
            }
        }
    }

    // The part parity tests compare edit targets to served entries independently of
    // these assertions about the draft positions and the rest of the list shape.
    fn without_edit_targets(mut rows: Value) -> Value {
        for row in rows.as_array_mut().unwrap() {
            for part in row["parts"].as_array_mut().unwrap() {
                let part = part.as_object_mut().unwrap();
                part.remove("edit_id");
                part.remove("digest");
            }
        }
        rows
    }

    fn request(harness: &str, native: &str, key: &str) -> Install {
        serde_json::from_value(json!({"request_key":key,"import_id":"test-import",
            "source":{"harness":harness,"session":native},"tag_floor":41}))
        .unwrap()
    }

    fn pi_row(id: &str, parent: Option<&str>) -> Value {
        json!({"type":"message","id":id,"parentId":parent,"timestamp":"2026-01-01T00:00:00Z",
               "message":{"role":"user","timestamp":1,"content":[{"type":"text","text":id}]}})
    }

    fn append_pi(path: &Path, row: Value) {
        let mut file = File::options().append(true).open(path).unwrap();
        writeln!(file, "{row}").unwrap();
    }

    pub(in crate::runner::import) fn pi_ordinal_rows() -> [Value; 6] {
        let stamp = "2026-01-01T00:00:00Z";
        [
            json!({"type":"message","id":"sample-user","parentId":null,"timestamp":stamp,
                   "message":{"role":"user","content":"Read the example."}}),
            json!({"type":"message","id":"sample-answer","parentId":"sample-user","timestamp":stamp,
            "message":{"role":"assistant","content":[
                {"type":"thinking","thinking":"Consider the example."},
                {"type":"text","text":"The example starts with a heading."},
                {"type":"text","text":"A paragraph follows."}
            ]}}),
            json!({"type":"message","id":"sample-image","parentId":"sample-answer","timestamp":stamp,
            "message":{"role":"user","content":[
                {"type":"image","mimeType":"image/png","data":"YQ=="},
                {"type":"text","text":"Describe this example image."}
            ]}}),
            json!({"type":"message","id":"sample-gap","parentId":"sample-image","timestamp":stamp,
            "message":{"role":"assistant","content":[
                {"type":"thinking","thinking":"Consider the image."},
                {"type":"text","text":"An example caption."},
                {"type":"text","text":""},
                {"type":"text","text":"An example credit."}
            ]}}),
            json!({"type":"branch_summary","id":"sample-summary","parentId":"sample-gap","timestamp":stamp,
                   "fromId":"sample-answer","summary":"Earlier example discussion."}),
            json!({"type":"custom_message","customType":"example","id":"sample-custom",
                   "parentId":"sample-summary","timestamp":stamp,"content":"Example custom message.", "display":true}),
        ]
    }

    async fn pi_ordinal_parts(mid: &str) -> Value {
        let mut rig = Rig::for_harness("pi");
        rig.pi_source(&pi_ordinal_rows());
        let call = request("pi", PI_ID, "install-text-ordinals");
        let dest = rig.dest(&call);
        rig.serve(call).await.unwrap();
        let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        let mut rows = without_edit_targets(list["messages"].take());
        rows.as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["mid"] == mid)
            .unwrap()["parts"]
            .take()
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_skip_thinking() {
        assert_eq!(
            pi_ordinal_parts("sample-answer").await,
            json!([
                {"part":"sample-answer:0","kind":"reasoning"},
                {"part":"sample-answer:1","kind":"text","text_ordinal":0},
                {"part":"sample-answer:2","kind":"text","text_ordinal":1}
            ])
        );
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_skip_images() {
        assert_eq!(
            pi_ordinal_parts("sample-image").await,
            json!([
                {"part":"sample-image:0","kind":"file"},
                {"part":"sample-image:1","kind":"text","text_ordinal":0}
            ])
        );
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_accept_plain_strings() {
        assert_eq!(
            pi_ordinal_parts("sample-user").await,
            json!([{"part":"sample-user:0","kind":"text","text_ordinal":0}])
        );
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_count_omitted_empty_text() {
        assert_eq!(
            pi_ordinal_parts("sample-gap").await,
            json!([
                {"part":"sample-gap:0","kind":"reasoning"},
                {"part":"sample-gap:1","kind":"text","text_ordinal":0},
                {"part":"sample-gap:3","kind":"text","text_ordinal":2}
            ])
        );
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_exclude_branch_summaries() {
        assert_eq!(
            pi_ordinal_parts("sample-summary").await,
            json!([{"part":"sample-summary:0","kind":"text"}])
        );
    }

    #[tokio::test]
    async fn import_install_pi_text_ordinals_exclude_custom_messages() {
        assert_eq!(
            pi_ordinal_parts("sample-custom").await,
            json!([{"part":"sample-custom:0","kind":"text"}])
        );
    }

    #[tokio::test]
    async fn import_install_pi_list_parts_match_served_entries() {
        let mut rig = Rig::for_harness("pi");
        let stamp = "2026-01-01T00:00:00Z";
        rig.pi_source(&[
            pi_row("u1", None),
            json!({"type":"message","id":"a1","parentId":"u1","timestamp":stamp,
                   "message":{"role":"assistant","content":[
                       {"type":"thinking","thinking":"fixture reasoning","thinkingSignature":"fixture signature"},
                       {"type":"text","text":""},
                       {"type":"toolCall","id":"call_read","name":"read","arguments":{}},
                       {"type":"text","text":"fixture answer"}
                   ]}}),
            json!({"type":"message","id":"r1","parentId":"a1","timestamp":stamp,
                   "message":{"role":"toolResult","toolCallId":"call_read","content":[
                       {"type":"text","text":"fixture result"}
                   ]}}),
            json!({"type":"message","id":"r2","parentId":"r1","timestamp":stamp,
                   "message":{"role":"toolResult","content":[
                       {"type":"text","text":"unmatched result"}
                   ]}}),
            json!({"type":"compaction","id":"c1","parentId":"r2","timestamp":stamp,
                   "firstKeptEntryId":"u1","summary":"fixture compaction","tokensBefore":100}),
        ]);
        let call = || request("pi", PI_ID, "install-parts");
        let dest = rig.dest(&call());
        let reply = rig.serve(call()).await.unwrap();
        let bytes = fs::read(dest.list()).unwrap();
        let mut list: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            without_edit_targets(list["messages"].take()),
            json!([
                {"entry":1,"mid":"u1","source_mid":"u1","pi":{"type":"message","role":"user"},
                 "numbers":[{"part":0,"number":42}],"parts":[{"part":"u1:0","kind":"text","text_ordinal":0}]},
                {"entry":2,"mid":"a1","source_mid":"a1","pi":{"type":"message","role":"assistant"},
                 "numbers":[{"part":1,"number":43},{"part":2,"number":44}],"parts":[
                    {"part":"a1:0","kind":"reasoning","signed":true},
                    {"part":"a1:2","kind":"tool_call","call_id":"call_read"},
                    {"part":"a1:3","kind":"text","text_ordinal":1}],"source_parts":[0,2,3]},
                {"entry":3,"mid":"r1","source_mid":"r1",
                 "pi":{"type":"message","role":"toolResult","has_tool_call_id":true},
                 "numbers":[],"parts":[],"source_parts":[]},
                {"entry":4,"mid":"r2","source_mid":"r2","pi":{"type":"message","role":"toolResult"},
                 "numbers":[],"parts":[],"source_parts":[]},
            ])
        );
        assert_eq!(list["newest"], json!({"entry":4,"mid":"r2"}));
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains(concat!(
            r#""source_mid":"u1","pi":{"type":"message","role":"user"},"numbers":[{"number":42,"part":0}],"parts":"#,
            r#"[{"part":"u1:0","kind":"text","text_ordinal":0,"edit_id":"#,
        )));
        let rows = rig
            .hosts
            .import_pi_rows(&rig.pi_destination(&call()), PI_ID)
            .unwrap();
        rig.assert_served_parts(&call(), &reply, rows).await;
    }

    #[tokio::test]
    async fn import_install_pi_preserves_bytes_and_stages_only_the_line() {
        let mut rig = Rig::new();
        let journal = rig.pi_source(&[
            pi_row("first", None),
            pi_row("abandoned", Some("first")),
            json!({"type":"context_edit","id":"edit","parentId":"first","targetId":"first",
                "timestamp":"2026-01-01T00:00:00Z", "replacement":{"content":[
                    {"type":"text","text":"edited"},{"type":"text","text":"second part"}]}}),
        ]);
        let call = || request("pi", PI_ID, "install");
        let dest = rig.dest(&call());
        let reply = rig.serve(call()).await.unwrap();
        assert_eq!(
            reply["installed"]["session_id_new"],
            "ses_b41066f2a4574af0b44884966ac0baeb"
        );
        assert_eq!(reply["installed"]["native_session"], PI_ID);
        assert_eq!(reply["installed"]["tag_highest"], 43);
        assert_eq!(
            fs::read(rig.pi_destination(&call())).unwrap(),
            fs::read(journal).unwrap()
        );
        assert!(!dest.staging.exists());
        let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        list["messages"] = without_edit_targets(list["messages"].take());
        assert_eq!(
            list,
            json!({"source_runner_entries":false,"tag_floor":41,
            "messages":[{"entry":1,"mid":"first","source_mid":"first",
                         "pi":{"type":"message","role":"user"},
                         "numbers":[{"part":0,"number":42},{"part":1,"number":43}],
                         "parts":[{"part":"first:0","kind":"text","text_ordinal":0},
                                  {"part":"first:1","kind":"text","text_ordinal":1}]}],
            "newest":{"entry":1,"mid":"first"}})
        );
        let (sha, bytes) = file_digest(&dest.list()).unwrap();
        assert_eq!(reply["installed"]["list"]["sha256"], sha);
        assert_eq!(reply["installed"]["list"]["bytes"], bytes);
        let mut entries: Vec<cortexkit_role_compaction::read::Entry> =
            serde_json::from_slice(&fs::read(dest.entries()).unwrap()).unwrap();
        assert!(entries
            .iter()
            .flat_map(|entry| &entry.parts)
            .all(|part| part.tag.is_none()));
        crate::neutral::number(41, &mut entries);
        assert_eq!(
            entries[0]
                .parts
                .iter()
                .map(|part| part.tag)
                .collect::<Vec<_>>(),
            [Some(42), Some(43)]
        );
        rig.f
            .store
            .with_read(|conn| {
                let snapshot: Vec<u8> = conn.query_row(
                    "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                    [&dest.reference],
                    |row| row.get(0),
                )?;
                let snapshot: Value = serde_json::from_slice(&snapshot).unwrap();
                assert!(snapshot["session"]["lineage"]
                    .as_str()
                    .unwrap()
                    .starts_with("lin_move_"));
                let tables = snapshot["tables"].as_object().unwrap();
                assert_eq!(tables.len(), 3);
                assert!(tables.contains_key("harness_runner_lineage"));
                assert!(tables.contains_key("harness_runner_window"));
                let table = &tables["runner_compaction_session"];
                let column = table["columns"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .position(|name| name == "views")
                    .unwrap();
                let views: Value =
                    serde_json::from_str(table["rows"][0][column].as_str().unwrap()).unwrap();
                assert!(views["moved"].is_null());
                assert!(views["translated_seed"].is_null());
                let intent: i64 =
                    conn.query_row("SELECT count(*) FROM runner_move_reply", [], |row| {
                        row.get(0)
                    })?;
                assert_eq!(intent, 0);
                let range = conn.query_row(
                    "SELECT mid,low,high FROM thalamus_import_range WHERE session_ref_new=?1",
                    [&dest.reference],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )?;
                assert_eq!(range, ("first".into(), 42, 43));
                Ok(())
            })
            .unwrap();
        rig.restart();
        assert_eq!(
            serde_json::to_vec(&rig.serve(call()).await.unwrap()).unwrap(),
            serde_json::to_vec(&reply).unwrap()
        );
    }

    #[tokio::test]
    async fn import_install_pi_rebuilds_claimed_and_recovers_prepared() {
        for placed in [false, true] {
            let mut rig = Rig::new();
            let journal = rig.pi_source(&[pi_row("first", None)]);
            let original = fs::read(&journal).unwrap();
            let call = || request("pi", PI_ID, "recover");
            let dest = rig.dest(&call());
            assert!(matches!(rig.begin(&call()), Claim::NewOrClaimed));
            let (prepared, fingerprint) = rig.prepare(&call(), || {}).unwrap();
            if placed {
                mark_prepared(&rig.f.runner, &call(), &prepared.digests, &fingerprint).unwrap();
                pi::place(
                    &dest.image(),
                    &rig.pi_destination(&call()),
                    &prepared.digests.image,
                    false,
                )
                .unwrap();
            }
            append_pi(&journal, pi_row("next", Some("first")));
            rig.restart();
            let reply = rig.serve(call()).await.unwrap();
            assert_eq!(
                reply["installed"]["tag_highest"],
                if placed { 42 } else { 43 }
            );
            assert_eq!(
                fs::read(rig.pi_destination(&call())).unwrap(),
                if placed {
                    original
                } else {
                    fs::read(journal).unwrap()
                }
            );
            if placed {
                assert_eq!(reply["installed"]["list"]["sha256"], prepared.digests.list);
            }
            assert_eq!(rig.receipts(), 1);
        }
    }

    #[tokio::test]
    async fn import_install_pi_append_and_replace_refuse_before_placement() {
        for replace in [false, true] {
            let mut rig = Rig::new();
            let journal = rig.pi_source(&[pi_row("first", None)]);
            let call = || request("pi", PI_ID, "changed");
            let err = rig
                .serve_check(call(), move || {
                    if replace {
                        let replacement = journal.with_extension("replacement");
                        fs::copy(&journal, &replacement).unwrap();
                        // This replacement changes only file identity, not size or mtime.
                        File::options()
                            .write(true)
                            .open(&replacement)
                            .unwrap()
                            .set_times(
                                fs::FileTimes::new()
                                    .set_modified(journal.metadata().unwrap().modified().unwrap()),
                            )
                            .unwrap();
                        fs::rename(replacement, journal).unwrap();
                    } else {
                        append_pi(&journal, pi_row("next", Some("first")));
                    }
                })
                .await
                .unwrap_err();
            assert_eq!(err.code, "source_changed");
            assert!(!rig.pi_destination(&call()).exists());
            assert!(!rig.dest(&call()).staging.exists());
            assert_eq!(rig.receipts(), 0);
            let reply = rig.serve(call()).await.unwrap();
            assert_eq!(
                reply["installed"]["tag_highest"],
                if replace { 42 } else { 43 }
            );
        }
    }

    #[tokio::test]
    async fn import_install_pi_reserves_keys_and_never_touches_an_occupied_path() {
        let mut rig = Rig::new();
        rig.pi_source(&[]);
        let call = || request("pi", PI_ID, "first");
        let dest = rig.dest(&call());
        assert!(matches!(rig.begin(&call()), Claim::NewOrClaimed));
        let gate = Gate::take(&rig.f.runner, "pi", PI_ID).unwrap();
        assert_eq!(rig.serve(call()).await.unwrap_err().code, "busy");
        assert_eq!(
            rig.serve(request("pi", PI_ID, "second"))
                .await
                .unwrap_err()
                .code,
            "busy"
        );
        drop(gate);
        assert_eq!(
            rig.serve(request("pi", PI_ID, "second"))
                .await
                .unwrap_err()
                .code,
            "busy"
        );
        let mut conflict = call();
        conflict.tag_floor += 1;
        assert_eq!(
            rig.serve(conflict).await.unwrap_err().code,
            "request_key_conflict"
        );
        assert_eq!(rig.receipts(), 0);

        let target = rig.pi_destination(&call());
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(&target, "occupied").unwrap();
        rig.restart();
        let refusal = rig.serve(call()).await.unwrap_err();
        assert_eq!(refusal, destination_exists());
        assert_eq!(fs::read_to_string(&target).unwrap(), "occupied");
        assert!(!dest.staging.exists());
        fs::remove_file(target).unwrap();
        rig.restart();
        assert_eq!(
            serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
            serde_json::to_vec(&refusal).unwrap()
        );
        let reply = rig.serve(request("pi", PI_ID, "second")).await.unwrap();
        assert!(reply["installed"]["tag_highest"].is_null());
        let installed = rig.dest(&request("pi", PI_ID, "second"));
        let list: Value = serde_json::from_slice(&fs::read(installed.list()).unwrap()).unwrap();
        assert_eq!(list["messages"], json!([]));
        assert!(list["newest"].is_null());
        assert_eq!(
            rig.serve(request("pi", PI_ID, "third")).await.unwrap_err(),
            already_installed(&dest.reference)
        );
    }

    #[tokio::test]
    async fn import_install_pi_refusals_match_classification_and_survive_restart() {
        let mut rig = Rig::new();
        let journal = rig.pi_source(&[]);
        let header = fs::read_to_string(&journal).unwrap();
        fs::write(&journal, "{\"type\":\"message\",\"id\":\"no-header\"}\n").unwrap();
        let call = || request("pi", PI_ID, "not-found");
        let missing = rig.serve(call()).await.unwrap_err();
        assert_eq!(missing.code, "not_found");
        fs::write(&journal, &header).unwrap();
        rig.restart();
        assert_eq!(
            serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
            serde_json::to_vec(&missing).unwrap()
        );

        for (code, entry, contents) in [
            (
                "unproven_version",
                None,
                header.replace("\"version\":3", "\"version\":2"),
            ),
            (
                "unknown_entry",
                Some("unknown"),
                format!("{header}{{\"id\":\"unknown\",\"type\":\"alien\"}}\n"),
            ),
            (
                "invalid_journal",
                Some("loop"),
                format!("{header}{}\n", pi_row("loop", Some("loop"))),
            ),
        ] {
            let call = || request("pi", PI_ID, code);
            fs::write(&journal, contents).unwrap();
            let refused = rig.serve(call()).await.unwrap_err();
            assert_eq!(refused.code, "unsupported");
            assert_eq!(refused.detail, Some(json!({"code":code,"entry":entry})));
            fs::write(&journal, &header).unwrap();
            rig.restart();
            assert_eq!(
                serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
                serde_json::to_vec(&refused).unwrap()
            );
        }
        fs::copy(&journal, journal.with_file_name("duplicate.jsonl")).unwrap();
        let refused = rig
            .serve(request("pi", PI_ID, "duplicate"))
            .await
            .unwrap_err();
        assert_eq!(
            refused.detail,
            Some(json!({"code":"duplicate_session","entry":null}))
        );
    }

    fn opencode_db(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL;
            CREATE TABLE session_v2(id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
              time_created INTEGER, time_updated INTEGER, version TEXT, project_id TEXT DEFAULT 'project',
              cost REAL DEFAULT 0, tokens_input INTEGER DEFAULT 0, tokens_output INTEGER DEFAULT 0,
              tokens_reasoning INTEGER DEFAULT 0, tokens_cache_read INTEGER DEFAULT 0, tokens_cache_write INTEGER DEFAULT 0,
              agent TEXT, idle_outcome TEXT, model TEXT, metadata TEXT, revert TEXT, permission TEXT,
              time_busy INTEGER, time_idle INTEGER, time_viewed INTEGER, time_compacting INTEGER,
              time_archived INTEGER, time_suspended INTEGER);").unwrap();
        conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
            .unwrap();
        conn.execute(
            "INSERT INTO session_v2(id,title,directory,time_created,time_updated,version)
                      VALUES (?1,'Split fixture','/fixture/open-code',100,100,'2.4.6')",
            [OC_ID],
        )
        .unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../opencode2/testdata/split_parts/split.json"
        ))
        .unwrap();
        for row in fixture["session_message"].as_array().unwrap() {
            conn.execute(
                "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
                          VALUES (?1,?2,?3,?4,100,100,?5)",
                params![
                    row["id"].as_str(),
                    OC_ID,
                    row["type"].as_str(),
                    row["seq"].as_i64(),
                    row["data"].as_str()
                ],
            )
            .unwrap();
        }
        for row in fixture["session_part"].as_array().unwrap() {
            conn.execute("INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
                          VALUES (?1,?2,?3,'fixture',100,100,?4)", params![row["message_id"].as_str(), OC_ID, row["ordinal"].as_i64(), row["data"].as_str()]).unwrap();
        }
        conn
    }

    fn append_oc(conn: &Connection, kind: &str, data: &str) {
        conn.execute(
            "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
                      VALUES ('next',?1,?2,600,200,200,?3)",
            params![OC_ID, kind, data],
        )
        .unwrap();
    }

    fn opencode_source(path: &Path) -> Connection {
        let conn = opencode_db(path);
        conn.execute_batch("DELETE FROM session_part; DELETE FROM session_message;")
            .unwrap();
        conn
    }

    pub(in crate::runner::import) fn add_oc_row(
        conn: &Connection,
        seq: i64,
        id: &str,
        kind: &str,
        mut data: Value,
        split: bool,
    ) {
        if split {
            let parts = data["content"].take();
            data["content"] = json!([]);
            for (ordinal, item) in parts.as_array().unwrap().iter().enumerate() {
                conn.execute(
                    "INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
                     VALUES(?1,?2,?3,?4,100,100,?5)",
                    params![id, OC_ID, ordinal as i64, item["type"].as_str(), item.to_string()],
                ).unwrap();
            }
        }
        conn.execute(
            "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
             VALUES(?1,?2,?3,?4,100,100,?5)",
            params![id, OC_ID, kind, seq, data.to_string()],
        )
        .unwrap();
    }

    #[tokio::test]
    async fn import_install_opencode_list_parts_match_served_entries() {
        let rig = Rig::new();
        let conn = opencode_source(&rig.location);
        add_oc_row(
            &conn,
            1,
            "msg_user",
            "user",
            json!({
                "time":{"created":100}, "text":"fixture prompt", "files":[
                    {"mime":"image/png","name":"first.png","data":"YQ==","source":{"type":"inline"}},
                    {"mime":"image/png","name":"second.png","data":"Yg==","source":{"type":"inline"}}
                ],
            }),
            false,
        );
        add_oc_row(
            &conn,
            2,
            "msg_assistant",
            "assistant",
            json!({
                "time":{"created":101,"completed":101}, "finish":"tool-calls", "content":[
                    {"type":"text","text":""},
                    {"type":"reasoning","text":"fixture reasoning","native":{"signature":"fixture signature"}},
                    {"type":"tool","id":"call_read","name":"read","state":{"status":"completed",
                        "input":{},"content":[{"type":"text","text":"fixture result"}]}},
                    {"type":"text","text":"fixture answer"},
                ],
            }),
            true,
        );

        let call = || request("opencode2", OC_ID, "install-parts");
        let dest = rig.dest(&call());
        let reply = rig.serve(call()).await.unwrap();
        let bytes = fs::read(dest.list()).unwrap();
        let mut list: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            without_edit_targets(list["messages"].take()),
            json!([
                {"entry":1,"mid":"msg_user","source_mid":"msg_user","numbers":[{"part":0,"number":42}],"parts":[
                     {"part":"msg_user:0","kind":"text"},
                     {"part":"msg_user:1","kind":"file"},
                     {"part":"msg_user:2","kind":"file"}]},
                {"entry":2,"mid":"msg_assistant","source_mid":"msg_assistant",
                 "numbers":[{"part":1,"number":43},{"part":2,"number":44}],"parts":[
                     {"part":"msg_assistant:0","kind":"reasoning","signed":true},
                     {"part":"msg_assistant:1","kind":"tool_call","call_id":"call_read"},
                     {"part":"msg_assistant:2","kind":"text"}],"source_parts":[0,1,2]},
            ])
        );
        assert_eq!(reply["installed"]["list"]["bytes"], bytes.len());
        assert_eq!(
            reply["installed"]["list"]["sha256"],
            format!("{:x}", Sha256::digest(&bytes))
        );
        let envelope: Value = serde_json::from_str(&rig.hosts.posted.lock().unwrap()[0]).unwrap();
        rig.assert_served_parts(
            &call(),
            &reply,
            envelope["messages"].as_array().unwrap().clone(),
        )
        .await;
    }

    #[tokio::test]
    async fn import_install_opencode_list_uses_the_next_reply_model_for_reasoning_positions() {
        let rig = Rig::new();
        let conn = opencode_source(&rig.location);
        let first = json!({"providerID":"probe","id":"first-model"});
        let second = json!({"providerID":"probe","id":"second-model"});
        conn.execute("UPDATE session_v2 SET model=?1", [second.to_string()])
            .unwrap();
        let answer = |model: &Value| {
            json!({"time":{"created":100,"completed":100},
                "finish":"stop", "model":model, "content":[
                    {"type":"reasoning","text":"","native":{"signature":"fixture signature"}},
                    {"type":"text","text":"fixture answer"},
                ],
            })
        };
        add_oc_row(&conn, 1, "msg_same", "assistant", answer(&first), true);
        add_oc_row(
            &conn,
            2,
            "msg_before_switch",
            "assistant",
            answer(&first),
            true,
        );
        add_oc_row(
            &conn,
            3,
            "msg_switch",
            "model-switched",
            json!({"time":{"created":101},"model":second}),
            false,
        );
        add_oc_row(
            &conn,
            4,
            "msg_after_switch",
            "assistant",
            answer(&second),
            false,
        );
        let call = || request("opencode2", OC_ID, "install-switch");
        let dest = rig.dest(&call());
        rig.serve(call()).await.unwrap();
        let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        assert_eq!(
            without_edit_targets(list["messages"].take()),
            json!([
                {"entry":1,"mid":"msg_same","source_mid":"msg_same","numbers":[{"part":1,"number":42}],"parts":[
                    {"part":"msg_same:0","kind":"reasoning","signed":true},
                    {"part":"msg_same:1","kind":"text"}]},
                {"entry":2,"mid":"msg_before_switch","source_mid":"msg_before_switch","numbers":[{"part":1,"number":43}],"parts":[
                    {"part":"msg_before_switch:stored:0","kind":"reasoning","signed":true},
                    {"part":"msg_before_switch:0","kind":"text"}],"source_parts":[null,0]},
                {"entry":3,"mid":"msg_switch","source_mid":"msg_switch","numbers":[],"parts":[]},
                {"entry":4,"mid":"msg_after_switch","source_mid":"msg_after_switch","numbers":[{"part":1,"number":44}],"parts":[
                    {"part":"msg_after_switch:0","kind":"reasoning","signed":true},
                    {"part":"msg_after_switch:1","kind":"text"}]},
            ])
        );
    }

    #[tokio::test]
    async fn import_install_opencode_list_leaves_version_sensitive_positions_unresolved() {
        let rig = Rig::new();
        let conn = opencode_source(&rig.location);
        add_oc_row(
            &conn,
            1,
            "msg_error",
            "assistant",
            json!({
                "time":{"created":100,"completed":100}, "finish":"tool-calls",
                "error":{"type":"fixture-error"}, "content":[
                    {"type":"text","text":"fixture call follows"},
                    {"type":"tool","id":"call_before_error","name":"read",
                     "time":{"ran":100},"state":{"status":"completed","input":{},"content":[]}},
                ],
            }),
            true,
        );
        add_oc_row(
            &conn,
            2,
            "msg_cut",
            "assistant",
            json!({
                "time":{"created":101}, "content":[{"type":"text","text":"cut reply"}],
            }),
            true,
        );
        add_oc_row(
            &conn,
            3,
            "msg_mention",
            "user",
            json!({
                "time":{"created":102}, "text":"see @picture.png", "files":[
                    {"mime":"image/png","name":"picture.png","data":"YQ==","source":{"type":"inline"},
                     "mention":{"text":"@picture.png"}}
                ],
            }),
            false,
        );
        add_oc_row(
            &conn,
            4,
            "msg_ordinary",
            "user",
            json!({
                "time":{"created":103}, "text":"ordinary message",
            }),
            false,
        );
        let call = || request("opencode2", OC_ID, "install-version-sensitive");
        let dest = rig.dest(&call());
        rig.serve(call()).await.unwrap();
        let list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        let messages = without_edit_targets(list["messages"].clone());
        let messages = messages.as_array().unwrap();
        assert_eq!(
            messages
                .iter()
                .map(|message| &message["mid"])
                .collect::<Vec<_>>(),
            [
                &json!("msg_error"),
                &json!("msg_cut"),
                &json!("msg_mention"),
                &json!("msg_ordinary")
            ]
        );
        assert_eq!(messages[0]["source_parts"], json!([null, null]));
        assert_eq!(
            messages[0]["parts"][1],
            json!({"part":"msg_error:stored:1","kind":"tool_call","call_id":"call_before_error"})
        );
        assert_eq!(messages[1]["source_parts"], json!([null]));
        assert_eq!(messages[2]["source_parts"], json!([null, null]));
        assert!(messages[3].get("source_parts").is_none());
        assert_eq!(
            messages[3]["parts"],
            json!([{"part":"msg_ordinary:0","kind":"text"}])
        );
    }

    #[tokio::test]
    async fn import_install_opencode_replays_the_prepared_body_after_a_lost_post_reply() {
        let mut rig = Rig::new();
        let conn = opencode_db(&rig.location);
        let call = || request("opencode2", OC_ID, "retry");
        let dest = rig.dest(&call());
        rig.hosts.lose_reply.store(true, Ordering::SeqCst);
        assert_eq!(
            rig.serve(call()).await.unwrap_err().code,
            "host_unavailable"
        );
        assert_eq!(rig.receipts(), 0);
        let old_list = fs::read(dest.staging.join("list.json")).unwrap();
        append_oc(
            &conn,
            "user",
            r#"{"time":{"created":200},"text":"source has grown"}"#,
        );
        rig.restart();
        let reply = rig.serve(call()).await.unwrap();
        assert_eq!(fs::read(dest.list()).unwrap(), old_list);
        assert_eq!(rig.receipts(), 1);
        let posted = rig.hosts.posted.lock().unwrap();
        assert_eq!(posted.len(), 1);
        let body: Value = serde_json::from_str(&posted[0]).unwrap();
        assert_eq!(body["info"]["id"], OC_ID);
        assert_eq!(body["location"]["directory"], "/fixture/open-code");
        let inline: Value = serde_json::from_str(include_str!(
            "../../opencode2/testdata/split_parts/inline.json"
        ))
        .unwrap();
        let rows: Vec<_> = inline["session_message"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                crate::agent_streams::records::record(
                    row["id"].as_str().unwrap(),
                    row["type"].as_str().unwrap(),
                    row["data"].as_str().unwrap(),
                )
            })
            .collect();
        #[derive(Deserialize)]
        struct Envelope<'a> {
            #[serde(borrow)]
            messages: Vec<&'a serde_json::value::RawValue>,
        }
        let raw: Envelope<'_> = serde_json::from_str(&posted[0]).unwrap();
        assert_eq!(
            raw.messages
                .iter()
                .map(|row| row.get().as_bytes())
                .collect::<Vec<_>>(),
            rows.iter().map(Vec::as_slice).collect::<Vec<_>>()
        );
        assert_eq!(reply["installed"]["list"]["messages"], 3);
    }

    #[tokio::test]
    async fn import_install_opencode_message_insert_and_part_edit_refuse_before_post() {
        for part_edit in [false, true] {
            let rig = Rig::new();
            let conn = opencode_db(&rig.location);
            let call = || request("opencode2", OC_ID, "changed");
            let err = rig.serve_check(call(), move || {
                if part_edit {
                    conn.execute("UPDATE session_part SET data=json_set(data,'$.text','new text'), time_updated=200
                                  WHERE type='fixture' AND json_extract(data,'$.type')='text'", []).unwrap();
                } else {
                    append_oc(&conn, "user", r#"{"time":{"created":200},"text":"new"}"#);
                }
            }).await.unwrap_err();
            assert_eq!(err.code, "source_changed");
            assert!(rig.hosts.posted.lock().unwrap().is_empty());
            assert!(!rig.dest(&call()).staging.exists());
            assert_eq!(rig.receipts(), 0);
            rig.serve(call()).await.unwrap();
            let posted = rig.hosts.posted.lock().unwrap();
            assert_eq!(posted.len(), 1);
            assert!(posted[0].contains(if part_edit {
                "new text"
            } else {
                "\"id\":\"next\""
            }));
        }
    }

    #[tokio::test]
    async fn import_install_opencode_excludes_children_and_its_own_db_and_refuses_unreadable_rows()
    {
        let rig = Rig::new();
        let conn = opencode_db(&rig.location);
        conn.execute("INSERT INTO session_v2(id,parent_id,version,time_updated) VALUES ('child',?1,'2.4.6',1)", [OC_ID]).unwrap();
        assert_eq!(
            rig.serve(request("opencode2", "child", "child"))
                .await
                .unwrap_err()
                .code,
            "not_found"
        );
        for (index, version) in [None, Some("2.3.8"), Some("2.4.6-a"), Some("2.6.0")]
            .into_iter()
            .enumerate()
        {
            conn.execute(
                "UPDATE session_v2 SET version=?1 WHERE id=?2",
                params![version, OC_ID],
            )
            .unwrap();
            let err = rig
                .serve(request("opencode2", OC_ID, &format!("version-{index}")))
                .await
                .unwrap_err();
            assert_eq!(err.code, "unsupported");
            assert_eq!(
                err.detail,
                Some(json!({"code":"unproven_version","entry":null}))
            );
        }
        conn.execute("UPDATE session_v2 SET version='2.4.6' WHERE id=?1", [OC_ID])
            .unwrap();
        append_oc(&conn, "location-switched", "{}");
        let err = rig
            .serve(request("opencode2", OC_ID, "mapper"))
            .await
            .unwrap_err();
        assert_eq!(
            err.detail,
            Some(json!({"code":"unreadable","entry":"next"}))
        );

        let own = rig
            .root()
            .join("opencode2-server/data/opencode/opencode.db");
        fs::create_dir_all(own.parent().unwrap()).unwrap();
        fs::hard_link(&rig.location, own).unwrap();
        assert_eq!(
            rig.serve(request("opencode2", OC_ID, "own"))
                .await
                .unwrap_err()
                .code,
            "not_found"
        );
        assert!(rig.hosts.posted.lock().unwrap().is_empty());
    }
}
