//! `session.export`: hand a session's history to Broca, CortexKit's own model runner, so
//! core can move a head there. Core holds the head (it sends nothing more), calls this op
//! on the session's owner route, and passes the file it names to Broca's `session.import`,
//! which checks the digest before reading and deletes the file once the session it fed is
//! durable. This is a Thalamus extension of the runner role, not an llm-runner op.
//!
//! The op writes three files into Broca's import folder,
//! `<data home>/cortexkit/broca/import-sources/` (Broca's only default import root):
//!
//! - the host's own history: OpenCode 2's export of the session (`<name>.json`), or a copy
//!   of the Pi journal cut at its last complete line (`<name>.jsonl`), without the messages
//!   the session leaves out, such as the unfinished reply of a stopped run. The live journal
//!   is only ever read;
//! - `<name>.sends.json`, what no transcript holds and the apps show: for each message a
//!   send wrote, its sender, `client_message_id` and marks, and each send that rode a tool
//!   result, listed by the call it rode with the text it carried;
//! - `<name>.calls.json`, each call's message id, host call id, key and the carrier,
//!   schema pin, times and unanswered reason served by reads, omitting facts the runner
//!   does not serve.
//!
//! All are written owner-only under temporary names and renamed into place, the side
//! files first, so a reader never finds a half-written export or an export without its
//! side files. The answer is `{path, sha256, messages | bytes, newest_mid, tag_floor}`;
//! the checksum and count cover the host's export, as before.
//!
//! It is refused, with nothing written, unless the session is held and idle:
//! `session_not_held` while anything is still on its way to the session (a run whose
//! prompt waits to be handed to the host, an ordered send still waiting for the point it
//! may go out at, such as the next tool result, a delivery not yet bound to the message it
//! wrote, a pending plan change, a started head its owner hasn't taken over yet with
//! `session.adopt`, or a moved head's first intake of its history still running), and
//! `session_busy` while a run is active (its prompt is with the host) or the host isn't
//! known to be idle. Both are worth asking again; `detail.condition` names what failed.
//!
//! What the runner holds is checked under the session's lock, together with the newest
//! message and the tag floor the answer names. The host is asked and the file written
//! with the lock released, then the same check is made again under the lock before the
//! files are renamed into place: a send or message that arrived meanwhile refuses the
//! export instead of leaving it short of what the answer names.
use super::*;
use crate::runner::host::{ExportCount, ExportError, HostState};
use cortexkit_role_llm_runner::delivery_order::Mode;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use thalamus_harness::contract::SessionId;

/// The op's name.
pub const SESSION_EXPORT: &str = "session.export";
/// Refused: a run is active, or the host isn't known to be idle.
pub const SESSION_BUSY: &str = "session_busy";
/// Refused: something is still on its way to the session, so its owner isn't holding it.
pub const SESSION_NOT_HELD: &str = "session_not_held";
/// Refused: the session's host can't export what it holds.
pub(crate) const UNSUPPORTED: &str = "unsupported";

/// The folder Broca imports sources from, under the data home every CortexKit store
/// resolves (`XDG_DATA_HOME`, else the platform's data folder), so it is the same folder
/// on every platform Broca reads it on.
pub(super) fn import_folder() -> Result<PathBuf, String> {
    #[cfg(any(test, feature = "test-seams"))]
    if crate::test_seams::on() {
        return Ok(test_folder::shared());
    }
    import_folder_in(Path::new(&cortexkit_store_types::resolve_data_home()))
}

/// [`import_folder`] under the data home `home`.
fn import_folder_in(home: &Path) -> Result<PathBuf, String> {
    // A relative data home would resolve against this process's working folder, which
    // Broca doesn't share: the file would land where Broca never looks.
    if !home.is_absolute() {
        return Err(format!(
            "the data home {} isn't an absolute path",
            home.display()
        ));
    }
    let root = crate::private_fs::resolve_root(home)
        .map_err(|error| format!("resolving data home {}: {error}", home.display()))?;
    Ok(root.join("cortexkit").join("broca").join("import-sources"))
}

/// The import folder, created owner-only when missing. A folder that exists is Broca's
/// and is left as it is.
#[cfg(unix)]
pub(super) fn ensure_folder(folder: &Path) -> Result<(), String> {
    if folder.is_dir() {
        return Ok(());
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(folder)
        .map_err(|error| format!("creating {}: {error}", folder.display()))
}

#[cfg(windows)]
pub(super) fn ensure_folder(folder: &Path) -> Result<(), String> {
    if folder.is_dir() {
        return Ok(());
    }
    broca_owner_only::create_dir_all(folder)
        .map_err(|error| format!("creating {}: {error}", folder.display()))
}

/// Tests point the import folder at their scratch folder, never the person's data home.
#[cfg(any(test, feature = "test-seams"))]
pub mod test_folder {
    use std::path::PathBuf;
    static FOLDER: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

    /// The folder every export in this test process writes to: the first test to ask
    /// sets it, so tests running side by side share it and tell their files apart by
    /// name.
    pub fn shared() -> PathBuf {
        FOLDER
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert_with(|| {
                let home = crate::tests::scratch::scratch("session-export");
                super::import_folder_in(&home).unwrap()
            })
            .clone()
    }

    /// The files of `session`'s exports in the shared folder, staged or published: an
    /// export's name holds its session id between dashes.
    pub fn written(session: &str) -> Vec<String> {
        let marker = format!("-{session}-");
        std::fs::read_dir(shared())
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                    .filter(|name| name.contains(&marker))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The highest `§N§` number prefixed to a part in `text`, a model request as the
    /// model received it: a number the model was shown.
    pub fn highest_prefixed(text: &str) -> Option<u64> {
        text.split('\u{a7}')
            .collect::<Vec<_>>()
            .windows(2)
            .filter_map(|pair| pair[1].parse::<u64>().ok())
            .max()
    }
}

/// A file staged in the import folder under a temporary name: owner-only, created new
/// (never over an existing file or through a link), hashed as it is written. A host
/// writes its export into it; the runner then renames it into place. Dropped before
/// that, it is removed, so a refused or failed export leaves nothing behind.
pub struct ExportFile {
    file: Option<std::fs::File>,
    staged: PathBuf,
    digest: Sha256,
    bytes: u64,
    /// The messages in the harness's store that the session leaves out
    /// ([`Runner::excluded_host_messages`]).
    left_out: BTreeSet<String>,
}

impl ExportFile {
    /// The ids of the messages the host has to leave out of what it writes here: no read of
    /// the session serves them and its model never gets them, so neither may what goes on
    /// with it from this file.
    pub fn left_out(&self) -> &BTreeSet<String> {
        &self.left_out
    }

    pub(super) fn stage(folder: &Path, name: &str) -> std::io::Result<Self> {
        let staged = folder.join(format!(".{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
        #[cfg(unix)]
        let mut options = std::fs::OpenOptions::new();
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = options.open(&staged)?;
        Ok(Self {
            file: Some(file),
            staged,
            digest: Sha256::new(),
            bytes: 0,
            left_out: BTreeSet::new(),
        })
    }

    /// Append `bytes` to the file.
    pub fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| std::io::Error::other("the staged export was already finished"))?;
        file.write_all(bytes)?;
        self.digest.update(bytes);
        self.bytes += bytes.len() as u64;
        Ok(())
    }

    /// Flush the file to disk and answer its digest, as lowercase hex, and size.
    pub(super) fn finish(&mut self) -> std::io::Result<(String, u64)> {
        if let Some(file) = self.file.take() {
            file.sync_all()?;
        }
        let digest = std::mem::take(&mut self.digest).finalize();
        Ok((hex(&digest), self.bytes))
    }

    /// Rename the finished file to `to`, after which dropping it removes nothing.
    pub(super) fn publish(mut self, to: &Path) -> std::io::Result<()> {
        std::fs::rename(&self.staged, to)?;
        self.staged = PathBuf::new();
        Ok(())
    }

    pub(super) fn reopen(&self) -> std::io::Result<std::fs::File> {
        crate::private_fs::open_regular(&self.staged)
    }
}

impl Drop for ExportFile {
    fn drop(&mut self) {
        if !self.staged.as_os_str().is_empty() {
            let _ = super::harness_move::files::remove_file(&self.staged);
        }
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl ExportFile {
    /// A file staged in `folder`, for a test of what a host writes into one.
    pub fn stage_for_test(folder: &Path) -> Self {
        Self::stage(folder, "test").unwrap()
    }

    /// [`Self::stage_for_test`], for a session that leaves out `left_out`.
    pub fn leaving_out_for_test(folder: &Path, left_out: &[&str]) -> Self {
        let mut file = Self::stage_for_test(folder);
        file.left_out = left_out.iter().map(|id| (*id).to_owned()).collect();
        file
    }

    /// What was written into the staged file so far, read back from disk.
    pub fn written_for_test(&self) -> Vec<u8> {
        std::fs::read(&self.staged).unwrap()
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Make the folder's entries durable: a rename is only on disk once its folder is.
pub(super) fn sync_folder(folder: &Path) {
    #[cfg(unix)]
    if let Ok(folder) = std::fs::File::open(folder) {
        let _ = folder.sync_all();
    }
    #[cfg(not(unix))]
    let _ = folder;
}

/// What the answer and the side file name, read under the session's lock. The export is
/// published only if a second read, after the host wrote it, finds the same.
#[derive(Clone, Debug, PartialEq)]
struct Snapshot {
    newest_mid: Option<String>,
    tag_floor: Option<u64>,
    rows: Vec<Value>,
    calls: Vec<Value>,
}

fn refused(code: &str, condition: &str, message: &str, more: Option<(&str, &str)>) -> Refusal {
    let mut detail = json!({ "condition": condition });
    if let Some((name, value)) = more {
        detail[name] = json!(value);
    }
    Refusal::new(code, message, Some(detail))
}

fn not_held(condition: &str, message: &str) -> Refusal {
    refused(SESSION_NOT_HELD, condition, message, None)
}

fn busy(condition: &str, message: &str) -> Refusal {
    refused(SESSION_BUSY, condition, message, None)
}

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal::transient(&format!("the session couldn't be exported: {error}"))
}

/// Whether `send` is an ordered send still waiting to be delivered: for its boundary, or
/// for the receipt that confirms a steer handed to the host. `session.send_status` answers
/// `pending` for exactly these.
fn waiting(send: &SendRecord) -> bool {
    use cortexkit_role_llm_runner::send::delivered_as;
    let unconfirmed = send
        .delivered
        .as_ref()
        .is_none_or(|delivered| delivered.r#as == delivered_as::PENDING);
    send.state == SendState::Accepted
        && send.ordered.is_some()
        && unconfirmed
        && (send.delivery.is_empty()
            || send.delivery == "steer"
            || super::answer_notes::is_in_answer(send))
}

/// The module that sent `send`, as the daemon attested it.
fn sender_of(send: &SendRecord) -> Option<&str> {
    send.ordered
        .as_ref()
        .map(|order| order.sender.as_str())
        .or(send.sender.as_deref())
}

/// The members every side-file row carries: the caller's own send id, its sender, the
/// caller's `client_message_id`, the display marks and the plan template it was rendered
/// from.
fn row_facts(send: &SendRecord, sender: &str) -> Map<String, Value> {
    let mut row = Map::new();
    row.insert("send_id".into(), json!(super::notices::wire_send_id(send)));
    if let Some(id) = &send.client_message_id {
        row.insert("client_message_id".into(), json!(id));
    }
    row.insert("sender".into(), json!(sender));
    if !unmarked(&send.marks) {
        row.insert(
            "marks".into(),
            serde_json::to_value(&send.marks).expect("message marks are JSON"),
        );
    }
    if let Some(template) = send.ordered.as_ref().and_then(|o| o.template.as_ref()) {
        row.insert("template".into(), json!(template));
    }
    row
}

/// How a send that wrote a message of its own was delivered, in the side file's terms.
/// `None` for one that wrote none: a ride or a turn note.
fn delivered_as(send: &SendRecord) -> Option<&'static str> {
    match send.ordered.as_ref() {
        Some(order) => match order.landed_as? {
            Mode::Steer => Some(Mode::Steer.as_str()),
            Mode::IdleStart => Some(Mode::IdleStart.as_str()),
            // A ride or a turn note wrote no message; a mode this build doesn't know
            // isn't one the side file can name.
            _ => None,
        },
        // A plain send: a steer joins the running turn; a queued or interrupting send is a
        // person's plain turn, which carries no delivery order.
        None if send.delivery == "steer" => Some("steer"),
        None => Some("queue"),
    }
}

/// The side file's rows for `sends`, oldest first: one per send of the session's current
/// history line that wrote a message `held` still finds (by `mid`), and one per send that
/// rode a tool result in such a message (by the carrying call's `call_key`, the key
/// `call_key` serves it under, with the text it carried). `mid_of` names the message a
/// send wrote, from its delivery's receipt.
///
/// A turn note (`turn_system_cleared` or `turn_system`) is left out: it is shown only until
/// the next user message, and an export happens only while the session is idle, so the
/// first request after the move starts with a new user message and would never show it
/// again. Listing it as a ride would make text the model saw for one turn a lasting part
/// of the history.
fn side_rows(
    call_key: impl Fn(&super::tool_result::Landing) -> String,
    lineage: &str,
    sends: &[SendRecord],
    mid_of: impl Fn(&SendRecord) -> Option<String>,
    held: impl Fn(&str) -> bool,
) -> Vec<Value> {
    let mut rows = Vec::new();
    for send in sends
        .iter()
        .filter(|send| send.lineage == lineage && send.state == SendState::Accepted)
    {
        let Some(sender) = sender_of(send) else {
            continue;
        };
        let landing = send.ordered.as_ref().and_then(|o| o.tool_result.as_ref());
        if let Some(landing) = landing {
            if super::turn_notes::is_note(send) || !held(&landing.mid) {
                continue;
            }
            let mut row = Map::new();
            row.insert("call_key".into(), json!(call_key(landing)));
            row.extend(row_facts(send, sender));
            row.insert("delivered_as".into(), json!(Mode::ToolResult.as_str()));
            row.insert(
                "text".into(),
                json!(landing
                    .rendered
                    .strip_prefix(super::tool_result::SEPARATOR)
                    .unwrap_or(&landing.rendered)),
            );
            rows.push(Value::Object(row));
            continue;
        }
        let Some(delivered_as) = delivered_as(send) else {
            continue;
        };
        let Some(mid) = mid_of(send).filter(|mid| held(mid)) else {
            continue;
        };
        let mut row = Map::new();
        row.insert("mid".into(), json!(mid));
        row.extend(row_facts(send, sender));
        row.insert("delivered_as".into(), json!(delivered_as));
        rows.push(Value::Object(row));
    }
    rows
}

/// A call side-file row contains frozen facts and the call's explicit host locators.
/// The key is opaque: neither locator is obtained by splitting or interpreting it.
/// Imported calls can share a key with a call minted here, so deduplicate by carrier too.
pub fn call_row(
    mid: &str,
    served: &Value,
    seen: &mut std::collections::HashSet<(String, String)>,
) -> Option<Value> {
    let key = served["call_key"].as_str()?;
    let tool_call_id = served["tool_call_id"].as_str()?;
    let carrier = served["call_carrier"]
        .as_str()
        .unwrap_or("thalamus-harness");
    if !seen.insert((carrier.to_owned(), key.to_owned())) {
        return None;
    }
    let mut row: Map<String, Value> = [
        "call_key",
        "call_carrier",
        "schema_pin",
        "started_at",
        "finished_at",
        "unanswered",
    ]
    .into_iter()
    .filter_map(|name| {
        served
            .get(name)
            .map(|value| (name.to_owned(), value.clone()))
    })
    .collect();
    row.insert("mid".into(), json!(mid));
    row.insert("tool_call_id".into(), json!(tool_call_id));
    Some(Value::Object(row))
}

/// The name all files share: the module, the session and a fresh id, in characters any
/// file system takes, so two exports of one session never meet.
fn export_name(harness: &str, session: &str) -> String {
    let clean: String = session
        .chars()
        .take(64)
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!(
        "{}-{clean}-{}",
        crate::runner_module(harness),
        uuid::Uuid::new_v4().simple()
    )
}

/// `file` finished on a blocking thread: flushed to disk, with its digest and size.
async fn finish(mut file: ExportFile) -> Result<(ExportFile, String, u64), Refusal> {
    tokio::task::spawn_blocking(move || {
        let finished = file.finish();
        finished.map(|(sha256, bytes)| (file, sha256, bytes))
    })
    .await
    .map_err(unavailable)?
    .map_err(unavailable)
}

impl Runner {
    /// `session.export {session_ref}`, admitted to the session's owner alone.
    pub(super) async fn export(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        #[derive(Deserialize)]
        struct Request {
            session_ref: String,
        }
        let request: Request = decode_strict(params, &["session_ref"])?;
        let reference = binding.session_ref()?;
        if request.session_ref != reference {
            return Err(Refusal::invalid("session_ref"));
        }
        let (session, mut before) = {
            let _guard = self.lock(&reference).await;
            self.export_admit(binding, &reference)?
        };
        // The walk over the history for the call facts reads host bodies, so it runs
        // without the session's lock: the snapshot taken under the lock before publishing
        // walks again and must equal this one, so a change in between is still refused.
        before.calls = self.export_calls(&reference, &session).await?;
        let host = self.host_for(&session).map_err(unavailable)?;
        let native = session
            .host
            .as_ref()
            .map(|handle| handle.id.clone())
            .ok_or_else(|| not_held("no_host", "the session has no host session"))?;
        self.require_idle(host, &session.key, &native).await?;

        let folder = import_folder().map_err(unavailable)?;
        ensure_folder(&folder).map_err(unavailable)?;
        let name = export_name(&session.harness, &session.session);
        let mut staged = ExportFile::stage(&folder, &name).map_err(unavailable)?;
        staged.left_out = self
            .excluded_host_messages(&reference)
            .map_err(unavailable)?;
        let (file, made) = host
            .export(
                &session.key,
                &native,
                session.content.as_ref(),
                before.newest_mid.as_deref(),
                staged,
            )
            .await
            .map_err(export_refusal)?;
        let (file, sha256, bytes) = finish(file).await?;
        let mut sends =
            ExportFile::stage(&folder, &format!("{name}.sends")).map_err(unavailable)?;
        sends
            .write_all(&serde_json::to_vec(&before.rows).expect("side-file rows are JSON"))
            .map_err(unavailable)?;
        let (sends, _, _) = finish(sends).await?;
        let mut calls =
            ExportFile::stage(&folder, &format!("{name}.calls")).map_err(unavailable)?;
        calls
            .write_all(
                &serde_json::to_vec(&json!({"calls": before.calls})).expect("call facts are JSON"),
            )
            .map_err(unavailable)?;
        let (calls, _, _) = finish(calls).await?;

        // Look again before publishing: whatever arrived while the host wrote would be
        // missing from the export or the side file.
        self.catch_up(&reference).await;
        self.require_idle(host, &session.key, &native).await?;
        let _guard = self.lock(&reference).await;
        let (_, after) = self.export_snapshot(binding, &reference).await?;
        if after != before {
            return Err(not_held(
                "changed_during_export",
                "the session changed while it was exported",
            ));
        }
        let path = folder.join(format!("{name}.{}", made.extension));
        let sends_path = folder.join(format!("{name}.sends.json"));
        let calls_path = folder.join(format!("{name}.calls.json"));
        sends.publish(&sends_path).map_err(unavailable)?;
        if let Err(error) = calls.publish(&calls_path) {
            let _ = super::harness_move::files::remove_file(&sends_path);
            return Err(unavailable(error));
        }
        if let Err(error) = file.publish(&path) {
            let _ = super::harness_move::files::remove_file(&sends_path);
            let _ = super::harness_move::files::remove_file(&calls_path);
            return Err(unavailable(error));
        }
        sync_folder(&folder);
        tracing::info!(target: "runner", session = %reference, path = %path.display(), bytes,
            "the session was exported for a move");
        let mut reply = json!({
            "path": path.to_string_lossy(),
            "sha256": sha256,
            "newest_mid": before.newest_mid,
            "tag_floor": before.tag_floor,
        });
        match made.count {
            ExportCount::Messages(messages) => reply["messages"] = json!(messages),
            ExportCount::Bytes => reply["bytes"] = json!(bytes),
        }
        Ok(reply)
    }

    /// The session as its owner holds it, refused unless it is held and no run is active,
    /// with what the export answers: the newest message the runner stored, the tag floor,
    /// the side file's rows and the call facts. Called under the session's lock.
    async fn export_snapshot(
        &self,
        binding: &Binding,
        reference: &str,
    ) -> Result<(SessionRecord, Snapshot), Refusal> {
        let (session, mut snapshot) = self.export_admit(binding, reference)?;
        snapshot.calls = self.export_calls(reference, &session).await?;
        Ok((session, snapshot))
    }

    /// [`Self::export_snapshot`] without the call facts, which walk the whole history.
    /// Called under the session's lock.
    fn export_admit(
        &self,
        binding: &Binding,
        reference: &str,
    ) -> Result<(SessionRecord, Snapshot), Refusal> {
        let session = self
            .owned(binding)?
            .ok_or_else(|| not_held("no_session", "the runner holds no such session"))?;
        if let Some(expired_at) = session.expired_at {
            return Err(Refusal::expired(expired_at));
        }
        if session.ended_reason.is_some() {
            return Err(not_held("ended", "the session has ended"));
        }
        if session.awaiting_adopt {
            return Err(not_held(
                "awaiting_adopt",
                "the session hasn't been adopted yet",
            ));
        }
        if self.intake_running(reference) {
            return Err(not_held(
                "history_intake",
                "the session's history is still being taken in",
            ));
        }
        if session.change.pending.is_some() {
            return Err(not_held(
                "plan_change_pending",
                "a plan change waits to be applied",
            ));
        }
        let (runs, sends, unbound, newest_mid) = self.store.snapshot(reference, |tx| {
            // Admission reads only each run's state: its summary, not its calls.
            let runs: Vec<RunRecord> = tx.run_summaries()?;
            let sends: Vec<SendRecord> = tx.sends()?;
            Ok((
                runs,
                sends,
                tx.delivery_awaiting_binding()?,
                tx.newest_host_mid(&session.lineage)?,
            ))
        })?;
        if let Some(run) = runs.iter().find(|run| run.state == "active") {
            return Err(refused(
                SESSION_BUSY,
                "run_active",
                "a run is active",
                Some(("run_id", run.run_id.as_str())),
            ));
        }
        // A run whose prompt the host already has is running there, though no step has
        // confirmed its landing yet (Pi confirms it only once the turn's entries are
        // written): `session.send_status` answers it `active` too. One whose prompt still
        // waits in the ledger is on its way to the session.
        let handed = |run: &RunRecord| {
            sends
                .iter()
                .find(|send| send.send_id == run.send_id)
                .is_some_and(|send| self.handed(send))
        };
        let pending: Vec<&RunRecord> = runs.iter().filter(|run| run.state == "pending").collect();
        if let Some(run) = pending.iter().find(|run| handed(run)) {
            return Err(refused(
                SESSION_BUSY,
                "run_active",
                "a run is active",
                Some(("run_id", run.run_id.as_str())),
            ));
        }
        if let Some(run) = pending.first() {
            return Err(refused(
                SESSION_NOT_HELD,
                "run_pending",
                "a run waits for its prompt to land",
                Some(("run_id", run.run_id.as_str())),
            ));
        }
        if let Some(send) = sends.iter().find(|send| waiting(send)) {
            let send_id = super::notices::wire_send_id(send);
            return Err(refused(
                SESSION_NOT_HELD,
                "send_waiting",
                "a send waits to be delivered",
                Some(("send_id", send_id.as_str())),
            ));
        }
        if unbound {
            return Err(not_held(
                "delivery_unbound",
                "a delivery handed to the host isn't bound to its message yet",
            ));
        }
        let rows = self.export_rows(reference, &session, &sends)?;
        let tag_floor = self.tag_floor(reference, &session)?;
        Ok((
            session,
            Snapshot {
                newest_mid,
                tag_floor,
                rows,
                calls: Vec::new(),
            },
        ))
    }

    /// Freeze the same per-call facts as reads, in current-history order. In particular,
    /// neither a missing schema pin nor a missing time is inferred from another fact.
    pub async fn export_calls(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<Vec<Value>, Refusal> {
        use super::store::entries::MAX_ENTRY_BYTES;
        #[cfg(any(test, feature = "test-seams"))]
        super::tests_sweep_cost::count(
            "export walks under the session lock",
            usize::from(self.try_lock_quiet(reference).is_none()),
        );
        let mut calls = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut next = 0;
        loop {
            let page = self
                .store
                .entry_page_later(reference, &session.lineage, next, 128, MAX_ENTRY_BYTES)
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for entry in page.entries {
                next = entry.ordinal + 1;
                let mut parsed = super::read::parse_indexed(vec![(
                    entry.mid.clone(),
                    serde_json::value::RawValue::from_string(entry.raw.clone())
                        .map_err(unavailable)?,
                )]);
                let row = parsed
                    .pop()
                    .ok_or_else(|| unavailable("an export entry is not a message"))?;
                let message = serde_json::from_str(row.raw.get()).map_err(unavailable)?;
                let facts = self.beside(
                    reference,
                    session,
                    entry.ordinal,
                    &row.id,
                    &row.role,
                    &message,
                    entry.run_id.as_deref(),
                    super::read::ReadOptions {
                        display_facts: true,
                        ..Default::default()
                    },
                )?;
                for time in facts.tool_times {
                    let served = serde_json::to_value(time).expect("tool times are JSON");
                    if let Some(call) = call_row(&row.id, &served, &mut seen) {
                        calls.push(call);
                    }
                }
            }
        }
        Ok(calls)
    }

    /// The side file's rows ([`side_rows`]), each message looked up in the session's
    /// current history.
    fn export_rows(
        &self,
        reference: &str,
        session: &SessionRecord,
        sends: &[SendRecord],
    ) -> Result<Vec<Value>, Refusal> {
        let mid_of = |send: &SendRecord| -> Option<String> {
            let receipt = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))
                .ok()??;
            Some(receipt.host_metadata?.message_id.0)
        };
        // Every message a row would name, looked up in one read.
        let mut named: Vec<String> = Vec::new();
        for send in sends.iter().filter(|send| send.lineage == session.lineage) {
            match send.ordered.as_ref().and_then(|o| o.tool_result.as_ref()) {
                Some(landing) => named.push(landing.mid.clone()),
                None => named.extend(mid_of(send)),
            }
        }
        let named: Vec<&str> = named.iter().map(String::as_str).collect();
        let held: std::collections::HashSet<String> = self
            .store
            .snapshot(reference, |tx| {
                tx.entry_indexes_by_mid(&session.lineage, &named)
            })?
            .into_iter()
            .map(|entry| entry.mid)
            .collect();
        // The key each ride's carrying call is served under, looked up in one read.
        let keys = super::call_identity::CallKeys::of(session);
        let served: std::collections::HashMap<(String, String), String> =
            self.store.snapshot(reference, |tx| {
                let index = super::call_identity::index_of(tx);
                let mut served = std::collections::HashMap::new();
                for landing in sends
                    .iter()
                    .filter(|send| send.lineage == session.lineage)
                    .filter_map(|send| send.ordered.as_ref()?.tool_result.as_ref())
                {
                    let keyed =
                        super::notices::served_call(&keys, &index, &session.harness, landing)?;
                    served.insert((landing.mid.clone(), landing.call_key.clone()), keyed.key);
                }
                Ok(served)
            })?;
        Ok(side_rows(
            |landing| {
                served
                    .get(&(landing.mid.clone(), landing.call_key.clone()))
                    .cloned()
                    .unwrap_or_else(|| landing.call_key.clone())
            },
            &session.lineage,
            sends,
            mid_of,
            |mid| held.contains(mid),
        ))
    }

    /// The highest part number the session's model requests were shown, which Broca
    /// numbers the imported parts above: the highest the runner recorded showing on a
    /// request that asked it (messages since undone included), the highest its index gives
    /// a message of the current line (a request that went out without asking records
    /// nothing, and shows numbers up to its newest message), and for a head moved here, at
    /// least the checkpoint its provider numbered its old host's history up to. A number
    /// shown only by such a request on a message an undo has since removed is not counted.
    /// `None` for a session whose requests show no numbers: its plan names no compaction
    /// provider, or no request has been numbered yet.
    pub(super) fn tag_floor(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<Option<u64>, Refusal> {
        if session.compaction.is_none() {
            return Ok(None);
        }
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let shown = compaction
            .sessions
            .highest_shown_number(reference)
            .map_err(unavailable)?;
        let given = self
            .store
            .read(reference, |tx| tx.highest_given())
            .map_err(unavailable)?;
        let checkpoint = compaction
            .sessions
            .moved(reference)
            .map_err(unavailable)?
            .map(|moved| moved.checkpoint);
        Ok(shown.max(given).max(checkpoint))
    }

    /// Refused unless the host reports the session idle. A host that can't say is taken
    /// as busy: an export taken while a turn may be writing could miss its end.
    pub(super) async fn require_idle(
        &self,
        host: &Arc<dyn host::Host>,
        key: &str,
        native: &SessionId,
    ) -> Result<(), Refusal> {
        match host.state(key, native).await {
            Ok((HostState::Idle, _)) => Ok(()),
            Ok((HostState::Busy, _)) => Err(busy("host_busy", "the host is running a turn")),
            Ok((HostState::Ended, _)) => Err(not_held("ended", "the host has ended the session")),
            Ok((HostState::Unknown, _)) | Err(_) => Err(busy(
                "host_state_unknown",
                "the host can't say whether the session is idle",
            )),
        }
    }
}

pub(super) fn export_refusal(error: ExportError) -> Refusal {
    match error {
        ExportError::Unsupported => Refusal::new(
            UNSUPPORTED,
            "this session's host can't export its history",
            None,
        ),
        ExportError::Gone => not_held("host_gone", "the host no longer holds the session"),
        ExportError::Changed => busy(
            "history_changed",
            "the host's history changed while it was exported",
        ),
        ExportError::Unavailable(error) => unavailable(error),
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub mod tests;

/// Simulate a call dispatched before schema pins were retained, without changing the
/// host transcript. Only the scratch runner database made by the test is opened here.
#[cfg(any(test, feature = "test-seams"))]
pub fn forget_test_pin(database: &Path, reference: &str, key: &str) {
    let db = rusqlite::Connection::open(database).unwrap();
    let changed = db
        .execute(
            "DELETE FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key IN (?2,?3)",
            rusqlite::params![reference, key, key.rsplit('/').next().unwrap()],
        )
        .unwrap();
    assert_eq!(changed, 1, "no dispatch to forget: {key}");
}

/// Compare the side file independently against reads and the native export's calls.
#[cfg(any(test, feature = "test-seams"))]
pub async fn assert_exported_calls(
    runner: &Runner,
    binding: &Binding,
    reply: &Value,
    native: &[Value],
) -> Vec<Value> {
    let path = PathBuf::from(reply["path"].as_str().unwrap());
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let side: Value = serde_json::from_slice(
        &std::fs::read(path.with_file_name(format!("{stem}.calls.json"))).unwrap(),
    )
    .unwrap();
    assert_eq!(side.as_object().unwrap().len(), 1, "{side}");
    let calls = side["calls"].as_array().unwrap();
    let mut expected = Vec::new();
    let mut from = 0;
    loop {
        let params = json!({"from_ordinal": from, "limit": 100, "include_display_facts": true});
        let page = runner.read(binding, &params).await.unwrap();
        let page: Value = serde_json::from_str(&page).unwrap();
        for message in page["messages"].as_array().unwrap() {
            for time in message["tool_times"].as_array().into_iter().flatten() {
                if !time["call_key"].is_string() {
                    continue;
                }
                let mut time = time.as_object().unwrap().clone();
                time.insert("mid".into(), message["mid"].clone());
                expected.push(Value::Object(time));
            }
        }
        match page["next_from_ordinal"].as_u64() {
            Some(next) => from = next,
            None => break,
        }
    }
    assert_eq!(*calls, expected, "export facts differ from session.read");
    // Locate calls in the actual native file, without deriving or interpreting keys.
    let mut held = Vec::new();
    for message in native {
        let content = message["content"]
            .as_array()
            .or_else(|| message["message"]["content"].as_array());
        for tool in content
            .into_iter()
            .flatten()
            .filter(|tool| matches!(tool["type"].as_str(), Some("tool" | "toolCall")))
        {
            held.push((message["id"].clone(), tool["id"].clone()));
        }
    }
    for call in calls {
        assert!(
            call["mid"].is_string() && call["tool_call_id"].is_string(),
            "{call}"
        );
        assert!(
            call.as_object().unwrap().keys().all(|name| matches!(
                name.as_str(),
                "mid"
                    | "tool_call_id"
                    | "call_key"
                    | "call_carrier"
                    | "schema_pin"
                    | "started_at"
                    | "finished_at"
                    | "unanswered"
            )),
            "{call}"
        );
        assert_eq!(
            held.iter()
                .filter(|(mid, id)| *mid == call["mid"] && *id == call["tool_call_id"])
                .count(),
            1,
            "locator does not identify exactly one native exported call: {call}"
        );
    }
    let mut seen = std::collections::HashSet::new();
    for call in calls {
        assert!(
            seen.insert((
                call["call_carrier"].as_str().unwrap_or("thalamus-harness"),
                call["call_key"].as_str().unwrap()
            )),
            "duplicate call: {call}"
        );
    }
    calls.clone()
}

/// Record a real export into `THALAMUS_RECORD_DIR` (a folder relative to the repository
/// root), under `host/`: the export as `export.<extension>`, its side file as
/// `export.sends.json`, its call facts as `export.calls.json` and the answer as
/// `reply.json`. Each folder of `scratch` is
/// written as `/scratch` and the repository's own folder as `/repo` (Pi's system entry
/// names its documentation there), so no test machine's paths are kept; the answer's
/// `path` names the file as Broca's import folder would hold it, and its digest (and a
/// journal copy's size) are taken again over the bytes recorded, so the sample checks as
/// a real one. Nothing is recorded when the variable is unset.
#[cfg(any(test, feature = "test-seams"))]
pub fn record_sample(host: &str, reply: &Value, scratch: &[&Path]) {
    let Some((repo, dir)) = sample_folder(host) else {
        return;
    };
    let path = PathBuf::from(reply["path"].as_str().unwrap());
    let extension = path.extension().unwrap().to_str().unwrap().to_owned();
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let side = path.with_file_name(format!("{stem}.sends.json"));
    let scrub = |file: &Path| scrub_sample(std::fs::read(file).unwrap(), &repo, scratch);
    let export = scrub(&path);
    std::fs::write(dir.join(format!("export.{extension}")), &export).unwrap();
    std::fs::write(dir.join("export.sends.json"), scrub(&side)).unwrap();
    let calls = path.with_file_name(format!("{stem}.calls.json"));
    std::fs::write(dir.join("export.calls.json"), scrub(&calls)).unwrap();
    let mut reply = reply.clone();
    reply["path"] = json!(format!(
        "/data/cortexkit/broca/import-sources/export.{extension}"
    ));
    reply["sha256"] = json!(hex(&Sha256::digest(&export)));
    if reply.get("bytes").is_some() {
        reply["bytes"] = json!(export.len());
    }
    std::fs::write(
        dir.join("reply.json"),
        serde_json::to_string_pretty(&reply).unwrap() + "\n",
    )
    .unwrap();
}

/// Records the session's `session.entries` beside its sample, as `provider` (the session's
/// compaction provider) reads it: full detail from the first entry on, a page at a time
/// following `next_after`, each page's answer written as the runner served it (the
/// `result` member of the wire reply) to `entries-<n>.json`, numbered from 1. They are
/// scrubbed as the export is, so the entries and the export a reader imports name the same
/// folders. Nothing is recorded when `THALAMUS_RECORD_DIR` is unset.
#[cfg(any(test, feature = "test-seams"))]
pub async fn record_entries(runner: &Runner, provider: &Binding, host: &str, scratch: &[&Path]) {
    use cortexkit_role_compaction::read::{Detail, ReadRequest, Select};
    let Some((repo, dir)) = sample_folder(host) else {
        return;
    };
    let mut after_ordinal = None;
    for page in 1.. {
        let select = Select::After {
            after_ordinal,
            limit: None,
        };
        let params = serde_json::to_value(ReadRequest::new(select, Detail::Full)).unwrap();
        let body = json!({"method": "session.entries", "params": params}).to_string();
        let served = Box::pin(runner.dispatch(provider, body.as_bytes()))
            .await
            .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
        std::fs::write(
            dir.join(format!("entries-{page}.json")),
            scrub_sample(served.clone().into_bytes(), &repo, scratch),
        )
        .unwrap();
        let answer: Value = serde_json::from_str(&served).unwrap();
        match answer["next_after"].as_u64() {
            Some(next) => after_ordinal = Some(next),
            None => break,
        }
    }
}

/// The repository's root and the folder `host`'s sample is recorded in, made if missing,
/// or nothing when `THALAMUS_RECORD_DIR` is unset.
#[cfg(any(test, feature = "test-seams"))]
fn sample_folder(host: &str) -> Option<(PathBuf, PathBuf)> {
    let dir = std::env::var_os("THALAMUS_RECORD_DIR")?;
    let repo = std::fs::canonicalize(
        PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../.."),
    )
    .unwrap();
    let dir = repo.join(dir).join(host);
    std::fs::create_dir_all(&dir).unwrap();
    Some((repo, dir))
}

/// `bytes` with each of the test's `scratch` folders written as `/scratch` and the
/// repository's own folder as `/repo`.
#[cfg(any(test, feature = "test-seams"))]
pub(crate) fn scrub_sample(bytes: Vec<u8>, repo: &Path, scratch: &[&Path]) -> Vec<u8> {
    let mut text = String::from_utf8(bytes).unwrap();
    for folder in scratch {
        text = text.replace(folder.to_str().unwrap(), "/scratch");
    }
    text.replace(repo.to_str().unwrap(), "/repo").into_bytes()
}
