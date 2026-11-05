//! Output references are resolved at intake against the writing request, never on reads.
use super::{store, Binding, Refusal, Runner, SessionRecord};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::{ops, output_refs as wire};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Mutex, Weak};
use std::time::Duration;

pub(crate) type Catalog = BTreeMap<String, Vec<wire::ReferenceSlot>>;

fn mint() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn target(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
    id: &str,
) -> rusqlite::Result<Option<wire::Target>> {
    let Some((index, part)) = id
        .parse::<usize>()
        .ok()
        .and_then(|index| Some((index, message["parts"].get(index)?)))
    else {
        return Ok(None);
    };
    let key = index.to_string();
    if part["type"] != "tool" {
        return Ok(Some(wire::Target::text(key, Vec::new())));
    }
    let state = &part["state"];
    if !matches!(state["status"].as_str(), Some("completed" | "error")) {
        return Ok(None);
    }
    let Some(call_key) = super::call_identity::key(part) else {
        return Ok(None);
    };
    let name = part["tool"].as_str().unwrap_or_default();
    let mut result = wire::Target::text(
        key,
        state["output"]
            .as_str()
            .or_else(|| state["error"].as_str())
            .unwrap_or_default()
            .as_bytes()
            .to_vec(),
    );
    result.call_key = Some(call_key.to_owned());
    result.tool = Some(name.to_owned());
    result.provider = tx
        .call_dispatch(call_key)?
        .map(|(provider, _)| provider)
        .or_else(|| {
            session
                .registrations
                .iter()
                .find(|registration| registration.names.iter().any(|n| n == name))
                .map(|r| r.module_id.clone())
        });
    if result.content.is_empty() {
        if let Some((mime, content)) = state["attachments"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|attachment| {
                let (mime, bytes) = attachment["url"]
                    .as_str()
                    .and_then(crate::runner::descriptor::data_url)?;
                let mime = attachment["mime"].as_str().unwrap_or(mime);
                mime.starts_with("image/").then(|| (mime.to_owned(), bytes))
            })
        {
            result.content = content;
            result = result.with_image(mime);
        }
    }
    Ok(Some(result))
}

/// Scan only new, fully written argument sets and (once finished) assistant text.
fn scan(
    message: &Value,
    catalog: &Catalog,
    existing: &[wire::Descriptor],
    targets: &BTreeMap<u64, wire::Target>,
) -> Vec<(Option<String>, wire::Resolution)> {
    let finished =
        message["info"]["time"]["completed"].is_number() || message["info"]["error"].is_object();
    let include_reply = finished && !existing.iter().any(|d| d.call_key.is_none());
    let mut reply = wire::Resolution::new();
    let mut sets = Vec::new();
    for part in message["parts"].as_array().into_iter().flatten() {
        match part["type"].as_str() {
            Some("text") if include_reply => {
                if let Some(text) = part["text"].as_str() {
                    reply.reply(text, targets, &mut mint);
                }
            }
            Some("tool")
                if matches!(
                    part["state"]["status"].as_str(),
                    Some("running" | "completed" | "error")
                ) =>
            {
                let Some(key) = super::call_identity::key(part) else {
                    continue;
                };
                if existing.iter().any(|d| d.call_key.as_deref() == Some(key)) {
                    continue;
                }
                let Some(slots) = part["tool"].as_str().and_then(|name| catalog.get(name)) else {
                    continue;
                };
                let mut call = wire::Resolution::new();
                call.call(&part["state"]["input"], slots, true, targets, &mut mint);
                sets.push((Some(key.to_owned()), call));
            }
            _ => {}
        }
    }
    if include_reply {
        sets.push((None, reply));
    }
    sets
}

/// Resolve in the transaction that first stores a completed message or a written call.
/// Streaming text stays uncommitted; dispatched arguments already form an immutable set.
/// An OpenCode 2 reply is only noted as owing its references here: they are resolved
/// once its batch commits ([`Runner::record_opencode2_output_refs`]).
pub(super) fn record(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
) -> rusqlite::Result<()> {
    if session.harness == crate::opencode2::HARNESS {
        return owe_opencode2(tx, session, message);
    }
    if message["info"]["role"] != "assistant" {
        return Ok(());
    }
    let Some(mid) = message["info"]["id"].as_str() else {
        return Ok(());
    };
    let existing = tx.output_ref_descriptors(mid)?;
    if existing
        .iter()
        .any(|descriptor| descriptor.call_key.is_none())
    {
        return Ok(());
    }
    tx.bind_output_ref_request(mid)?;
    let Some(request) = tx.output_ref_request(mid)? else {
        return Ok(());
    };
    let catalog: Catalog = tx.output_ref_catalog(&request.plan_id)?;
    // A session that shows the model no tags has no numbers to resolve against: each
    // reference is still recorded, unresolved as `unknown_tag` (llm-runner §9.13).
    let wanted: std::collections::BTreeSet<u64> = if request.render_tags {
        scan(message, &catalog, &existing, &BTreeMap::new())
            .iter()
            .flat_map(|(_, resolution)| resolution.records.iter().take(wire::MAX_REFERENCES))
            .filter_map(|record| record.tag.as_deref()?.parse().ok())
            .collect()
    } else {
        Default::default()
    };
    let mut targets = BTreeMap::new();
    let mut sources = BTreeMap::new();
    for number in wanted {
        let Some((source_mid, part)) = request.numbers.get(&number) else {
            continue;
        };
        if !sources.contains_key(source_mid) {
            let source = tx
                .entry_by_mid(&request.lineage, source_mid)?
                .map(|entry| serde_json::from_str::<Value>(&entry.raw))
                .transpose()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            sources.insert(source_mid.clone(), source);
        }
        if let Some(source) = &sources[source_mid] {
            if let Some(target) = target(tx, session, source, part)? {
                targets.insert(number, target);
            }
        }
    }
    for (call_key, resolution) in scan(message, &catalog, &existing, &targets) {
        let mut descriptor = wire::Descriptor::new(mint(), mid, "rich-ui/1", &resolution.records);
        descriptor.call_key = call_key;
        tx.put_output_ref_set(&descriptor, &resolution)?;
    }
    if message["info"]["time"]["completed"].is_number() || message["info"]["error"].is_object() {
        tx.finish_output_ref_request(mid)?;
    }
    Ok(())
}

pub(super) fn unknown() -> Refusal {
    Refusal::new("unknown_ref", "unknown output reference", None)
}

/// Note, with the finished OpenCode 2 reply `message` in the transaction that stores it,
/// that its references are owed, so the work outlives a failure to resolve them and a
/// restart before they are.
fn owe_opencode2(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
) -> rusqlite::Result<()> {
    if message["type"] != "assistant" || !message["time"]["completed"].is_number() {
        return Ok(());
    }
    let Some(mid) = message["id"].as_str() else {
        return Ok(());
    };
    tx.owe_output_refs(
        mid,
        &store::output_refs::Owed {
            created: message["time"]["created"].as_u64(),
            plan_id: session.plan_identity.clone().unwrap_or_default(),
            writing: None,
        },
    )
}

/// What part `part` of an OpenCode 2 message offers a reference: a finished tool call's
/// result (its text, or its first image when it has no text), with the call's key, tool
/// and the module that ran it; any other part resolves with no content, as on OpenCode 1.
/// A part id is a content item's position in an assistant message.
fn opencode2_target(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
    part: &str,
) -> rusqlite::Result<Option<wire::Target>> {
    let item = part
        .parse::<usize>()
        .ok()
        .and_then(|index| message["content"].get(index))
        .filter(|item| item["type"] == "tool");
    let Some(item) = item else {
        return Ok(Some(wire::Target::text(part.to_owned(), Vec::new())));
    };
    let state = &item["state"];
    if !matches!(state["status"].as_str(), Some("completed" | "error")) {
        return Ok(None);
    }
    let Some(call_key) = super::call_identity::opencode2_key(message, item) else {
        return Ok(None);
    };
    let name = item["name"].as_str().unwrap_or_default();
    let blocks = state["content"].as_array().cloned().unwrap_or_default();
    let text: String = blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect();
    let text = if text.is_empty() {
        state["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    } else {
        text
    };
    let mut result = wire::Target::text(part.to_owned(), text.into_bytes());
    result.call_key = Some(call_key.clone());
    result.tool = Some(name.to_owned());
    result.provider = tx
        .call_dispatch(&call_key)?
        .map(|(provider, _)| provider)
        .or_else(|| {
            session
                .registrations
                .iter()
                .find(|registration| registration.names.iter().any(|n| n == name))
                .map(|r| r.module_id.clone())
        });
    if result.content.is_empty() {
        if let Some((mime, bytes)) = blocks.iter().find_map(|block| {
            let mime = block["mime"]
                .as_str()
                .or_else(|| block["mediaType"].as_str())?;
            let bytes = block["data"]
                .as_str()
                .and_then(crate::runner::descriptor::base64_bytes)?;
            mime.starts_with("image/").then(|| (mime.to_owned(), bytes))
        }) {
            result.content = bytes;
            result = result.with_image(mime);
        }
    }
    Ok(Some(result))
}

/// The reference sets of a finished OpenCode 2 assistant message: one per tool call
/// whose tool declares reference slots, scanning those arguments, and one for its reply
/// text when that names a reference. A reply that names none has an empty set, which is
/// never stored: its descriptor is derived from the reply when it is read
/// ([`empty_reply_set`]). `targets` holds what each number the message references
/// resolves to.
fn opencode2_scan(
    message: &Value,
    catalog: &Catalog,
    targets: &BTreeMap<u64, wire::Target>,
) -> Vec<(Option<String>, wire::Resolution)> {
    let mut sets = Vec::new();
    for item in message["content"].as_array().into_iter().flatten() {
        if item["type"] != "tool" {
            continue;
        }
        let Some(key) = super::call_identity::opencode2_key(message, item) else {
            continue;
        };
        let Some(slots) = item["name"].as_str().and_then(|name| catalog.get(name)) else {
            continue;
        };
        let mut call = wire::Resolution::new();
        call.call(&item["state"]["input"], slots, true, targets, &mut mint);
        sets.push((Some(key), call));
    }
    let reply = opencode2_reply(message, targets);
    if !reply.records.is_empty() {
        sets.push((None, reply));
    }
    sets
}

/// The references the reply text of OpenCode 2 message `message` names, in the order
/// its text items hold them, resolved through `targets`.
fn opencode2_reply(message: &Value, targets: &BTreeMap<u64, wire::Target>) -> wire::Resolution {
    let mut reply = wire::Resolution::new();
    for item in message["content"].as_array().into_iter().flatten() {
        if item["type"] == "text" {
            if let Some(text) = item["text"].as_str() {
                reply.reply(text, targets, &mut mint);
            }
        }
    }
    reply
}

/// What the set id of a reply that names no reference starts with, followed by the
/// reply's id. Stored sets have random ids (UUIDs), which never start with it.
const EMPTY_REPLY_SET: &str = "empty-reply:";

/// The descriptor of the empty reference set of OpenCode 2 reply `mid`, whose served
/// body is `message`, when that is the set it has and none is stored: it is a finished
/// assistant message, its reference work is done (the empty set is the one that work
/// found), no set of its reply text is stored (a reply stored before empty sets stopped
/// being written keeps its own), and its text names no reference. Nothing is stored for
/// an empty set, so its id and descriptor are a function of the reply's id, the same at
/// every read. A descriptor over the contract's size limit (a very long message id) is
/// not served.
fn empty_reply_set(
    tx: &store::Tx<'_>,
    mid: &str,
    message: &Value,
) -> rusqlite::Result<Option<wire::Descriptor>> {
    if message["type"] != "assistant"
        || !message["time"]["completed"].is_number()
        || !opencode2_reply(message, &BTreeMap::new())
            .records
            .is_empty()
        || tx.owes_output_refs_for(mid)?
        || tx
            .output_ref_descriptors(mid)?
            .iter()
            .any(|descriptor| descriptor.call_key.is_none())
    {
        return Ok(None);
    }
    let descriptor =
        wire::Descriptor::new(format!("{EMPTY_REPLY_SET}{mid}"), mid, "rich-ui/1", &[]);
    Ok(descriptor.check(&[]).then_some(descriptor))
}

/// The records of the empty set `set_id` names in `session`: none, when the id is an
/// empty reply set's and the session still holds that reply with an empty set. `None`
/// for any other id, which is no set of this session.
fn empty_reply_records(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    set_id: &str,
) -> rusqlite::Result<Option<Vec<wire::Record>>> {
    let Some(mid) = set_id.strip_prefix(EMPTY_REPLY_SET) else {
        return Ok(None);
    };
    if session.harness != crate::opencode2::HARNESS {
        return Ok(None);
    }
    let Some(entry) = tx.entry_by_mid(&session.lineage, mid)? else {
        return Ok(None);
    };
    let message: Value =
        serde_json::from_str(&entry.raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(empty_reply_set(tx, mid, &message)?.map(|_| Vec::new()))
}

/// One reply's reference sets: each tool call's, by call key, and its reply text's.
type Sets = Vec<(Option<String>, wire::Resolution)>;

/// How long owed reference work waits before it is tried again, at first and at most:
/// each failed try doubles the wait.
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MOST: Duration = Duration::from_secs(60);

/// What one runner retries in the background: the sessions whose owed reference work a
/// task is looking after, each with whether more work failed while that task was trying,
/// and whether the runner has taken up the work an earlier process left owed.
struct Retries {
    runner: Weak<Runner>,
    resumed: bool,
    sessions: BTreeMap<String, bool>,
}

/// Every runner's [`Retries`], found by the runner's own reference. A runner that is gone
/// has its entry dropped, so a later runner at the same address starts afresh.
static RETRIES: Mutex<Vec<Retries>> = Mutex::new(Vec::new());

fn retries<T>(runner: &Weak<Runner>, f: impl FnOnce(&mut Retries) -> T) -> T {
    let mut all = RETRIES.lock().unwrap_or_else(|p| p.into_inner());
    all.retain(|entry| entry.runner.strong_count() > 0);
    let at = match all.iter().position(|entry| entry.runner.ptr_eq(runner)) {
        Some(at) => at,
        None => {
            all.push(Retries {
                runner: runner.clone(),
                resumed: false,
                sessions: BTreeMap::new(),
            });
            all.len() - 1
        }
    };
    f(&mut all[at])
}

/// Write the sets each reply in `resolved` resolved to (none for a reply the host no
/// longer has) and clear what it owed, and keep the writing request found for each reply
/// in `kept`. A reply whose work a rewind removed since it was read owes nothing and gets
/// no sets.
fn store_resolved(
    tx: &store::Tx<'_>,
    resolved: &[(String, Option<Sets>)],
    kept: &[(String, store::output_refs::Owed)],
) -> rusqlite::Result<()> {
    for (mid, sets) in resolved {
        if !tx.owes_output_refs_for(mid)? {
            continue;
        }
        for (call_key, resolution) in sets.iter().flatten() {
            let mut descriptor =
                wire::Descriptor::new(mint(), mid, "rich-ui/1", &resolution.records);
            descriptor.call_key = call_key.clone();
            tx.put_output_ref_set(&descriptor, resolution)?;
        }
        tx.finish_output_ref_request(mid)?;
    }
    for (mid, work) in kept {
        tx.still_owe_output_refs(mid, work)?;
    }
    Ok(())
}

impl Runner {
    /// Resolve and record the output references the session's finished OpenCode 2
    /// replies owe. Each reply is noted as owing them in the transaction that stores it,
    /// and owes them until its sets are written. `rows` are the replies the runner just
    /// took in, as the host gave them; any other reply that owes is read back from the
    /// host. A reference resolves only to a number the request that wrote the reply
    /// showed the model, and to the part that number named in that request (llm-runner
    /// `output_refs`); a session without a compaction provider shows no numbers, so its
    /// references stay unresolved. Work that fails is tried again in the background until
    /// it is done, with no new message needed. The first call in a process also takes up
    /// the work an earlier process left in every other session, including sessions that
    /// take in no new message.
    pub(crate) async fn record_opencode2_output_refs(&self, session_ref: &str, rows: &[Value]) {
        if !retries(&self.self_ref, |retries| retries.resumed)
            && self.resume_output_refs(Some(session_ref))
        {
            retries(&self.self_ref, |retries| retries.resumed = true);
        }
        match self.opencode2_output_refs(session_ref, rows).await {
            Ok(true) => {}
            Ok(false) => self.retry_output_refs(session_ref),
            Err(refusal) => {
                tracing::warn!(target: "thalamus-harness.runner", session = %session_ref,
                    code = %refusal.code, message = %refusal.message,
                    "output references were not recorded; they are tried again later");
                self.retry_output_refs(session_ref);
            }
        }
    }

    /// At start: take up the reference work an earlier process left, in every session,
    /// including sessions no host reports anything for until much later.
    pub(crate) fn resume_output_refs_at_start(&self) {
        if self.resume_output_refs(None) {
            retries(&self.self_ref, |retries| retries.resumed = true);
        }
    }

    /// Start a retry for every session but `except` that owes reference work: what a
    /// start does for the work the process before it left. Answers whether the store
    /// could say which sessions those are.
    pub(crate) fn resume_output_refs(&self, except: Option<&str>) -> bool {
        match self.store.output_ref_work_sessions() {
            Ok(sessions) => {
                for session_ref in sessions
                    .iter()
                    .filter(|session_ref| Some(session_ref.as_str()) != except)
                {
                    self.retry_output_refs(session_ref);
                }
                true
            }
            Err(error) => {
                tracing::warn!(target: "thalamus-harness.runner", %error,
                    "the sessions owing output references could not be listed");
                false
            }
        }
    }

    /// Try `session_ref`'s owed reference work again in the background, waiting longer
    /// after each failed try, until none is left. One task looks after a session at a
    /// time; work that fails while it runs makes it try once more before it stops.
    fn retry_output_refs(&self, session_ref: &str) {
        let start = retries(&self.self_ref, |retries| {
            match retries.sessions.get_mut(session_ref) {
                Some(again) => {
                    *again = true;
                    false
                }
                None => {
                    retries.sessions.insert(session_ref.to_owned(), false);
                    true
                }
            }
        });
        if !start {
            return;
        }
        let runner = self.self_ref.clone();
        let session_ref = session_ref.to_owned();
        tokio::spawn(async move {
            let mut wait = RETRY_FIRST;
            loop {
                tokio::time::sleep(wait).await;
                let Some(live) = runner.upgrade() else {
                    return;
                };
                let done = match live.opencode2_output_refs(&session_ref, &[]).await {
                    Ok(done) => done,
                    Err(refusal) => {
                        tracing::warn!(target: "thalamus-harness.runner", session = %session_ref,
                            code = %refusal.code, message = %refusal.message,
                            "output references were not recorded; they are tried again later");
                        false
                    }
                };
                if !done {
                    wait = (wait * 2).min(RETRY_MOST);
                    continue;
                }
                let again = retries(&runner, |retries| {
                    match retries.sessions.get_mut(&session_ref) {
                        Some(again) if *again => {
                            *again = false;
                            true
                        }
                        _ => {
                            retries.sessions.remove(&session_ref);
                            false
                        }
                    }
                });
                if !again {
                    return;
                }
                wait = RETRY_FIRST;
            }
        });
    }

    /// Resolve the reference work `session_ref` owes and write what resolved in one
    /// transaction, answering whether none is left owed. Each reply is resolved on its
    /// own, so one that fails holds up no other; it stays owed, along with the request
    /// that wrote it once that is found.
    async fn opencode2_output_refs(
        &self,
        session_ref: &str,
        rows: &[Value],
    ) -> Result<bool, Refusal> {
        // Most passes find nothing owed, and say so without decoding the session.
        if !self
            .store
            .snapshot(session_ref, |tx| tx.owes_output_refs())?
        {
            return Ok(true);
        }
        let Some(session) = self.session(session_ref)? else {
            return Ok(true);
        };
        if session.harness != crate::opencode2::HARNESS {
            return Ok(true);
        }
        let owed = self
            .store
            .snapshot(session_ref, |tx| tx.owed_output_refs())?;
        let mut catalogs: BTreeMap<String, Catalog> = BTreeMap::new();
        let mut resolved = Vec::new();
        let mut kept = Vec::new();
        let mut failed = false;
        for (mid, mut work) in owed {
            if !catalogs.contains_key(&work.plan_id) {
                let catalog = self
                    .store
                    .snapshot(session_ref, |tx| tx.output_ref_catalog(&work.plan_id))?;
                catalogs.insert(work.plan_id.clone(), catalog);
            }
            let given = rows.iter().find(|row| row["id"].as_str() == Some(&mid));
            let found = work.writing.is_some();
            match self
                .opencode2_reply_refs(
                    session_ref,
                    &session,
                    &catalogs[&work.plan_id],
                    given,
                    &mid,
                    &mut work,
                )
                .await
            {
                Ok(sets) => resolved.push((mid, sets)),
                Err(refusal) => {
                    tracing::warn!(target: "thalamus-harness.runner", session = %session_ref,
                        message_id = %mid, code = %refusal.code, message = %refusal.message,
                        "a reply's output references were not resolved; they are tried again later");
                    failed = true;
                    if !found && work.writing.is_some() {
                        kept.push((mid, work));
                    }
                }
            }
        }
        if !resolved.is_empty() || !kept.is_empty() {
            self.store
                .write(session_ref, |tx| store_resolved(tx, &resolved, &kept))?;
        }
        Ok(!failed)
    }

    /// The reference sets of reply `mid`, which owes `work`, or `None` when the host no
    /// longer has the reply. Its body is `given`, the row the caller was handed, or else
    /// the host's copy. `work` gains the request that wrote the reply when this finds it.
    async fn opencode2_reply_refs(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        catalog: &Catalog,
        given: Option<&Value>,
        mid: &str,
        work: &mut store::output_refs::Owed,
    ) -> Result<Option<Sets>, Refusal> {
        let fetched;
        let row = match given {
            Some(row) => row,
            None => match self.host_message(session, mid).await? {
                Some(row) => {
                    fetched = row;
                    &fetched
                }
                None => return Ok(None),
            },
        };
        let compaction = self.compaction();
        if work.writing.is_none() {
            if let (Some(compaction), Some(created)) = (&compaction, work.created) {
                work.writing = compaction
                    .sessions
                    .writing_request(session_ref, created)
                    .await
                    .map_err(|error| Refusal::transient(&error))?;
            }
        }
        let mut targets = BTreeMap::new();
        if let (Some((rendered_at, shown)), Some(compaction)) = (&work.writing, &compaction) {
            let wanted: std::collections::BTreeSet<u64> =
                opencode2_scan(row, catalog, &BTreeMap::new())
                    .iter()
                    .flat_map(|(_, resolution)| {
                        resolution.records.iter().take(wire::MAX_REFERENCES)
                    })
                    .filter_map(|record| record.tag.as_deref()?.parse().ok())
                    .filter(|number| shown.contains(*number))
                    .collect();
            for number in wanted {
                let Some((source_mid, part)) = compaction
                    .sessions
                    .numbered(session_ref, number, *rendered_at)
                    .map_err(|error| Refusal::transient(&error))?
                else {
                    continue;
                };
                let source = if source_mid == mid {
                    Some(row.clone())
                } else {
                    self.host_message(session, &source_mid).await?
                };
                let Some(source) = source else {
                    continue;
                };
                if let Some(target) = self.store.snapshot(session_ref, |tx| {
                    opencode2_target(tx, session, &source, &part)
                })? {
                    targets.insert(number, target);
                }
            }
        }
        Ok(Some(opencode2_scan(row, catalog, &targets)))
    }

    /// Message `mid` of `session` as its host holds it, or `None` when the host no longer
    /// has it.
    async fn host_message(
        &self,
        session: &SessionRecord,
        mid: &str,
    ) -> Result<Option<Value>, Refusal> {
        let handle = session
            .host
            .as_ref()
            .ok_or_else(|| Refusal::transient("the session's host isn't running"))?;
        let raw = self
            .host_for(session)?
            .message(&session.key, &handle.id, mid)
            .await
            .map_err(|_| Refusal::transient("the host's message is unreadable"))?;
        raw.map(|raw| serde_json::from_str(raw.get()))
            .transpose()
            .map_err(|_| Refusal::transient("the host's message is unreadable"))
    }
}

impl Runner {
    pub(super) fn output_refs(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let key = binding.session_ref()?;
        let Some(session) = self.readable_snapshot(&key)? else {
            return Err(unknown());
        };
        let allowed: &[&str] = if method == ops::SESSION_OUTPUT_REFS {
            &["set_id", "after"]
        } else {
            &["ref_id", "offset", "length"]
        };
        if let Some(field) = params
            .as_object()
            .unwrap()
            .keys()
            .find(|field| !allowed.contains(&field.as_str()))
        {
            return Err(Refusal::invalid(field.clone()));
        }
        if method == ops::SESSION_OUTPUT_REFS {
            if !params["set_id"].is_string() {
                return Err(Refusal::invalid("set_id"));
            }
            if params
                .get("after")
                .is_some_and(|after| !after.is_null() && !after.is_string())
            {
                return Err(Refusal::invalid("after"));
            }
            let request: wire::ListRequest =
                serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("set_id"))?;
            let records = self
                .store
                .snapshot(&key, |tx| match tx.output_ref_records(&request.set_id)? {
                    Some(records) => Ok(Some(records)),
                    None => empty_reply_records(tx, &session, &request.set_id),
                })?
                .ok_or_else(unknown)?;
            Ok(json!(wire::Page::from_records(
                &records,
                request.after.as_deref()
            )
            .map_err(|code| Refusal::new(code, code, None))?))
        } else {
            if !params["ref_id"].is_string() {
                return Err(Refusal::invalid("ref_id"));
            }
            for field in ["offset", "length"] {
                if params[field].as_u64().is_none() {
                    return Err(Refusal::invalid(field));
                }
            }
            let request: wire::ReadRequest =
                serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("ref_id"))?;
            // Membership and state are checked before any content lookup, even when
            // another session happens to retain the same SHA-256.
            let record = self
                .store
                .snapshot(&key, |tx| tx.output_ref_record(&request.ref_id))?
                .filter(|record| matches!(record.state.as_str(), "resolved" | "held"))
                .ok_or_else(unknown)?;
            let size = record.bytes.ok_or_else(unknown)?;
            request.check(size).map_err(Refusal::invalid)?;
            let end = request.offset.saturating_add(request.length).min(size);
            let content = self
                .store
                .snapshot(&key, |tx| {
                    tx.output_ref_content_range(
                        record.sha256.as_deref().unwrap_or_default(),
                        request.offset,
                        end.saturating_sub(request.offset),
                    )
                })?
                .ok_or_else(unknown)?;
            let mut reply = wire::ReadReply::new(
                STANDARD.encode(&content),
                size,
                record.format.unwrap_or_default(),
            );
            reply.mime = record.mime;
            Ok(json!(reply))
        }
    }
}

/// Put the reference set descriptors of message `mid` on its display row: each call
/// set's on its call, and its reply text's on the row. `opencode2` is the message's
/// served body when it is an OpenCode 2 row, whose reply that names no reference shows
/// its derived empty set.
pub(super) fn display(
    tx: &store::Tx<'_>,
    mid: &str,
    opencode2: Option<&Value>,
    row: &mut cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<()> {
    for descriptor in tx.output_ref_descriptors(mid)? {
        if let Some(key) = descriptor.call_key.as_deref() {
            for part in &mut row.parts {
                if let cortexkit_role_llm_runner::display::DisplayPart::ToolCall(call) = part {
                    if call.call_key.as_deref() == Some(key) {
                        call.output_refs = Some(descriptor.clone());
                    }
                }
            }
        } else {
            row.output_refs = Some(descriptor);
        }
    }
    if let Some(message) = opencode2 {
        if row.output_refs.is_none() {
            row.output_refs = empty_reply_set(tx, mid, message)?;
        }
    }
    Ok(())
}
