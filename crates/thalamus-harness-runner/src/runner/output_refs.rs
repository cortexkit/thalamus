//! Output references are resolved against the writing request after intake, with
//! retries for unfinished work. Reads use the saved results or derive an empty reply
//! descriptor without resolving any references.
use super::call_identity::{CallKeys, Keyed};
use super::{groups, host, store, Binding, Refusal, Runner, SessionRecord};
use crate::neutral::antigravity;
use crate::neutral::reply_text::Cleaning;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_compaction::part::{PartBody, ToolStatus};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_llm_runner::{ops, output_refs as wire};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) type Catalog = BTreeMap<String, Vec<wire::ReferenceSlot>>;

fn mint() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// A reply's own words and tool calls, whichever harness stored it.
pub(super) struct Reply<'a> {
    texts: Vec<Cow<'a, str>>,
    pub(super) calls: Vec<Call<'a>>,
}

pub(super) struct Call<'a> {
    id: &'a str,
    /// The tool's name in the plan, without what a harness puts before it.
    pub(super) name: &'a str,
    arguments: &'a Value,
}

/// What Claude Code puts before the names of the plan's tools.
const CLAUDE_CODE_PREFIX: &str = "mcp__thalamus__";

pub(super) fn claude_code_tool_name(name: &str) -> &str {
    name.strip_prefix(CLAUDE_CODE_PREFIX).unwrap_or(name)
}

impl<'a> Reply<'a> {
    /// The finished reply that `message`, a body as the runner serves it, is, with its words
    /// cleaned by `cleaning`. `None` for any other message.
    pub(super) fn of(message: &'a Value, cleaning: Cleaning) -> Option<Self> {
        let blocks = |content: &'a Value| content.as_array().map_or(&[][..], Vec::as_slice);
        let text = |value: &'a Value| value.as_str().unwrap_or_default();
        // A model sometimes starts its reply with a number it saw before the messages of its
        // request. Readers never see that number.
        let cleaned = |value: &'a Value| Cow::from(cleaning.clean(text(value)));
        if super::call_identity::is_pi_entry(message) {
            let body = &message["message"];
            if body["role"] != "assistant" {
                return None;
            }
            let texts = match &body["content"] {
                whole @ Value::String(_) => vec![cleaned(whole)],
                content => blocks(content)
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .map(|block| cleaned(&block["text"]))
                    .collect(),
            };
            let calls = super::call_identity::pi_calls(message)
                .map(|call| Call {
                    id: text(&call["id"]),
                    name: text(&call["name"]),
                    arguments: &call["arguments"],
                })
                .collect();
            return Some(Self { texts, calls });
        }
        if super::read::gemini_body(message) {
            if message["role"] != "model" || !message["finishedAt"].is_u64() {
                return None;
            }
            let parts = blocks(&message["parts"]);
            let texts = parts
                .iter()
                .filter(|part| part["text"].is_string() && part["thought"] != true)
                .map(|part| antigravity::next_turn::without_next_turn(text(&part["text"])).into())
                .collect();
            let calls = parts
                .iter()
                .filter_map(|part| part.get("functionCall"))
                .map(|call| Call {
                    id: text(&call["id"]),
                    name: antigravity::reader_tool_name(text(&call["name"])),
                    arguments: &call["args"],
                })
                .collect();
            return Some(Self { texts, calls });
        }
        if message["type"] == "assistant" {
            if !message["time"]["completed"].is_number() {
                return None;
            }
            let items = blocks(&message["content"]);
            let texts = items
                .iter()
                .filter(|item| item["type"] == "text")
                .map(|item| text(&item["text"]).into())
                .collect();
            let calls = items
                .iter()
                .filter(|item| item["type"] == "tool")
                .map(|item| Call {
                    id: text(&item["id"]),
                    name: text(&item["name"]),
                    arguments: &item["state"]["input"],
                })
                .collect();
            return Some(Self { texts, calls });
        }
        if message.get("type").is_some() || message["role"] != "assistant" {
            return None;
        }
        let content = blocks(&message["content"]);
        let texts = match &message["content"] {
            whole @ Value::String(_) => vec![cleaned(whole)],
            _ => content
                .iter()
                .filter(|block| block["type"] == "text")
                .map(|block| cleaned(&block["text"]))
                .collect(),
        };
        let calls = content
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .map(|block| {
                let name = text(&block["name"]);
                Call {
                    id: text(&block["id"]),
                    name: claude_code_tool_name(name),
                    arguments: &block["input"],
                }
            })
            .collect();
        Some(Self { texts, calls })
    }

    /// The references its text names, in the order the text holds them, resolved through
    /// `targets`.
    pub(super) fn references(&self, targets: &BTreeMap<u64, wire::Target>) -> wire::Resolution {
        let mut resolution = wire::Resolution::new();
        for text in &self.texts {
            resolution.reply(text, targets, &mut mint);
        }
        resolution
    }

    /// Its reference sets: one for each call in `keys` whose tool declares reference slots,
    /// scanning those arguments, and one for its text when that names a reference. A reply
    /// that names none has an empty set, which is never stored: its descriptor is derived from
    /// the reply when it is read ([`empty_reply_set`]). `targets` holds what each number it
    /// names resolves to.
    fn sets(
        &self,
        keys: &[Option<String>],
        catalog: &Catalog,
        targets: &BTreeMap<u64, wire::Target>,
        names: &super::model_names::ModelNames,
    ) -> Sets {
        let mut sets = Vec::new();
        for (call, key) in self.calls.iter().zip(keys) {
            let (Some(key), Some(slots)) = (key, catalog.get(names.plan_name(call.name))) else {
                continue;
            };
            let mut resolution = wire::Resolution::new();
            resolution.call(call.arguments, slots, true, targets, &mut mint);
            sets.push((Some(key.clone()), resolution));
        }
        let reply = self.references(targets);
        if !reply.records.is_empty() {
            sets.push((None, reply));
        }
        sets
    }
}

/// The served key of call `id` of reply `mid`, whose body is `message`, or `None` for a call
/// that was never handed to its tool.
fn keyed(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    keys: &CallKeys,
    mid: &str,
    message: &Value,
    id: &str,
) -> rusqlite::Result<Option<Keyed>> {
    if id.is_empty() {
        return Ok(None);
    }
    let index = super::call_identity::index_of(tx);
    Ok(match session.harness.as_str() {
        host::OPENCODE2 => message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|item| item["type"] == "tool" && item["id"] == id)
            .and_then(|item| super::call_identity::opencode2_key(message, item))
            .map(Keyed::own),
        host::PI => keys.pi(&index, message, id)?,
        host::ANTIGRAVITY => Some(keys.step_call(tx, mid, id)?),
        _ => Some(keys.claude_code(&index, mid, id)?),
    })
}

/// The key of each call of `reply`, in the calls' order.
fn call_keys(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    mid: &str,
    message: &Value,
    reply: &Reply<'_>,
) -> rusqlite::Result<Vec<Option<String>>> {
    let keys = CallKeys::of(session);
    reply
        .calls
        .iter()
        .map(|call| Ok(keyed(tx, session, &keys, mid, message, call.id)?.map(|keyed| keyed.key)))
        .collect()
}

/// Note, in the transaction that first stores the finished reply `mid`, that its references
/// are owed. They are resolved once its batch commits ([`Runner::record_output_refs`]), so
/// that no harness is asked under the session's lock, and the note outlives a failure to
/// resolve them and a restart before they are. A reply of Pi, Claude Code or Antigravity that
/// names nothing owes nothing.
pub(super) fn record(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    mid: &str,
    message: &Value,
) -> rusqlite::Result<()> {
    if !super::declares_group(&session.harness, groups::OUTPUT_REFS) {
        return Ok(());
    }
    let Some(reply) = Reply::of(message, session.numbered_reply(u64::MAX)) else {
        return Ok(());
    };
    let plan_id = session.plan_identity.clone().unwrap_or_default();
    let created = match session.harness.as_str() {
        host::OPENCODE2 => message["time"]["created"].as_u64(),
        host::PI => message["message"]["timestamp"].as_u64(),
        // A step can be older than the request it was made for, since the agent makes it
        // before the module's gateway sees that request. Its end lies between that request
        // and the next one.
        host::ANTIGRAVITY => message["finishedAt"].as_u64(),
        // Claude Code's body names no time. Its row does, and is read to resolve the reply.
        _ => None,
    };
    if session.harness != host::OPENCODE2 {
        let catalog = tx.output_ref_catalog(&plan_id)?;
        let keys = call_keys(tx, session, mid, message, &reply)?;
        let names = super::model_names::ModelNames::for_session(session);
        if reply
            .sets(&keys, &catalog, &BTreeMap::new(), &names)
            .is_empty()
        {
            return Ok(());
        }
    }
    tx.owe_output_refs(
        mid,
        &store::output_refs::Owed {
            created,
            plan_id,
            writing: None,
        },
    )
}

pub(super) fn unknown() -> Refusal {
    Refusal::new("unknown_ref", "unknown output reference", None)
}

/// What part `part` of an OpenCode 2 message offers a reference: a finished tool call's
/// result (text or an error message, then the first decodable image if neither has
/// text), with the call's key, tool and provider when known. A non-tool part resolves
/// with no content; an unfinished tool call or one without a key has no target.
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
    result.held = tx.was_handed_back(&call_key)?;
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
    if let (Some(mid), Some(id)) = (message["id"].as_str(), item["id"].as_str()) {
        super::read::kept::refer(tx, mid, id, &mut result)?;
    }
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

/// The position of call `id` among the parts of reply `message`, by which readers name it.
fn call_position(message: &Value, id: &str) -> Option<usize> {
    let content = message["message"]["content"]
        .as_array()
        .or_else(|| message["content"].as_array())
        .or_else(|| message["parts"].as_array())?;
    content
        .iter()
        .position(|part| part["id"] == id || part["functionCall"]["id"] == id)
}

/// The type and bytes of the first picture in the result of call `call`, which `rows`, the
/// message of the call and those after it, hold. `stored` gives a picture that Antigravity's
/// agent keeps outside its step, by the step's id and the picture's digest.
pub(super) fn result_picture(
    rows: &[Value],
    call: &str,
    stored: impl Fn(&str, &str) -> Option<Vec<u8>>,
) -> Option<(String, Vec<u8>)> {
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let inline = |mime: &Value, data: &Value| {
        let mime = mime.as_str().filter(|mime| mime.starts_with("image/"))?;
        let bytes = super::descriptor::base64_bytes(data.as_str()?)?;
        Some((mime.to_owned(), bytes))
    };
    rows.iter().find_map(|row| {
        if row["message"]["toolCallId"] == call {
            return list(&row["message"]["content"])
                .iter()
                .find_map(|block| inline(&block["mimeType"], &block["data"]));
        }
        let claude = list(&row["message"]["content"]);
        if let Some(result) = claude.iter().find(|block| block["tool_use_id"] == call) {
            return list(&result["content"]).iter().find_map(|block| {
                let source = &block["source"];
                inline(&source["media_type"], &source["data"])
            });
        }
        let parts = list(&row["parts"]);
        let answer = parts
            .iter()
            .map(|part| &part["functionResponse"])
            .find(|answer| answer["id"] == call)?;
        // Only the first can be looked up by its place, and readers get no other here.
        let data = &answer["parts"][0]["inlineData"];
        if data["type"] != "media_ref" {
            return inline(&data["mimeType"], &data["data"]);
        }
        let mime = data["mime"].as_str()?.to_owned();
        let bytes = stored(row["id"].as_str()?, data["sha256"].as_str()?)?;
        Some((mime, bytes))
    })
}

/// What the set id of a reply that names no reference starts with, followed by the
/// reply's id. Stored sets have random ids (UUIDs), which never start with it.
const EMPTY_REPLY_SET: &str = "empty-reply:";

/// The descriptor of the empty reference set of reply `mid`, whose served body is
/// `message`, when that is the set it has and none is stored: it is a finished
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
    let names_none = |reply: &Reply<'_>| reply.references(&BTreeMap::new()).records.is_empty();
    // Which section signs stay changes no reference.
    let reply = Reply::of(message, Cleaning::CopiedNumbers);
    if !reply.as_ref().is_some_and(names_none)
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
    if !super::declares_group(&session.harness, groups::OUTPUT_REFS) {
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

/// How long a page of a chat waits at most for the references of replies that were stored
/// just now ([`Runner::await_fresh_output_refs`]).
const FRESH_WAIT: Duration = Duration::from_millis(500);

/// What one runner does in the background: the sessions whose owed reference work a task is
/// looking after, and whether the runner has taken up the work an earlier process left owed.
struct Retries {
    runner: Weak<Runner>,
    resumed: bool,
    sessions: BTreeMap<String, LookedAfter>,
    /// The sessions whose host has its new replies' references looked up right now
    /// ([`Runner::record_output_refs`]), with how many such look-ups run.
    recording: BTreeMap<String, usize>,
}

/// What a session's task is told while it runs.
#[derive(Default)]
struct LookedAfter {
    /// More work is owed or failed since the task's last try began, so it must not stop
    /// after that try.
    again: bool,
    /// How often replies were stored that the task was to look at once, and how many of
    /// those times a try has covered since. Fewer means that a first try is still to end.
    stored: u64,
    tried: u64,
    /// Ends the task's wait: a reply just stored doesn't wait for an older one's retry.
    wake: Arc<Notify>,
}

/// A session's look-up of new replies' references that runs right now ([`Retries::recording`]).
struct Recording {
    runner: Weak<Runner>,
    session_ref: String,
}

impl Recording {
    fn begin(runner: &Weak<Runner>, session_ref: &str) -> Self {
        retries(runner, |retries| {
            *retries.recording.entry(session_ref.to_owned()).or_default() += 1;
        });
        Self {
            runner: runner.clone(),
            session_ref: session_ref.to_owned(),
        }
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        retries(&self.runner, |retries| {
            if let Some(running) = retries.recording.get_mut(&self.session_ref) {
                *running -= 1;
                if *running == 0 {
                    retries.recording.remove(&self.session_ref);
                }
            }
        });
    }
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
                recording: BTreeMap::new(),
            });
            all.len() - 1
        }
    };
    f(&mut all[at])
}

/// How many replies' resolved references one store write records.
pub(super) const WRITE_BATCH: usize = 500;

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
    /// Resolve the references that the replies just stored owe, beside the intake: it holds
    /// the session's lock, under which no harness is asked. OpenCode 2's driver settles its
    /// replies itself, with the rows it holds.
    pub(super) fn settle_output_refs(&self, session: &SessionRecord, session_ref: &str) {
        if session.harness == host::OPENCODE2
            || !super::declares_group(&session.harness, groups::OUTPUT_REFS)
        {
            return;
        }
        // A session that can't be read now is found by the next intake or the next start.
        if matches!(
            self.store.snapshot(session_ref, |tx| tx.owes_output_refs()),
            Ok(true)
        ) {
            self.look_after_output_refs(session_ref, true);
        }
    }

    /// Resolve and record the output references the session's finished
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
    pub async fn record_output_refs(&self, session_ref: &str, rows: &[Value]) {
        let _recording = Recording::begin(&self.self_ref, session_ref);
        self.resume_output_refs_once(session_ref);
        match self.resolve_output_refs(session_ref, rows).await {
            Ok(true) => {}
            Ok(false) => self.look_after_output_refs(session_ref, false),
            Err(refusal) => {
                tracing::warn!(target: "thalamus-harness.runner", session = %session_ref,
                    code = %refusal.code, refusal_message = %refusal.message,
                    "output references were not recorded; they are tried again later");
                self.look_after_output_refs(session_ref, false);
            }
        }
    }

    /// Wait until the references of the replies that were stored just now are found, at most
    /// [`FRESH_WAIT`]. They are looked up right after the reply is stored, and an app reads the
    /// chat at that moment. Its row would come without its references, and nothing tells the
    /// app later that they are there. Work that failed before isn't waited for.
    pub(super) async fn await_fresh_output_refs(&self, session_ref: &str) {
        let looking = || {
            retries(&self.self_ref, |retries| {
                retries.recording.contains_key(session_ref)
                    || retries
                        .sessions
                        .get(session_ref)
                        .is_some_and(|task| task.tried < task.stored)
            })
        };
        let begun = tokio::time::Instant::now();
        while looking() && begun.elapsed() < FRESH_WAIT {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Take up the reference work an earlier process left in the sessions other than
    /// `session_ref`, unless this process already has.
    fn resume_output_refs_once(&self, session_ref: &str) {
        if !retries(&self.self_ref, |retries| retries.resumed)
            && self.resume_output_refs(Some(session_ref))
        {
            retries(&self.self_ref, |retries| retries.resumed = true);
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
                    self.look_after_output_refs(session_ref, false);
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

    /// Try `session_ref`'s owed reference work in the background until none is left, waiting
    /// longer after each failed try. The first try is made at once when `now`, for replies
    /// just stored, else after a wait, for work that just failed. One task looks after a
    /// session at a time: each try reads every reply that owes, so two at once would only ask
    /// the host the same again. Work that comes while the task runs makes it try once more
    /// before it stops, and at once when `now`.
    fn look_after_output_refs(&self, session_ref: &str, now: bool) {
        let started = retries(&self.self_ref, |retries| {
            if let Some(task) = retries.sessions.get_mut(session_ref) {
                task.again = true;
                if now {
                    task.stored += 1;
                    task.wake.notify_one();
                }
                return None;
            }
            let task = LookedAfter {
                stored: u64::from(now),
                ..Default::default()
            };
            let wake = task.wake.clone();
            retries.sessions.insert(session_ref.to_owned(), task);
            Some(wake)
        });
        let Some(wake) = started else {
            return;
        };
        let runner = self.self_ref.clone();
        let session_ref = session_ref.to_owned();
        tokio::spawn(async move {
            let mut wait = if now { Duration::ZERO } else { RETRY_FIRST };
            loop {
                let waited = tokio::select! {
                    () = tokio::time::sleep(wait) => true,
                    () = wake.notified() => false,
                };
                let Some(live) = runner.upgrade() else {
                    return;
                };
                // The try reads what is owed after this, so it covers what was told so far.
                let covers = retries(&runner, |retries| {
                    let task = retries.sessions.get_mut(&session_ref);
                    task.map_or(0, |task| {
                        task.again = false;
                        task.stored
                    })
                });
                live.resume_output_refs_once(&session_ref);
                let done = match live.resolve_output_refs(&session_ref, &[]).await {
                    Ok(done) => done,
                    Err(refusal) => {
                        tracing::warn!(target: "thalamus-harness.runner", session = %session_ref,
                            code = %refusal.code, refusal_message = %refusal.message,
                            "output references were not recorded; they are tried again later");
                        false
                    }
                };
                retries(&runner, |retries| {
                    if let Some(task) = retries.sessions.get_mut(&session_ref) {
                        task.tried = covers;
                    }
                });
                if !done {
                    // Only a wait that ran out makes the next one longer: many replies stored
                    // within a second don't put off the retry by a minute.
                    let next = if waited { wait * 2 } else { wait };
                    wait = next.clamp(RETRY_FIRST, RETRY_MOST);
                    continue;
                }
                let again = retries(&runner, |retries| {
                    let again = retries
                        .sessions
                        .get(&session_ref)
                        .is_some_and(|task| task.again);
                    if !again {
                        retries.sessions.remove(&session_ref);
                    }
                    again
                });
                if !again {
                    return;
                }
                wait = RETRY_FIRST;
            }
        });
    }

    /// Resolve the reference work `session_ref` owes and write what resolved, answering
    /// whether none is left owed. Each reply is resolved on its own, so one that fails
    /// holds up no other; it stays owed, along with the request that wrote it once that
    /// is found. What resolved is written [`WRITE_BATCH`] replies at a time: the store
    /// has one writer for every session, and an imported session can owe this work for
    /// all its replies at once. Batching lets other sessions write between batches.
    async fn resolve_output_refs(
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
        if !super::declares_group(&session.harness, groups::OUTPUT_REFS) {
            return Ok(true);
        }
        let owed = self
            .store
            .snapshot(session_ref, |tx| tx.owed_output_refs())?;
        // The handed rows by message id, the first row winning as a search from the
        // front would. Build the map once so an import does not rescan all its rows
        // for every reply it owes.
        let mut given_rows: HashMap<&str, &Value> = HashMap::with_capacity(rows.len());
        for row in rows {
            if let Some(id) = row["id"].as_str() {
                given_rows.entry(id).or_insert(row);
            }
        }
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
            let given = given_rows.get(mid.as_str()).copied();
            let found = work.writing.is_some();
            match self
                .reply_refs(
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
                        message_id = %mid, code = %refusal.code, refusal_message = %refusal.message,
                        "a reply's output references were not resolved; they are tried again later");
                    failed = true;
                    if !found && work.writing.is_some() {
                        kept.push((mid, work));
                    }
                }
            }
            if resolved.len() + kept.len() >= WRITE_BATCH {
                self.store
                    .write(session_ref, |tx| store_resolved(tx, &resolved, &kept))?;
                resolved.clear();
                kept.clear();
                // Between writes other sessions' writes and this thread's other tasks
                // get their turn.
                tokio::task::yield_now().await;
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
    async fn reply_refs(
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
            None => match self.reply_row(session_ref, session, mid).await? {
                Some(row) => {
                    fetched = row;
                    &fetched
                }
                None => return Ok(None),
            },
        };
        let message = match session.harness.as_str() {
            host::CLAUDE_CODE => &row["message"],
            _ => row,
        };
        let stored = self
            .store
            .read(session_ref, |tx| tx.line_digest(&session.lineage, mid))?;
        let ordinal = stored.map_or(u64::MAX, |(ordinal, _)| ordinal);
        let Some(reply) = Reply::of(message, session.numbered_reply(ordinal)) else {
            return Ok(None);
        };
        let keys = self.store.snapshot(session_ref, |tx| {
            call_keys(tx, session, mid, message, &reply)
        })?;
        // Most replies name no number. Their sets don't depend on the request that wrote
        // them, so it isn't looked up.
        let names = super::model_names::ModelNames::for_session(session);
        let unresolved = reply.sets(&keys, catalog, &BTreeMap::new(), &names);
        if unresolved
            .iter()
            .all(|(_, resolution)| resolution.records.iter().all(|record| record.tag.is_none()))
        {
            return Ok(Some(unresolved));
        }
        if work.created.is_none() {
            let written = super::compaction::RowFacts(&[row]).replies(&session.harness);
            work.created = written.first().map(|(_, at)| *at);
        }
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
            let wanted: std::collections::BTreeSet<u64> = unresolved
                .iter()
                .flat_map(|(_, resolution)| resolution.records.iter().take(wire::MAX_REFERENCES))
                .filter_map(|record| record.tag.as_deref()?.parse().ok())
                .filter(|number| shown.contains(*number))
                .collect();
            // The session's entries before the reply, numbered as the runner numbers them
            // now: mapped only for a reply that names a number with no record.
            let mut counted: Option<Vec<Entry>> = None;
            // The parts that the numbers name, by the message that holds them. Several numbers
            // often name parts of one message, which is asked of the host once.
            let mut sources: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
            for number in wanted {
                let recorded = compaction
                    .sessions
                    .numbered(session_ref, number, *rendered_at)
                    .map_err(|error| Refusal::transient(&error))?;
                let named = match recorded {
                    Some(named) => Some(named),
                    // The request showed the number, and no request had recorded it by
                    // then. Only a request that asks the module records numbers: the ones
                    // of the messages stored when the module answered it. It shows more
                    // than those. Its host's plugin numbers any message stored after that
                    // answer, and a later request of the run that goes out without asking
                    // numbers everything it appends. Each of those numbers is the next one
                    // counted on, which is how the runner numbers the same messages. So
                    // the number names the part that holds it among the messages stored
                    // before the reply.
                    //
                    // The gateways of Claude Code and Antigravity record every number before
                    // the request goes out, so there one without a record names nothing.
                    None if matches!(
                        session.harness.as_str(),
                        host::CLAUDE_CODE | host::ANTIGRAVITY
                    ) =>
                    {
                        None
                    }
                    None => {
                        if counted.is_none() {
                            counted = Some(
                                self.compaction_entries_before(session_ref, session, mid)
                                    .await?,
                            );
                        }
                        counted.iter().flatten().find_map(|entry| {
                            let part = entry.parts.iter().find(|part| part.tag == Some(number))?;
                            Some((entry.mid.clone(), part.id.clone()))
                        })
                    }
                };
                if let Some((source_mid, part)) = named {
                    sources.entry(source_mid).or_default().push((number, part));
                }
            }
            for (source_mid, parts) in sources {
                if session.harness != host::OPENCODE2 {
                    let read = self.entry_with_results(session_ref, session, &source_mid);
                    let Some((entry, rows)) = read.await? else {
                        continue;
                    };
                    for (number, part) in parts {
                        let target =
                            self.shown_target(session_ref, session, &entry, &rows, &part)?;
                        targets.extend(target.map(|target| (number, target)));
                    }
                    continue;
                }
                let source = if source_mid == mid {
                    Some(row.clone())
                } else {
                    self.host_message(session, &source_mid).await?
                };
                let Some(source) = source else {
                    continue;
                };
                let found = self.store.snapshot(session_ref, |tx| {
                    parts
                        .iter()
                        .map(|(number, part)| {
                            let target = opencode2_target(tx, session, &source, part)?;
                            Ok(target.map(|target| (*number, target)))
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                })?;
                targets.extend(found.into_iter().flatten());
            }
        }
        Ok(Some(reply.sets(&keys, catalog, &targets, &names)))
    }

    /// Reply `mid` as its host's row, or `None` when the host no longer has it.
    async fn reply_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
    ) -> Result<Option<Value>, Refusal> {
        if session.harness == host::OPENCODE2 {
            return self.host_message(session, mid).await;
        }
        let mut rows = self
            .held_host_messages(session_ref, session, &[mid.to_owned()])
            .await
            .map_err(Refusal::transient)?;
        Ok(rows.remove(mid))
    }

    /// What part `part` of the message `entry` offers a reference on Pi, Claude Code and
    /// Antigravity, which keep a call's result in a later message: the result as the session
    /// stores it, without the notes a request adds to it, or its first picture when it has no
    /// text. `rows` are the message and those that hold its calls' results
    /// ([`Self::entry_with_results`]). A part that isn't a call resolves with no content.
    /// `None` for a call without a result.
    fn shown_target(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        entry: &Entry,
        rows: &[Value],
        part: &str,
    ) -> Result<Option<wire::Target>, Refusal> {
        let mid = entry.mid.as_str();
        let Some(held) = entry.parts.iter().find(|held| held.id == part) else {
            return Ok(None);
        };
        let PartBody::Tool(tool) = &held.body else {
            return Ok(Some(wire::Target::text(part, Vec::new())));
        };
        let Some(row) = rows.iter().find(|row| row["id"] == mid) else {
            return Ok(None);
        };
        let message = match session.harness.as_str() {
            host::CLAUDE_CODE => &row["message"],
            _ => row,
        };
        let reply = Reply::of(message, session.numbered_reply(entry.ordinal));
        let (Some(at), Some(reply)) = (call_position(message, part), reply) else {
            return Ok(None);
        };
        if tool.status == ToolStatus::Running {
            return Ok(None);
        }
        let name = reply.calls.iter().find(|call| call.id == part);
        let name = name.map_or(tool.name.as_str(), |call| call.name);
        let names = super::model_names::ModelNames::for_session(session);
        let name = names.plan_name(name);
        let output = tool.output.as_deref().unwrap_or_default();
        let mut target = wire::Target::text(at.to_string(), output.as_bytes().to_vec());
        target.tool = Some(name.to_owned());
        let (call, reader) = self.store.snapshot(session_ref, |tx| {
            let keys = CallKeys::of(session);
            let Some(keyed) = keyed(tx, session, &keys, mid, message, part)? else {
                return Ok((None, None));
            };
            let pi = session.harness == host::PI;
            let sent = super::call_identity::dispatch_of(tx, &keyed, part, pi)?;
            let reader = match output.is_empty() && session.harness == host::ANTIGRAVITY {
                true => tx.recorded_reader()?,
                false => None,
            };
            let interim = keyed.recorded(|key| Ok(tx.was_handed_back(key)?.then_some(())))?;
            let provider = sent.map(|(provider, _)| provider);
            Ok((Some((keyed.key, provider, interim.is_some())), reader))
        })?;
        let Some((key, provider, interim)) = call else {
            return Ok(None);
        };
        target.call_key = Some(key);
        // The model saw what the provider said when it handed the call back. The late result
        // is a message of its own, and never takes that answer's place.
        target.held = interim;
        target.provider = provider.or_else(|| {
            let own = |names: &[String]| names.iter().any(|own| own == name);
            let mut registrations = session.registrations.iter();
            let found = registrations.find(|registration| own(&registration.names))?;
            Some(found.module_id.clone())
        });
        self.store.snapshot(session_ref, |tx| {
            super::read::kept::refer(tx, mid, part, &mut target)
        })?;
        if output.is_empty() {
            let stored = |step: &str, sha256: &str| {
                super::attachments::step_picture(reader.as_deref()?, step, 0, sha256).ok()?
            };
            if let Some((mime, bytes)) = result_picture(rows, part, stored) {
                target.content = bytes;
                target = target.with_image(mime);
            }
        }
        Ok(Some(target))
    }

    /// Message `mid` of `session` as its host holds it, or `None` when the host no longer
    /// has it.
    pub(super) async fn host_message(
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
/// set's on its call, and its reply text's on the row. `served` is the message's served
/// body: a reply that names no reference shows its derived empty set.
pub(super) fn display(
    tx: &store::Tx<'_>,
    mid: &str,
    served: &Value,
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
    if row.output_refs.is_none() {
        row.output_refs = empty_reply_set(tx, mid, served)?;
    }
    Ok(())
}
