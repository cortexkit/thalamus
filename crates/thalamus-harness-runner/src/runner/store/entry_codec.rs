//! Harness-specific extraction at the ingest boundary. Stored rows, not codecs, serve
//! ordinary reads; the decoded facts travel with each new entry through its writers.
pub mod anthropic;
pub mod anthropic_formats;
mod gemini;
pub mod opencode2;
pub mod opencode2_protocol;
pub mod pi;
pub mod pi_delivery;
mod server_fallback;

pub(crate) use gemini::answers as gemini_answers;
pub(crate) use gemini::clean_answer as clean_gemini_answer;
pub(crate) use gemini::display_row as gemini_display_row;
pub(crate) use gemini::name_plan_tools as gemini_name_plan_tools;

pub const TOOL_NOT_SELECTED: &str = "tool_not_selected";
pub const NOT_EXECUTED_AT_STEP_LIMIT: &str = "not_executed_at_step_limit";

use crate::runner::descriptor::Described;
use crate::runner::{media, usage::EntryFacts, SessionRecord};
use cortexkit_role_llm_runner::{display::ModelFallback, read::HostPart};
use serde_json::Value;

pub(crate) type Description =
    Result<(Described, Vec<media::StoredPart>, Vec<media::MediaPart>), String>;

#[derive(Default)]
pub struct ServerFallbackFacts {
    pub(crate) host_parts: Vec<HostPart>,
    pub(crate) model_fallback: Option<ModelFallback>,
}

impl ServerFallbackFacts {
    /// Whether serving these facts leaves the entry and its display row as they were.
    pub(crate) fn is_empty(&self) -> bool {
        self.host_parts.is_empty() && self.model_fallback.is_none()
    }
}

pub trait EntryCodec: Sync {
    /// The serializer profile whose strip list gives this harness's served form.
    fn profile(&self) -> &'static str;
    /// Whether this profile's bodies name no message id, so an entry's id is the one its
    /// index row was stored under (and, before that, the one the batch that brought the
    /// message gave it). Such a body decodes with no `mid`; every path that turns a
    /// stored or re-read body into an entry takes the id from the index instead, through
    /// [`decode_with_id`]. A profile whose bodies carry their id keeps deriving it from
    /// the body, and a body whose id disagrees with the batch's is refused.
    fn ids_from_index(&self) -> bool {
        false
    }
    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a>;
    /// The message a read serves before descriptors: tag notation the model wrote taken
    /// out of its replies when its run rendered tags.
    fn exposed(&self, value: &Value, tag_rendered: bool) -> Value;
    fn describe(&self, value: &Value, tag_rendered: bool) -> Description;
    /// JSON pointers to the whole tool outputs in a stored message, excluding calls
    /// that have no output yet.
    fn tool_output_pointers(&self, stored: &Value) -> Vec<String>;
    /// In an opted-in read, omit any tool-result bytes whose payload the descriptor
    /// projection could not replace with a reference. Keep each marker in its native
    /// result's content so other blocks and the call association are preserved.
    fn omit_unindexed_tool_media(&self, _stored: &Value, _rendered: &mut Value) {}
    /// Candidate wrappers and their enclosed words, in stored part order. Only a
    /// matching durable send can establish that the host wrapped each part on the
    /// person's behalf. In the legacy mode only single-message carriers are eligible.
    fn steer_frames<'a>(
        &self,
        _value: &'a Value,
        _list: bool,
    ) -> Vec<(&'a str, cortexkit_role_llm_runner::attribution::HostFrame)> {
        Vec::new()
    }
    /// Compaction host facts recoverable from this body alone, before excluding runner sends.
    /// `None` asks the harness's reader for facts that only its journal can identify.
    /// `Some(empty)` says this body can carry none, so no journal lookup is needed.
    fn host_parts(&self, _value: &Value) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        None
    }
    /// Read and display facts may mark host text that compaction must still treat
    /// like ordinary text. `None` still means the facts come from the journal.
    fn read_host_parts(
        &self,
        value: &Value,
    ) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        self.host_parts(value)
    }
    /// Read and display facts from the host plugin's reserved signed reasoning parts.
    /// Never used by intake or compaction.
    fn server_fallback_facts(&self, _value: &Value) -> ServerFallbackFacts {
        ServerFallbackFacts::default()
    }
    /// The display projection's key for a stored part. Most profiles use the same key;
    /// a native synthetic row's single display block can have a positional key instead.
    fn display_part_key(&self, _value: &Value, part: &str) -> String {
        part.to_owned()
    }
    /// The `finish::normalize` source naming how this harness records a model step's
    /// finish reason, or `None` when the contract has no source for it, in which case
    /// the runner reports no normalized `finish` for its sessions.
    fn finish_source(&self) -> Option<&'static str> {
        None
    }
    /// The tool call `call` names in this stored message: its tool name, its arguments
    /// and its stable call key where the harness has one. `None` when the message holds
    /// no such call.
    fn tool_call(&self, value: &Value, call: &str) -> Option<ToolCallRef>;
    /// The tool call at `position` among this stored message's tool calls, in the
    /// order the message holds them. A run's call records name their call this way,
    /// never by the model's call id, which another step may reuse.
    fn tool_call_at(&self, value: &Value, position: usize) -> Option<ToolCallRef>;
    /// Every tool call this message holds, in the order [`Self::tool_call_at`] counts
    /// them, with what became of each, for the run's call records. Empty for a harness
    /// whose messages the runner takes no call records from: Pi keeps a call's result in
    /// an entry of its own, and an `anthropic-messages` body is a request's message as a
    /// client sent it, whose host reports its own steps.
    fn tool_calls(&self, _value: &Value) -> Vec<StoredCall> {
        Vec::new()
    }
    /// Calls of a finished length step that the host may have refused for incomplete
    /// arguments. A call's result is either inline or confirmed by a later entry.
    fn length_calls<'a>(&self, _value: &'a Value) -> LengthCalls<'a> {
        LengthCalls::default()
    }
    /// Tool ids in a separate result entry that the host reports as incomplete input.
    /// A result matches only a candidate from the current length step.
    fn incomplete_results<'a>(&self, _value: &'a Value) -> Vec<&'a str> {
        Vec::new()
    }
    /// Whether this harness stores an answer before the results of the calls it made,
    /// which reach the model in a later message of their own: Claude Code's answer is
    /// stored as soon as it is written, while its calls run, and their results come in
    /// the next `user` message. A stored answer then doesn't tell whether its calls'
    /// results were sent, and its calls are still running until those results are
    /// stored. Other harnesses store an answer only once its calls have run: OpenCode 2
    /// with their results inside it, Pi with them in the entries it writes after it.
    fn answer_stored_before_its_results(&self) -> bool {
        false
    }
    /// How many of this message's parts take a part number: the message as its host's
    /// compaction mapping (`crate::neutral`) maps it, counted by the contract's rule
    /// ([`crate::neutral::numbered_parts`]). A message's parts, and which of them take a
    /// number, follow from its own body alone (a tool part takes one whether or not its
    /// result is stored yet), so mapping it on its own counts what mapping the whole
    /// session gives it. `mid` and `written_at` are its index row's, for a body that names
    /// neither. 0 for a message the mapping leaves out of the entries (a host's own
    /// marker); `None` when the mapping can't read it, as a read of the whole session then
    /// can't either.
    fn numbered_parts(&self, value: &Value, mid: &str, written_at: u64) -> Option<u64>;
    /// The tool result this stored message holds as an entry of its own, chained by the
    /// host right after the reply that made the call (Pi's `toolResult` entry): the call's
    /// model id, the entry it follows, and the key its display row gives the result.
    /// `None` for any other message, and for a harness whose results are not so chained.
    fn chained_result<'a>(&self, _value: &'a Value) -> Option<ChainedResult<'a>> {
        None
    }
    /// A result bound at intake has already been checked. Hosts reserving a
    /// slot before the answer is known must verify the stored response here.
    fn confirms_result(&self, _message: &Value, _part: &str, _key: &str) -> bool {
        true
    }

    /// The tool results this stored message holds apart from the message that made their
    /// calls, in stored order, each with the key its display row gives the result part.
    /// Its host proves which call each answers; this only names where each one shows.
    fn result_parts<'a>(&self, _value: &'a Value) -> Vec<ResultPart<'a>> {
        Vec::new()
    }

    /// The calls whose results this stored message holds. A host keeps a result with its call,
    /// in the reply that made it, or in a later message, in which case the call is one of the
    /// reply stored last before it.
    fn held_results<'a>(&self, value: &'a Value) -> HeldResults<'a>;
}

/// A tool result as a stored message holds it apart from its call, and the display part
/// key it projects under.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultPart<'a> {
    /// The model's id of the call the result answers.
    pub tool_call_id: &'a str,
    pub part: String,
}

/// The calls whose results a stored message holds ([`EntryCodec::held_results`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldResults<'a> {
    /// The model's ids of the calls.
    pub calls: Vec<&'a str>,
    /// Whether the message made these calls itself. Otherwise the reply before it did.
    pub own: bool,
}

/// A result entry the host chained after the reply making its call ([`EntryCodec::chained_result`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainedResult<'a> {
    pub result: ResultPart<'a>,
    /// The entry the host wrote this one after: the reply, or an earlier result of the
    /// same reply.
    pub after: &'a str,
}

/// Walk corresponding array members after a payload-only projection.
fn paired_items<'a>(
    stored: &'a Value,
    rendered: &'a mut Value,
    key: &str,
) -> impl Iterator<Item = (&'a Value, &'a mut Value)> {
    stored[key].as_array().into_iter().flatten().zip(
        rendered
            .get_mut(key)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten(),
    )
}

fn tool_media_marker(mime: &str, bytes: &[u8]) -> Value {
    let text = cortexkit_role_llm_runner::attachments::marker(
        crate::runner::descriptor::media_kind(mime),
        mime,
        bytes.len() as u64,
        &cortexkit_role_llm_runner::content_digest::sha256_hex(bytes),
        "not_requested",
    );
    serde_json::json!({"type": "text", "text": text})
}

#[derive(Default)]
pub struct LengthCalls<'a> {
    pub has_tools: bool,
    pub incomplete: Vec<&'a str>,
    pub waiting: Vec<&'a str>,
}

/// What became of a tool call, as the stored message holding it says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallState {
    /// The model is still writing the call: its arguments may still change.
    Writing,
    /// Handed to its tool, with no result yet.
    Running,
    /// Its tool answered.
    Completed,
    /// It failed: its tool answered with an error, or the host refused to run it.
    Failed,
    /// No tool ever ran it: the runner gave it its never-executed result (the run's last
    /// allowed step asked for it), or the message is final and the model was still
    /// writing the call when its step stopped.
    NotExecuted,
    /// The message is final and the call has no result: the host stopped the step
    /// while the call was out, so it may or may not have run, and never will answer.
    CutOff,
}

/// A tool call as a stored message holds it, for a run's call records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredCall {
    /// The model's id for the call.
    pub tool_call_id: String,
    pub name: String,
    pub input: Value,
    pub state: CallState,
    /// What the host stored as the call's result: a completed call's output, a failed
    /// or never-executed call's error.
    pub result: Option<Value>,
    /// The call's stable key, where the harness has one.
    pub call_key: Option<String>,
}

/// A tool call as a stored message holds it, for describing live tool events.
pub struct ToolCallRef {
    pub name: String,
    pub input: Value,
    pub call_key: Option<String>,
}

pub struct NativePart {
    pub wire: usize,
    pub id: String,
    pub digest: String,
}

pub struct DecodedEntry<'a> {
    pub codec: &'static dyn EntryCodec,
    pub value: &'a Value,
    pub mid: Option<&'a str>,
    pub role: Option<&'a str>,
    pub parent_mid: Option<&'a str>,
    pub origin: &'static str,
    pub semantic_digest: String,
    pub content_digest: String,
    pub delivered_as: Option<String>,
    pub native_parts: Option<Vec<NativePart>>,
    pub run_facts: EntryFacts,
    pub created: u64,
    /// When the host finished writing the entry, in milliseconds since the epoch: a reply
    /// once its model step ended, any other entry when it was written. `None` while the
    /// entry is still being written, or when its body names no time.
    pub finished_at: Option<u64>,
    pub native: bool,
    /// Whether a `user`-role row is a turn someone took: a prompt, not a note the host
    /// writes for itself, such as OpenCode 2's record of a model or folder switch. Only a
    /// turn starts a person's run or answers as the run's newest prompt.
    pub turn: bool,
    /// The pictures the harness's store holds beside the body, as its host reported them.
    /// Only Antigravity's steps have any.
    pub pictures: Option<crate::runner::step_pictures::StepPictures>,
}

impl DecodedEntry<'_> {
    /// When the host wrote the entry, as its body says; an entry whose body names no time
    /// is taken as written at `observed_at`, when the runner received it.
    pub(crate) fn written_at(&self, observed_at: u64) -> u64 {
        if self.created > 0 {
            self.created
        } else {
            observed_at
        }
    }
}

pub fn for_profile(profile: &str) -> rusqlite::Result<&'static dyn EntryCodec> {
    match profile {
        crate::compaction::PI_SERIALIZER_PROFILE => Ok(&pi::Pi),
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE => Ok(&opencode2::OpenCode2),
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE => Ok(&anthropic::Anthropic),
        crate::compaction::GEMINI_SERIALIZER_PROFILE => Ok(&gemini::Gemini),
        _ => Err(rusqlite::Error::InvalidParameterName(
            "unsupported_serializer_profile".into(),
        )),
    }
}

pub fn for_session(session: &SessionRecord) -> rusqlite::Result<&'static dyn EntryCodec> {
    for_harness(&session.harness)
}

/// The codec for a session stored under `harness`.
pub fn for_harness(harness: &str) -> rusqlite::Result<&'static dyn EntryCodec> {
    // The session's stored harness decides how its entries decode, the same rule its
    // compaction Setup declares to the provider. A plan rarely names a profile, and a
    // session without a compaction item still has entries to decode.
    let profile = crate::compaction::serializer_profile(harness).ok_or_else(|| {
        rusqlite::Error::InvalidParameterName("unsupported_serializer_profile".into())
    })?;
    for_profile(profile)
}

/// `value` decoded as an entry stored (or about to be stored) under `mid`. For a profile
/// whose bodies carry their own id the body's id stands, and a caller compares it with
/// `mid`; for one whose bodies carry none ([`EntryCodec::ids_from_index`]) the entry takes
/// `mid`, so every path names the entry by the same id the index holds.
pub fn decode_with_id<'a>(
    codec: &dyn EntryCodec,
    value: &'a Value,
    mid: &'a str,
) -> DecodedEntry<'a> {
    let mut decoded = codec.decode(value);
    if codec.ids_from_index() {
        decoded.mid = Some(mid);
    }
    decoded
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
