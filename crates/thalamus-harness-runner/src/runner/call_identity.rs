//! One identity projection for attribution, call pages, display rows and live events.
use super::*;
use cortexkit_role_llm_runner::read::ToolCallAttribution;
pub(crate) use store::call_identity::Dispatched;

/// The durable key of an OpenCode 2 tool call, once it was handed to execution:
/// `<message id>/<call id>`. OpenCode 2 keeps no id of its own for a call: a tool item's
/// `id` is the model's call id, which a model may reuse in a later step, so the key
/// names the assistant message too. The OpenCode 2 plugin sends the same key when it
/// runs the call in the module, so the dispatch record and every projection agree.
pub(crate) fn opencode2_key(message: &Value, item: &Value) -> Option<String> {
    let handed = matches!(
        item["state"]["status"].as_str(),
        Some("running" | "completed" | "error")
    );
    let message = message["id"].as_str().filter(|id| !id.is_empty())?;
    let call = item["id"].as_str().filter(|id| !id.is_empty())?;
    handed.then(|| format!("{message}/{call}"))
}

/// An OpenCode 2 message's tool items, in the order the model sees them.
fn opencode2_tools(message: &Value) -> impl Iterator<Item = &Value> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["type"] == "tool")
}

/// Whether `message` is a Pi journal entry: an id and type at the top level, and the
/// RFC 3339 `timestamp` Pi writes on every entry (an OpenCode 2 row has `time` instead).
pub(crate) fn is_pi_entry(message: &Value) -> bool {
    message["type"].is_string() && message["timestamp"].is_string()
}

/// A Pi assistant entry's tool calls (its `toolCall` content blocks), in the order the
/// model wrote them.
pub(crate) fn pi_calls(entry: &Value) -> impl Iterator<Item = &Value> {
    entry["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "toolCall")
}

/// The durable key this module gives a Pi tool call is `<journal session id>/<assistant
/// entry id>/<call id>` ([`CallKeys::pi`]): the extension forms it, and the tool's provider
/// gets it. The model may reuse its call id on a later step, and Pi entry ids are unique only
/// within a session. Pi hands every call of a reply
/// that stopped to use tools to execution once that reply is stored, so such a reply's
/// calls have keys and any other reply's calls (cut off before Pi ran them) have none.
/// Return the entry id of a reply that stopped to use tools and a call with an id.
fn pi_keyed_entry<'a>(entry: &'a Value, call: &str) -> Option<&'a str> {
    let entry_id = entry["id"].as_str().filter(|id| !id.is_empty())?;
    (entry["message"]["stopReason"] == "toolUse" && !call.is_empty()).then_some(entry_id)
}

/// The key the runner Pi heads ran on before they moved into this module minted for a Pi
/// call: `<assistant entry id>/<call id>`, unique only within its session. A call imported
/// with a moved session keeps it ([`ImportedCalls`]).
fn pi_imported_key(entry_id: &str, call: &str) -> String {
    format!("{entry_id}/{call}")
}

/// Calls of a session whose keys another runner minted (llm-runner §9.16
/// `call_identity.imported_call_carrier`): the calls a session held when
/// `ck-thalamus-harness move-sessions` copied it in from that runner's store. Each keeps the
/// key that runner gave it, and is served naming that runner as its `call_carrier`, so a
/// reader that stored rows under `(carrier, call_key)` still finds them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportedCalls {
    /// The module id of the runner that minted the keys.
    pub carrier: String,
    /// The last entry that runner held. Every call in an entry up to it is the carrier's,
    /// keyed the way the carrier keyed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<Through>,
    /// Single calls the carrier keyed differently from how this module derives a key, by
    /// the key this module derives for the call: the carrier's key, kept as it was.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub keys: BTreeMap<String, String>,
}

/// The last entry the carrying runner held of a moved session: its message id, its
/// number and when it was stored, from the session's message index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Through {
    pub mid: String,
    pub ordinal: u64,
    pub written_at: u64,
}

/// A call's key as it is served, the runner that minted it when that is another runner,
/// and the key this module would give the call itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keyed {
    pub key: String,
    pub carrier: Option<String>,
    own: String,
    /// The key under which versions up to 0.1.4 served a Pi call, when it was another one.
    pi_named: Option<String>,
}

impl Keyed {
    /// A call keyed by this module.
    pub(crate) fn own(key: String) -> Self {
        Self {
            own: key.clone(),
            key,
            carrier: None,
            pi_named: None,
        }
    }

    /// Whether this module names or has named the call `key`.
    pub(super) fn is(&self, key: &str) -> bool {
        self.key == key || self.pi_named.as_deref() == Some(key)
    }

    /// Try the keys the call may be recorded under, in its own session's transaction.
    pub(super) fn recorded<T>(
        &self,
        mut lookup: impl FnMut(&str) -> rusqlite::Result<Option<T>>,
    ) -> rusqlite::Result<Option<T>> {
        for key in [
            Some(self.key.as_str()),
            (self.own != self.key).then_some(self.own.as_str()),
            self.pi_named.as_deref().filter(|key| *key != self.key),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(record) = lookup(key)? {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    pub(super) fn times(
        &self,
        tx: &store::Tx<'_>,
    ) -> rusqlite::Result<store::call_times::CallTimes> {
        Ok(self
            .recorded(|key| {
                let times = tx.call_times(key)?;
                let known = times.dispatched_at.is_some() || times.refused.is_some();
                Ok(known.then_some(times))
            })?
            .unwrap_or_default())
    }
}

/// Where the session's message index puts message `mid`: its number and the time it was
/// stored, or `None` for a message it doesn't hold.
pub(crate) type Index<'a> = &'a dyn Fn(&str) -> rusqlite::Result<Option<(u64, u64)>>;

/// [`Index`] over the session `tx` reads.
pub fn index_of<'a>(
    tx: &'a store::Tx<'_>,
) -> impl Fn(&str) -> rusqlite::Result<Option<(u64, u64)>> + 'a {
    move |mid| {
        Ok(tx
            .message_assignment(mid)?
            .map(|assigned| (assigned.ordinal, assigned.written_at)))
    }
}

/// How one session's calls are keyed: by this module, or, for calls imported with the
/// session, by the runner that minted them.
#[derive(Clone, Debug, Default)]
pub struct CallKeys {
    session: String,
    pi_names: Option<PiNames>,
    step_session: Option<String>,
    imports: Vec<ImportedCalls>,
}

impl CallKeys {
    pub fn of(session: &SessionRecord) -> Self {
        Self::new(
            session.session.clone(),
            session.imported_calls.clone(),
            session.content.as_ref(),
        )
    }

    /// The keys of a session, including the journal name needed to look up Pi dispatches.
    pub(crate) fn new(
        session: String,
        imports: Vec<ImportedCalls>,
        content: Option<&store::harness_content::ContentLocator>,
    ) -> Self {
        Self {
            pi_names: PiNames::new(&session, content),
            step_session: match content {
                Some(store::harness_content::ContentLocator::Antigravity { session, .. }) => {
                    Some(session.clone())
                }
                _ => None,
            },
            session,
            imports,
        }
    }

    /// The keys of a session that imported no calls, whose host session id is `session`.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn native(session: &str) -> Self {
        Self::new(session.into(), Vec::new(), None)
    }

    /// The served key of Pi call `call` in reply `entry`: this module's own key, or, for a
    /// call in an entry a moved session's previous runner held, the key that runner gave
    /// it, with that runner as its carrier.
    pub(crate) fn pi(
        &self,
        index: Index<'_>,
        entry: &Value,
        call: &str,
    ) -> rusqlite::Result<Option<Keyed>> {
        let Some(entry_id) = pi_keyed_entry(entry, call) else {
            return Ok(None);
        };
        self.pi_named(index, entry_id, call).map(Some)
    }

    /// [`Self::pi`], for a call named by the reply's entry id `mid` and its call id, as
    /// live events and ride records name it.
    pub(crate) fn pi_named(
        &self,
        index: Index<'_>,
        mid: &str,
        call: &str,
    ) -> rusqlite::Result<Keyed> {
        let named = format!("{}/{mid}/{call}", self.session);
        let journal = self
            .pi_names
            .as_ref()
            .and_then(|names| names.journal_key(&named));
        // Keys that a moved session kept for some of its calls are stored under the runner's
        // name for the session.
        let mut keyed = self.served(index, mid, named.clone(), || pi_imported_key(mid, call))?;
        if let Some(journal) = journal {
            if keyed.carrier.is_none() {
                keyed.key = journal.clone();
            }
            keyed.own = journal;
            keyed.pi_named = Some(named);
        }
        Ok(keyed)
    }

    /// The served key of the call `call` that reply `reply` made, for a result entry its
    /// host chained right after that reply (Pi's `toolResult`, whose call keys name the
    /// reply's entry id).
    pub(crate) fn of_chained_result(
        &self,
        index: Index<'_>,
        reply: &str,
        call: &str,
    ) -> rusqlite::Result<Keyed> {
        self.pi_named(index, reply, call)
    }

    /// The stems of the durable keys this session gives the calls message `mid` made under
    /// its own name, besides the bare `<mid>` every host keyed by message shares: a key is
    /// `<stem>/<call id>`. Pi's keys name the journal's session id (`<session>/<mid>`), and
    /// versions up to 0.1.4 kept some facts under the runner's name for it. Deleting by each stem's
    /// exact range removes this message's calls and no other's.
    pub(in crate::runner) fn named_stems(&self, mid: &str) -> Vec<String> {
        let mut stems = vec![format!("{}/{mid}", self.session)];
        if let Some(names) = &self.pi_names {
            stems.push(format!("{}/{mid}", names.journal));
        }
        stems
    }

    pub(in crate::runner) fn step_stem(&self, mid: &str) -> Option<String> {
        self.step_session
            .as_ref()
            .map(|session| format!("g:{session}/{mid}"))
    }

    /// Keep an imported key or an older key recorded without the session ID.
    /// Look up the original in this session only, never by the model's call ID alone.
    pub(super) fn step_call(
        &self,
        tx: &store::Tx<'_>,
        mid: &str,
        id: &str,
    ) -> rusqlite::Result<Keyed> {
        let prior = self.derived(&index_of(tx), mid, format!("{mid}/{id}"))?;
        let Some(native) = &self.step_session else {
            return Ok(prior);
        };
        if prior.carrier.is_some() || tx.recorded_call_key(&prior.key)? {
            return Ok(prior);
        }
        Ok(Keyed::own(crate::neutral::antigravity::call_key(
            native, mid, id,
        )))
    }

    /// The served key of a call this module keys `own` in message `mid` on a harness whose
    /// keys don't name the session (OpenCode 2).
    pub(crate) fn derived(
        &self,
        index: Index<'_>,
        mid: &str,
        own: String,
    ) -> rusqlite::Result<Keyed> {
        let imported = own.clone();
        self.served(index, mid, own, || imported)
    }

    /// The served key of Claude Code call `id` in the answer whose provider message id is
    /// `mid`: this module's own key, `<mid>/<id>`, or, for a call a moved session's previous
    /// runner held, the key that runner gave it, with that runner as its carrier.
    pub(crate) fn claude_code(
        &self,
        index: Index<'_>,
        mid: &str,
        id: &str,
    ) -> rusqlite::Result<Keyed> {
        self.derived(index, mid, format!("{mid}/{id}"))
    }

    fn served(
        &self,
        index: Index<'_>,
        mid: &str,
        own: String,
        imported: impl FnOnce() -> String,
    ) -> rusqlite::Result<Keyed> {
        if self.imports.is_empty() {
            return Ok(Keyed::own(own));
        }
        for import in &self.imports {
            if let Some(key) = import.keys.get(&own) {
                return Ok(Keyed {
                    key: key.clone(),
                    carrier: Some(import.carrier.clone()),
                    own,
                    pi_named: None,
                });
            }
        }
        let Some((ordinal, written_at)) = index(mid)? else {
            return Ok(Keyed::own(own));
        };
        // A message the carrier held has its number and its write time at or before the
        // last one it held. One stored after the move is newer, even when it takes an
        // older number (a person went back to an earlier entry of Pi's session tree).
        let held = self.imports.iter().find(|import| {
            import.through.as_ref().is_some_and(|through| {
                ordinal <= through.ordinal && written_at <= through.written_at
            })
        });
        Ok(match held {
            Some(import) => Keyed {
                key: imported(),
                carrier: Some(import.carrier.clone()),
                own,
                pi_named: None,
            },
            None => Keyed::own(own),
        })
    }

    /// Each tool call `message` holds, in the order the message holds them, by the model's
    /// call id (empty when the call has none), with its served key, or `None` for a call
    /// with no key yet.
    pub fn of_message(
        &self,
        index: Index<'_>,
        message: &Value,
    ) -> rusqlite::Result<Vec<(String, Option<Keyed>)>> {
        if is_pi_entry(message) {
            return pi_calls(message)
                .map(|block| block["id"].as_str().unwrap_or_default())
                .map(|id| Ok((id.to_owned(), self.pi(index, message, id)?)))
                .collect();
        }
        if message["content"].is_array() {
            let mid = message["id"].as_str().unwrap_or_default();
            return opencode2_tools(message)
                .map(|item| (item, item["id"].as_str().unwrap_or_default()))
                .map(|(item, id)| {
                    let keyed = opencode2_key(message, item)
                        .map(|own| self.derived(index, mid, own))
                        .transpose()?;
                    Ok((id.to_owned(), keyed))
                })
                .collect();
        }
        // No other host's message keeps its calls in a form read here.
        Ok(Vec::new())
    }
}

/// The two recorded names of a hosted Pi session when its journal has its own id.
#[derive(Clone, Debug)]
pub(super) struct PiNames {
    runner: String,
    journal: String,
}

impl PiNames {
    fn new(runner: &str, content: Option<&store::harness_content::ContentLocator>) -> Option<Self> {
        let Some(store::harness_content::ContentLocator::Pi {
            session: journal, ..
        }) = content
        else {
            return None;
        };
        (runner != journal).then(|| Self {
            runner: runner.to_owned(),
            journal: journal.clone(),
        })
    }

    /// Live controls already hold their served key. Read only the identity fields needed
    /// to match it to the dispatch, rather than decoding the session's plan as well.
    pub(super) fn in_tx(tx: &store::Tx<'_>) -> rusqlite::Result<Option<Self>> {
        type Identity = (String, Option<store::harness_content::ContentLocator>);
        Ok(tx
            .session_projection::<Identity>(&["$.session", "$.content"])?
            .and_then(|(runner, content)| Self::new(&runner, content.as_ref())))
    }

    pub(super) fn journal_key(&self, runner_key: &str) -> Option<String> {
        Self::rekey(runner_key, &self.runner, &self.journal)
    }

    pub(super) fn runner_key(&self, journal_key: &str) -> Option<String> {
        Self::rekey(journal_key, &self.journal, &self.runner)
    }

    fn rekey(key: &str, from: &str, to: &str) -> Option<String> {
        let suffix = key.strip_prefix(from)?.strip_prefix('/')?;
        Some(format!("{to}/{suffix}"))
    }
}

/// Where call `keyed` was dispatched and the schema pin it ran under: recorded under its
/// served key, this module's own key, or an older one of Pi. Older Pi extensions recorded
/// a call under its call id `call` alone.
pub(crate) fn dispatch_of(
    tx: &store::Tx<'_>,
    keyed: &Keyed,
    call: &str,
    pi: bool,
) -> rusqlite::Result<Option<(String, String)>> {
    Ok(match dispatch_or_refusal_of(tx, keyed, call, pi)? {
        Some(Dispatched::To(module, pin)) => Some((module, pin)),
        _ => None,
    })
}

/// [`dispatch_of`], or why the plan's checks refused the call.
pub(crate) fn dispatch_or_refusal_of(
    tx: &store::Tx<'_>,
    keyed: &Keyed,
    call: &str,
    pi: bool,
) -> rusqlite::Result<Option<Dispatched>> {
    if let Some(found) = keyed.recorded(|key| tx.dispatch_or_refusal(key))? {
        return Ok(Some(found));
    }
    if pi {
        let found = tx.call_dispatch(call)?;
        return Ok(found.map(|(module, pin)| Dispatched::To(module, pin)));
    }
    Ok(None)
}

/// Put on a display row's call the schema pin it ran under, or that a check refused it.
pub(super) fn show_dispatch(
    call: &mut cortexkit_role_llm_runner::display::ToolCallPart,
    dispatched: Option<Dispatched>,
) {
    call.schema_pin = match dispatched {
        Some(Dispatched::To(_, pin)) => Some(pin),
        Some(Dispatched::Refused(why)) => {
            call.unanswered = Some(store::pre_tool::unanswered(&why).to_owned());
            None
        }
        None => None,
    };
}

pub(super) fn route_of(
    tx: &store::Tx<'_>,
    keyed: &Keyed,
) -> rusqlite::Result<Option<(String, crate::native_tools::tool_routes::RecordedRoute)>> {
    keyed.recorded(|key| tx.dispatched_route(key))
}

/// The attribution of the calls of `message`, stored as `mid`. A call that a change of harness
/// brought here is served as the session it came from served it.
pub(super) fn attribution_for_entry(
    tx: &store::Tx<'_>,
    keys: &CallKeys,
    message: &Value,
    mid: &str,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    let mut calls = own_attribution(tx, keys, message, mid)?;
    super::read::kept::attribute(tx, mid, &mut calls)?;
    Ok(calls)
}

fn own_attribution(
    tx: &store::Tx<'_>,
    keys: &CallKeys,
    message: &Value,
    mid: &str,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    if message["role"] == "assistant"
        && message.get("id").is_none()
        && message["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_use"))
    {
        return message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "tool_use")
            .filter_map(|block| block["id"].as_str())
            .map(|id| {
                let keyed = keys.claude_code(&index_of(tx), mid, id)?;
                let mut call = ToolCallAttribution::new(id);
                if let Some((provider, choice)) = route_of(tx, &keyed)? {
                    call.tool_route = choice.remote().cloned();
                    if call.tool_route.is_some() {
                        call.dispatched_to = Some(provider);
                    }
                }
                call.call_key = Some(keyed.key);
                call.call_carrier = keyed.carrier;
                Ok(call)
            })
            .collect();
    }
    attribution(tx, keys, message)
}

pub(super) fn attribution(
    tx: &store::Tx<'_>,
    keys: &CallKeys,
    message: &Value,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    let served = keys.of_message(&index_of(tx), message)?;
    if is_pi_entry(message) {
        let mid = message["id"].as_str().unwrap_or_default();
        return served
            .into_iter()
            .filter(|(id, _)| !id.is_empty())
            .map(|(id, keyed)| {
                let mut call = ToolCallAttribution::new(&id);
                if let Some(keyed) = keyed {
                    if let Some((module, _)) = dispatch_of(tx, &keyed, &id, true)? {
                        call.dispatched_to = Some(module);
                        // Pi stores a call's result as an entry of its own, so the reply
                        // holding the call can't say whether it was answered. A call the
                        // runner still holds as running has no answer yet.
                        call.indeterminate = tx.live_tool(mid, &id)?.is_some();
                    }
                    if let Some((provider, choice)) = route_of(tx, &keyed)? {
                        if let Some(route) = choice.remote() {
                            call.dispatched_to = Some(provider);
                            call.tool_route = Some(route.clone());
                            call.indeterminate = tx.live_tool(mid, &id)?.is_some();
                        }
                    }
                    call.call_key = Some(keyed.key);
                    call.call_carrier = keyed.carrier;
                }
                Ok(call)
            })
            .collect();
    }
    if message["content"].is_array() {
        return opencode2_tools(message)
            .zip(served)
            .filter(|(_, (id, _))| !id.is_empty())
            .map(|(item, (id, keyed))| {
                let mut call = ToolCallAttribution::new(&id);
                if let Some(keyed) = keyed {
                    if let Some((module, _)) = dispatch_of(tx, &keyed, &id, false)? {
                        call.dispatched_to = Some(module);
                        call.indeterminate = item["state"]["status"] == "running";
                    }
                    call.tool_route =
                        route_of(tx, &keyed)?.and_then(|(_, choice)| choice.remote().cloned());
                    call.call_key = Some(keyed.key);
                    call.call_carrier = keyed.carrier;
                }
                Ok(call)
            })
            .collect();
    }
    if super::read::gemini_body(message) {
        return gemini_attribution(tx, keys, message);
    }
    // No other host's message keeps its calls in a form read here.
    Ok(Vec::new())
}

/// The calls of an Antigravity step (`gemini-steps`): one per `functionCall` part, in the
/// order the model wrote them. Each keeps the same key its dispatch is
/// recorded under and its display row's tool call carries. Its result arrives in a later
/// `tool` step, so a dispatched call stays indeterminate while its record still waits for
/// an answer.
fn gemini_attribution(
    tx: &store::Tx<'_>,
    keys: &CallKeys,
    step: &Value,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    let mid = step["id"].as_str().unwrap_or_default();
    step["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|part| part["functionCall"]["id"].as_str())
        .filter(|id| !id.is_empty())
        .map(|id| {
            let keyed = keys.step_call(tx, mid, id)?;
            let mut call = ToolCallAttribution::new(id);
            if let Some((module, _)) = dispatch_of(tx, &keyed, id, false)? {
                call.dispatched_to = Some(module);
                call.indeterminate = keyed
                    .recorded(|key| tx.tool_call_record(key))?
                    .is_some_and(|record| record.state.open());
            }
            if let Some((provider, choice)) = route_of(tx, &keyed)? {
                if let Some(route) = choice.remote() {
                    call.dispatched_to = Some(provider);
                    call.tool_route = Some(route.clone());
                }
            }
            call.call_key = Some(keyed.key);
            call.call_carrier = keyed.carrier;
            Ok(call)
        })
        .collect()
}

/// A tool's label as recorded for the specific call. Do not look in the current
/// plan: it may call the same tool something else by the time the row is read.
pub(super) fn recorded_display_labels(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    profile: &str,
    mid: &str,
    message: &Value,
    row: &cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<std::collections::BTreeMap<String, String>> {
    use crate::compaction;
    use cortexkit_role_llm_runner::display::DisplayPart;
    use std::collections::BTreeMap;

    let mut calls = row
        .parts
        .iter()
        .filter_map(|part| match part {
            DisplayPart::ToolCall(call) => Some(call),
            _ => None,
        })
        .peekable();
    let mut labels = BTreeMap::new();
    if calls.peek().is_none() {
        return Ok(labels);
    }
    let keys = CallKeys::of(session);
    let index = index_of(tx);
    let supplied: BTreeMap<_, _> = if matches!(
        profile,
        compaction::PI_SERIALIZER_PROFILE | compaction::OPENCODE2_SERIALIZER_PROFILE
    ) {
        keys.of_message(&index, message)?.into_iter().collect()
    } else {
        BTreeMap::new()
    };
    for call in calls {
        let id = &call.tool_call_id;
        let key = match profile {
            compaction::ANTHROPIC_SERIALIZER_PROFILE => Some(keys.claude_code(&index, mid, id)?),
            compaction::GEMINI_SERIALIZER_PROFILE => Some(keys.step_call(tx, mid, id)?),
            _ => supplied.get(id).cloned().flatten(),
        };
        if let Some(key) = key {
            if let Some(label) = key.recorded(|key| tx.recorded_tool(key))? {
                labels.insert(id.clone(), label);
            }
        }
    }
    Ok(labels)
}

pub(super) fn display(
    tx: &store::Tx<'_>,
    keys: &CallKeys,
    message: &Value,
    row: &mut cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<()> {
    if is_pi_entry(message) {
        let served = keys.of_message(&index_of(tx), message)?;
        for ((id, keyed), call) in served.into_iter().zip(row.tool_calls_mut()) {
            if id.is_empty() {
                continue;
            }
            let dispatched = match &keyed {
                Some(keyed) => {
                    let times = keyed.times(tx)?;
                    call.started_at = times.dispatched_at;
                    call.finished_at = times.answered_at;
                    dispatch_or_refusal_of(tx, keyed, &id, true)?
                }
                None => None,
            };
            show_dispatch(call, dispatched);
            call.call_carrier = keyed.as_ref().and_then(|keyed| keyed.carrier.clone());
            call.call_key = keyed.map(|keyed| keyed.key);
        }
        return Ok(());
    }
    if message["content"].is_array() {
        let served = keys.of_message(&index_of(tx), message)?;
        let mut cuts = Vec::new();
        let shown = row.parts.iter_mut().filter_map(|part| match part {
            cortexkit_role_llm_runner::display::DisplayPart::ToolCall(call) => Some(call),
            _ => None,
        });
        for ((item, (id, keyed)), call) in opencode2_tools(message).zip(served).zip(shown) {
            // A call no tool answered says why, as its tool time does.
            if let Some(why) = super::read::opencode2_unanswered(item) {
                call.unanswered = Some(why.to_owned());
            }
            // The call's times are the ones its tool time on `session.read` carries: those
            // OpenCode stored on the item, each absent when OpenCode recorded none.
            (call.started_at, call.finished_at) = super::read::opencode2_tool_times(item);
            let dispatched = match &keyed {
                Some(keyed) => dispatch_or_refusal_of(tx, keyed, &id, false)?,
                None => None,
            };
            show_dispatch(call, dispatched);
            // The call's result sits in the same stored part, so the part's durable call
            // key names the call whose counts it shows.
            if let Some(keyed) = &keyed {
                if let Some(cut) = keyed.recorded(|key| tx.result_cut(key))? {
                    cuts.push((call.part.clone(), cut));
                }
            }
            call.call_carrier = keyed.as_ref().and_then(|keyed| keyed.carrier.clone());
            call.call_key = keyed.map(|keyed| keyed.key);
        }
        for (part, cut) in cuts {
            let result = row.parts.iter_mut().find_map(|shown| match shown {
                cortexkit_role_llm_runner::display::DisplayPart::ToolResult(result)
                    if result.part == part && !result.provider_executed =>
                {
                    Some(result)
                }
                _ => None,
            });
            if let Some(result) = result {
                result.cut = Some(cut);
            }
        }
        return Ok(());
    }
    // No other host's message keeps its calls in a form read here.
    Ok(())
}

#[cfg(test)]
mod gemini_tests {
    use super::*;
    use store::tool_call_records::{CallState, ToolCallRecord};

    fn record(key: &str, call: &str) -> ToolCallRecord {
        ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: call.into(),
            incarnation: "run-1".into(),
            provider: "prefrontal-core".into(),
            tool: "echo".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "{}".into(),
            deadline_at: u64::MAX / 2,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        }
    }

    /// An Antigravity model step carries its calls as Gemini `functionCall` parts. A read
    /// serves one attribution per call, keyed `<step id>/<call id>` as its display row
    /// is: the module it was dispatched to, and whether it still waits for its answer.
    /// A call the runner never dispatched (one of the agent's own tools) has its key and
    /// nothing else, and a step with no calls has none.
    #[test]
    fn an_antigravity_steps_calls_are_attributed_by_their_step_key() {
        let step = json!({"id": "step-1", "kind": "model", "role": "model", "status": 3,
            "createdAt": 1, "finishedAt": 2, "stepDigest": "d", "stopReason": 2,
            "toolCallId": "", "toolName": "", "trajectoryId": "", "parts": [
            {"text": "I will echo the sample text."},
            {"functionCall": {"id": "answered", "name": "mcp_thalamus_echo",
                "args": {"text": "a"}}, "thoughtSignature": "c2ln"},
            {"functionCall": {"id": "running", "name": "mcp_thalamus_echo",
                "args": {"text": "b"}}},
            {"functionCall": {"id": "native", "name": "view_file", "args": {}}},
        ]});
        let result = json!({"id": "step-2", "kind": "tool", "role": "user", "status": 3,
            "stepDigest": "e", "toolCallId": "answered", "toolName": "mcp_thalamus_echo",
            "parts": [{"functionResponse": {"id": "answered", "name": "mcp_thalamus_echo",
                "response": {"output": "ok"}}}]});
        let fixture = super::super::stand_in::fixture();
        fixture
            .runner
            .store
            .write("test", |tx| {
                for (key, call) in [
                    ("step-1/answered", "answered"),
                    ("step-1/running", "running"),
                ] {
                    tx.record_tool_call(&record(key, call), 1)?;
                    tx.record_call_dispatch(key, "prefrontal-core", "pin")?;
                }
                assert!(tx.settle_tool_call(
                    "step-1/answered",
                    "run-1",
                    1,
                    &json!({"outcome": "completed", "result": {"content": []}}),
                    2,
                )?);
                Ok(())
            })
            .unwrap();
        let attributed = |message: &Value, mid: &str| {
            fixture
                .runner
                .store
                .read("test", |tx| {
                    attribution_for_entry(tx, &CallKeys::native("test"), message, mid)
                })
                .unwrap()
        };
        assert_eq!(
            serde_json::to_value(attributed(&step, "step-1")).unwrap(),
            json!([
                {"tool_call_id": "answered", "call_key": "step-1/answered",
                    "dispatched_to": "prefrontal-core", "indeterminate": false},
                {"tool_call_id": "running", "call_key": "step-1/running",
                    "dispatched_to": "prefrontal-core", "indeterminate": true},
                {"tool_call_id": "native", "call_key": "step-1/native", "indeterminate": false},
            ])
        );
        assert!(attributed(&result, "step-2").is_empty());
    }
}
