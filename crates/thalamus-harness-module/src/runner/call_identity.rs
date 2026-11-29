//! One identity projection for attribution, call pages, display rows and live events.
use super::*;
use cortexkit_role_llm_runner::read::ToolCallAttribution;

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

/// The durable key this module gives a Pi tool call is `<Pi session id>/<assistant entry
/// id>/<call id>` ([`CallKeys::pi`]). The call id is the model's, which a model may reuse
/// in a later step, and the entry id tells the two apart, as on OpenCode 2. An entry id is
/// only an 8-hex id unique within its own session, so the session id makes the key unique
/// across every session this module hosts. The Pi extension sends the same key when it
/// runs the call in the module (`callKey` in pi-extension/thalamus/head/tools.ts), so the
/// dispatch record and every projection agree. Pi hands every call of a reply that stopped
/// to use tools to execution once that reply is stored, so such a reply's calls have keys
/// and any other reply's calls (cut off before Pi ran them) have none. This is the entry id
/// of a Pi reply whose call `call` has a key: a reply that stopped to use tools, and a call
/// with an id.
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
pub(crate) struct ImportedCalls {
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
pub(crate) struct Through {
    pub mid: String,
    pub ordinal: u64,
    pub written_at: u64,
}

/// A call's key as it is served, the runner that minted it when that is another runner,
/// and the key this module would give the call itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Keyed {
    pub key: String,
    pub carrier: Option<String>,
    own: String,
}

impl Keyed {
    /// A call keyed by this module.
    pub(crate) fn own(key: String) -> Self {
        Self {
            own: key.clone(),
            key,
            carrier: None,
        }
    }
}

/// Where the session's message index puts message `mid`: its number and the time it was
/// stored, or `None` for a message it doesn't hold.
pub(crate) type Index<'a> = &'a dyn Fn(&str) -> rusqlite::Result<Option<(u64, u64)>>;

/// [`Index`] over the session `tx` reads.
pub(crate) fn index_of<'a>(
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
pub(crate) struct CallKeys {
    session: String,
    /// A hosted Pi worker may have its own journal id under the runner's session name.
    pi_journal_session: Option<String>,
    imports: Vec<ImportedCalls>,
}

impl CallKeys {
    pub(crate) fn of(session: &SessionRecord) -> Self {
        let mut keys = Self::new(session.session.clone(), session.imported_calls.clone());
        if let Some(store::harness_content::ContentLocator::Pi {
            session: journal, ..
        }) = &session.content
        {
            if journal != &session.session {
                keys.pi_journal_session = Some(journal.clone());
            }
        }
        keys
    }

    /// The keys of host session `session`, which imported `imports`.
    pub(crate) fn new(session: String, imports: Vec<ImportedCalls>) -> Self {
        Self {
            session,
            imports,
            pi_journal_session: None,
        }
    }

    /// The keys of a session that imported no calls, whose host session id is `session`.
    #[cfg(test)]
    pub(crate) fn native(session: &str) -> Self {
        Self {
            session: session.into(),
            pi_journal_session: None,
            imports: Vec::new(),
        }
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
        let own = format!("{}/{entry_id}/{call}", self.session);
        self.served(index, entry_id, own, || pi_imported_key(entry_id, call))
            .map(Some)
    }

    /// [`Self::pi`], for a call named by the reply's entry id `mid` and its call id, as
    /// live events and ride records name it.
    pub(crate) fn pi_named(
        &self,
        index: Index<'_>,
        mid: &str,
        call: &str,
    ) -> rusqlite::Result<Keyed> {
        let own = format!("{}/{mid}/{call}", self.session);
        self.served(index, mid, own, || pi_imported_key(mid, call))
    }

    pub(super) fn pi_route_of(
        &self,
        tx: &store::Tx<'_>,
        keyed: &Keyed,
    ) -> rusqlite::Result<Option<(String, crate::native_tools::tool_routes::RecordedRoute)>> {
        let found = route_of(tx, keyed)?;
        // Pi's extension keys the dispatch with the journal's session id. Only look up
        // the new optional route fact under that id; keep serving the existing call key.
        if let (None, Some(journal), Some(suffix)) = (
            &found,
            &self.pi_journal_session,
            keyed.own.strip_prefix(&self.session),
        ) {
            return tx.dispatched_route(&format!("{journal}{suffix}"));
        }
        Ok(found)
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
            },
            None => Keyed::own(own),
        })
    }

    /// Each tool call `message` holds, in the order the message holds them, by the model's
    /// call id (empty when the call has none), with its served key, or `None` for a call
    /// with no key yet.
    pub(crate) fn of_message(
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

/// Where call `keyed` was dispatched and the schema pin it ran under: recorded under its
/// served key, or under this module's own key for it. On Pi, a call an older extension ran
/// was recorded under its call id `call` alone.
pub(crate) fn dispatch_of(
    tx: &store::Tx<'_>,
    keyed: &Keyed,
    call: &str,
    pi: bool,
) -> rusqlite::Result<Option<(String, String)>> {
    if let Some(found) = tx.call_dispatch(&keyed.key)? {
        return Ok(Some(found));
    }
    if keyed.own != keyed.key {
        if let Some(found) = tx.call_dispatch(&keyed.own)? {
            return Ok(Some(found));
        }
    }
    if pi {
        return tx.call_dispatch(call);
    }
    Ok(None)
}

pub(super) fn route_of(
    tx: &store::Tx<'_>,
    keyed: &Keyed,
) -> rusqlite::Result<Option<(String, crate::native_tools::tool_routes::RecordedRoute)>> {
    let route = tx.dispatched_route(&keyed.key)?;
    if route.is_none() && keyed.key != keyed.own {
        return tx.dispatched_route(&keyed.own);
    }
    Ok(route)
}

pub(super) fn attribution_for_entry(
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
                    if let Some((provider, choice)) = keys.pi_route_of(tx, &keyed)? {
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
    // No other host's message keeps its calls in a form read here.
    Ok(Vec::new())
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
            call.schema_pin = match &keyed {
                Some(keyed) => dispatch_of(tx, keyed, &id, true)?.map(|(_, pin)| pin),
                None => None,
            };
            call.call_carrier = keyed.as_ref().and_then(|keyed| keyed.carrier.clone());
            call.call_key = keyed.map(|keyed| keyed.key);
        }
        return Ok(());
    }
    if message["content"].is_array() {
        let served = keys.of_message(&index_of(tx), message)?;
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
            call.schema_pin = match &keyed {
                Some(keyed) => dispatch_of(tx, keyed, &id, false)?.map(|(_, pin)| pin),
                None => None,
            };
            call.call_carrier = keyed.as_ref().and_then(|keyed| keyed.carrier.clone());
            call.call_key = keyed.map(|keyed| keyed.key);
        }
        return Ok(());
    }
    // No other host's message keeps its calls in a form read here.
    Ok(())
}
