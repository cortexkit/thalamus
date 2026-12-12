//! llm-runner `tag_read` (contract §9.6.1): `session.read {tag, call_key}` answers the
//! entry that a model-visible part number named in the model request that made a call.
//!
//! The call fixes the meaning, never today's numbering: an undo can give a removed
//! part's number to a new part, so the runner keeps every part each number was given,
//! with when it was first shown for that part (`runner_part_number`,
//! [`crate::neutral::store`]). A call is recorded when it reaches the runner, after its
//! step's request was numbered and before its provider sees it
//! (`harness_runner_tool_call`), so the number is looked up as it stood when that
//! request was rendered. The session's owner (the application coordinating agents)
//! asks for a citation while the citing call still runs, when no undo can land (the
//! session is busy for the whole step).
//!
//! An undo can remove a call's message from the current line without deleting its
//! call record. Tag reads refuse `unknown_call` if the message is off the current line
//! and either a later request numbered it or its run ended. These facts distinguish
//! an undo from a message not yet ingested. A request's recorded numbering can also
//! show that the tag was never visible to the call.
use super::*;
use cortexkit_role_llm_runner::read::{MediaMode, ReadMessage, ReadMode, TagReadRequest};
use cortexkit_role_llm_runner::scope_admission::ScopeKind;

/// Whether a `session.read` body is a tag selector rather than a page request: the
/// contract parses a body carrying `tag` as the selector, and a body naming only
/// `call_key` is a selector missing its `tag`.
pub(super) fn is_selector(params: &Value) -> bool {
    params.get("tag").is_some() || params.get("call_key").is_some()
}

/// The refusal of a call key that names no call this session's own model made on this
/// runner: an unknown or foreign key, a call imported with a moved session, or a call
/// an undo removed since.
fn unknown_call() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_CALL,
        "the call key names no call of this session",
        None,
    )
}

/// The refusal of a number the call's model request didn't show, or one this runner
/// never gave a part.
fn unknown_tag() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_TAG,
        "the call's model request showed no part under this number",
        None,
    )
}

/// The refusal of a number no request recorded that lies in a stretch of the session's
/// history whose part numbers can't be placed (`store::number_unknown`): numbering the
/// session's entries now can't say which part held it, so the runner doesn't guess
/// (compaction contract 0.4.5: `unknown_tag` with `detail.cause` `numbers_unknown`).
fn numbers_unknown_tag() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_TAG,
        "the runner can't place this part number: it lies in history whose numbers are unknown",
        Some(json!({"cause": cortexkit_role_compaction::wire::codes::NUMBERS_UNKNOWN})),
    )
}

/// The id of the message holding a call this module keyed `key` in `session`: OpenCode
/// 2 and Claude Code key a call `<message id>/<call id>`, and Pi
/// `<Pi session id>/<entry id>/<call id>`
/// (`call_identity`). `None` for a key of any other shape, which this module never
/// gave one of the session's calls.
fn call_message<'a>(session: &SessionRecord, key: &'a str) -> Option<(&'a str, &'a str)> {
    let rest = if session.harness == crate::runner::host::PI {
        key.strip_prefix(session.session.as_str())?
            .strip_prefix('/')?
    } else {
        key
    };
    rest.split_once('/')
        .filter(|(mid, call)| !mid.is_empty() && !call.is_empty())
}

/// The zero-based position of part `part` in the entry's stored parts, as a read's
/// part digests list them (`stored`). Pi and Claude Code tool calls are numbered under
/// their call ids but stored under their content blocks' positions, so a part not found
/// by its id is looked up as the content block carrying that id.
fn part_index(stored: &[String], part: &str, message: &Value) -> Option<u32> {
    let position = |key: &str| stored.iter().position(|stored| stored == key);
    let found = position(part).or_else(|| {
        let content = message["message"]["content"]
            .as_array()
            .or_else(|| message["content"].as_array())?;
        let block = content.iter().position(|block| block["id"] == part)?;
        position(&block.to_string())
    })?;
    u32::try_from(found).ok()
}

impl Runner {
    /// Answer a tag selector on `session.read`: refused naming `tag` on a runner without
    /// the group, then decoded strictly, then admitted only for the session's owner on
    /// its own plain route, all before any lookup.
    pub(super) async fn tag_read(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<String, Refusal> {
        if !declares_group(binding.harness(), groups::TAG_READ) {
            return Err(Refusal::invalid("tag"));
        }
        let request = TagReadRequest::decode(params).map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        self.admit_tag_reader(binding, &session_ref, &request)?;
        let Some(session) = self.readable(binding).await? else {
            return Err(unknown_call());
        };
        let compaction = self.compaction().ok_or_else(unknown_tag)?;
        let sessions = &compaction.sessions;
        let key = request.call_key.as_str();

        // The call: recorded for this session, keyed by this module, and still on the
        // session's history. The call's message is first numbered by the request after
        // the one that made the call; a message once numbered and now gone was removed
        // by an undo, and the call with it.
        let (call_mid, call_id) = call_message(&session, key).ok_or_else(unknown_call)?;
        let recorded_at = self
            .store
            .snapshot(&session_ref, |tx| {
                let keys = super::call_identity::CallKeys::of(&session);
                let index = super::call_identity::index_of(tx);
                let keyed = if session.harness == crate::runner::host::PI {
                    keys.pi_named(&index, call_mid, call_id)?
                } else {
                    keys.derived(&index, call_mid, key.to_owned())?
                };
                if keyed.carrier.is_some() || keyed.key != key {
                    return Ok(None);
                }
                // The journal key is an internal lookup, not another accepted wire key.
                keyed.recorded(|stored| {
                    Ok(tx
                        .tool_call_record(stored)?
                        .and(tx.tool_call_changed_at(stored)?))
                })
            })?
            .ok_or_else(unknown_call)?;
        let call_numbered_at = sessions
            .first_numbered_at(&session_ref, call_mid)
            .map_err(|error| Refusal::transient(&error))?;
        let on_path = |mid: &str| -> Result<Option<u64>, Refusal> {
            Ok(self
                .store
                .snapshot(&session_ref, |tx| tx.entry_ordinal(&session.lineage, mid))?)
        };
        if on_path(call_mid)?.is_none() {
            // A message off the history is either a reply still being written, which
            // intake hasn't stored yet, or one an undo removed. A request that asked the
            // module numbered the call's message, which proves it was stored. A request
            // that went out without asking recorded no number, so the call's run decides:
            // intake recorded the call for its run when it took the message in, a run
            // ends only after its last reply is stored, and an undo can't land while a
            // run is under way. A call of an ended run whose message is gone was removed.
            let run_ended = || -> Result<bool, Refusal> {
                Ok(self.store.snapshot(&session_ref, |tx| {
                    let Some(run) = tx.run_of_call_message(call_mid)? else {
                        return Ok(false);
                    };
                    Ok(tx
                        .run_state::<RunRecord>(&run)?
                        .is_some_and(|run| run.terminal()))
                })?)
            };
            if call_numbered_at.is_some() || run_ended()? {
                return Err(unknown_call());
            }
        }

        // When the request that made the call was rendered: at or before the call's
        // record, which a call changes again as it settles, and before the next request,
        // which first numbered the call's own message.
        let at = match call_numbered_at {
            Some(next) => recorded_at.min(next.saturating_sub(1)),
            None => recorded_at,
        };
        // A number that request didn't show is unknown to the call, even when an earlier
        // request showed it (a cut part) or a later one gave it to a new part.
        if let Some((_, shown)) = sessions
            .writing_request(&session_ref, at)
            .await
            .map_err(|error| Refusal::transient(&error))?
        {
            if !shown.contains(request.tag) {
                return Err(unknown_tag());
            }
        }
        let recorded = sessions
            .numbered(&session_ref, request.tag, at)
            .map_err(|error| Refusal::transient(&error))?;
        let (mid, part) = match recorded {
            Some(named) => named,
            // Claude Code forwards unnumbered requests until a compaction provider is
            // attached. Its numbered requests record every assignment before forwarding,
            // so numbering the file later would invent a citation the call never saw.
            None if session.harness == crate::runner::host::CLAUDE_CODE => {
                let stretches = self
                    .store
                    .snapshot(&session_ref, |tx| tx.numbers_unknown(&session.lineage))?;
                return Err(
                    if stretches.iter().any(|stretch| stretch.covers(request.tag)) {
                        numbers_unknown_tag()
                    } else {
                        unknown_tag()
                    },
                );
            }
            // The call's request showed the number, and no request had recorded it by
            // then. Only a request that asks the module records the numbers it shows, and
            // a request that goes out without asking gives what it appends the next
            // numbers counted on, as the runner numbers the same messages. The number
            // then names the one part that holds it among the messages before the
            // call's own: an undo that reached one of those removed the call too.
            None => {
                let call_ordinal = on_path(call_mid)?;
                let before_call = |mid: &str| -> Result<bool, Refusal> {
                    Ok(mid != call_mid
                        && on_path(mid)?
                            .is_some_and(|ordinal| call_ordinal.is_none_or(|call| ordinal < call)))
                };
                // A later request that asked has recorded it since.
                let mut named = None;
                for (mid, part) in sessions
                    .numbered_ever(&session_ref, request.tag)
                    .map_err(|error| Refusal::transient(&error))?
                {
                    if before_call(&mid)? {
                        named = Some((mid, part));
                        break;
                    }
                }
                match named {
                    Some(named) => named,
                    // Or none has: the part is found by numbering the session's entries
                    // as the runner numbers them now, those before the window's cut
                    // through the runner's index. A session whose entries can't be mapped
                    // has no such part to name.
                    None => {
                        let lineage = session.lineage.clone();
                        let stretches = self
                            .store
                            .snapshot(&session_ref, |tx| tx.numbers_unknown(&lineage))?;
                        if stretches.iter().any(|stretch| stretch.covers(request.tag)) {
                            return Err(numbers_unknown_tag());
                        }
                        use super::compaction::PartNumbered;
                        match self
                            .compaction_part_numbered(&session_ref, &session, request.tag)
                            .await
                            .map_err(|_| unknown_tag())?
                        {
                            PartNumbered::Found(mid, part) if before_call(&mid)? => (mid, part),
                            PartNumbered::Found(..) | PartNumbered::Absent => {
                                return Err(unknown_tag())
                            }
                            PartNumbered::NumbersUnknown => return Err(numbers_unknown_tag()),
                            PartNumbered::Filling => {
                                return Err(Refusal::transient(
                                    "the part numbers of this history are still being filled",
                                ))
                            }
                        }
                    }
                }
            }
        };
        // The named message comes before the call, so an undo that removed it removed
        // the call too.
        let ordinal = on_path(&mid)?.ok_or_else(unknown_call)?;

        // The entry as an opted-in read serves it, display facts included.
        let mut _guard = Some(self.lock(&session_ref).await);
        self.observe_locked(&session_ref, &mut _guard).await;
        let Some(session) = self.readable_snapshot(&session_ref)? else {
            return Err(unknown_call());
        };
        let page = self
            .page(
                &session_ref,
                &session,
                ReadMode::Range {
                    from_ordinal: ordinal,
                },
                1,
                MAX_BYTES_MAXIMUM as usize,
                MediaMode::default(),
                super::read::ReadOptions {
                    rich_ui: false,
                    display_facts: true,
                    senders: false,
                    marks: false,
                    display_rows: false,
                    tool_media_refs: false,
                },
            )
            .await?;
        let page: Value = serde_json::from_str(&page)
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let entry = page["messages"]
            .as_array()
            .and_then(|messages| messages.first())
            .filter(|entry| entry["mid"] == mid.as_str())
            .cloned()
            .ok_or_else(unknown_call)?;
        // The entry's stored parts, as a read's part digests list them: from its
        // descriptor record, or, for an entry stored before records were kept, described
        // from its served body the way intake describes it.
        let codec = super::store::entry_codec::for_session(&session)
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let recorded = self.store.snapshot(&session_ref, |tx| {
            tx.described_entry(codec, &session.lineage, ordinal, false, None)
        })?;
        let stored: Vec<String> = match recorded {
            Some(described) => described.parts.into_iter().map(|part| part.part).collect(),
            None => codec
                .describe(&entry["message"], false)
                .map(|(_, parts, _)| parts.into_iter().map(|part| part.part).collect())
                .unwrap_or_default(),
        };
        let index = part_index(&stored, &part, &entry["message"]).ok_or_else(|| {
            tracing::warn!(target: "runner", %mid, %part, "tag read found no stored part for a numbered part");
            Refusal::transient("a transcript entry cannot be read right now")
        })?;
        // Served exactly as the read served the row, members this runner adds beside the
        // contract's included, once it is known to be a contract read entry.
        serde_json::from_value::<ReadMessage>(entry.clone())
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let mut answer = json!({"entry": entry, "part": index});
        // A part the host wrote is never a citation of the person: the answer says so
        // (with its code, when it has one) while the runner's switch is on. The entry's
        // facts name parts by the projection's keys, so the stored key is translated first.
        if self.host_parts_on() {
            let key = codec.display_part_key(&entry["message"], &stored[index as usize]);
            if let Some(code) = super::host_parts::tag_read_host(&entry, &key) {
                answer["host"] = json!(true);
                if let Some(code) = code {
                    answer["host_code"] = json!(code);
                }
            }
        }
        Ok(answer.to_string())
    }

    /// Only the session's owner on its own plain session route reads a tag: a listed
    /// reader, the compaction provider, or the owner's principal on a route a flow or run
    /// carries is refused `scope_owner_mismatch`, before anything is looked up.
    /// Identities are the daemon's, never the request's.
    fn admit_tag_reader(
        &self,
        binding: &Binding,
        session_ref: &str,
        request: &TagReadRequest,
    ) -> Result<(), Refusal> {
        fn module(principal: &Principal) -> Option<&str> {
            match principal {
                Principal::Reserved { module_id } => Some(module_id.as_str()),
                _ => None,
            }
        }
        let attested = binding.attested().and_then(module).unwrap_or_default();
        let kind = match binding.stamp.as_ref().map(|stamp| &stamp.attributes) {
            Some(attributes) => match (attributes.flow_id.as_deref(), attributes.run_id.as_deref())
            {
                (Some(flow_id), _) => ScopeKind::Flow { flow_id },
                (None, Some(run_id)) => ScopeKind::Run { run_id },
                (None, None) => ScopeKind::Plain,
            },
            None => ScopeKind::Plain,
        };
        // The session's owner is the principal that admitted it or the owner of that
        // route's scope (`Owner`); either is the owner here.
        let admission = self.store.snapshot(session_ref, |tx| tx.admission())?;
        let owner = admission.as_ref().and_then(|admission| {
            [
                Some(&admission.owner.principal),
                admission.owner.scope_owner.as_ref(),
            ]
            .into_iter()
            .flatten()
            .filter_map(module)
            .find(|owner| {
                !attested.is_empty() && crate::module_identity::same_module(owner, attested)
            })
            .map(|_| attested)
        });
        request
            .check_owner(owner, attested, kind)
            .map_err(|_| Refusal::not_owner(None))
    }
}
