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
//!
//! The history window removes the visibility check, not the render-time boundary.
//! It includes numbered parts below cuts but still refuses numbers from another
//! runner or parts no longer on the session's active path.
use super::closed::read::{served, unreadable, Members, Named};
use super::harness_move::border::Border;
use super::*;
use cortexkit_role_llm_runner::read::{
    MediaMode, ReadMessage, ReadMode, TagReadRequest, TagWindow,
};
use cortexkit_role_llm_runner::scope_admission::ScopeKind;
use thalamus_harness_archive::{part_name, Numbered};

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

fn unknown_history_tag() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_TAG,
        "no surviving part held this number in the call's history",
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
/// `<Pi session id>/<entry id>/<call id>`, and Antigravity
/// `g:<conversation id>/<step id>/<call id>`, where a call id that can't stand in a key is
/// replaced by its digest (`call_identity`). `None` for a key of any other shape, which this module never
/// gave one of the session's calls.
fn call_message<'a>(session: &SessionRecord, key: &'a str) -> Option<(&'a str, &'a str)> {
    let rest = if session.harness == crate::runner::host::PI {
        // The journal names a call. Versions up to 0.1.4 served the runner's name instead,
        // and a caller may have kept it.
        let journal = match &session.content {
            Some(store::harness_content::ContentLocator::Pi { session, .. }) => session.as_str(),
            _ => session.session.as_str(),
        };
        [journal, session.session.as_str()]
            .into_iter()
            .find_map(|name| key.strip_prefix(name)?.strip_prefix('/'))?
    } else if let Some(scoped) = step_scoped(session, key) {
        scoped?
    } else {
        key
    };
    rest.split_once('/')
        .filter(|(mid, call)| !mid.is_empty() && !call.is_empty())
}

/// An Antigravity key of this module after its conversation id, `Some(None)` when it names
/// another conversation. `None` for a key of any other form, or on another harness.
fn step_scoped<'a>(session: &SessionRecord, key: &'a str) -> Option<Option<&'a str>> {
    if session.harness != crate::runner::host::ANTIGRAVITY {
        return None;
    }
    let scoped = key.strip_prefix("g:")?;
    let Some(store::harness_content::ContentLocator::Antigravity { session: own, .. }) =
        &session.content
    else {
        return Some(None);
    };
    Some(
        scoped
            .strip_prefix(own.as_str())
            .and_then(|rest| rest.strip_prefix('/')),
    )
}

/// The zero-based position of part `part` in the entry's stored parts, as a read's
/// part digests list them (`stored`). Pi and Claude Code tool calls are numbered under
/// their call ids but stored under their content blocks' positions, so a part not found
/// by its id is looked up as the content block carrying that id. So are the calls of an
/// Antigravity step, whose parts are named by position too; there the call is looked up
/// first, as a model can name a call by a number.
fn part_index(stored: &[String], part: &str, message: &Value) -> Option<u32> {
    let position = |key: &str| stored.iter().position(|stored| stored == key);
    if super::read::gemini_body(message) {
        let call = message["parts"]
            .as_array()?
            .iter()
            .position(|held| held["functionCall"]["id"] == part)
            .and_then(|at| position(&at.to_string()));
        return u32::try_from(call.or_else(|| position(part))?).ok();
    }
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
        request
            .check_window_declared(declares_group(binding.harness(), groups::TAG_READ_HISTORY))
            .map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        self.admit_tag_reader(binding, &session_ref, &request)?;
        let history = request.window == Some(TagWindow::History);
        let mut history_guard = if history {
            Some(self.lock(&session_ref).await)
        } else {
            None
        };
        let session = if history {
            self.observe_locked(&session_ref, &mut history_guard).await;
            self.readable_snapshot(&session_ref)?
        } else {
            self.readable(binding).await?
        };
        let Some(session) = session else {
            return Err(unknown_call());
        };
        let compaction = self.compaction().ok_or_else(unknown_tag)?;
        let sessions = &compaction.sessions;
        let key = request.call_key.as_str();

        // The call: recorded for this session, keyed by this module, and still on the
        // session's history. The call's message is first numbered by the request after
        // the one that made the call; a message once numbered and now gone was removed
        // by an undo, and the call with it.
        let first = self
            .store
            .snapshot(&session_ref, |tx| tx.window_first(&session.lineage))?;
        let border = self.border_of(&session_ref, first)?;
        let Some((call_mid, call_id)) = call_message(&session, key) else {
            return match &border {
                Some(border) => self.sealed_call_tag(&session_ref, border, &request).await,
                None => Err(unknown_call()),
            };
        };
        let on_path = |mid: &str| -> Result<Option<u64>, Refusal> {
            Ok(self
                .store
                .snapshot(&session_ref, |tx| tx.entry_ordinal(&session.lineage, mid))?)
        };
        let recorded_at = self.store.snapshot(&session_ref, |tx| {
            let keys = super::call_identity::CallKeys::of(&session);
            let index = super::call_identity::index_of(tx);
            let keyed = if session.harness == crate::runner::host::PI {
                keys.pi_named(&index, call_mid, call_id)?
            } else if step_scoped(&session, key).is_some() {
                // The key may hold the call id's digest, so the id itself comes from the
                // call's record.
                let Some(record) = tx.tool_call_record(key)? else {
                    return Ok(None);
                };
                keys.step_call(tx, call_mid, &record.tool_call_id)?
            } else {
                keys.derived(&index, call_mid, key.to_owned())?
            };
            if keyed.carrier.is_some() || !keyed.is(key) {
                return Ok(None);
            }
            keyed.recorded(|stored| {
                let record = tx.tool_call_record(stored)?;
                if history && record.is_some() {
                    if let Some(at) = tx.call_times(stored)?.dispatched_at {
                        return Ok(Some(at));
                    }
                }
                Ok(record.and(tx.tool_call_changed_at(stored)?))
            })
        })?;
        let Some(recorded_at) = recorded_at else {
            // The call may have been made in a message that is sealed now. An earlier part was
            // written for another session, so its calls have keys of another shape.
            return match &border {
                Some(border) => self.sealed_call_tag(&session_ref, border, &request).await,
                None => Err(unknown_call()),
            };
        };
        let call_numbered_at = sessions
            .first_numbered_at(&session_ref, call_mid)
            .map_err(|error| Refusal::transient(&error))?;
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

        if let Some(border) = border.filter(|border| request.tag <= border.tag_checkpoint) {
            return self
                .sealed_tag(&session_ref, &border, request.tag, u64::MAX)
                .await;
        }

        // When the request that made the call was rendered: at or before the call's
        // record, which a call changes again as it settles, and before the next request,
        // which first numbered the call's own message.
        let at = match call_numbered_at {
            Some(next) => recorded_at.min(next.saturating_sub(1)),
            None => recorded_at,
        };
        if history {
            let (ordinal, mid, part) = self
                .history_part(&session_ref, &session, &request, call_mid, at)
                .await?;
            return self
                .tag_read_answer(
                    &session_ref,
                    &session,
                    ordinal,
                    &mid,
                    &part,
                    binding.neutral_roles,
                )
                .await;
        }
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
            // The gateways of Claude Code and Antigravity forward unnumbered requests until
            // a compaction provider is attached. Their numbered requests record every
            // assignment before forwarding, so numbering the file later would invent a
            // citation the call never saw.
            None if matches!(
                session.harness.as_str(),
                crate::runner::host::CLAUDE_CODE | crate::runner::host::ANTIGRAVITY
            ) =>
            {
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
        self.tag_read_answer(
            &session_ref,
            &session,
            ordinal,
            &mid,
            &part,
            binding.neutral_roles,
        )
        .await
    }

    /// The part that a call in a sealed message named by its number: the call's request showed
    /// only parts before the call's own message.
    async fn sealed_call_tag(
        &self,
        session_ref: &str,
        border: &Border,
        request: &TagReadRequest,
    ) -> Result<String, Refusal> {
        let call = self
            .closed_named(session_ref, border, Named::Call(&request.call_key))
            .await?
            .ok_or_else(unknown_call)?;
        self.sealed_tag(session_ref, border, request.tag, call.closed.entry.ordinal)
            .await
    }

    /// The sealed part with number `tag`, in a message before message `before`. Sealed messages
    /// can't be undone, so their numbers still mean what every later request showed.
    async fn sealed_tag(
        &self,
        session_ref: &str,
        border: &Border,
        tag: u64,
        before: u64,
    ) -> Result<String, Refusal> {
        let row = match self.closed_tag(session_ref, border, tag).await? {
            Numbered::Row(row) if row.closed.entry.ordinal < before => *row,
            Numbered::Unknown => return Err(numbers_unknown_tag()),
            _ => return Err(unknown_history_tag()),
        };
        // A sealed part's id is its position in the message.
        let part = row
            .closed
            .entry
            .parts
            .iter()
            .find(|part| part.tag == Some(tag))
            .and_then(|part| part.id.parse::<u32>().ok())
            .ok_or_else(unknown_history_tag)?;
        let members = Members {
            display_facts: true,
            ..Members::default()
        };
        let entry = served(&row, members)
            .map_err(|error| unreadable(border, &error))?
            .ok_or_else(unknown_history_tag)?;
        let name = part_name(row.closed.entry.ordinal, part as usize);
        let host = super::host_parts::tag_read_host(&entry, &name);
        let mut answer = json!({"entry": entry, "part": part, "row_shape": "broca"});
        if let Some(code) = host {
            answer["host"] = json!(true);
            if let Some(code) = code {
                answer["host_code"] = json!(code);
            }
        }
        Ok(answer.to_string())
    }

    /// Use the render's assignment first. A historical assignment that is no longer
    /// on the line is not a license to look up its replacement in today's index.
    /// Where no request recorded an assignment, the indexed predecessor of a surviving
    /// call was already on its path: an undo reaching that far would remove the call too.
    async fn history_part(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        request: &TagReadRequest,
        call_mid: &str,
        at: u64,
    ) -> Result<(u64, String, String), Refusal> {
        use super::store::message_numbers::NumberLookup;

        let compaction = self.compaction().ok_or_else(unknown_history_tag)?;
        let sessions = &compaction.sessions;
        let views = sessions
            .views(session_ref)
            .map_err(|error| Refusal::transient(&error))?;
        let tag = request.tag;
        if tag > i64::MAX as u64 {
            return Err(unknown_history_tag());
        }
        let recorded = sessions
            .numbered(session_ref, tag, at)
            .map_err(|error| Refusal::transient(&error))?;
        let target = self.store.snapshot(session_ref, |tx| {
            let lineage = &session.lineage;
            let call_ordinal = tx.entry_ordinal(lineage, call_mid)?;
            if tx.numbers_unknown(lineage)?.iter().any(|stretch| {
                stretch.covers(tag) && call_ordinal.is_none_or(|call| stretch.last < call)
            }) {
                return Ok(Err(numbers_unknown_tag()));
            }
            let mut first = tx.window_first(lineage)?;
            if let Some(moved) = &views.moved {
                if tag <= moved.checkpoint {
                    return Ok(Err(unknown_history_tag()));
                }
                let Some(cut) = tx.entry_ordinal(lineage, &moved.through)? else {
                    return Ok(Err(unknown_history_tag()));
                };
                first = cut + 1;
            }
            if tag <= views.import_tag_floor.unwrap_or(0) {
                return Ok(Err(unknown_history_tag()));
            }
            let last = match call_ordinal {
                Some(call) => call - 1,
                None => tx.entry_catalog(lineage)?.end.saturating_sub(1),
            };
            let (ordinal, mid, part, numbers) = if let Some((mid, part)) = recorded {
                let Some(ordinal) = tx.entry_ordinal(lineage, &mid)? else {
                    return Ok(Err(unknown_history_tag()));
                };
                (ordinal, mid, Some(part), None)
            } else {
                if last < first
                    || tx
                        .numbers_through(last, None)?
                        .is_some_and(|high| tag > high)
                {
                    return Ok(Err(unknown_history_tag()));
                }
                match tx.message_holding_number(lineage, first, last, tag)? {
                    NumberLookup::Found(ordinal, mid) => {
                        let numbers = tx.message_number_row(ordinal)?.and_then(|(_, span)| span);
                        (ordinal, mid, None, numbers)
                    }
                    NumberLookup::Absent => return Ok(Err(unknown_history_tag())),
                    NumberLookup::Filling => {
                        self.queue_number_fill(
                            session_ref,
                            super::compaction::number_fill::Priority::Waited,
                        );
                        return Ok(Err(Refusal::transient(
                            "the part numbers of this history are still being filled",
                        )));
                    }
                }
            };
            let Some(assignment) = tx.message_assignment(&mid)? else {
                return Ok(Err(unknown_history_tag()));
            };
            if ordinal < first
                || ordinal > last
                || mid == call_mid
                // While the call's reply is not indexed, its dispatch bounds the history.
                || (part.is_none() && call_ordinal.is_none() && assignment.written_at > at)
                || session.imported_calls.iter().any(|import| {
                    import.through.as_ref().is_some_and(|through| {
                        ordinal <= through.ordinal && assignment.written_at <= through.written_at
                    })
                })
            {
                return Ok(Err(unknown_history_tag()));
            }
            Ok(Ok((ordinal, mid, part, numbers)))
        })??;
        let (ordinal, mid, part, numbers) = target;
        let part = match part {
            Some(part) => part,
            None => {
                let (low, high) = numbers.ok_or_else(unknown_history_tag)?;
                self.indexed_history_part(session_ref, session, &mid, low, high, tag)
                    .await?
            }
        };
        Ok((ordinal, mid, part))
    }

    /// Map only the indexed message. Tool results can change a tool part's contents,
    /// but not the number of the call part; this read only needs its id.
    async fn indexed_history_part(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
        low: u64,
        high: u64,
        tag: u64,
    ) -> Result<String, Refusal> {
        let unavailable = |_| Refusal::transient("a transcript entry cannot be read right now");
        let mut rows = self
            .host_messages(session_ref, session, &[mid.to_owned()])
            .await
            .map_err(unavailable)?;
        let row = rows.remove(mid).ok_or_else(unknown_history_tag)?;
        let rows = [row];
        let known = self.compaction_known(session_ref, session, &rows).await?;
        let (entries, _) = crate::neutral::mapping::map_numbered_rows(
            &session.harness,
            &rows,
            &known,
            1,
            low.checked_sub(1).ok_or_else(unknown_history_tag)?,
        )
        .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        entries
            .iter()
            .find(|entry| {
                entry.mid == mid && crate::neutral::mapping::tagged(entry) == Some((low, high))
            })
            .and_then(|entry| entry.parts.iter().find(|part| part.tag == Some(tag)))
            .map(|part| part.id.clone())
            .ok_or_else(unknown_history_tag)
    }

    async fn tag_read_answer(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        mid: &str,
        part: &str,
        neutral_roles: bool,
    ) -> Result<String, Refusal> {
        let page = self
            .page(
                session_ref,
                session,
                ReadMode::Range {
                    from_ordinal: ordinal,
                },
                1,
                MAX_BYTES_MAXIMUM as usize,
                MediaMode::default(),
                super::read::ReadOptions {
                    neutral_roles,
                    rich_ui: false,
                    reply_method: false,
                    turn_end_word: false,
                    display_facts: true,
                    senders: false,
                    marks: false,
                    display_rows: false,
                    tool_media_refs: false,
                    without_body: false,
                    sealed_through: None,
                },
            )
            .await?;
        let page: Value = serde_json::from_str(&page)
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let mut entry = page["messages"]
            .as_array()
            .and_then(|messages| messages.first())
            .filter(|entry| entry["mid"] == mid)
            .cloned()
            .ok_or_else(unknown_call)?;
        // The chat's owner quotes what a number names to a model. Reasoning beside the message has
        // no number and must not reach one.
        if let Some(entry) = entry.as_object_mut() {
            entry.remove(super::thinking::FIELD);
        }
        // The entry's stored parts, as a read's part digests list them: from its
        // descriptor record, or, for an entry stored before records were kept, described
        // from its served body the way intake describes it.
        let codec = super::store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let recorded = self.store.snapshot(session_ref, |tx| {
            tx.described_entry(codec, &session.lineage, ordinal, false, None)
        })?;
        let stored: Vec<String> = match recorded {
            Some(described) => described.parts.into_iter().map(|part| part.part).collect(),
            None => codec
                .describe(&entry["message"], false)
                .map(|(_, parts, _)| parts.into_iter().map(|part| part.part).collect())
                .unwrap_or_default(),
        };
        let index = part_index(&stored, part, &entry["message"]).ok_or_else(|| {
            tracing::warn!(target: "runner", %mid, %part, "tag read found no stored part for a numbered part");
            Refusal::transient("a transcript entry cannot be read right now")
        })?;
        // Served exactly as the read served the row, members this runner adds beside the
        // contract's included, once it is known to be a contract read entry.
        serde_json::from_value::<ReadMessage>(entry.clone())
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        let mut answer = json!({"entry": entry, "part": index});
        // A part the host wrote is not a citation of the person or model. Assistant host
        // facts are gated separately when the read builds the entry. The entry's facts
        // name parts by the projection's keys, so the stored key is translated first.
        if self.host_parts_on() || entry["role"] == "assistant" {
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

#[cfg(test)]
#[test]
fn a_numbered_part_of_an_antigravity_step_is_found_by_its_place_or_its_call() {
    let step = json!({"id": "step-1", "stepDigest": "digest", "role": "model", "parts": [
        {"text": "I will echo it."},
        {"functionCall": {"id": "arrow", "name": "echo", "args": {}}},
        {"functionCall": {"id": "1", "name": "echo", "args": {}}},
    ]});
    let stored: Vec<String> = (0..3).map(|at| at.to_string()).collect();
    for (part, index) in [
        ("0", Some(0)),
        ("arrow", Some(1)),
        ("1", Some(2)),
        ("gone", None),
    ] {
        assert_eq!(part_index(&stored, part, &step), index, "{part}");
    }
}
