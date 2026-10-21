//! The `tool_result` delivery mode on OpenCode 1 (contract §9.7).
//!
//! A send whose list puts `tool_result` first while a tool call is running is held
//! until the model step that sends that call's result. At that step the runner decides
//! once which tool part carries the send and the exact bytes appended to its output,
//! records both durably with the send, and only then answers the shim. Every later step
//! replays the same append through the shim's existing view edits, so the request
//! bytes never change. OpenCode's stored tool result is never changed.
//!
//! Where the text lands: OpenCode 1.18.35 renders a completed tool part's
//! `state.output` as the tool result's text (`packages/opencode/src/session/
//! message-v2.ts:302-336`, `toModelMessagesEffect`), after the plugin's
//! `experimental.chat.messages.transform` hook has edited the step's message array
//! (`packages/opencode/src/session/prompt.ts:1255-1262`). The shim applies an
//! `append` edit with `field: "output"` to exactly that string.
//!
//! The delivered send is also a transcript entry of its own: a user entry the runner
//! writes into the session's history right after the host rows that existed at the
//! step, carrying `delivered_as: {mode: "tool_result", call_key}`. Its text part is
//! tagged when it lands (contract §9.6 tags every user text part), and the append
//! carries that tag in front of the text whenever the plan renders tags, so a read
//! of the entry shows exactly what the model received. The host has no message with
//! its id, so view edits that address it (including the engine's own tag prefix,
//! already inside the append) are moved onto the neighbouring host messages or
//! dropped before they reach the shim.
use super::*;
use crate::bridge::shim::{Edit, Field, InsertPosition};
use crate::compaction::opencode::{delivered_send, DELIVERED_SEND};
use cortexkit_role_llm_runner::{
    delivery_order::{Boundary, EntryDelivery, Mode},
    send::delivered_as,
};
use serde_json::value::RawValue;
use std::collections::BTreeSet;

/// What separates a tool's own output from a send appended to it.
pub(super) const SEPARATOR: &str = "\n\n";
/// Views carrying tool-result appends get versions from this bit up, so no such view
/// shares a version with a view of the compaction engine's (which count up from 0).
const APPEND_VERSION_BIT: u64 = 1 << 52;

/// How a send went out with a tool result, decided once at the step that sent it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Landing {
    /// The host message holding the tool part.
    pub mid: String,
    /// The tool part's index in that message, as the host stores and sends it.
    pub part: u32,
    /// The call's key: the host part id, unique per call across the session.
    pub call_key: String,
    /// The exact bytes appended to the tool part's output on every request.
    pub rendered: String,
    /// The send's own transcript entry: its id and its stored bytes.
    pub entry_mid: String,
    pub entry: String,
    /// When it was delivered, in milliseconds since the Unix epoch.
    pub at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct LandingIntent {
    lineage: String,
    landing: Landing,
    tag_rendered: bool,
    run_id: Option<String>,
}

/// Whether a tool result is about to be sent for the first time, judged from the
/// host's live rows while its turn runs: the newest assistant message holds tool
/// calls and has not finished, or finished asking for their results. A newer
/// assistant message the host created for the next step but has not started writing
/// (no parts yet) means that step's request is still being built, so the results are
/// still due.
pub(super) fn due(rows: &[super::read::Row]) -> bool {
    let mut assistants = rows
        .iter()
        .rev()
        .filter(|r| !r.summary && !r.marker && r.role == "assistant");
    let Some(mut newest) = assistants.next() else {
        return false;
    };
    if !newest.completed && parts(newest).is_empty() {
        match assistants.next() {
            Some(previous) => newest = previous,
            None => return false,
        }
    }
    !newest.tool_calls.is_empty()
        && (!newest.completed || newest.finish.as_deref() == Some("tool-calls"))
}

fn parts(row: &super::read::Row) -> Vec<Value> {
    serde_json::from_str::<Value>(row.raw.get())
        .ok()
        .and_then(|value| value["parts"].as_array().cloned())
        .unwrap_or_default()
}

/// The tool part a step's tool results can carry a send on: in the newest assistant
/// entry of the history, which finished asking for tool results, its last completed
/// tool part with a text output. `None` when the step sends no fresh tool result.
fn carrier(history: &[String]) -> Option<(String, u32, String)> {
    let message = history.iter().rev().find_map(|stored| {
        let value: Value = serde_json::from_str(stored).ok()?;
        (value["info"]["role"] == "assistant").then_some(value)
    })?;
    if message["info"]["finish"] != "tool-calls" {
        return None;
    }
    let mid = message["info"]["id"].as_str()?.to_owned();
    let (index, part) =
        message["parts"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, part)| {
                part["type"] == "tool"
                    && part["state"]["status"] == "completed"
                    && part["state"]["output"].is_string()
            })?;
    let call_key = part["id"]
        .as_str()
        .or_else(|| part["callID"].as_str())?
        .to_owned();
    Some((mid, u32::try_from(index).ok()?, call_key))
}

/// The id of a send's own transcript entry. Send ids are unique within a session.
fn entry_mid(send_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(send_id.as_bytes());
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("thalamus-send-{hex}")
}

/// The send's own transcript entry: a user message holding its text, marked as the
/// runner's (see [`DELIVERED_SEND`]).
fn entry(send_id: &str, native: &str, mid: &str, call_key: &str, text: &str, at: u64) -> String {
    let delivered = EntryDelivery::new(Mode::ToolResult).with_call_key(call_key);
    let mut info = json!({"id": mid, "sessionID": native, "role": "user", "time": {"created": at}});
    info[DELIVERED_SEND] =
        json!({"send_id": send_id, "mode": delivered.mode, "call_key": delivered.call_key});
    json!({"info": info, "parts": [{"id": format!("runner:{mid}:text"), "type": "text", "text": text}]}).to_string()
}

/// The landings of a lineage's sends, in the order they were delivered.
pub(super) fn landings<'a>(
    sends: &'a [SendRecord],
    lineage: &str,
) -> Vec<(&'a SendRecord, &'a Landing)> {
    let mut found: Vec<_> = sends
        .iter()
        .filter(|s| s.lineage == lineage && s.state == SendState::Accepted)
        .filter_map(|s| Some((s, s.ordered.as_ref()?.tool_result.as_ref()?)))
        .collect();
    // Stable: sends delivered at one step keep the order they were accepted in.
    found.sort_by_key(|(_, landing)| landing.at);
    found
}

/// Re-ingesting the host's rows after a lineage change: the entries of sends carried
/// by the tool results of `anchor`, which follow it, unless already present.
pub(super) fn entries_after<'a>(
    sends: &'a [SendRecord],
    lineage: &str,
    anchor: &str,
    history: &[String],
) -> Vec<&'a Landing> {
    landings(sends, lineage)
        .into_iter()
        .map(|(_, landing)| landing)
        .filter(|landing| landing.mid == anchor)
        .filter(|landing| {
            !history.iter().any(|raw| {
                serde_json::from_str::<Value>(raw)
                    .ok()
                    .is_some_and(|v| v["info"]["id"] == landing.entry_mid)
            })
        })
        .collect()
}

/// The `append` edits that replay every delivered send of the lineage.
fn appends(sends: &[SendRecord], lineage: &str, tx: &store::Tx<'_>) -> rusqlite::Result<Vec<Edit>> {
    landings(sends, lineage)
        .into_iter()
        .map(|(_, landing)| {
            let position = tx.native_part_position(lineage, &landing.mid, &landing.call_key)?;
            Ok(Edit::Append {
                mid: landing.mid.clone(),
                part: position.ok_or(rusqlite::Error::InvalidQuery)?,
                text: landing.rendered.clone(),
                field: Field::Output,
            })
        })
        .collect()
}

/// Moves edits that address the runner's own entries onto the host messages around
/// them: OpenCode's message array never holds those entries. A range bound moves to
/// the nearest host message inside the range, an insertion anchor to the host message
/// beside the same gap, and an edit of a runner entry's parts is dropped (its text
/// reaches the model inside the tool result instead, its tag prefix already in the
/// recorded append).
fn remap(edits: Vec<Edit>, history: &[String]) -> Vec<Edit> {
    // Each history entry's id, and whether it is the runner's own.
    let order: Vec<(String, bool)> = history
        .iter()
        .map(|stored| {
            let value: Value = serde_json::from_str(stored).unwrap_or(Value::Null);
            let mid = value["info"]["id"].as_str().unwrap_or_default().to_owned();
            (mid, delivered_send(&value))
        })
        .collect();
    let own: BTreeSet<&str> = order
        .iter()
        .filter(|(_, own)| *own)
        .map(|(mid, _)| mid.as_str())
        .collect();
    if own.is_empty() {
        return edits;
    }
    let position = |mid: &str| order.iter().position(|(m, _)| m == mid);
    // An insertion into the gap where the entry at `at` sits: after the nearest host
    // message before it, else before the nearest host message after it.
    let gap = |at: usize| -> Option<(String, InsertPosition)> {
        order[..at]
            .iter()
            .rev()
            .find(|(_, own)| !own)
            .map(|(m, _)| (m.clone(), InsertPosition::After))
            .or_else(|| {
                order[at..]
                    .iter()
                    .find(|(_, own)| !own)
                    .map(|(m, _)| (m.clone(), InsertPosition::Before))
            })
    };
    // The first and last host message of a range, or `None` when it holds none.
    let bounds = |from_mid: &str, through_mid: &str| -> Option<(String, String)> {
        let span = order.get(position(from_mid)?..=position(through_mid)?)?;
        let first = span.iter().find(|(_, own)| !own)?;
        let last = span.iter().rev().find(|(_, own)| !own)?;
        Some((first.0.clone(), last.0.clone()))
    };
    let touches = |a: &str, b: &str| own.contains(a) || own.contains(b);
    let mut out = Vec::with_capacity(edits.len());
    for edit in edits {
        match edit {
            Edit::Insert {
                anchor_mid,
                messages,
                ..
            } if own.contains(anchor_mid.as_str()) => {
                if let Some((anchor_mid, position)) = position(&anchor_mid).and_then(gap) {
                    out.push(Edit::Insert {
                        anchor_mid,
                        position,
                        messages,
                    });
                }
            }
            Edit::Drop {
                from_mid,
                through_mid,
            } if touches(&from_mid, &through_mid) => {
                if let Some((from_mid, through_mid)) = bounds(&from_mid, &through_mid) {
                    out.push(Edit::Drop {
                        from_mid,
                        through_mid,
                    });
                }
            }
            Edit::Replace {
                from_mid,
                through_mid,
                messages,
            } if touches(&from_mid, &through_mid) => match bounds(&from_mid, &through_mid) {
                Some((from_mid, through_mid)) => out.push(Edit::Replace {
                    from_mid,
                    through_mid,
                    messages,
                }),
                // The range holds runner entries only: its replacement goes into their
                // place.
                None => {
                    if let Some((anchor_mid, position)) = position(&from_mid).and_then(gap) {
                        out.push(Edit::Insert {
                            anchor_mid,
                            position,
                            messages,
                        });
                    }
                }
            },
            Edit::Prepend { ref mid, .. }
            | Edit::Append { ref mid, .. }
            | Edit::ReplaceText { ref mid, .. }
            | Edit::RemovePart { ref mid, .. }
            | Edit::ReplacePart { ref mid, .. }
                if own.contains(mid.as_str()) => {}
            edit => out.push(edit),
        }
    }
    out
}

/// A view's version once tool-result appends ride on it: a digest of every edit the
/// shim gets. A different view always gets a different version, so the shim never
/// reuses a stale one; the same edits keep the same version, so a step whose engine
/// version moved without changing what the shim applies (a tag assigned to the
/// runner's own entry, whose edit never reaches the shim) does not resend the view.
pub(super) fn version(edits: &[Edit]) -> u64 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(serde_json::to_vec(edits).expect("edits are JSON"));
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    APPEND_VERSION_BIT | (u64::from_be_bytes(bytes) & (APPEND_VERSION_BIT - 1))
}

impl Runner {
    /// The model-step boundary for tool results. Lands every held send this step's
    /// fresh tool result can carry, durably, then adds the appends of every send the
    /// lineage delivered that way to the engine's view. An `Err` refuses the step: a
    /// view missing an earlier append would change bytes already sent.
    pub(super) async fn tool_result_step(
        &self,
        session_ref: &str,
        rendered: crate::compaction::service::Rendered,
    ) -> Result<crate::compaction::service::Rendered, &'static str> {
        let _guard = self.lock(session_ref).await;
        let landed = self.land_tool_results(session_ref).map_err(|error| {
            tracing::warn!(target: "runner", reason = "tool_result_unrecorded", error = %error, "model step refused");
            "tool_result_unrecorded"
        })?;
        if landed {
            // The new entry gets its tags and notice like any other.
            if let Err(error) = self.compaction_observed(session_ref).await {
                tracing::warn!(target: "runner", reason = "compaction_observe_failed", error = %error, "tags or notices were not brought up to date");
            }
        }
        let session = match self.session(session_ref) {
            Ok(Some(session)) => session,
            _ => return Err("session_unreadable"),
        };
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.sends())
            .map_err(|_| "sends_unreadable")?;
        let appends = self
            .store
            .snapshot(session_ref, |tx| appends(&sends, &session.lineage, tx))
            .map_err(|_| "native_part_mapping_unreadable")?;
        if appends.is_empty() {
            return Ok(rendered);
        }
        let snapshot = self
            .store
            .snapshot(session_ref, |tx| {
                tx.temporary_full_snapshot(&session.lineage)
            })
            .map_err(|_| "transcript_unreadable")?;
        let mut edits = remap(rendered.edits, &snapshot.history);
        // After the engine's edits, so a tag the engine prepends to the same output
        // stays in front of the tool's text and the send follows it.
        edits.extend(appends);
        Ok(crate::compaction::service::Rendered {
            version: version(&edits),
            edits,
        })
    }

    /// The send's text as the model sees it inside the tool result, decided once when
    /// it lands. The send's own entry is tagged here, through the session's tag ledger
    /// and the same per-part rule as every other entry, and when the plan renders tags
    /// the tag goes in front of the text. A read of the entry then shows the tag the
    /// model actually received, and the later ingest of the entry answers the same tag.
    fn shown(
        &self,
        session_ref: &str,
        lineage: &str,
        tag_rendered: bool,
        entry: &str,
        text: &str,
    ) -> Result<String, Error> {
        let Some(compaction) = self.compaction() else {
            return Ok(text.to_owned());
        };
        let value: Value = serde_json::from_str(entry)?;
        let tag = compaction
            .tag(session_ref, lineage, &value)?
            .into_iter()
            .find_map(|(part, tag)| (part == 0).then_some(tag));
        Ok(match tag {
            Some(tag) => thalamus_runner_core::render_for_run(text, tag, tag_rendered).into_owned(),
            None => text.to_owned(),
        })
    }

    /// Lands the held `tool_result` sends this step's fresh tool result can carry.
    /// Returns whether any landed. Callers hold the session's lock.
    fn land_tool_results(&self, session_ref: &str) -> Result<bool, Error> {
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(false);
        };
        if session.expired_at.is_some() {
            return Ok(false);
        }
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        if !sends.iter().any(|send| {
            send.lineage == session.lineage
                && send.state == SendState::Accepted
                && send.delivery.is_empty()
                && send.ordered.is_some()
        }) {
            return Ok(false);
        }
        let mut snapshot = self.store.snapshot(session_ref, |tx| {
            tx.temporary_full_snapshot(&session.lineage)
        })?;
        let Some((mid, _wire_part, call_key)) = carrier(&snapshot.history) else {
            return Ok(false);
        };
        let part = self
            .store
            .snapshot(session_ref, |tx| {
                tx.native_part_position(&session.lineage, &mid, &call_key)
            })?
            .ok_or("native carrier part identity is unavailable")?;
        let mut runs: Vec<RunRecord> = self.store.read(session_ref, |tx| tx.runs())?;
        let now = self.now();
        let native = session
            .host
            .as_ref()
            .map(|h| h.native_id.0.clone())
            .unwrap_or_default();
        // A model step is being sent, so a run is in progress: steer is possible too,
        // and a list naming it before tool_result was already steered.
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        let mut changed = Vec::new();
        let mut events = Vec::new();
        let mut run_changed = BTreeSet::new();
        for (index, send) in sends.iter_mut().enumerate() {
            if send.lineage != session.lineage
                || send.state != SendState::Accepted
                || !send.delivery.is_empty()
            {
                continue;
            }
            let Some(ordered) = send.ordered.as_mut() else {
                continue;
            };
            if ordered.expires_at_ms.is_some_and(|at| now >= at)
                || cortexkit_role_llm_runner::delivery_order::choose(
                    &super::delivery::declared_modes(
                        &ordered.modes,
                        &describe_contract(host::RunLimitSupport::default()),
                    ),
                    &boundary,
                ) != Some(Mode::ToolResult)
            {
                continue;
            }
            let Some(text) = send.prompt.take() else {
                continue;
            };
            let intent = match self.store.read(session_ref, |tx| {
                tx.landing_intent::<LandingIntent>(&send.send_id)
            })? {
                Some(intent) => intent,
                None => {
                    let entry_mid = entry_mid(&send.send_id);
                    let intent = LandingIntent {
                        lineage: session.lineage.clone(),
                        tag_rendered: runs
                            .iter()
                            .rev()
                            .find(|r| {
                                r.lineage == session.lineage
                                    && matches!(r.state.as_str(), "active" | "pending")
                            })
                            .is_some_and(|r| r.tag_rendered),
                        run_id: runs
                            .iter()
                            .rev()
                            .find(|r| {
                                r.lineage == session.lineage
                                    && matches!(r.state.as_str(), "active" | "pending")
                            })
                            .map(|r| r.run_id.clone()),
                        landing: Landing {
                            mid: mid.clone(),
                            part,
                            call_key: call_key.clone(),
                            rendered: String::new(),
                            entry: entry(&send.send_id, &native, &entry_mid, &call_key, &text, now),
                            entry_mid,
                            at: now,
                        },
                    };
                    // A retry must tag and append the same entry, even if the process
                    // died before the tag transaction or the final delivery commit.
                    self.store.write(session_ref, |tx| {
                        tx.put_landing_intent(&send.send_id, &intent)
                    })?;
                    intent
                }
            };
            let entry_mid = intent.landing.entry_mid.clone();
            let entry = intent.landing.entry.clone();
            let at = intent.landing.at;
            let shown = self.shown(
                session_ref,
                &session.lineage,
                intent.tag_rendered,
                &entry,
                &text,
            )?;
            let call_key = intent.landing.call_key.clone();
            ordered.landed_as = Some(Mode::ToolResult);
            ordered.tool_result = Some(Landing {
                rendered: format!("{SEPARATOR}{shown}"),
                ..intent.landing
            });
            send.delivery = Mode::ToolResult.as_str().into();
            let delivered = Delivered::new(delivered_as::STEP).with_ref(&call_key);
            send.delivered = Some(delivered.clone());
            // It joins the run whose step carries it, as a steer does.
            if let Some(run) = runs
                .iter_mut()
                .find(|r| Some(&r.run_id) == intent.run_id.as_ref())
            {
                send.run_id = run.run_id.clone();
                run.steers.push(send.send_id.clone());
                run_changed.insert(run.run_id.clone());
            }
            events.push(json!({"event": "message", "ordinal": snapshot.history.len(), "mid": entry_mid, "role": "user"}));
            events.push(json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as, "ref": delivered.r#ref}));
            snapshot.history.push(entry);
            snapshot.written_at.push(at);
            changed.push(index);
        }
        if changed.is_empty() {
            return Ok(false);
        }
        session.last_activity = now;
        // Recorded before the view goes out: the step that sends it replays from here.
        self.store.write(session_ref, |tx| {
            let rows = super::read::parse_rows(
                snapshot
                    .history
                    .iter()
                    .map(|s| RawValue::from_string(s.clone()).expect("stored JSON"))
                    .collect(),
            );
            let mut messages = BTreeMap::new();
            for (send, landing) in landings(&sends, &session.lineage) {
                messages.insert(landing.entry_mid.clone(), send.run_id.clone());
            }
            // Keep existing run assignments. The new reminder joins the run carrying
            // its step without changing attribution of assistant rows with no parent.
            let mut attribution: Vec<_> =
                snapshot.entries.iter().map(|e| e.run_id.clone()).collect();
            attribution.extend(
                super::read::attribute(&rows, &messages)
                    .into_iter()
                    .skip(attribution.len()),
            );
            tx.put_transcript(&session, &snapshot, &attribution, &runs)?;
            tx.put_session(&session, now)?;
            for index in &changed {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
                tx.finish_landing_intent(&sends[*index].send_id)?;
            }
            for run in runs.iter().filter(|r| run_changed.contains(&r.run_id)) {
                tx.put_run(&run.run_id, run)?;
            }
            for event in events {
                tx.event(event);
            }
            Ok(())
        })?;
        Ok(true)
    }
}
