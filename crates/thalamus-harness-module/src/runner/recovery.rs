//! Crash sealing removes never-dispatched calls from readable history and starts a
//! new lineage. OpenCode embeds results in the original tool part; changing that
//! part would rewrite an already read row.
use super::*;
use crate::bridge::shim::Edit;
use serde_json::value::RawValue;

#[derive(Debug)]
pub(super) struct Failure {
    pub reason: String,
    pub permanent: bool,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}
impl std::error::Error for Failure {}
impl Failure {
    pub(super) fn transient(reason: &str) -> Self {
        Self {
            reason: reason.into(),
            permanent: false,
        }
    }
    pub(super) fn refusal(reply: &Value) -> Self {
        let reason = reply["error"]
            .as_str()
            .or_else(|| reply["ended"].as_str())
            .unwrap_or("resume_unavailable");
        let permanent = matches!(
            reason,
            "plan_stale"
                | "session_closed"
                | "session_gone"
                | "closed"
                | "invalid_inventory"
                | "invalid_open_reply"
                | "host_configuration_invalid"
                | "host_version_unsupported"
                | "host_executable_missing"
                | "host_platform_unsupported"
                | "model_required"
                | "project_root_not_allowed"
                | "project_root_missing"
                | "project_root_not_applied"
                | "project_root_mismatch"
                | "bootstrap_invalid"
                | "bootstrap_unsupported"
                | "unsupported_policy"
                | "resume_unsupported"
                | "no_adapter"
                | "native_preset_invalid"
                | "native_tool_name_collision"
                | "scope_not_carrier"
        );
        Self {
            reason: reason.into(),
            permanent,
        }
    }
}

#[cfg(test)]
thread_local! { static FILTER_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub(super) fn visible_rows(
    edits: &[super::store::transcript::CrashEdit],
    rows: Vec<Box<RawValue>>,
) -> Vec<Box<RawValue>> {
    visible_with(edits, rows)
}

fn visible_with(
    edits: &[super::store::transcript::CrashEdit],
    rows: Vec<Box<RawValue>>,
) -> Vec<Box<RawValue>> {
    if edits.is_empty() {
        return rows;
    }
    rows.into_iter()
        .filter_map(|row| {
            #[cfg(test)]
            FILTER_PARSES.with(|count| count.set(count.get() + 1));
            let Ok(mut value) = serde_json::from_str::<Value>(row.get()) else {
                return Some(row);
            };
            let Some(mid) = value["info"]["id"].as_str() else {
                return Some(row);
            };
            if edits
                .iter()
                .any(|edit| edit.mid == mid && edit.part_key == "*")
            {
                return None;
            }
            let removed: Vec<_> = edits.iter().filter(|edit| edit.mid == mid).collect();
            if removed.is_empty() {
                return Some(row);
            }
            if let Some(parts) = value["parts"].as_array_mut() {
                parts.retain(|part| {
                    !part["id"].as_str().is_some_and(|id| {
                        removed.iter().any(|edit| {
                            edit.part_key == id
                                && edit.content_digest.as_ref().is_none_or(|digest| {
                                    *digest == super::store::transcript::digest(part)
                                })
                        })
                    })
                });
            }
            Some(RawValue::from_string(value.to_string()).expect("filtered JSON"))
        })
        .collect()
}

pub(super) fn hide_dropped(
    crash_edits: &[super::store::transcript::CrashEdit],
    edits: &mut Vec<Edit>,
) {
    if crash_edits.is_empty() {
        return;
    }
    // The runner's edits address the transcript with crash-recovery edits applied (the
    // calls a restart cut off are removed); the OpenCode plugin still addresses parts by
    // their index in OpenCode's own message, removed parts included.
    for edit in edits.iter_mut() {
        let (mid, part) = match edit {
            Edit::Prepend { mid, part, .. }
            | Edit::Append { mid, part, .. }
            | Edit::ReplaceText { mid, part, .. }
            | Edit::RemovePart { mid, part }
            | Edit::ReplacePart { mid, part, .. } => (mid, part),
            _ => continue,
        };
        let mut removed: Vec<_> = crash_edits
            .iter()
            .filter(|edit| edit.mid == *mid && edit.part_key != "*")
            .filter_map(|edit| edit.native_position)
            .collect();
        removed.sort_unstable();
        removed.dedup();
        for removed in removed {
            if removed <= *part {
                *part += 1;
            }
        }
    }
    edits.extend(crash_edits.iter().filter_map(|edit| {
        if edit.part_key == "*" {
            Some(Edit::RemoveMessage {
                mid: edit.mid.clone(),
            })
        } else {
            edit.native_position.map(|part| Edit::RemovePart {
                mid: edit.mid.clone(),
                part,
            })
        }
    }));
}

fn remap_calls(
    run: &mut RunRecord,
    old: &[super::store::entries::Entry],
    new: &[String],
    dropped: &std::collections::BTreeSet<(String, String)>,
    tail_mid: Option<&str>,
    tail_ordinal: u64,
) {
    let mut positions: BTreeMap<String, u64> = new
        .iter()
        .filter_map(|row| {
            let value: Value = serde_json::from_str(row).ok()?;
            let mid = value["info"]["id"].as_str()?;
            Some((
                mid.into(),
                old.iter().find(|entry| entry.mid == mid)?.ordinal,
            ))
        })
        .collect();
    if let Some(mid) = tail_mid {
        positions.insert(mid.into(), tail_ordinal);
    }
    let mut calls = Vec::new();
    let mut offsets = vec![0];
    for call in &run.calls {
        let mid = old
            .iter()
            .find(|entry| entry.ordinal == call.ordinal)
            .map(|entry| entry.mid.as_str())
            .or_else(|| (call.ordinal == tail_ordinal).then_some(tail_mid).flatten());
        let Some(mid) = mid else {
            run.calls_lineage_changed = true;
            return;
        };
        if !(call.outcome == "pending"
            && dropped.contains(&(mid.into(), call.tool_call_id.clone())))
        {
            let Some(ordinal) = positions.get(mid) else {
                run.calls_lineage_changed = true;
                return;
            };
            let mut call = call.clone();
            call.ordinal = *ordinal;
            if call.result_ordinal.is_some() {
                call.result_ordinal = Some(*ordinal);
            }
            calls.push(call);
        }
        offsets.push(calls.len());
    }
    if run
        .call_cursors
        .values()
        .any(|offset| *offset >= offsets.len())
    {
        run.calls_lineage_changed = true;
        return;
    }
    for offset in run.call_cursors.values_mut() {
        *offset = offsets[*offset];
    }
    run.calls = calls;
}

impl Runner {
    pub(super) async fn seal_cut(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let Some(host) = &session.host else {
            return Ok(());
        };
        let mut rows = match self
            .session_io(
                session_ref,
                guard,
                self.host_for(session)?.newest(&session.key, &host.id),
            )
            .await?
        {
            Ok(rows) => rows,
            Err(_) if session.ended_reason.is_some() => return Ok(()),
            // A host that serves no newest page (OpenCode 2: the module reads its stored
            // messages through the server's API as they change) leaves nothing here to
            // seal; its runs end from what the host reports once it is back.
            Err(thalamus_harness::read_surface::ReadError::Unsupported) => return Ok(()),
            Err(
                error @ (thalamus_harness::read_surface::ReadError::SessionGone
                | thalamus_harness::read_surface::ReadError::InvalidLimit
                | thalamus_harness::read_surface::ReadError::EntryTooLarge),
            ) => {
                self.session_io(
                    session_ref,
                    guard,
                    self.host_for(session)?.stop(&session.key, &host.id),
                )
                .await?
                .map_err(|_| Failure::transient("host_cleanup_unavailable"))?;
                let reason = match error {
                    thalamus_harness::read_surface::ReadError::SessionGone => "session_gone",
                    thalamus_harness::read_surface::ReadError::InvalidLimit => {
                        "history_invalid_limit"
                    }
                    _ => "history_entry_too_large",
                };
                // `session` was read before the waits on the host above: only the member
                // this end sets is written, onto the record as the store holds it now.
                let read = session.clone();
                session.ended_reason = Some(reason.into());
                let patch = super::record_patch::RecordPatch::between(&read, session);
                if let Some((written, ())) = self.write_patch(session_ref, &patch, |_, _| Ok(()))? {
                    *session = written;
                }
                // The session ended for good: no request will touch its prompt cache.
                self.forget_cache_facts(session_ref);
                return Ok(());
            }
            Err(_) => return Err(Failure::transient("recovery_history_unavailable").into()),
        };
        // A pending call may precede the newest page. Its stored message ID lets
        // recovery fetch it directly without walking older host history.
        let pending = self.store.read(session_ref, |tx| tx.pending_call_mids())?;
        for mid in pending {
            if rows.iter().any(|raw| {
                serde_json::from_str::<Value>(raw.get())
                    .ok()
                    .is_some_and(|value| value["info"]["id"] == mid)
            }) {
                continue;
            }
            if let Some(raw) = self
                .session_io(
                    session_ref,
                    guard,
                    self.host_for(session)?
                        .message(&session.key, &host.id, &mid),
                )
                .await?
                .map_err(|_| Failure::transient("recovery_message_unavailable"))?
            {
                rows.push(raw);
            }
        }
        let crash_edits = self.store.read(session_ref, |tx| tx.crash_edits())?;
        let dropped: Vec<super::store::transcript::CrashEdit> = rows
            .iter()
            .filter_map(|row| {
                let value: Value = serde_json::from_str(row.get()).ok()?;
                if value["info"]["role"] != "assistant" {
                    return None;
                }
                let mid = value["info"]["id"].as_str()?;
                let parts = value["parts"].as_array()?;
                let pending: Vec<_> = parts
                    .iter()
                    .enumerate()
                    .filter(|(_, part)| {
                        part["type"] == "tool" && part["state"]["status"] == "pending"
                    })
                    .collect();
                if pending.is_empty() {
                    return None;
                }
                let dispatched_sibling = parts
                    .iter()
                    .any(|part| part["type"] == "tool" && part["state"]["status"] != "pending");
                Some(if dispatched_sibling {
                    pending
                        .into_iter()
                        .map(|(at, part)| super::store::transcript::CrashEdit {
                            mid: mid.into(),
                            part_key: part["id"].as_str().unwrap_or_default().into(),
                            content_digest: Some(super::store::transcript::digest(part)),
                            native_position: Some(at as u32),
                        })
                        .collect::<Vec<_>>()
                } else {
                    vec![super::store::transcript::CrashEdit {
                        mid: mid.into(),
                        part_key: "*".into(),
                        content_digest: None,
                        native_position: None,
                    }]
                })
            })
            .flatten()
            .filter(|edit| {
                !crash_edits.iter().any(|prior| {
                    prior.mid == edit.mid
                        && prior.part_key == edit.part_key
                        && prior.content_digest == edit.content_digest
                })
            })
            .collect();
        if dropped.iter().any(|edit| edit.part_key.is_empty()) {
            return Err(Failure::transient("native_part_identity_missing").into());
        }
        if dropped.is_empty() {
            return Ok(());
        }
        // A cut rewrites the lineage: every kept entry moves to a new lineage and the
        // stored tool-call positions are remapped against both. That exceptional rewrite
        // reads the whole lineage once; recovery without a cut never reads it. The bodies
        // are read from the harness with no store connection held, each checked against
        // the digest its index row took at intake; the session's lock keeps the lineage
        // from changing meanwhile.
        let (cut, entries) = self
            .store
            .entries_later(session_ref, false, |tx| {
                let page = tx.full_entry_index(&session.lineage)?;
                Ok((tx.window_cut(&session.lineage)?, page.entries))
            })
            .await?;
        let mut snapshot = super::store::transcript::FullSnapshot {
            cut,
            history: entries.iter().map(|e| e.raw.clone()).collect(),
            // Crash recovery rewrites OpenCode 1 messages, which name their own ids.
            mids: Vec::new(),
            written_at: entries.iter().map(|e| e.written_at).collect(),
            entries,
            lineage: session.lineage.clone(),
        };
        let pending_mids: std::collections::BTreeSet<_> =
            dropped.iter().map(|edit| edit.mid.as_str()).collect();
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        let messages = {
            let ledger = &self.receipts;
            let mut messages = BTreeMap::new();
            for send in &sends {
                if let Some(metadata) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))?
                    .and_then(|receipt| receipt.host_metadata)
                {
                    messages.insert(metadata.message_id.0, send.run_id.clone());
                }
            }
            messages
        };
        let dropped_calls: std::collections::BTreeSet<(String, String)> = rows
            .iter()
            .flat_map(|raw| {
                let value: Value = serde_json::from_str(raw.get()).unwrap_or(Value::Null);
                let mid = value["info"]["id"].as_str().unwrap_or_default();
                value["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .filter_map(|(at, part)| {
                        let removed = dropped.iter().any(|edit| {
                            edit.mid == mid
                                && (edit.part_key == "*" || edit.native_position == Some(at as u32))
                        });
                        (removed && part["type"] == "tool" && part["state"]["status"] == "pending")
                            .then(|| {
                                part["callID"]
                                    .as_str()
                                    .map(|call| (mid.to_owned(), call.to_owned()))
                            })
                            .flatten()
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let host_rows = snapshot
            .history
            .iter()
            .filter(|raw| {
                let value: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
                !crate::compaction::opencode::delivered_send(&value)
            })
            .count();
        let old_native = super::read::parse_rows(visible_rows(&crash_edits, rows.clone()));
        let tail_mid = old_native
            .iter()
            .filter(|row| !row.marker && !row.summary)
            .nth(host_rows)
            .filter(|row| row.role == "assistant")
            .filter(|row| {
                !dropped
                    .iter()
                    .any(|edit| edit.mid == row.id && edit.part_key == "*")
            })
            .map(|row| row.id.clone());
        let parsed = super::read::parse_rows(rows);
        let attribution = super::read::attribute(&parsed, &messages);
        let cut_runs: std::collections::BTreeSet<_> = parsed
            .iter()
            .zip(attribution)
            .filter(|(row, _)| pending_mids.contains(row.id.as_str()))
            .filter_map(|(_, run)| run)
            .collect();
        let old_lineage = session.lineage.clone();
        let old_history = snapshot.history.clone();
        let old_written_at = snapshot.written_at.clone();
        let kept_times: Vec<u64> = old_history
            .iter()
            .enumerate()
            .filter_map(|(ordinal, row)| {
                let value: Value = serde_json::from_str(row).unwrap_or(Value::Null);
                if dropped
                    .iter()
                    .any(|edit| edit.part_key == "*" && value["info"]["id"] == edit.mid)
                {
                    return None;
                }
                Some(old_written_at.get(ordinal).copied().unwrap_or_else(|| {
                    super::read::written_at(&value["info"]["time"], session.last_activity)
                }))
            })
            .collect();
        // CONTRACT.md 0.3.2 §14 lines 2003–2010: a never-dispatched call may be
        // dropped, including its assistant text, but rewriting history changes lineage.
        // `session` was read before the waits on the host above, so the record is written
        // as a patch of the two lineage members onto the record as the store holds it.
        let read = session.clone();
        session.lineage_generation += 1;
        session.lineage = super::lineage::lineage_id(session_ref, session.lineage_generation);
        let patch = super::record_patch::RecordPatch::between(&read, session);
        let kept = visible_with(
            &dropped,
            snapshot
                .history
                .iter()
                .map(|s| RawValue::from_string(s.clone()).expect("stored JSON"))
                .collect(),
        );
        snapshot.history = kept.into_iter().map(|row| row.get().to_owned()).collect();
        snapshot.written_at = kept_times;
        let kept_rows = super::read::parse_rows(
            snapshot
                .history
                .iter()
                .map(|s| RawValue::from_string(s.clone()).expect("stored JSON"))
                .collect(),
        );
        let kept_attribution = super::read::attribute(&kept_rows, &messages);
        let now = self.now();
        let written = self.write_patch(session_ref, &patch, |tx, session| {
            let tail_ordinal = tx.entry_catalog(&old_lineage)?.end;
            let mut runs: Vec<RunRecord> = tx.runs()?;
            for run in runs.iter_mut().filter(|run| run.lineage == old_lineage) {
                run.lineage = session.lineage.clone();
                // A new lineage remaps retained calls and page offsets. If stored
                // positions cannot be mapped, serve lineage_changed instead of an
                // invented ordinal or an empty list (§4.2, §6.3 and §14).
                remap_calls(run, &snapshot.entries, &snapshot.history, &dropped_calls, tail_mid.as_deref(), tail_ordinal);
                if !run.terminal() && cut_runs.contains(&run.run_id) {
                    run.state = "interrupted".into();
                    run.reason = Some(RUNNER_CRASH.into());
                    run.ended_at = Some(now);
                    tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                }
            }
            for mut send in tx.sends::<SendRecord>()?.into_iter().filter(|send| send.lineage == old_lineage) {
                send.lineage = session.lineage.clone();
                tx.put_send(&send.send_id, &send)?;
            }
            tx.put_crash_edits(&session.lineage, &dropped)?;
            for edit in &dropped {
                tx.forget_pending_native(&edit.mid)?;
            }
            tx.put_transcript(session, &snapshot, &kept_attribution, &runs, None)?;
            for run in runs.iter().filter(|run|run.lineage == session.lineage) { tx.put_run(&run.run_id,run)?; }
            Ok(())
        })?;
        if let Some((written, ())) = written {
            *session = written;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_crash_edits_parse_no_rows_and_keep_the_original_allocation() {
        FILTER_PARSES.with(|count| count.set(0));
        let raw =
            RawValue::from_string(" {\"info\":{\"id\":\"kept\"},\"parts\":[]} ".into()).unwrap();
        let pointer = raw.get().as_ptr();
        let rows = visible_with(&[], vec![raw]);
        assert_eq!(
            FILTER_PARSES.with(|count| count.get()),
            0,
            "the no-crash path parsed its rows"
        );
        assert_eq!(rows[0].get().as_ptr(), pointer);
    }
}
