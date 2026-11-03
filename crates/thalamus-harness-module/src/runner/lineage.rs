//! Exceptional window replacement uses only the array supplied by the plugin.
use super::*;
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck};
use store::window::{CutHead, WindowCut};

use super::window::unreadable;

pub(super) struct ResyncWindow {
    id: String,
    lineage: String,
    messages: Vec<Value>,
    /// The model-view digests the plugin reported with those messages, by message id.
    digests: Vec<(String, String)>,
    touched: std::time::Instant,
}

impl Runner {
    pub(super) async fn resync_window(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        batch: &Batch,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<BatchAck, &'static str> {
        let report = batch.resync.as_ref().ok_or("resync_missing")?;
        let staged = report.get("messages").is_none();
        let incoming;
        let native;
        // What the model will see of each message the resync keeps, as the plugin
        // reported it with the staged messages. A native or inline resync supplies none;
        // if it starts a new lineage, the next host start has nothing to compare for
        // those messages.
        let mut digests = Vec::new();
        // A native resync describes the host's current state. OpenCode's plugin asks the
        // module to read that state from the host; Pi's extension walks the journal
        // itself and stages every entry with the report, since no one else reads Pi's
        // file.
        let values = if report["native"] == true && session.harness != "pi" {
            native = self.session_io(session_ref, guard, self.native_window(&session)).await.map_err(|_|"reopen")?.map_err(|error| {
                tracing::warn!(target: "thalamus-harness.compaction", error = %error.message, "native removal window unavailable");
                "native_window_unreadable"
            })?;
            &native
        } else if let Some(values) = report["messages"].as_array() {
            values
        } else {
            let id = report["id"]
                .as_str()
                .filter(|id| uuid::Uuid::parse_str(id).is_ok())
                .ok_or("invalid_resync")?;
            let offset = report["offset"]
                .as_u64()
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or("invalid_resync")?;
            let mut windows = self.resync_windows.lock().map_err(unreadable!())?;
            windows
                .retain(|_, window| window.touched.elapsed() < std::time::Duration::from_secs(60));
            if windows
                .get(session_ref)
                .is_none_or(|window| window.id != id)
            {
                if offset != 0 {
                    return Err("resync_restart");
                }
                if windows.len() >= 128 && !windows.contains_key(session_ref) {
                    return Err("resync_capacity");
                }
                windows.insert(
                    session_ref.into(),
                    ResyncWindow {
                        id: id.into(),
                        lineage: session.lineage.clone(),
                        messages: Vec::new(),
                        digests: Vec::new(),
                        touched: std::time::Instant::now(),
                    },
                );
            }
            let window = windows.get_mut(session_ref).ok_or("resync_restart")?;
            if window.lineage != session.lineage || offset > window.messages.len() {
                return Err("resync_restart");
            }
            for (position, message) in batch.messages.iter().enumerate() {
                let at = offset + position;
                if let Some(prior) = window.messages.get(at) {
                    if prior != &message.message {
                        return Err("resync_conflict");
                    }
                } else {
                    window.messages.push(message.message.clone());
                    if let Some(digest) = message
                        .model_digest
                        .as_deref()
                        .filter(|digest| store::model_digest::valid(digest))
                    {
                        window.digests.push((message.mid.clone(), digest.into()));
                    }
                }
            }
            window.touched = std::time::Instant::now();
            if report["final"] != true {
                return Ok(BatchAck {
                    staged: true,
                    ..Default::default()
                });
            }
            let window = windows.remove(session_ref).ok_or("resync_restart")?;
            digests = window.digests;
            incoming = window.messages;
            &incoming
        };
        let mut cut = None;
        // Only a compaction-only row is a native cut's marker. A moved session's
        // standalone marker also carries real parts, so it is a counted message.
        for (at, value) in values.iter().enumerate() {
            if !crate::compaction::opencode::compaction_only(value) {
                continue;
            }
            let mid = value["info"]["id"].as_str().ok_or("invalid_message")?;
            let summary = values
                .get(at + 1)
                .filter(|row| row["info"]["summary"] == true)
                .ok_or("cut_summary_missing")?;
            let first_mid = values
                .get(at + 2)
                .and_then(|first| first["info"]["id"].as_str())
                .unwrap_or_default();
            cut = Some(
                self.store
                    .snapshot(session_ref, |tx| {
                        let mut saved = tx.cut_at_marker(mid)?;
                        if let Some(cut) = saved.as_mut() {
                            cut.first_mid = first_mid.into();
                            cut.marker_written_at.get_or_insert_with(|| {
                                super::read::written_at(&value["info"]["time"], self.now())
                            });
                        }
                        Ok(saved.unwrap_or(WindowCut {
                            marker_written_at: Some(super::read::written_at(
                                &value["info"]["time"],
                                self.now(),
                            )),
                            fold_seed: None,
                            first_ordinal: tx
                                .message_assignment(first_mid)?
                                .map_or(0, |a| a.ordinal),
                            mid: mid.into(),
                            summary_mid: summary["info"]["id"].as_str().unwrap_or_default().into(),
                            first_mid: first_mid.into(),
                            digest: store::transcript::digest(value),
                            head: None,
                        }))
                    })
                    .map_err(unreadable!())?,
            );
            break;
        }
        let native: Vec<_> = values
            .iter()
            .map(|row| {
                serde_json::value::RawValue::from_string(row.to_string()).expect("batch JSON")
            })
            .collect();
        let crash_edits = self
            .store
            .snapshot(session_ref, |tx| tx.crash_edits())
            .map_err(unreadable!())?;
        let mut raws: Vec<String> = super::recovery::visible_rows(&crash_edits, native.clone())
            .into_iter()
            .take_while(|raw| {
                let value: Value = serde_json::from_str(raw.get()).expect("batch JSON");
                value["info"]["role"] != "assistant"
                    || value["info"]["time"]["completed"].is_number()
                    || value["info"]["error"].is_object()
            })
            .filter(|raw| {
                crate::compaction::opencode::counted(
                    &serde_json::from_str(raw.get()).expect("batch JSON"),
                )
            })
            .map(|raw| raw.get().to_owned())
            .collect();
        // A surviving cut keeps its lower bound; without a cut the line starts
        // at zero. Native deletion can expose an intermediate suffix snapshot,
        // which must not become a lineage with a missing prefix.
        let first_ordinal = cut.as_ref().map_or(0, |cut| cut.first_ordinal);
        if let Some(first) = raws.first() {
            let first: Value = serde_json::from_str(first).expect("batch JSON");
            let assigned = self
                .store
                .snapshot(session_ref, |tx| {
                    tx.message_assignment(first["info"]["id"].as_str().unwrap_or_default())
                })
                .map_err(unreadable!())?;
            if assigned.is_some_and(|assigned| assigned.ordinal != first_ordinal) {
                return Err("native_window_incomplete");
            }
        }
        let old_lineage = session.lineage.clone();
        let (retired, surviving_live) = self
            .session_io(
                session_ref,
                guard,
                self.revert_sources(session_ref, &session, &raws),
            )
            .await
            .map_err(|_| "reopen")??;
        let (mut entries, previous_cut) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.full_entry_index(&old_lineage)?.entries,
                    tx.window_cut(&old_lineage)?,
                ))
            })
            .map_err(unreadable!())?;
        // A body the runner doesn't hold can't be read back from the harness here: a
        // removal has already deleted messages from its store. A surviving message is
        // the same one exactly when its served form in the host's current window has
        // the digest taken at intake, so that form stands in for its body; a message
        // that is gone or changed keeps no body and matches nothing.
        if let Some(profile) = crate::compaction::serializer_profile(&session.harness) {
            let current: std::collections::BTreeMap<_, _> = raws
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).expect("batch JSON"))
                .filter_map(|row| Some((row["info"]["id"].as_str()?.to_owned(), row)))
                .collect();
            for entry in entries.iter_mut().filter(|entry| entry.raw.is_empty()) {
                if let Some(served) = current.get(&entry.mid).and_then(|row| {
                    store::harness_content::served_message(profile, row)
                        .ok()
                        .filter(|served| store::transcript::digest(served) == entry.entry_digest)
                }) {
                    entry.raw = served.to_string();
                }
            }
        }
        // OpenCode may add summaries or usage metadata after an entry finished.
        // Surviving messages keep their first-seen info across a removal; changed
        // parts still participate in prefix comparison and rewriting.
        let first_seen: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter(|entry| !entry.raw.is_empty())
            .map(|entry| {
                let row: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
                Ok((entry.mid.as_str(), row["info"].clone()))
            })
            .collect::<Result<_, &'static str>>()?;
        for raw in &mut raws {
            let mut row: Value = serde_json::from_str(raw).expect("batch JSON");
            if let Some(info) = row["info"]["id"]
                .as_str()
                .and_then(|mid| first_seen.get(mid))
            {
                row["info"] = info.clone();
                *raw = row.to_string();
            }
        }
        let prefix = entries
            .iter()
            .zip(&raws)
            .take_while(|(entry, raw)| {
                serde_json::from_str::<Value>(&entry.raw).ok()
                    == serde_json::from_str::<Value>(raw).ok()
            })
            .count();
        if prefix == entries.len()
            && prefix == raws.len()
            && cut == previous_cut
            && retired.is_empty()
            && report["reason"] != "removed"
        {
            // Nothing the runner keeps changed, but the plugin's digests describe the
            // host's current copies; keep them, so the next start doesn't resync again.
            if !digests.is_empty() {
                self.store
                    .write(session_ref, |tx| {
                        tx.clear_model_digests()?;
                        for (mid, digest) in &digests {
                            tx.put_model_digest(mid, digest)?;
                        }
                        Ok(())
                    })
                    .map_err(unreadable!())?;
            }
            return Ok(BatchAck {
                assigned: entries
                    .iter()
                    .map(|e| Assigned {
                        mid: e.mid.clone(),
                        ordinal: e.ordinal,
                    })
                    .collect(),
                ..Default::default()
            });
        }
        let same_cut =
            cut.as_ref().map(|cut| &cut.mid) == previous_cut.as_ref().map(|cut| &cut.mid);
        let previous_checkpoint = self
            .compaction()
            .and_then(|compaction| compaction.tags().anchor(session_ref).ok())
            .map_or(0, |anchor| match anchor {
                thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } => {
                    checkpoint
                }
            });
        session.descends_from = if same_cut && prefix > 0 {
            Some(crate::compaction::contract::lineage::DescendsFrom::new(
                &old_lineage,
                entries[prefix - 1].ordinal,
            ))
        } else {
            cut.as_ref().and_then(|cut| cut.head.as_ref()).map(|head| {
                crate::compaction::contract::lineage::DescendsFrom::new(
                    &head.lineage,
                    head.through_ordinal,
                )
            })
        };
        let abandoned = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?;
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .max(
                abandoned
                    .as_ref()
                    .map_or(0, |pending| pending.session.lineage_generation),
            )
            .saturating_add(1);
        session.lineage = super::compaction::lineage_id(session_ref, session.lineage_generation);
        let mut owners: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter_map(|entry| {
                entry
                    .run_id
                    .as_ref()
                    .map(|owner| (entry.mid.clone(), owner.clone()))
            })
            .collect();
        let parsed = super::read::parse_rows(
            raws.iter()
                .map(|raw| {
                    serde_json::value::RawValue::from_string(raw.clone()).expect("batch JSON")
                })
                .collect(),
        );
        self.store
            .snapshot(session_ref, |tx| {
                for row in &parsed {
                    let mid = if row.role == "user" {
                        Some(row.id.as_str())
                    } else {
                        row.parent.as_deref()
                    };
                    if let Some(mid) = mid {
                        if let Some((owner, _)) = tx.mid_owner(mid)? {
                            owners.insert(mid.into(), owner);
                        }
                    }
                }
                Ok(())
            })
            .map_err(unreadable!())?;
        let attribution = super::read::attribute(&parsed, &owners);
        let now = self.now();
        let snapshot = store::transcript::FullSnapshot {
            cut: cut.clone(),
            seed: cut.as_ref().and_then(|cut| cut.fold_seed.clone()),
            written_at: raws
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).expect("batch JSON"))
                .map(|row| super::read::written_at(&row["info"]["time"], now))
                .collect(),
            history: raws,
            entries,
            lineage: old_lineage.clone(),
        };
        let assigned = self
            .store
            .write(session_ref, |tx| {
                let (_, previous_transport) = tx.transport()?;
                let fresh: Vec<_> = snapshot
                    .history
                    .iter()
                    .map(|raw| {
                        let value: Value =
                            serde_json::from_str(raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        Ok((
                            tx.message_assignment(
                                value["info"]["id"]
                                    .as_str()
                                    .ok_or(rusqlite::Error::InvalidQuery)?,
                            )?
                            .is_none(),
                            value,
                        ))
                    })
                    .collect::<rusqlite::Result<_>>()?;
                let run_ids: std::collections::BTreeSet<_> = attribution.iter().flatten().collect();
                let mut runs = Vec::<RunRecord>::new();
                for id in run_ids {
                    if let Some(run) = tx.run_state(id)? {
                        runs.push(run);
                    }
                }
                tx.retarget_lineage(&old_lineage, &session.lineage)?;
                tx.refresh_crash_positions(&native)?;
                tx.retire_sources(&retired)?;
                let kept: std::collections::BTreeSet<_> = fresh
                    .iter()
                    .filter_map(|(_, value)| value["info"]["id"].as_str())
                    .collect();
                tx.finish_output_ref_request("")?;
                for entry in &snapshot.entries {
                    if entry.ordinal >= first_ordinal && !kept.contains(entry.mid.as_str()) {
                        tx.remove_output_refs(&entry.mid)?;
                    }
                }
                tx.put_transcript(&session, &snapshot, &attribution, &runs, None)?;
                for (_, value) in &fresh {
                    let mid = value["info"]["id"]
                        .as_str()
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    tx.clear_live_message(mid)?;
                    tx.note_pending_native(mid, value)?;
                }
                tx.set_window_cut(&session.lineage, cut.as_ref())?;
                // The resynced window replaces what the model saw: keep only the
                // digests the plugin reported for it.
                tx.clear_model_digests()?;
                for (mid, digest) in &digests {
                    tx.put_model_digest(mid, digest)?;
                }
                tx.put_session(&session, now)?;
                if let Some(pending) = &abandoned {
                    tx.discard_prepared_lineage(&pending.session.lineage)?;
                }
                tx.clear_prepared_cut()?;
                let mut transport = json!({"lineage":session.lineage,"view_dirty":true});
                let refusal = &previous_transport["refusal"];
                let keep_refusal = match refusal["mid"].as_str() {
                    Some(mid) if refusal["reason"] == "message_too_large" => {
                        tx.entry_ordinal(&session.lineage, mid)?.is_some()
                    }
                    _ => false,
                };
                if keep_refusal {
                    // Rewriting the lineage does not remove an oversized message
                    // that is still present in the replacement transcript.
                    transport["refusal"] = refusal.clone();
                }
                tx.put_transport(&transport)?;
                tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
                for (fresh, value) in &fresh {
                    if *fresh {
                        super::subscribe::record_message(tx, value, true)?;
                    }
                }
                for value in &surviving_live {
                    let mid = value["info"]["id"]
                        .as_str()
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    if value["info"]["role"] == "user" && tx.message_assignment(mid)?.is_none() {
                        tx.defer_native_input(mid, value, true)?;
                    } else {
                        super::subscribe::record_message(tx, value, false)?;
                    }
                }
                snapshot
                    .history
                    .iter()
                    .map(|raw| {
                        let value: Value =
                            serde_json::from_str(raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        let a = tx
                            .message_assignment(
                                value["info"]["id"]
                                    .as_str()
                                    .ok_or(rusqlite::Error::InvalidQuery)?,
                            )?
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        Ok(Assigned {
                            mid: a.mid,
                            ordinal: a.ordinal,
                        })
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(unreadable!())?;
        for mid in retired {
            self.finish_display(session_ref, &mid, &Value::Null);
        }
        if let Some(compaction) = self.compaction() {
            let checkpoint = if same_cut {
                previous_checkpoint
            } else {
                cut.as_ref()
                    .and_then(|cut| cut.head.as_ref())
                    .map_or(0, |head| head.checkpoint)
            };
            compaction
                .tags()
                .lineage_checkpoint(session_ref, checkpoint)
                .map_err(unreadable!())?;
        }
        self.remember_window_input(session_ref, &session, &snapshot.history)?;
        if let Err(failure) = self
            .ensure_setup_guarded(session_ref, &mut session, guard)
            .await
            .map_err(|_| "reopen")?
        {
            self.store
                .write(session_ref, |tx| {
                    tx.put_session(&session, now)?;
                    if failure.code == "unknown_cut" || failure.reason == "checkpoint_on_descent" {
                        tx.complete_transition(&session.lineage)?;
                    }
                    let (_, mut state) = tx.transport()?;
                    state["refusal"] = json!({"reason":failure.reason});
                    tx.put_transport(&state)
                })
                .map_err(unreadable!())?;
            return Err("compaction_setup_failed");
        }
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))
            .map_err(unreadable!())?;
        if let Some(compaction) = self.compaction() {
            let source = self
                .compaction_source(session_ref, &session)
                .map_err(unreadable!())?;
            compaction
                .numbering(
                    &super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                    false,
                )
                .map_err(unreadable!())?;
        }
        self.observe_locked(session_ref, guard).await;
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged,
            reopen: staged,
            assigned,
            ..Default::default()
        })
    }

    /// Unfinished sources have no ordinal. Point reads validate only those sources;
    /// the replacement transcript still comes exclusively from the plugin array.
    async fn revert_sources(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        raws: &[String],
    ) -> Result<(Vec<String>, Vec<Value>), &'static str> {
        let kept: std::collections::BTreeSet<_> = raws
            .iter()
            .filter_map(|raw| {
                serde_json::from_str::<Value>(raw).ok()?["info"]["id"]
                    .as_str()
                    .map(str::to_owned)
            })
            .collect();
        let sources = self
            .store
            .snapshot(session_ref, |tx| {
                tx.live_source_mids()?
                    .into_iter()
                    .map(|mid| Ok((tx.message_assignment(&mid)?.is_some(), mid)))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(unreadable!())?;
        let mut retired = Vec::new();
        let mut live = Vec::new();
        for (assigned, mid) in sources {
            if kept.contains(&mid) {
                continue;
            }
            if assigned {
                retired.push(mid);
                continue;
            }
            let host = session.host.as_ref().ok_or("host_missing")?;
            match self
                .host_for(session)
                .map_err(|_| "host_missing")?
                .message(&session.key, &host.id, &mid)
                .await
                .map_err(|_| "live_source_unreadable")?
            {
                Some(raw) => {
                    live.push(serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?)
                }
                None => retired.push(mid),
            }
        }
        Ok((retired, live))
    }

    fn remember_window_input(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        raws: &[String],
    ) -> Result<(), &'static str> {
        let mut messages: std::collections::BTreeMap<String, Value> = raws
            .iter()
            .map(|raw| {
                let value: Value = serde_json::from_str(raw).map_err(unreadable!())?;
                Ok((
                    value["info"]["id"]
                        .as_str()
                        .ok_or_else(|| unreadable!(missing))?
                        .to_owned(),
                    value,
                ))
            })
            .collect::<Result<_, &'static str>>()?;
        let (head, writers) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.entry_catalog(&session.lineage)?,
                    tx.window_writers(&session.lineage)?,
                ))
            })
            .map_err(unreadable!())?;
        let entries = writers
            .into_iter()
            .map(|(ordinal, mid, writer)| {
                Ok((
                    ordinal,
                    (
                        messages.remove(&mid).ok_or_else(|| unreadable!(missing))?,
                        writer,
                    ),
                ))
            })
            .collect::<Result<_, &'static str>>()?;
        self.window_inputs.lock().map_err(unreadable!())?.insert(
            session_ref.into(),
            Arc::new(super::compaction_source::WindowInput {
                lineage: session.lineage.clone(),
                first: head.first_ordinal,
                end: head.entry_count,
                entries,
            }),
        );
        Ok(())
    }
}
