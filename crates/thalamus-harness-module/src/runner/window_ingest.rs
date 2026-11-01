//! Ordered native-window ingestion, shared by the bridge and pending-prefix drain.
use super::window::unreadable;
use super::{store, Runner};
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck, ProofAck};
use serde_json::{json, Value};

impl Runner {
    pub(super) async fn batch_locked(
        &self,
        session_ref: &str,
        batch: Batch,
        observe: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<BatchAck, &'static str> {
        // Reads can ingest newly finished host messages while installing a shorter
        // context window. Heap-allocate intake's large future so those nested async
        // calls do not overflow the executor thread's stack.
        Box::pin(self.batch_locked_inner(session_ref, batch, observe, guard)).await
    }

    async fn batch_locked_inner(
        &self,
        session_ref: &str,
        mut batch: Batch,
        observe: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<BatchAck, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        if session.lineage != batch.lineage {
            return Err("reopen");
        }
        if session.expired_at.is_some() {
            return Err("session_expired");
        }
        if session.parked {
            return Err("host_parked");
        }
        if session.harness == "pi" {
            for message in &mut batch.messages {
                pi_served(message)?;
            }
        }
        if batch.resync.is_some() {
            let ack = self
                .resync_window(session_ref, session, &batch, guard)
                .await?;
            #[cfg(feature = "runner-crash-hooks")]
            if !ack.staged {
                self.capture_window_steps(session_ref, &batch.steps);
            }
            return Ok(ack);
        }
        // Live payloads use the same bounded chunk transport, but never acquire
        // a transcript ordinal. Only a later finished message can enter history.
        let (live, finished): (Vec<_>, Vec<_>) = std::mem::take(&mut batch.messages)
            .into_iter()
            .partition(|message| message.live);
        batch.messages = finished;
        for message in live {
            if self
                .store
                .snapshot(session_ref, |tx| tx.source_retired(&message.mid))
                .map_err(unreadable!())?
            {
                continue;
            }
            if message.message["info"]["id"] != message.mid
                || message.message["info"]["role"] != "assistant"
            {
                return Err("invalid_message");
            }
            batch.steps.push(crate::bridge::shim_v4::Step {
                live: Some(message.message),
                ..Default::default()
            });
        }
        for message in &mut batch.messages {
            if !message.point_read
                || self
                    .store
                    .snapshot(session_ref, |tx| tx.message_assignment(&message.mid))
                    .map_err(unreadable!())?
                    .is_some()
            {
                continue;
            }
            let host = session.host.as_ref().ok_or("host_missing")?;
            let raw = self
                .session_io(
                    session_ref,
                    guard,
                    self.host_for(&session)
                        .map_err(|_| "host_missing")?
                        .message(&session.key, &host.id, &message.mid),
                )
                .await
                .map_err(|_| "reopen")?
                .map_err(|_| "final_message_unavailable")?
                .ok_or("final_message_missing")?;
            let value: Value = serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?;
            if (!value["info"]["time"]["completed"].is_number()
                && !value["info"]["error"].is_object())
                || value["parts"].as_array().into_iter().flatten().any(|part| {
                    part["type"] == "tool"
                        && !matches!(
                            part["state"]["status"].as_str(),
                            Some("completed" | "error")
                        )
                })
            {
                return Err("final_message_unfinished");
            }
            message.digest = store::transcript::digest(&value);
            message.message = value;
            // The plugin sent a placeholder with no parts, so any model digest it
            // reported describes that placeholder, not the message stored here. Kept,
            // it would never match the host's copy at the next host start, and that
            // check would open a new history line for an unchanged message.
            message.model_digest = None;
        }
        // A restart can replay a persisted landing before the queued carrier batch
        // reached the module. Recover that one named message, never the host list.
        if let Some(mid) = batch
            .steps
            .iter()
            .flat_map(|s| &s.landings)
            .map(|l| &l.mid)
            .find(|mid| {
                !batch.messages.iter().any(|m| &m.mid == *mid)
                    && self
                        .store
                        .snapshot(session_ref, |tx| tx.message_assignment(mid))
                        .ok()
                        .flatten()
                        .is_none()
            })
            .cloned()
        {
            let host = session.host.as_ref().ok_or("host_missing")?;
            let raw = self
                .session_io(
                    session_ref,
                    guard,
                    self.host_for(&session)
                        .map_err(|_| "host_missing")?
                        .message(&session.key, &host.id, &mid),
                )
                .await
                .map_err(|_| "reopen")?
                .map_err(|_| "carrier_unavailable")?
                .ok_or("carrier_missing")?;
            let message: Value = serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?;
            batch.messages.push(crate::bridge::shim_v4::Message {
                live: false,
                point_read: false,
                mid,
                digest: store::transcript::digest(&message),
                model_digest: None,
                edit: None,
                message,
                tags: vec![],
                tag_rendered: None,
            });
        }
        let now = self.now();
        let codec = store::entry_codec::for_session(&session).map_err(unreadable!())?;
        let decoded: Vec<_> = batch
            .messages
            .iter()
            .map(|message| codec.decode(&message.message))
            .collect();
        let raw: Vec<_> = batch
            .messages
            .iter()
            .map(|m| m.message.to_string())
            .collect();
        let tags: Vec<Vec<store::window::RenderedTag>> = batch
            .messages
            .iter()
            .map(|m| {
                m.tags
                    .iter()
                    .map(|t| store::window::RenderedTag {
                        part_id: t.part_id.clone(),
                        n: t.n,
                    })
                    .collect()
            })
            .collect();
        if batch
            .messages
            .iter()
            .zip(&decoded)
            .any(|(m, entry)| entry.mid != Some(m.mid.as_str()))
        {
            let run = self
                .store
                .write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["lineage"] = json!(session.lineage);
                    state["ingest_error"] = json!("invalid_message");
                    state["refusal"] = json!({"reason":"transcript_unreadable"});
                    tx.put_transport(&state)?;
                    Ok(tx
                        .live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id))
                })
                .map_err(unreadable!())?;
            if let (Some(run_id), Some(compaction)) = (run, self.compaction()) {
                compaction.set_step_refusal(
                    session_ref,
                    Some(crate::compaction::service::StepRefusal {
                        run_id,
                        reason: "transcript_unreadable".into(),
                    }),
                );
            }
            return Err("invalid_message");
        }
        let mut sends: Vec<super::SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends())
            .map_err(unreadable!())?;
        let mut known: std::collections::BTreeSet<_> = sends
            .iter()
            .filter_map(|send| super::tool_result::proof_id(send).map(str::to_owned))
            .collect();
        let proof_ids: std::collections::BTreeSet<_> = batch
            .steps
            .iter()
            .flat_map(|step| {
                step.steers
                    .iter()
                    .chain(step.landings.iter().map(|proof| &proof.id))
            })
            .cloned()
            .collect();
        let withdrawals: std::collections::BTreeSet<_> = batch
            .steps
            .iter()
            .flat_map(|step| &step.withdrawn)
            .cloned()
            .collect();
        for id in proof_ids.iter().chain(&withdrawals) {
            if known.insert(id.clone()) {
                if let Some(send) = self
                    .store
                    .read(session_ref, |tx| tx.send_by_proof(id))
                    .map_err(unreadable!())?
                {
                    sends.push(send);
                }
            }
        }
        let (mut messages, steer_receipts) = {
            let ledger = self.ledger.lock().map_err(unreadable!())?;
            let mut messages = std::collections::BTreeMap::new();
            let mut steers = std::collections::BTreeMap::new();
            for send in &sends {
                if let Some(receipt) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))
                    .map_err(unreadable!())?
                {
                    if let Some(ids) = receipt.host_metadata {
                        steers.insert(send.send_id.clone(), ids.message_id.0.clone());
                        messages.insert(ids.message_id.0, send.run_id.clone());
                    }
                }
            }
            (messages, steers)
        };
        let mut deliveries = self.entry_deliveries(&sends).map_err(unreadable!())?;
        let (mut current, fresh_users, mut active_run) = self
            .store
            .snapshot(session_ref, |tx| {
                let state = tx.transport()?.1;
                let current = match state.get("last_user_run") {
                    Some(value) => value.as_str().map(str::to_owned),
                    None => tx.newest_entry_run(&session.lineage)?.flatten(),
                };
                let active_run = if session.head {
                    tx.live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id)
                } else {
                    None
                };
                let mut fresh = std::collections::BTreeSet::new();
                for (message, entry) in batch.messages.iter().zip(&decoded) {
                    let user = entry.role == Some("user");
                    let parent = if user {
                        Some(message.mid.as_str())
                    } else {
                        entry.parent_mid
                    };
                    if let Some(mid) = parent {
                        if let Some((owner, delivery)) = tx.mid_owner(mid)? {
                            messages.insert(mid.into(), owner);
                            if let Some(delivery) = delivery {
                                deliveries.insert(mid.into(), delivery);
                            }
                        }
                    }
                    if user && tx.message_assignment(&message.mid)?.is_none() {
                        fresh.insert(message.mid.clone());
                    }
                }
                Ok((current, fresh, active_run))
            })
            .map_err(unreadable!())?;
        // Turns the person types in their own app on a head are runs too (llm-runner,
        // `adopt`): a user message no send wrote (its id isn't runner-reserved) starts a
        // run with no `send_id`, or joins the head's active run, as OpenCode folds a
        // message typed mid-turn into its running loop.
        let mut person_runs: Vec<(String, String)> = Vec::new();
        let mut owners = Vec::with_capacity(batch.messages.len());
        // Several typed turns can arrive in one batch, for example after the plugin was
        // cut off for a while. OpenCode's loop ends when an answer finishes without a
        // newer user message waiting (`read::outcome`), so a turn typed after that answer
        // completed is a new loop, and so a new run, not part of the active one. A turn
        // typed before it completed was folded into the running loop and joins it.
        let mut latest_user: Option<String> = None;
        let mut loop_ended_at: Option<i64> = None;
        for (m, entry) in batch.messages.iter().zip(&decoded) {
            let info = &m.message["info"];
            if entry.role == Some("user") {
                let created = info["time"]["created"].as_i64();
                if session.head
                    && loop_ended_at.is_some_and(|ended| created.is_some_and(|at| at >= ended))
                {
                    active_run = None;
                }
                loop_ended_at = None;
                latest_user = Some(m.mid.clone());
            } else if session.head && entry.role == Some("assistant") {
                let rows = super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                    m.message.to_string(),
                )
                .map_err(unreadable!())?]);
                let rows: Vec<&super::read::Row> = rows.iter().collect();
                if super::read::outcome(&rows, false, latest_user.as_deref()).is_some() {
                    loop_ended_at = info["time"]["completed"].as_i64();
                }
            }
            let owner = if entry.role == Some("user") {
                let native = thalamus_harness_opencode::runner::native_run_start(&m.mid);
                let mut owner = messages
                    .get(&m.mid)
                    .cloned()
                    .or_else(|| (native == Some(false)).then(|| current.clone()).flatten());
                if owner.is_none()
                    && session.head
                    && native.is_none()
                    && fresh_users.contains(&m.mid)
                {
                    let run_id = active_run.clone().unwrap_or_else(|| {
                        let run_id = format!(
                            "run_{}",
                            super::send::short(&format!(
                                "{session_ref}:{}:person:{}",
                                session.lineage, m.mid
                            ))
                        );
                        person_runs.push((run_id.clone(), m.mid.clone()));
                        run_id
                    });
                    active_run = Some(run_id.clone());
                    messages.insert(m.mid.clone(), run_id.clone());
                    owner = Some(run_id);
                }
                if fresh_users.contains(&m.mid) {
                    current = owner.clone();
                }
                owner
            } else if let Some(parent) = entry.parent_mid {
                messages.get(parent).cloned()
            } else {
                current.clone()
            };
            owners.push(owner);
        }
        let policy = self
            .store
            .snapshot(session_ref, |tx| {
                let mut policy = std::collections::BTreeMap::new();
                for owner in owners.iter().flatten() {
                    if !policy.contains_key(owner) {
                        if let Some(run) = tx.run_state::<super::RunRecord>(owner)? {
                            policy.insert(owner.clone(), run.tag_rendered);
                        }
                    }
                }
                Ok(policy)
            })
            .map_err(unreadable!())?;
        let raw_replies = super::structured::raw_final_text(&session.frozen);
        let inputs: Vec<_> = raw
            .iter()
            .zip(&tags)
            .zip(&batch.messages)
            .zip(&owners)
            .map(
                |(((raw, tags), message), owner)| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: super::read::written_at(&message.message["info"]["time"], now),
                        run_id: owner.as_deref(),
                        delivered_as: deliveries.get(&message.mid).map(String::as_str),
                        // A session answering its structured output as final text stores
                        // every reply as never cleaned, whatever the plugin reported: that
                        // text is the output, and a tag-like string inside it is the value.
                        tag_rendered: !raw_replies
                            && message.tag_rendered.unwrap_or_else(|| {
                                owner
                                    .as_ref()
                                    .and_then(|owner| policy.get(owner))
                                    .copied()
                                    .unwrap_or(session.render_tags)
                            }),
                    },
                    tags,
                },
            )
            .collect();
        let mut landed = false;
        let mut closed_result = false;
        let (assigned, commit_seq, cut_ready) = self
            .store
            .write(session_ref, |tx| {
                if let Some(base) = &batch.base {
                    if !tx
                        .message_assignment(&base.mid)?
                        .is_some_and(|a| a.ordinal == base.ordinal)
                    {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "cursor_mismatch".into(),
                        ));
                    }
                }
                for (run_id, mid) in &person_runs {
                    if tx.run_state::<super::RunRecord>(run_id)?.is_none() {
                        tx.put_run(
                            run_id,
                            &super::RunRecord {
                                held_calls: Vec::new(),
                                tag_rendered: session.render_tags,
                                directives: Vec::new(),
                                run_id: run_id.clone(),
                                lineage: session.lineage.clone(),
                                send_id: String::new(),
                                state: "active".into(),
                                reason: None,
                                error: None,
                                end_detail: None,
                                context_ceiling: None,
                                calls: vec![],
                                call_cursors: std::collections::BTreeMap::new(),
                                calls_lineage_changed: false,
                                start_message: Some(mid.clone()),
                                steers: vec![],
                                cancel_requested: false,
                                started_at: Some(now),
                                ended_at: None,
                                structured_output: None,
                                rich_ui: super::rich_ui::of_frozen(&session.frozen),
                            },
                        )?;
                        tx.event(super::rich_ui::run_started(
                            run_id,
                            super::rich_ui::of_frozen(&session.frozen).as_ref(),
                        ));
                    }
                }
                let mut seen = std::collections::BTreeSet::new();
                let fresh: Vec<_> = batch
                    .messages
                    .iter()
                    .map(|message| {
                        tx.message_assignment(&message.mid)
                            .map(|a| a.is_none() && seen.insert(message.mid.clone()))
                    })
                    .collect::<rusqlite::Result<_>>()?;
                for ((message, owner), fresh) in batch.messages.iter().zip(&owners).zip(&fresh) {
                    if *fresh && message.message["info"]["role"] == "user" {
                        if let Some(owner) = owner {
                            tx.bind_mid_owner(
                                &message.mid,
                                owner,
                                deliveries.get(&message.mid).map(String::as_str),
                            )?;
                        }
                    }
                }
                // A live predecessor is a fence even when the same batch also
                // carries a later finished user message.
                for live in batch.steps.iter().filter_map(|step| step.live.as_ref()) {
                    if let Some(mid) = live["info"]["id"].as_str() {
                        tx.note_pending_native(mid, live)?;
                    }
                }
                for message in &batch.messages {
                    if tx.transport()?.1["native_pending"]
                        .get(&message.mid)
                        .is_some()
                    {
                        let settled = message.message["info"]["role"] != "assistant"
                            || message.message["info"]["time"]["completed"].is_number()
                            || message.message["info"]["error"].is_object();
                        tx.defer_native_input(&message.mid, &message.message, settled)?;
                    }
                }
                if let Some(first) = inputs.first() {
                    adopt_from_marker_key(tx, &session, first.entry.raw)?;
                }
                let assigned = tx.ingest_decoded_window(&session, &inputs, &decoded, None)?;
                // What the model saw of each message stored now, for the check at the
                // next host start that none changed while the host was stopped. A
                // message the runner already held keeps the digest it was stored with.
                for (message, fresh) in batch.messages.iter().zip(&fresh) {
                    if let Some(digest) = message.model_digest.as_deref() {
                        if *fresh
                            && store::model_digest::valid(digest)
                            && assigned.iter().any(|entry| entry.mid == message.mid)
                        {
                            tx.put_model_digest(&message.mid, digest)?;
                        }
                    }
                }
                // Until the host is captured (a head, or any session since its relaunch),
                // its plugin sends messages only after a step has captured OpenCode's array,
                // so its first non-empty batch reports the history the host held. From then
                // on the module may also read its own pending messages from the host
                // (`host_captured`).
                if observe && !inputs.is_empty() {
                    let (_, mut state) = tx.transport()?;
                    let uncaptured = state["host_captured"] == false
                        || (session.head && state["host_captured"] != true);
                    if uncaptured {
                        state["host_captured"] = json!(true);
                        tx.put_transport(&state)?;
                    }
                }
                let mut fresh = fresh;
                for (at, message) in batch.messages.iter().enumerate() {
                    if !assigned.iter().any(|entry| entry.mid == message.mid) {
                        fresh[at] = false;
                    } else {
                        tx.note_pending_native(&message.mid, &message.message)?;
                    }
                }
                if batch
                    .messages
                    .iter()
                    .zip(&fresh)
                    .any(|(message, fresh)| *fresh && message.message["info"]["role"] == "user")
                {
                    let (_, mut state) = tx.transport()?;
                    state["lineage"] = json!(session.lineage);
                    if let Some(at) =
                        batch
                            .messages
                            .iter()
                            .zip(&fresh)
                            .rposition(|(message, fresh)| {
                                *fresh && message.message["info"]["role"] == "user"
                            })
                    {
                        state["last_user_mid"] = json!(batch.messages[at].mid);
                        state["last_user_run"] = json!(owners[at]);
                    }
                    for (at, (message, fresh)) in batch.messages.iter().zip(&fresh).enumerate() {
                        if *fresh && message.message["info"]["role"] == "user" {
                            state["last_native_user_mid"] = json!(message.mid);
                            match thalamus_harness_opencode::runner::native_run_start(&message.mid)
                            {
                                Some(true) => state["native_unlimited"] = json!(false),
                                Some(false) => {
                                    if state.get("native_unlimited").is_none() {
                                        state["native_unlimited"] = json!(current.is_none());
                                    }
                                }
                                // No send's limits bind a person's own turn.
                                None => {
                                    state["native_unlimited"] = json!(
                                        owners[at].is_none()
                                            || person_runs
                                                .iter()
                                                .any(|(_, mid)| *mid == message.mid)
                                    )
                                }
                            }
                        }
                    }
                    tx.put_transport(&state)?;
                }
                for (message, fresh) in batch.messages.iter().zip(&fresh) {
                    if *fresh {
                        if message.message["info"]["role"] == "assistant"
                            && tx.output_ref_request(&message.mid)?.is_none()
                        {
                            let ordinal = tx.message_assignment(&message.mid)?.map(|a| a.ordinal);
                            let mut preceding = None;
                            for step in &batch.steps {
                                if let Some(through) = step.included_through_mid.as_deref() {
                                    if let Some(at) = tx
                                        .message_assignment(through)?
                                        .map(|a| a.ordinal)
                                        .filter(|at| Some(*at) < ordinal)
                                    {
                                        if preceding
                                            .as_ref()
                                            .is_none_or(|(previous, _)| at > *previous)
                                        {
                                            preceding = Some((at, through));
                                        }
                                    }
                                }
                            }
                            if let Some((_, through)) = preceding {
                                tx.capture_output_ref_request(&session, through)?;
                            }
                        }
                        super::output_refs::record(tx, &session, &message.message)?;
                        super::subscribe::record_message(tx, &message.message, true)?;
                    }
                }
                // A user message whose start waited for it to be stored can start now.
                super::subscribe::release_held_starts(tx)?;
                if let Some(through) = batch
                    .steps
                    .iter()
                    .rev()
                    .find_map(|step| step.included_through_mid.as_deref())
                {
                    tx.capture_output_ref_request(&session, through)?;
                }
                for live in batch.steps.iter().filter_map(|step| step.live.as_ref()) {
                    let Some(mid) = live["info"]["id"].as_str() else {
                        continue;
                    };
                    super::output_refs::record(tx, &session, live)?;
                    tx.note_pending_native(mid, live)?;
                    if tx.message_assignment(mid)?.is_some() {
                        continue;
                    }
                    super::subscribe::record_message(tx, live, false)?;
                    let owner = match live["info"]["parentID"].as_str() {
                        Some(parent) => messages
                            .get(parent)
                            .cloned()
                            .or(tx.mid_owner(parent)?.map(|(owner, _)| owner)),
                        None => current.clone(),
                    };
                    let Some(owner) = owner else { continue };
                    let Some(run) = tx.run_state::<super::RunRecord>(&owner)? else {
                        continue;
                    };
                    if run.terminal() || run.calls_lineage_changed {
                        continue;
                    }
                    let row =
                        super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                            live.to_string(),
                        )
                        .expect("batch JSON")]);
                    for call in super::tool_calls::unfinished_calls(
                        &row[0],
                        tx.entry_catalog(&session.lineage)?.entry_count,
                        &session.registrations,
                    ) {
                        tx.put_live_call(&owner, mid, &call)?;
                        closed_result |= tx.upsert_call(&owner, mid, &call)?;
                    }
                }
                for (((message, assigned), owner), fresh) in batch
                    .messages
                    .iter()
                    .zip(&assigned)
                    .zip(&owners)
                    .zip(&fresh)
                {
                    tx.clear_live_message(&message.mid)?;
                    if !fresh {
                        continue;
                    }
                    let Some(owner) = owner else { continue };
                    let Some(run) = tx.run_state::<super::RunRecord>(owner)? else {
                        continue;
                    };
                    if run.calls_lineage_changed {
                        continue;
                    }
                    let rows =
                        super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                            message.message.to_string(),
                        )
                        .expect("batch JSON")]);
                    for call in
                        super::tool_calls::calls(&rows[0], assigned.ordinal, &session.registrations)
                    {
                        closed_result |= tx.upsert_call(owner, &message.mid, &call)?;
                    }
                }
                landed =
                    self.window_step_evidence(tx, &session, &batch.steps, &steer_receipts, now)?;
                let (_, mut state) = tx.transport()?;
                if landed {
                    state["view_dirty"] = json!(true);
                }
                state["ingest_error"] = Value::Null;
                if state["refusal"]["reason"] == "window_ingest_failed" {
                    state["refusal"] = Value::Null;
                }
                if let Some(step) = batch
                    .steps
                    .iter()
                    .rev()
                    .find(|s| s.included_through_mid.is_some())
                {
                    // Conversation transforms report their actual renders here;
                    // title passthrough does not tag the conversation or emit a Step.
                    let render_seq = tx.record_renders(
                        batch
                            .steps
                            .iter()
                            .filter(|step| step.included_through_mid.is_some())
                            .count() as u64,
                    )?;
                    Self::fence_prepared_render(tx, &mut state, render_seq)?;
                    state["render_seq"] = json!(render_seq);
                    state["last_step"] = json!(step);
                }
                let confirmed: Vec<_> = batch
                    .steps
                    .iter()
                    .flat_map(|s| s.landings.iter().map(|l| &l.id))
                    .collect();
                if !confirmed.is_empty() {
                    state["confirmed_landings"] = json!(confirmed);
                }
                if let Some(refusal) = batch.refusal {
                    tx.refuse_window(&refusal.reason, now)?;
                    state["refusal"] = json!(refusal);
                }
                if let Some(resync) = batch.resync {
                    state["resync"] = resync;
                }
                let seq = tx.put_transport(&state)?;
                Ok((
                    assigned
                        .into_iter()
                        .map(|a| Assigned {
                            mid: a.mid,
                            ordinal: a.ordinal,
                        })
                        .collect::<Vec<_>>(),
                    seq,
                    state["cut_ready"].as_bool(),
                ))
            })
            .map_err(|error| {
                let detail = error.to_string();
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), detail.clone());
                let _ = self.store.write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["ingest_error"] = json!(detail);
                    state["refusal"] = json!({"reason":"window_ingest_failed"});
                    tx.put_transport(&state)
                });
                self.store.window_changed(session_ref);
                "window_ingest_failed"
            })?;
        for message in &batch.messages {
            self.finish_display(session_ref, &message.mid, &message.message);
        }
        for live in batch.steps.iter().filter_map(|step| step.live.as_ref()) {
            if !batch
                .messages
                .iter()
                .any(|message| message.mid == live["info"]["id"])
            {
                self.restore_live_display(session_ref, live);
            }
        }
        if closed_result {
            #[cfg(feature = "runner-crash-hooks")]
            super::crash_hook::reached(cortexkit_role_llm_runner::points::TOOL_RESULT_RECORDED);
        }
        // Catch up before observation can release the guard for host I/O. A cut
        // arriving during that I/O must already see the committed append.
        self.catch_up_prepared_cut(session_ref)?;
        if observe {
            Box::pin(self.observe_locked(session_ref, guard)).await;
        }
        for _ in batch.steps.iter().filter(|step| step.cut_declined) {
            self.note_cut_decline(session_ref, None, "render_report_unacknowledged");
        }
        #[cfg(feature = "runner-crash-hooks")]
        self.capture_window_steps(session_ref, &batch.steps);
        let (acknowledged_proofs, acknowledged_withdrawals) = self
            .store
            .snapshot(session_ref, |tx| {
                let mut proofs = Vec::new();
                let mut hidden = Vec::new();
                for id in &proof_ids {
                    let Some(send) = tx.send_by_proof::<super::SendRecord>(id)? else {
                        continue;
                    };
                    if !send.delivered.as_ref().is_some_and(|delivered| {
                        matches!(delivered.r#as.as_str(), "step" | "unknown")
                    }) {
                        continue;
                    }
                    let mid = send
                        .ordered
                        .as_ref()
                        .and_then(|order| order.tool_result.as_ref())
                        .map(|landing| landing.entry_mid.as_str())
                        .or_else(|| steer_receipts.get(&send.send_id).map(String::as_str));
                    let entry = mid
                        .map(|mid| tx.message_assignment(mid))
                        .transpose()?
                        .flatten()
                        .map(|assigned| Assigned {
                            mid: assigned.mid,
                            ordinal: assigned.ordinal,
                        });
                    proofs.push(ProofAck {
                        id: id.clone(),
                        entry,
                    });
                }
                for id in &withdrawals {
                    if let Some(send) = tx.send_by_proof::<super::SendRecord>(id)? {
                        if matches!(
                            send.state,
                            super::SendState::Retracted
                                | super::SendState::Superseded
                                | super::SendState::Expired
                        ) {
                            hidden.push(id.clone());
                        }
                    }
                }
                Ok((proofs, hidden))
            })
            .map_err(unreadable!())?;
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged: assigned.len() != batch.messages.len(),
            reopen: false,
            assigned,
            acknowledged_proofs,
            acknowledged_withdrawals,
            seq: Some(commit_seq),
            cut_ready,
        })
    }
}

/// A moved session's first window message is the standalone marker its move keyed
/// (llm-runner §4.3, §9.6): before the lineage's first message is stored, the key's
/// `message_count` becomes the lineage's first ordinal and its `head_cut` the cut
/// `session.head` reports.
fn adopt_from_marker_key(
    tx: &store::Tx<'_>,
    session: &super::SessionRecord,
    raw: &str,
) -> rusqlite::Result<()> {
    let Some(native) = session.host.as_ref().map(|host| host.native_id.0.as_str()) else {
        return Ok(());
    };
    let Ok(message) = serde_json::from_str::<Value>(raw) else {
        return Ok(());
    };
    match marker_key_adoption(&message, native) {
        Some(adoption) => adopt(tx, session, &adoption),
        None => Ok(()),
    }
}

/// Anchor a lineage at a moved session's adoption cut, only while it has no adoption
/// and no stored message: an adoption cut never renumbers what is already stored.
pub(super) fn adopt(
    tx: &store::Tx<'_>,
    session: &super::SessionRecord,
    adoption: &crate::compaction::service::Adoption,
) -> rusqlite::Result<()> {
    if tx.adoption(&session.lineage)?.is_some() {
        return Ok(());
    }
    tx.create_lineage(&session.lineage)?;
    if tx.window_len(&session.lineage)? > 0 || tx.window_first(&session.lineage)? > 0 {
        return Ok(());
    }
    tx.anchor_window(&session.lineage, adoption.message_count)?;
    tx.set_adoption(&session.lineage, adoption)
}

/// The adoption cut a message's compaction part keys for `native_session`.
pub(super) fn marker_key_adoption(
    message: &Value,
    native_session: &str,
) -> Option<crate::compaction::service::Adoption> {
    message["parts"]
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "compaction")
        .find_map(|part| key_adoption(&part["cortexkit"], native_session))
}

/// Only a key written for this session and carrying both `message_count` and `head_cut`
/// is an adoption cut: a fork's copied key names its parent, and a key missing either
/// is no adoption cut, never a count of 0.
pub(super) fn key_adoption(
    key: &Value,
    native_session: &str,
) -> Option<crate::compaction::service::Adoption> {
    let key: cortexkit_role_llm_runner::tags::MarkerCheckpoint =
        serde_json::from_value(key.clone()).ok()?;
    if key.session != native_session {
        return None;
    }
    Some(crate::compaction::service::Adoption {
        message_count: key.message_count?,
        head_cut: key.head_cut?,
    })
}

#[cfg(test)]
mod adoption_tests {
    use super::marker_key_adoption;
    use serde_json::json;

    fn marker(key: serde_json::Value) -> serde_json::Value {
        json!({"info":{"id":"msg_marker","role":"user"},"parts":[
            {"id":"prt_t","type":"text","text":"summary of earlier work"},
            {"id":"prt_c","type":"compaction","auto":false,"cortexkit":key}]})
    }

    /// Only a key written for this session and carrying both `message_count` and
    /// `head_cut` is an adoption cut: a fork's copied key names its parent, and a key
    /// missing either never reads as 0 (llm-runner §9.6).
    #[test]
    fn a_marker_key_is_an_adoption_cut_only_for_this_session_with_both_counters() {
        let head_cut = json!({"mid":"folded","digest":"d".repeat(64),"written_at":7});
        let full =
            json!({"tag_checkpoint":40,"session":"ses_me","message_count":12,"head_cut":head_cut});
        let adoption = marker_key_adoption(&marker(full.clone()), "ses_me").unwrap();
        assert_eq!(adoption.message_count, 12);
        assert_eq!(serde_json::to_value(&adoption.head_cut).unwrap(), head_cut);
        assert!(marker_key_adoption(&marker(full), "ses_fork").is_none());
        let no_count = json!({"tag_checkpoint":40,"session":"ses_me","head_cut":head_cut});
        assert!(marker_key_adoption(&marker(no_count), "ses_me").is_none());
        let no_cut = json!({"tag_checkpoint":40,"session":"ses_me","message_count":12});
        assert!(marker_key_adoption(&marker(no_cut), "ses_me").is_none());
        let plain = json!({"info":{"id":"m","role":"user"},"parts":[{"type":"text","text":"hi"}]});
        assert!(marker_key_adoption(&plain, "ses_me").is_none());
    }
}

/// A Pi entry as the runner stores and serves it: the entry with the active path's last
/// `context_edit` of it applied, the replacement content standing in for its own (or
/// removed, for a null replacement). That body, not the journal line, is what its parts,
/// tags and digest describe, and what the model sees. An unedited entry is unchanged.
fn pi_served(message: &mut crate::bridge::shim_v4::Message) -> Result<(), &'static str> {
    use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
    let Some(edit) = message.edit.take() else {
        return Ok(());
    };
    if message.live
        || message.point_read
        || edit["type"] != "context_edit"
        || edit["targetId"].as_str() != Some(message.mid.as_str())
    {
        return Err("invalid_message");
    }
    let applied = if edit["replacement"].is_null() {
        PiEdit::Removed
    } else {
        PiEdit::Replaced(&edit["replacement"])
    };
    let served = pi_served_body(&message.message, applied).map_err(|_| "invalid_message")?;
    message.digest = store::transcript::digest(&served);
    message.message = served;
    message.model_digest = None;
    Ok(())
}

#[cfg(test)]
mod pi_served_tests {
    use super::*;
    use crate::bridge::shim_v4::Message;

    fn reported(entry: Value, edit: Option<Value>) -> Message {
        Message {
            mid: entry["id"].as_str().unwrap().to_owned(),
            live: false,
            point_read: false,
            tag_rendered: None,
            digest: store::transcript::digest(&entry),
            model_digest: None,
            edit,
            tags: vec![],
            message: entry,
        }
    }

    fn user(id: &str, text: &str) -> Value {
        json!({"type": "message", "id": id, "parentId": null, "timestamp": "2026-10-31T10:00:00.000Z",
            "message": {"role": "user", "content": [{"type": "text", "text": text}]}})
    }

    /// The module stores what the model sees: the entry with its last edit applied, and
    /// the digest of that body, so a read back from the journal under the same edit
    /// matches it.
    #[test]
    fn a_pi_entry_is_stored_with_its_last_edit_applied() {
        let edit = json!({"type": "context_edit", "id": "e", "parentId": "u", "targetId": "u",
            "replacement": {"content": [{"type": "text", "text": "edited"}]}});
        let mut message = reported(user("u", "original"), Some(edit));
        pi_served(&mut message).unwrap();
        assert_eq!(message.message, user("u", "edited"));
        assert_eq!(
            message.digest,
            store::transcript::digest(&user("u", "edited"))
        );
        assert!(message.edit.is_none());

        let mut plain = reported(user("p", "plain"), None);
        pi_served(&mut plain).unwrap();
        assert_eq!(
            plain.message,
            user("p", "plain"),
            "an unedited entry is stored as reported"
        );

        // An edit naming another entry is refused, never applied to this one.
        let other = json!({"type": "context_edit", "id": "e", "parentId": "u", "targetId": "x",
            "replacement": null});
        assert_eq!(
            pi_served(&mut reported(user("u", "original"), Some(other))),
            Err("invalid_message")
        );
    }
}
