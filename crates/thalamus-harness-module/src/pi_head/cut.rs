//! Pi's native cut handshake. Only Pi appends compaction entries; the runner
//! journals a draft before offering it and commits only after the extension's proof.
use super::lineage::PreparedCut;
use super::window::unreadable;
use super::*;
use crate::compaction::{pi, service::Rendered};
use serde::{Deserialize, Serialize};
use store::window::{CutHead, WindowCut};

/// The newest CortexKit compaction on Pi's current leaf path, not on another branch.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionReport {
    pub cut_id: String,
    pub entry_id: String,
}

/// The open route must supply this report before returning its ordinary open state.
/// `None` means Pi found no CortexKit compaction on the current leaf path.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CutOpen {
    pub newest_compaction: Option<CompactionReport>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activate {
    cut_id: String,
}

#[derive(Deserialize, Serialize)]
pub(super) struct PreparedPiCut {
    pub(super) draft: Value,
    pub(super) activating: bool,
}

fn nonempty(value: &str) -> Result<(), &'static str> {
    if value.is_empty() {
        Err("invalid_cut_report")
    } else {
        Ok(())
    }
}

fn summary(rendered: &Rendered, first: u64, through: u64) -> Result<String, &'static str> {
    let messages = rendered
        .edits
        .iter()
        .find_map(|edit| match edit {
            crate::bridge::shim::Edit::Replace { from, to, messages }
                if *from == first && *to > through =>
            {
                Some(messages)
            }
            _ => None,
        })
        .ok_or("pi_cut_head_missing")?;
    let [message] = messages.as_slice() else {
        return Err("pi_cut_head_not_text");
    };
    let parts = pi::parts(message).map_err(|_| "pi_cut_head_not_text")?;
    let mut text = String::new();
    for (_, part) in parts {
        let part = part
            .as_str()
            .or_else(|| {
                (part["type"] == "text")
                    .then(|| part["text"].as_str())
                    .flatten()
            })
            .ok_or("pi_cut_head_not_text")?;
        text.push_str(part);
    }
    if text.is_empty() {
        return Err("pi_cut_head_not_text");
    }
    Ok(text)
}

pub(super) struct PiCutHarness;
impl thalamus_runner_core::compaction::Harness for PiCutHarness {
    fn is_signed_reasoning(&self, part: &thalamus_runner_core::compaction::Part) -> bool {
        let Ok(part) = serde_json::from_str::<Value>(&part.bytes) else {
            return false;
        };
        part["type"] == "redacted"
            || (part["type"] == "thinking"
                && part["thinkingSignature"]
                    .as_str()
                    .is_some_and(|signature| !signature.is_empty()))
    }
    fn content(
        &self,
        entry: &thalamus_runner_core::compaction::Transcript,
        part: &thalamus_runner_core::compaction::Part,
    ) -> thalamus_runner_core::computed::Content {
        let parts: Vec<_> = entry
            .parts
            .iter()
            .map(|part| {
                (
                    part.key.clone(),
                    serde_json::from_str(&part.bytes).unwrap_or(Value::Null),
                )
            })
            .collect();
        let kinds = pi::kinds(&entry.role, &parts, entry.tag_rendered);
        let kind = parts
            .iter()
            .position(|(key, _)| key == &part.key)
            .and_then(|index| kinds[index])
            .unwrap_or(cortexkit_role_llm_runner::tags::PartKind::EmptyText);
        thalamus_runner_core::computed::Content::Other(kind)
    }
    fn tool_pair_split(
        &self,
        _: &[thalamus_runner_core::compaction::Transcript],
        _: &thalamus_runner_core::compaction::Plan,
    ) -> bool {
        false
    }
}

impl Runner {
    pub(super) fn pi_cut_is_activating(&self, reference: &str) -> Result<bool, crate::Error> {
        self.store.snapshot(reference, |tx| {
            Ok(tx
                .prepared_cut::<PreparedCut>()?
                .is_some_and(|pending| pending.pi.is_some_and(|pi| pi.activating)))
        })
    }

    fn require_pi_cut(&self, reference: &str) -> Result<SessionRecord, &'static str> {
        let session = self
            .session(reference)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        if session.harness != "pi" {
            return Err("pi_cut_requires_pi_session");
        }
        Ok(session)
    }

    /// Dispatch after authenticating and binding the connection to `reference`.
    /// Confirm is queued ahead of later batches by the extension.
    pub async fn pi_cut_dispatch(
        &self,
        reference: &str,
        path: &str,
        request: Value,
    ) -> Result<Value, &'static str> {
        self.require_pi_cut(reference)?;
        match path {
            "/pi/cut/activate" => {
                let request: Activate =
                    serde_json::from_value(request).map_err(|_| "invalid_cut_request")?;
                nonempty(&request.cut_id)?;
                self.activate_pi_cut(reference, &request.cut_id).await
            }
            "/pi/cut/confirm" => {
                let request: CompactionReport =
                    serde_json::from_value(request).map_err(|_| "invalid_cut_request")?;
                self.confirm_pi_cut(reference, &request).await
            }
            _ => Err("unknown_route"),
        }
    }

    async fn activate_pi_cut(&self, reference: &str, cut_id: &str) -> Result<Value, &'static str> {
        // Check the requested identity under the same deadline and lock as activation.
        self.activate_cut_named(reference, Some(cut_id)).await
    }

    /// Reconcile Pi's journal before the open route reads its protocol-4 snapshot.
    /// A missing or different newest marker rolls back an unappended draft only.
    pub async fn pi_cut_on_open(
        &self,
        reference: &str,
        report: CutOpen,
    ) -> Result<Value, &'static str> {
        if let Some(marker) = &report.newest_compaction {
            nonempty(&marker.cut_id)?;
            nonempty(&marker.entry_id)?;
        }
        let guard = self.lock(reference).await;
        let current = self.require_pi_cut(reference)?;
        let pending = self
            .store
            .snapshot(reference, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?;
        if let Some(mut pending) =
            pending.filter(|pending| pending.pi.as_ref().is_some_and(|pi| pi.activating))
        {
            if let Some(marker) = report
                .newest_compaction
                .filter(|marker| marker.cut_id == pending.cut_id)
            {
                return self.confirm_pi_cut_locked(reference, current, pending, &marker, guard);
            }
            pending.pi.as_mut().expect("Pi cut").activating = false;
            pending.ready = false;
            pending.abandoned = true;
            self.store
                .write(reference, |tx| {
                    tx.discard_prepared_lineage(&pending.session.lineage)?;
                    // Keep the offered draft's lineage id recorded so a retry cannot reuse it.
                    tx.put_prepared_cut(&pending)?;
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)
                })
                .map_err(unreadable!())?;
            self.store.window_changed(reference);
            return Ok(
                json!({"rolled_back":true,"cut_id":pending.cut_id,"lineage":current.lineage}),
            );
        }
        Ok(json!({"unchanged":true,"lineage":current.lineage}))
    }

    async fn confirm_pi_cut(
        &self,
        reference: &str,
        report: &CompactionReport,
    ) -> Result<Value, &'static str> {
        nonempty(&report.cut_id)?;
        nonempty(&report.entry_id)?;
        let guard = self.lock(reference).await;
        let current = self.require_pi_cut(reference)?;
        let (pending, confirmed) = self
            .store
            .snapshot(reference, |tx| {
                Ok((
                    tx.prepared_cut::<PreparedCut>()?,
                    tx.transport()?.1["pi_cut_confirmed"].clone(),
                ))
            })
            .map_err(unreadable!())?;
        if confirmed["cut_id"] == report.cut_id {
            if confirmed["entry_id"] != report.entry_id {
                return Err("pi_cut_entry_changed");
            }
            return Ok(
                json!({"confirmed":true,"cut_id":report.cut_id,"entry_id":report.entry_id,"lineage":current.lineage}),
            );
        }
        self.confirm_pi_cut_locked(
            reference,
            current,
            pending.ok_or("cut_not_activating")?,
            report,
            guard,
        )
    }

    fn confirm_pi_cut_locked(
        &self,
        reference: &str,
        current: SessionRecord,
        mut pending: PreparedCut,
        report: &CompactionReport,
        guard: session_lock::SessionGuard,
    ) -> Result<Value, &'static str> {
        if pending.cut_id != report.cut_id
            || pending.parent != current.lineage
            || !pending.pi.as_ref().is_some_and(|pi| pi.activating)
        {
            return Err("cut_not_activating");
        }
        // A Pi compaction is a control record, never an ordinal or a read entry.
        // Its actual journal identity replaces the draft's provisional cut identity.
        pending.cut.mid = report.entry_id.clone();
        pending.cut.summary_mid = report.entry_id.clone();
        let lineage = pending.session.lineage.clone();
        self.restage_pi_cut(reference, &current)?;
        self.commit_prepared_cut(reference, current, pending, guard)?;
        Ok(
            json!({"confirmed":true,"cut_id":report.cut_id,"entry_id":report.entry_id,"lineage":lineage}),
        )
    }

    pub(super) fn pi_cut_go(
        &self,
        reference: &str,
        pending: &PreparedCut,
    ) -> Result<Value, &'static str> {
        let pi = pending.pi.as_ref().ok_or("pi_cut_draft_missing")?;
        let (_, state) = self.window_state_with_cursor(reference, Some(None), None)?;
        let mut successor = serde_json::to_value(state).expect("window state");
        successor["lineage"] = json!(pending.session.lineage);
        successor["first_ordinal"] = json!(pending.cut.first_ordinal);
        successor["cut"] = json!(pending.cut);
        successor["checkpoint"] = json!(
            pending
                .cut
                .head
                .as_ref()
                .ok_or("cut_head_missing")?
                .checkpoint
        );
        successor["acked"] = pending.acked.clone();
        successor["view"] = pending.view.clone();
        successor["cut_ready"] = json!(false);
        Ok(json!({"go":true,"cut_id":pending.cut_id,"draft":pi.draft,"successor":successor}))
    }

    pub(super) fn pi_cut_activating(
        &self,
        reference: &str,
        pending: &mut PreparedCut,
        draft: Value,
    ) -> Result<Value, &'static str> {
        let pi = pending.pi.as_mut().ok_or("pi_cut_draft_missing")?;
        if pi.draft != draft {
            return Err("pi_cut_draft_changed");
        }
        pi.activating = true;
        self.store
            .write(reference, |tx| {
                tx.put_prepared_cut(pending)?;
                let (_, mut state) = tx.transport()?;
                state["cut_ready"] = json!(false);
                tx.put_transport(&state)
            })
            .map_err(unreadable!())?;
        self.store.window_changed(reference);
        self.pi_cut_go(reference, pending)
    }
}

impl Runner {
    /// Engine staging is a disposable cache. Rebuild it from the durable pending
    /// view and the current Pi window after a module restart, before committing.
    pub(super) fn restage_pi_cut(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<(), &'static str> {
        use thalamus_runner_core::compaction::{SignedPolicy, SourceStep, TagRender};
        let compaction = self.compaction().ok_or("compaction_missing")?;
        let engine = compaction.engine(reference).map_err(unreadable!())?;
        if engine.staged_cut().is_some() || engine.pending_version().is_none() {
            return Ok(());
        }
        let transcript = self.pi_cut_transcript(reference, session)?;
        let model = session
            .host_model
            .as_ref()
            .or(session.launch.model.as_ref())
            .ok_or("session_model_unknown")?;
        engine
            .prepare_cuts_from(SourceStep {
                lineage: &session.lineage,
                source: transcript.as_slice(),
                tags: TagRender::Off,
                provider: &model.provider,
                harness: &PiCutHarness,
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            })
            .map_err(unreadable!())?;
        Ok(())
    }

    pub(super) fn pi_cut_transcript(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<Vec<thalamus_runner_core::compaction::Transcript>, &'static str> {
        use thalamus_runner_core::compaction::{Part, Transcript};
        let entries = self
            .store
            .snapshot(reference, |tx| {
                Ok(tx.full_entry_snapshot(&session.lineage)?.entries)
            })
            .map_err(unreadable!())?;
        let rows = entries
            .iter()
            .map(|entry| serde_json::from_str::<Value>(&entry.raw).map_err(unreadable!()))
            .collect::<Result<Vec<_>, _>>()?;
        let codec = store::entry_codec::for_session(session).map_err(unreadable!())?;
        let latest_user = rows
            .iter()
            .rposition(|row| codec.decode(row).compaction_facts.prompt);
        let settled = rows
            .last()
            .is_some_and(|row| codec.decode(row).compaction_facts.settled);
        entries
            .iter()
            .zip(&rows)
            .enumerate()
            .map(|(index, (entry, row))| {
                Ok(Transcript {
                    ordinal: entry.ordinal,
                    mid: entry.mid.clone(),
                    role: pi::role(row).ok_or("pi_cut_role_missing")?.into(),
                    parts: pi::parts(row)
                        .map_err(|_| "pi_cut_parts_unreadable")?
                        .into_iter()
                        .map(|(key, part)| Part {
                            key,
                            bytes: part.to_string(),
                        })
                        .collect(),
                    completed_turn: settled || latest_user.is_some_and(|user| index < user),
                    keep_signed: false,
                    tag_rendered: entry.tag_rendered,
                })
            })
            .collect()
    }

    /// Preparation may inspect the current window, but never runs in a model hook.
    /// The cut checkpoint is computed from Pi's stored entry parts and kinds.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn prepare_pi_cut(
        &self,
        reference: &str,
        session: &SessionRecord,
        rendered: &Rendered,
        version: u64,
        cut_id: String,
        through: u64,
        prior: Option<PreparedCut>,
        guard: session_lock::SessionGuard,
    ) -> Result<(), &'static str> {
        if prior
            .as_ref()
            .is_some_and(|pending| pending.pi.as_ref().is_some_and(|pi| pi.activating))
        {
            return Ok(());
        }
        let compaction = self.compaction().ok_or("compaction_missing")?;
        let mut pending = if let Some(pending) = prior.as_ref().filter(|pending| {
            pending.parent == session.lineage && pending.version == version && !pending.abandoned
        }) {
            // Serialize through the durable journal: a retry never invents another
            // successor for a draft the extension may already have received.
            serde_json::from_value(serde_json::to_value(pending).expect("prepared cut"))
                .expect("prepared cut")
        } else {
            let (entries, first, render_seq) = self
                .store
                .snapshot(reference, |tx| {
                    Ok((
                        tx.full_entry_snapshot(&session.lineage)?.entries,
                        tx.window_first(&session.lineage)?,
                        tx.render_seq()?,
                    ))
                })
                .map_err(unreadable!())?;
            let entry = entries
                .iter()
                .find(|entry| entry.ordinal == through)
                .ok_or("cut_head_missing")?;
            let text = summary(rendered, first, through)?;
            let mut checkpoint = match compaction.tags().anchor(reference).map_err(unreadable!())? {
                thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } => {
                    checkpoint
                }
            };
            if session.render_tags {
                for entry in entries.iter().filter(|entry| entry.ordinal <= through) {
                    let row: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
                    let parts = pi::parts(&row).map_err(|_| "pi_cut_parts_unreadable")?;
                    let kinds = pi::kinds(
                        pi::role(&row).ok_or("pi_cut_role_missing")?,
                        &parts,
                        entry.tag_rendered,
                    );
                    checkpoint = checkpoint
                        .checked_add(kinds.iter().flatten().count() as u64)
                        .ok_or("tag_count_overflow")?;
                }
            }
            let raw: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
            let head_cut = cortexkit_role_llm_runner::read::HeadCut::new(
                entry.mid.clone(),
                thalamus_runner_core::compaction::notice::message_digest(&pi::exposed(
                    &raw,
                    entry.tag_rendered,
                )),
                entry.written_at,
            );
            let mut next = session.clone();
            next.lineage_generation = next
                .lineage_generation
                .max(self.store.lineage_floor())
                .max(
                    prior
                        .as_ref()
                        .map_or(0, |pending| pending.session.lineage_generation),
                )
                .saturating_add(1);
            next.lineage = super::compaction::lineage_id(reference, next.lineage_generation);
            next.descends_from = Some(crate::compaction::contract::lineage::DescendsFrom::new(
                &session.lineage,
                through,
            ));
            let first_mid = entries
                .iter()
                .find(|entry| entry.ordinal == through + 1)
                .map(|entry| entry.mid.clone())
                .unwrap_or_default();
            let native = &session.host.as_ref().ok_or("host_missing")?.native_id.0;
            let key = cortexkit_role_llm_runner::tags::MarkerCheckpoint::new(checkpoint, native)
                .with_message_checkpoint(
                    cortexkit_role_llm_runner::tags::next_message_count(through)
                        .ok_or("message_count_overflow")?,
                    head_cut.clone(),
                );
            // The contract's anchor is exactly `MarkerCheckpoint`, under a member nothing
            // else writes; standalone Magic Context keeps its own record in
            // `details.cortexkit`. The cut's own identity, which open-time
            // reconciliation matches, sits beside it.
            let mut details = serde_json::Map::new();
            details.insert(
                cortexkit_role_llm_runner::tags::PI_MARKER_CHECKPOINT_MEMBER.into(),
                serde_json::to_value(&key).map_err(|_| "checkpoint_not_json")?,
            );
            details.insert(
                "thalamus_cut".into(),
                json!({"cut_id":cut_id,"lineage":next.lineage}),
            );
            let draft = json!({"type":"compaction","summary":text,
                "firstKeptEntryId":(!first_mid.is_empty()).then_some(&first_mid),
                "details":details});
            let source = self
                .compaction_source(reference, session)
                .map_err(unreadable!())?;
            let notice = compaction
                .prepare_cut_notice(
                    super::compaction::lineage_of(reference, session, source.as_ref()),
                    through,
                    &head_cut.digest,
                )
                .map_err(unreadable!())?;
            let cut = WindowCut {
                first_ordinal: through + 1,
                first_mid,
                mid: cut_id.clone(),
                summary_mid: cut_id.clone(),
                digest: store::transcript::digest(&draft),
                marker_written_at: None,
                fold_seed: self
                    .store
                    .snapshot(reference, |tx| {
                        tx.export_window_fold_seed(&session.lineage, through)
                    })
                    .map_err(unreadable!())?,
                head: Some(CutHead {
                    mid: entry.mid.clone(),
                    digest: head_cut.digest,
                    written_at: entry.written_at,
                    lineage: session.lineage.clone(),
                    through_ordinal: through,
                    checkpoint,
                }),
            };
            let mut edits = rendered.edits.clone();
            for edit in &mut edits {
                match edit {
                    crate::bridge::shim::Edit::Replace { from, to, .. }
                    | crate::bridge::shim::Edit::Drop { from, to } => {
                        *from = (*from).max(cut.first_ordinal);
                        *to = (*to).max(cut.first_ordinal);
                    }
                    _ => {}
                }
            }
            let pending = PreparedCut {
                parent: session.lineage.clone(),
                version,
                cut_id,
                session: next,
                cut,
                // Pi has one native control entry, not an OpenCode message pair.
                pair: [Value::Null, Value::Null],
                view: json!({"view_version":super::tool_result::version(&edits),"edits":edits}),
                ready: false,
                abandoned: false,
                render_seq: Some(render_seq),
                marker_at_cut: true,
                empty_notice: Some(notice),
                acked: Value::Null,
                pi: Some(PreparedPiCut {
                    draft,
                    activating: false,
                }),
            };
            self.store
                .write(reference, |tx| {
                    tx.copy_lineage(&session.lineage, &pending.session.lineage)?;
                    if let Some(prior) = &prior {
                        tx.discard_prepared_lineage(&prior.session.lineage)?;
                    }
                    tx.advance_window(&pending.session.lineage, &pending.cut)?;
                    tx.put_prepared_cut(&pending)
                })
                .map_err(unreadable!())?;
            pending
        };
        pending.render_seq = Some(
            self.store
                .snapshot(reference, |tx| tx.render_seq())
                .map_err(unreadable!())?,
        );
        let mut guard = Some(guard);
        pending.ready = self
            .ensure_setup_guarded(reference, &mut pending.session, &mut guard)
            .await
            .map_err(unreadable!())?
            .is_ok();
        let current = self.require_pi_cut(reference)?;
        if current.lineage != pending.parent {
            return Ok(());
        }
        self.catch_up_pi_cut(reference, &current, &mut pending)?;
        Ok(())
    }

    pub(super) fn catch_up_pi_cut(
        &self,
        reference: &str,
        current: &SessionRecord,
        pending: &mut PreparedCut,
    ) -> Result<(), &'static str> {
        if pending.pi.as_ref().is_some_and(|pi| pi.activating) {
            return Ok(());
        }
        self.store.write(reference, |tx| {
            if pending.render_seq != Some(tx.render_seq()?) { pending.ready = false; }
            if pending.ready {
                tx.copy_lineage_tail(&current.lineage, &pending.session.lineage)?;
                let count = tx.entry_catalog(&current.lineage)?.entry_count;
                let through = pending.cut.head.as_ref().ok_or(rusqlite::Error::InvalidQuery)?.through_ordinal;
                pending.cut.first_mid = tx.entry_at(&current.lineage, through + 1)?.map(|entry| entry.mid).unwrap_or_default();
                let pi = pending.pi.as_mut().ok_or(rusqlite::Error::InvalidQuery)?;
                pi.draft["firstKeptEntryId"] = json!((!pending.cut.first_mid.is_empty()).then_some(&pending.cut.first_mid));
                pending.cut.digest = store::transcript::digest(&pi.draft);
                pending.acked = if let Some(entry) = count.checked_sub(1).map(|ordinal| tx.entry_at(&current.lineage, ordinal)).transpose()?.flatten() {
                    let raw: Value = serde_json::from_str(&entry.raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                    json!({"mid":entry.mid,"ordinal":entry.ordinal,"last_part_id":null,"last_digest":store::transcript::digest(&raw)})
                } else { Value::Null };
                tx.set_window_cut(&pending.session.lineage, Some(&pending.cut))?;
            }
            tx.put_prepared_cut(pending)?;
            let (_, mut state) = tx.transport()?;
            state["cut_ready"] = json!(pending.ready);
            state["view_dirty"] = json!(!pending.ready);
            tx.put_transport(&state)
        }).map_err(unreadable!())?;
        self.store.window_changed(reference);
        Ok(())
    }
}
