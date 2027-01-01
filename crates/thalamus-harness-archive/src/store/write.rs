use std::collections::HashSet;

use broca_neutral::tag_through;
use broca_protocol::caller::RunFinishReason;
use broca_protocol::request::ModelHandle;
use broca_session_store::codec::hex;
use broca_session_store::head::SessionStart;
use broca_session_store::record::{CallFacts, ImportReceipt, Record, RunEnd, RunStart};
use broca_session_store::session::{
    is_broca_id_form, ImportMedia, MediaError, NoPartRef, Session, SessionError, MAX_BATCH_RECORDS,
};
use cortexkit_lease::LeaseHandle;
use sha2::{Digest, Sha256};

use super::{storage, unreadable, Files};
use crate::stored::encode;
use crate::{unsupported, ArchiveError, ClosedMessage, SealedPart, SealedThrough, HARNESSES};

/// A seal reads its open log whole; bound the number of rows in each seal step rather than
/// accumulating a long history in one open log.
pub const MAX_STEP_MESSAGES: usize = 20_000;
/// The compaction library's plan version by which the harness numbered the parts for its
/// compaction provider: the runner's own (`neutral::reply_text::PLAN_VERSION`).
pub(super) const NUMBERED_FOR_PLAN: u32 = 5;
pub(super) const RECEIPT_SHAPE: &str = "thalamus-harness-archive";

pub struct Writer {
    session: Session<Files>,
    _lease: Box<dyn LeaseHandle>,
    first: u64,
    /// The highest `§N§` number of any message before `first`.
    tag_before: u64,
    ids: Vec<String>,
    calls: HashSet<(String, String)>,
    pending: Option<Pending>,
    manifest: Option<Vec<String>>,
    last: Option<SealedThrough>,
    failed: bool,
}

struct Pending {
    first: u64,
    count: usize,
    digest: String,
}

impl Writer {
    pub(super) fn new(
        session: Session<Files>,
        lease: Box<dyn LeaseHandle>,
        start: SessionStart,
    ) -> Self {
        Self {
            session,
            _lease: lease,
            first: start.first_ordinal,
            tag_before: start.tag_before,
            ids: Vec::new(),
            calls: HashSet::new(),
            pending: None,
            manifest: None,
            last: None,
            failed: false,
        }
    }

    pub(super) async fn recover(
        session: Session<Files>,
        lease: Box<dyn LeaseHandle>,
        start: SessionStart,
    ) -> Result<Self, ArchiveError> {
        let mut writer = Self::new(session, lease, start);
        let mut next = start.first_ordinal;
        let mut last_input = None;
        let mut bad = false;
        writer
            .session
            .visit_records(|_, record| match record {
                Record::Input(input) => last_input = Some(input.message.clone()),
                Record::EntryFacts(facts) => {
                    if facts.ordinal != next || facts.native {
                        bad = true;
                    }
                    next = next.saturating_add(1);
                    writer.ids.push(facts.mid.clone());
                    let tag = last_input
                        .as_deref()
                        .and_then(|message| tag_through(message, facts).ok());
                    writer.last = Some(SealedThrough::new(
                        facts.ordinal,
                        &facts.mid,
                        tag.unwrap_or(facts.tag_base),
                    ));
                }
                Record::TurnFacts(facts) => {
                    for call in &facts.calls {
                        bad |= !writer.calls.insert(call_name(call));
                    }
                }
                _ => {}
            })
            .await
            .map_err(storage)?;
        if bad {
            return Err(unreadable(
                "the session does not contain a contiguous, imported archive",
            ));
        }
        let open = writer.session.open_log_records().await.map_err(storage)?;
        if open
            .iter()
            .any(|(_, record)| matches!(record, Record::RunStart(_)))
        {
            let receipt = writer
                .session
                .import_receipt()
                .await
                .map_err(storage)?
                .filter(|receipt| receipt.shape == RECEIPT_SHAPE)
                .ok_or_else(|| unreadable("pending archive step has no receipt"))?;
            let first = receipt
                .import_id
                .strip_prefix("archive-")
                .and_then(|first| first.parse::<u64>().ok())
                .ok_or_else(|| unreadable("pending archive step has an invalid first ordinal"))?;
            let count = usize::try_from(receipt.imported_messages)
                .ok()
                .filter(|count| (1..=MAX_STEP_MESSAGES).contains(count))
                .ok_or_else(|| unreadable("pending archive step has an invalid length"))?;
            if first < writer.first || !(first < next && next <= first.saturating_add(count as u64))
            {
                return Err(unreadable(
                    "pending archive step does not match the stored rows",
                ));
            }
            writer.pending = Some(Pending {
                first,
                count,
                digest: receipt.digest,
            });
        }
        Ok(writer)
    }

    /// The ordinal of the next message to append, including durable pages not yet sealed.
    pub fn next_ordinal(&self) -> u64 {
        self.first + self.ids.len() as u64
    }

    /// The first message of a step that was started and not sealed, and how many it has. A
    /// writer that is opened again finds one after a crash.
    pub fn pending_step(&self) -> Option<(u64, usize)> {
        self.pending.as_ref().map(|step| (step.first, step.count))
    }

    /// The last message that is written, sealed or not.
    pub fn last(&self) -> Option<&SealedThrough> {
        self.last.as_ref()
    }

    /// Declare the IDs of all messages in the next seal step, in ordinal order. On reopening
    /// an interrupted step supply its original manifest, including the pages already appended.
    /// The caller can keep message bodies in its source until each page is needed.
    pub fn begin_step(&mut self, ids: Vec<String>) -> Result<(), ArchiveError> {
        self.ready()?;
        let first = self
            .pending
            .as_ref()
            .map_or_else(|| self.next_ordinal(), |pending| pending.first);
        if self.manifest.is_some()
            || ids.is_empty()
            || ids.len() > MAX_STEP_MESSAGES
            || first.checked_add(ids.len() as u64).is_none()
        {
            return Err(unsupported(
                first,
                "empty, oversized or already started seal step",
            ));
        }
        let sealed = (first - self.first) as usize;
        let mut seen: HashSet<_> = self.ids[..sealed].iter().map(String::as_str).collect();
        for (at, id) in ids.iter().enumerate() {
            if id.is_empty() || is_broca_id_form(id) || !seen.insert(id) {
                return Err(unsupported(
                    first + at as u64,
                    "empty, reserved or duplicate message id",
                ));
            }
        }
        if let Some(pending) = &self.pending {
            if pending.count != ids.len()
                || pending.digest != manifest_digest(&ids)
                || !ids.starts_with(&self.ids[sealed..])
            {
                return Err(unsupported(
                    first,
                    "id manifest differs from the interrupted seal step",
                ));
            }
        }
        self.manifest = Some(ids);
        Ok(())
    }

    /// Append one durable page, ending at a whole tool turn. A failed conversion appends
    /// nothing. A storage error requires reopening before trying another write.
    ///
    /// Each page stores the ids of all messages written so far, so a chat of many small pages
    /// takes many times the space of one with a page for each step.
    pub async fn append_page(&mut self, messages: Vec<ClosedMessage>) -> Result<(), ArchiveError> {
        self.ready()?;
        let first = self.next_ordinal();
        let manifest = self
            .manifest
            .as_ref()
            .ok_or_else(|| unsupported(first, "begin a seal step before appending"))?;
        let step_first = self.pending.as_ref().map_or(first, |step| step.first);
        if messages.is_empty() {
            return Err(unsupported(first, "an archive page is empty"));
        }
        for (at, message) in messages.iter().enumerate() {
            let ordinal = first
                .checked_add(at as u64)
                .ok_or_else(|| unsupported(first, "message number overflow"))?;
            if message.entry.ordinal != ordinal
                || manifest.get((ordinal - step_first) as usize) != Some(&message.entry.mid)
            {
                return Err(unsupported(
                    ordinal,
                    "page ordinal or id disagrees with the manifest",
                ));
            }
        }
        let before = self.last.as_ref().map(|last| last.tag_checkpoint);
        let rows = encode(messages, before.unwrap_or(self.tag_before))?;
        if rows.len().saturating_mul(3).saturating_add(2) > MAX_BATCH_RECORDS {
            return Err(unsupported(
                first,
                "archive page does not fit one durable batch",
            ));
        }
        let mut new_calls = HashSet::new();
        for row in &rows {
            for call in row.turn.iter().flat_map(|turn| &turn.calls) {
                let key = call_name(call);
                if self.calls.contains(&key) || !new_calls.insert(key) {
                    return Err(unsupported(
                        row.facts.ordinal,
                        "call key repeats for this carrier",
                    ));
                }
            }
        }
        let end = rows.last().expect("the page has a message");
        let last = SealedThrough::new(
            end.facts.ordinal,
            &end.facts.mid,
            tag_through(&end.message, &end.facts)?,
        );
        let step = Pending {
            first: step_first,
            count: manifest.len(),
            digest: manifest_digest(manifest),
        };
        let receipt = ImportReceipt {
            import_id: format!("archive-{step_first}"),
            digest: step.digest.clone(),
            shape: RECEIPT_SHAPE.into(),
            moves: Vec::new(),
            imported_messages: manifest.len() as u64,
            dropped_system_messages: 0,
            sealed_move: None,
            move_id: None,
        };
        let new_ids: Vec<_> = rows.iter().map(|row| row.facts.mid.clone()).collect();
        // The map names what is written and nothing else, so a stop between two pages never
        // leaves one that names a missing message.
        let ids = self
            .ids
            .iter()
            .chain(&new_ids)
            .zip(self.first..)
            .map(|(id, ordinal)| (id.clone(), ordinal))
            .collect();
        let run = start(first);
        let run_id = run.run_id.clone();
        let mut records = vec![Record::RunStart(Box::new(run))];
        let mut media = ImportMedia::default();
        for row in rows {
            row.into_records(&run_id, &mut records, &mut media)?;
        }
        // The page's records go into one frame ending with a completed RunEnd. A reopened
        // writer's WriterOpened record therefore lands between complete pages.
        records.push(Record::RunEnd(RunEnd {
            run_id,
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }));
        self.failed = true;
        let prepared = self
            .session
            .prepare_import(&records, media, ids, &receipt, None)
            .await;
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                let error = refused(first, error);
                // The library checks a page whole before it writes any of it.
                self.failed = !matches!(error, ArchiveError::Unsupported { .. });
                return Err(error);
            }
        };
        self.session
            .append_import_batch(&prepared, &prepared.records)
            .await
            .map_err(storage)?;
        self.pending = Some(step);
        self.failed = false;
        self.ids.extend(new_ids);
        self.calls.extend(new_calls);
        self.last = Some(last);
        Ok(())
    }

    /// Seal every appended page of the step, then return the part with them. A partial manifest
    /// is refused rather than publishing an id map that names unwritten messages.
    pub async fn seal(&mut self, now_ms: u64) -> Result<SealedPart, ArchiveError> {
        self.ready()?;
        let first = self.next_ordinal();
        let step = self
            .pending
            .as_ref()
            .ok_or_else(|| unsupported(first, "there is no pending seal step"))?;
        if first != step.first + step.count as u64 {
            return Err(unsupported(
                first,
                "the id manifest still names unwritten messages",
            ));
        }
        self.failed = true;
        self.session
            .seal_import_end(now_ms)
            .await
            .map_err(storage)?;
        self.pending = None;
        self.manifest = None;
        self.failed = false;
        self.sealed().await
    }

    /// The part as its sealed files hold it now, up to the last message written.
    pub async fn sealed(&self) -> Result<SealedPart, ArchiveError> {
        self.ready()?;
        if self.pending.is_some() {
            return Err(unsupported(
                self.next_ordinal(),
                "a seal step is unfinished",
            ));
        }
        let part = match self.session.sealed_part().await {
            Ok(part) => part.ok_or_else(|| unreadable("no last message to seal"))?,
            Err(NoPartRef::Session(error)) => return Err(storage(error)),
            // Every page ends on a whole tool turn, and an archive has facts on each row.
            Err(other) => return Err(unreadable(format!("{other:?}"))),
        };
        Ok(crate::reader::named(HARNESSES, part))
    }

    fn ready(&self) -> Result<(), ArchiveError> {
        if self.failed {
            Err(unreadable("reopen the writer after a storage error"))
        } else {
            Ok(())
        }
    }
}

/// A call as the chat names it: the runner that made its key, and the key.
fn call_name(call: &CallFacts) -> (String, String) {
    let carrier = call.carrier.as_deref().unwrap_or(HARNESSES);
    (carrier.to_owned(), call.call_key.clone())
}

/// What the library says about a page that it doesn't take. A page that breaks a rule of an
/// archive will never be taken, and nothing of it was written.
fn refused(first: u64, error: SessionError) -> ArchiveError {
    match error {
        SessionError::Fold(why) if why.starts_with("the import can't be added") => {
            unsupported(first, why)
        }
        SessionError::Media(
            error @ (MediaError::NotMedia { .. } | MediaError::Mismatch { .. }),
        ) => unsupported(first, format!("{error:?}")),
        error => storage(error),
    }
}

fn manifest_digest(ids: &[String]) -> String {
    let mut digest = Sha256::new();
    for id in ids {
        digest.update((id.len() as u64).to_le_bytes());
        digest.update(id.as_bytes());
    }
    hex(&digest.finalize())
}

fn start(first: u64) -> RunStart {
    RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: format!("archive-{first}"),
        model: ModelHandle::new("import", "import"),
        setup: Vec::new(),
        renderer_version: 0,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: Some(NUMBERED_FOR_PLAN),
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: Some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        message_marks: None,
        model_follow: None,
        refuse_spend_limit: None,
    }
}
