//! Export the held source; Model Runner owns import and the sealed move list.

use super::{mapping::Source, *};
use crate::runner::{
    export::{self, ExportFile},
    RunRecord, SendRecord, SendState,
};
use rusqlite::{params, OptionalExtension};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::io::Read;

pub const HARNESS: &str = "broca";
const OP: &str = "harness_move.translate.broca";

#[derive(Serialize, Deserialize)]
pub(super) struct Record {
    pub(super) cut: String,
    folder: PathBuf,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
enum Phase {
    Preparing,
    Published(Value),
    Aborting,
}

impl Record {
    pub(super) fn published(&self) -> bool {
        matches!(self.phase, Phase::Published(_))
    }

    fn name(&self) -> String {
        format!("harness-move-{}", self.cut)
    }

    fn path(&self, suffix: &str) -> PathBuf {
        self.folder.join(format!("{}{suffix}", self.name()))
    }

    fn discard(&self) -> Result<(), Refusal> {
        for path in [self.path(".json"), self.path(".source-map.json")] {
            files::remove_file(&path).map_err(unavailable)?;
        }
        if crate::private_fs::directory_chain(&self.folder).map_err(unavailable)? {
            export::sync_folder(&self.folder);
        }
        Ok(())
    }
}

pub(super) fn at_source(tx: &Connection, reference: &str) -> rusqlite::Result<Option<Record>> {
    let Some(cut) = state::hold_at_source(tx, reference)? else {
        return Ok(None);
    };
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![cut, OP],
        state::decode,
    )
    .optional()
}

pub(super) fn served_by_destination() -> Refusal {
    Refusal::new(
        "harness_move_served_by_destination",
        "Model Runner serves the move list and installs the moved view",
        None,
    )
}

fn missing_message(mid: &str) -> Refusal {
    Refusal::new(
        "harness_move_missing_export_message",
        "the OpenCode 2 export is missing an indexed source message",
        Some(json!({"mid": mid})),
    )
}

/// A message id the runner minted for a send, never one a host stored.
fn runner_minted(mid: &str) -> bool {
    mid.starts_with("thalamus-send-")
}

pub(super) fn dropped_id(mid: &str) -> String {
    format!("msg_move_dropped_{:x}", Sha256::digest(mid.as_bytes()))
}

fn source_identity(session: &SessionRecord) -> Value {
    json!({"harness": session.harness, "session": session.session})
}

#[derive(Serialize)]
pub(super) struct MapRow<'a> {
    pub(super) id: Option<&'a str>,
    pub(super) source_mid: &'a str,
    pub(super) source_entry: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) merged_into: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) reply_method: Option<crate::runner::reply_method::ReplyMethod>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) turn_end_word: Option<crate::runner::turn_end_stamp::TurnEndStamp>,
}

impl MapRow<'_> {
    fn identity(
        source: &Source,
        reply_method: Option<crate::runner::reply_method::ReplyMethod>,
        turn_end_word: Option<crate::runner::turn_end_stamp::TurnEndStamp>,
    ) -> Result<MapRow<'_>, Refusal> {
        Ok(MapRow {
            id: Some(&source.mid),
            source_mid: &source.mid,
            source_entry: source.ordinal.ok_or_else(|| {
                unavailable("the OpenCode 2 export contains a runner-only index row")
            })?,
            merged_into: None,
            reply_method,
            turn_end_word,
        })
    }
}

struct Writer<'a>(&'a mut ExportFile);

impl Write for Writer<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.write_all(data)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Runner {
    pub(super) async fn translate_broca(&self, request: Translate) -> Result<Value, Refusal> {
        if request.session_name.is_some() {
            return Err(invalid_session_name(
                "Model Runner moves do not take session_name",
            ));
        }
        if request.through_mid.as_deref().is_none_or(str::is_empty) {
            return Err(invalid(
                "through_mid must name the newest source message after wrap-up",
            ));
        }
        let reference = &request.session_ref;
        let _source = self.send_gate(reference).await;
        let (hold, other, existing) = self.store.read(reference, |tx| {
            Ok((
                state::hold_at_source(tx.tx, reference)?,
                state::at_source(tx.tx, reference)?.is_some(),
                at_source(tx.tx, reference)?,
            ))
        })?;
        if other {
            return Err(moving());
        }
        let cut = hold.ok_or_else(|| {
            Refusal::new(
                "harness_move_not_frozen",
                "freeze the old chat before translating it",
                None,
            )
        })?;
        let mut record = if let Some(record) = existing {
            if !self.store.read(reference, |tx| {
                tx.tx.query_row(
                    "SELECT request=?3 FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                    params![cut, OP, state::encode(&request)?],
                    |row| row.get::<_, bool>(0),
                )
            })? {
                return Err(moving());
            }
            match &record.phase {
                Phase::Published(reply) => return Ok(reply.clone()),
                Phase::Aborting => {
                    return Err(unavailable(
                        "translation abort was interrupted; retry harness_move.abort",
                    ))
                }
                Phase::Preparing => record,
            }
        } else {
            if let Some(refusal) = self.store.snapshot(reference, |tx| {
                self.busy_translation(tx.tx, reference, Some(&cut), Waiting::Holds)
            })? {
                return Err(refusal);
            }
            let mut guard = Some(self.lock(reference).await);
            self.observe_locked_at_send(reference, &mut guard).await;
            self.observed(reference)?;
            let record = Record {
                cut,
                folder: export::import_folder().map_err(unavailable)?,
                phase: Phase::Preparing,
            };
            self.cut_for_broca(reference, &request, &record)?;
            record
        };

        let built = tokio::time::timeout(
            STAGING_BUDGET,
            self.stage_broca(reference, &request, &record),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable("translation exceeded the staging time budget")));
        let reply = match built {
            Ok(reply) => reply,
            Err(refusal) => {
                self.remove_broca_translation(reference, &record, true)?;
                return Err(refusal);
            }
        };
        record.phase = Phase::Published(reply.clone());
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE runner_move_reply SET reply=?3 WHERE cut_id=?1 AND op=?2",
                    params![record.cut, OP, state::encode(&record)?],
                )?;
                Ok(())
            })
            .map_err(unavailable)?;
        Ok(reply)
    }

    fn cut_for_broca(
        &self,
        reference: &str,
        request: &Translate,
        record: &Record,
    ) -> Result<(), Refusal> {
        let cuts = &self.store.cuts;
        let reservation = cuts
            .db
            .with_conn_fenced(|tx| {
                let head = match Head::read_source(&self.store.reading(tx, reference), None)? {
                    Ok(head) => head,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                if !matches!(head.session.harness.as_str(), OPENCODE2 | CLAUDE_CODE) {
                    return Ok(Err(unsupported(
                        "Model Runner moves require an OpenCode 2 or Claude Code source",
                    )));
                }
                if let Some(refusal) = head.through_refusal(request.through_mid.as_deref()) {
                    return Ok(Err(refusal));
                }
                if head.first > 1 && self.store.reading(tx, reference).border()?.is_some() {
                    return Ok(Err(super::border::required()));
                }
                if let Some(refusal) =
                    self.busy_translation(tx, reference, Some(&record.cut), Waiting::Holds)?
                {
                    return Ok(Err(refusal));
                }
                let Some(native) = &head.session.launch.native_id else {
                    return Ok(Err(unavailable(
                        "the source has no recorded native session",
                    )));
                };
                let reservation = match cuts.gate.reserve(&record.cut, &[reference]) {
                    Ok(reservation) => reservation,
                    Err(_) => {
                        return Ok(Err(Refusal::new(
                            "session_busy",
                            "the source is busy",
                            None,
                        )))
                    }
                };
                let refs = source_refs(reference, &head.session.harness)?;
                cuts::begin(
                    tx,
                    &record.cut,
                    &refs,
                    std::iter::once((reference, head.session.session.as_str(), native.0.as_str())),
                )?;
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES (?1,?2,?3,?4)",
                    params![
                        record.cut,
                        OP,
                        state::encode(request)?,
                        state::encode(record)?
                    ],
                )?;
                Ok(Ok(reservation))
            })
            .map_err(unavailable)??;
        reservation.committed();
        Ok(())
    }

    async fn stage_broca(
        &self,
        reference: &str,
        request: &Translate,
        record: &Record,
    ) -> Result<Value, Refusal> {
        let head = self
            .store
            .snapshot(reference, |tx| Head::read_source(tx, None))??;
        if let Some(refusal) = head.through_refusal(request.through_mid.as_deref()) {
            return Err(refusal);
        }
        let source_floor = self.tag_floor(reference, &head.session)?;
        export::ensure_folder(&record.folder).map_err(unavailable)?;
        let mut export_file =
            ExportFile::stage(&record.folder, &record.name()).map_err(unavailable)?;
        let mut map_file =
            ExportFile::stage(&record.folder, &record.name()).map_err(unavailable)?;
        let source = source_identity(&head.session);
        let reply_method_enabled = crate::runner::reply_method::enabled(&head.session.harness);
        let turn_end_stamps = self.serves_turn_end_stamps();
        let (session, tag_floor) = if head.session.harness == OPENCODE2 {
            let host = self.host_for(&head.session).map_err(unavailable)?;
            let native = if let Some(handle) = &head.session.host {
                self.require_idle(host, &head.session.key, &handle.id)
                    .await?;
                handle.id.clone()
            } else {
                let native = head
                    .session
                    .launch
                    .native_id
                    .as_ref()
                    .expect("the cut checked the native id");
                thalamus_harness::contract::SessionId(native.0.clone())
            };
            let staged = ExportFile::stage(&record.folder, &record.name()).map_err(unavailable)?;
            let (staged, _) = host
                .export(
                    &head.session.key,
                    &native,
                    head.session.content.as_ref(),
                    None,
                    staged,
                )
                .await
                .map_err(export::export_refusal)?;
            let mut raw = Vec::new();
            staged
                .reopen()
                .and_then(|mut file| file.read_to_end(&mut raw))
                .map_err(unavailable)?;
            let index = self.broca_source_index(reference, &head, &raw).await?;
            let mut methods = BTreeMap::new();
            if reply_method_enabled {
                self.store.snapshot(reference, |tx| {
                    crate::runner_snapshot::display::visit_reply_methods(
                        tx.tx,
                        reference,
                        |mid, method| {
                            methods.insert(mid.to_owned(), method);
                            Ok(())
                        },
                    )
                })?;
            }
            let mut words = BTreeMap::new();
            if turn_end_stamps {
                self.store.snapshot(reference, |tx| {
                    crate::runner_snapshot::display::visit_turn_end_words(
                        tx.tx,
                        reference,
                        |mid, word| {
                            words.insert(mid.to_owned(), word.clone());
                            Ok(())
                        },
                    )
                })?;
            }
            let session = native_projection(
                &raw,
                &index,
                source,
                self.settled_prompt(reference, &head)?,
                (&methods, &words),
                &mut BufWriter::new(Writer(&mut export_file)),
                &mut BufWriter::new(Writer(&mut map_file)),
            )?;
            // A successful projection kept every compaction entry in the source index.
            let mut numbers = None;
            if source_floor.is_some() {
                for page in index.chunks(SOURCE_PAGE) {
                    let mids: Vec<_> = page
                        .iter()
                        .filter(|row| row.ordinal.is_some())
                        .map(|row| row.mid.as_str())
                        .collect();
                    self.extend_broca_numbers(reference, &mids, &mut numbers)?;
                    tokio::task::yield_now().await;
                }
            }
            (
                session,
                numbers
                    .map(|(low, _)| low.saturating_sub(1))
                    .or(source_floor),
            )
        } else {
            let id = Uuid::parse_str(&record.cut).map_err(unavailable)?;
            let spool = spool::Spool::temporary(&record.folder).map_err(unavailable)?;
            let transcript = reverse::Transcript::new(
                BufWriter::new(Writer(&mut export_file)),
                reference,
                id,
                &head.session,
                &request.model,
                MoveList::new(source_floor.unwrap_or(0), spool),
                self.move_hosts.as_ref(),
            )
            .map_err(unavailable)?
            .for_broca();
            let translated = self
                .map_translation(
                    reference,
                    &head,
                    Destination::OpenCode(transcript),
                    None,
                    None,
                )
                .await?;
            if let Some(refusal) = head.tail_refusal(&translated) {
                return Err(refusal);
            }
            let list = translated.list;
            let mut numbers = None;
            if source_floor.is_some() {
                let mut after = 0;
                loop {
                    let page = list
                        .messages
                        .carried_source_page(after)
                        .map_err(unavailable)?;
                    let Some((last, _)) = page.last() else { break };
                    after = *last;
                    let mids: Vec<_> = page.iter().map(|(_, mid)| mid.as_str()).collect();
                    self.extend_broca_numbers(reference, &mids, &mut numbers)?;
                    tokio::task::yield_now().await;
                }
            }
            if reply_method_enabled {
                self.store.snapshot(reference, |tx| {
                    list.messages.collect_reply_methods(tx.tx, reference)
                })?;
            }
            if turn_end_stamps {
                self.store.snapshot(reference, |tx| {
                    list.messages.collect_turn_end_words(tx.tx, reference)
                })?;
            }
            list.messages
                .write_source_map(
                    BufWriter::new(Writer(&mut map_file)),
                    &source,
                    reply_method_enabled,
                    turn_end_stamps,
                )
                .map_err(unavailable)?;
            (
                Direction::ToOpenCode.native(id),
                source_floor.map(|_| list.checkpoint(numbers)),
            )
        };

        let (sha256, _) = export_file.finish().map_err(unavailable)?;
        let (map_sha256, _) = map_file.finish().map_err(unavailable)?;
        let path = record.path(".json");
        let map_path = record.path(".source-map.json");
        map_file.publish(&map_path).map_err(unavailable)?;
        export_file.publish(&path).map_err(unavailable)?;
        export::sync_folder(&record.folder);
        Ok(json!({
            "source": {"harness": OPENCODE2, "session": session, "path": path, "sha256": sha256},
            "source_map": {"path": map_path, "sha256": map_sha256},
            // Model Runner assigns the first imported part this number plus one.
            "tag_floor": tag_floor,
        }))
    }

    /// A failed model request can leave the prompt as the last stored message.
    /// Idleness alone does not prove that the runner delivered that particular
    /// prompt. Bind it to the ended turn and its original delivery receipt.
    fn settled_prompt<'a>(
        &self,
        reference: &str,
        head: &'a Head,
    ) -> Result<Option<&'a str>, Refusal> {
        let Some(mid) = head.newest.as_deref() else {
            return Ok(None);
        };
        let lineage = &head.session.lineage;
        self.store
            .snapshot(reference, |tx| {
                let Some(entry) = tx.entry_index_by_mid(lineage, mid)? else {
                    return Ok(None);
                };
                if entry.role != "user" || entry.origin != "host" {
                    return Ok(None);
                }
                let Some(id) = entry.run_id else {
                    return Ok(None);
                };
                let Some(run) = tx.run_summary::<RunRecord>(&id)? else {
                    return Ok(None);
                };
                if run.lineage != *lineage
                    || run.run_id != id
                    || !run.terminal()
                    || run.ended_at.is_none()
                    || run.start_message.as_deref() != Some(mid)
                {
                    return Ok(None);
                }
                let Some(send) = tx.send::<SendRecord>(&run.send_id)? else {
                    return Ok(None);
                };
                let landed = send.state == SendState::Accepted
                    && send.lineage == *lineage
                    && send.run_id == id
                    && send.send_id == run.send_id
                    && send.delivered.is_some_and(|receipt| {
                        receipt.r#as == "turn" && receipt.r#ref.as_deref() == Some(id.as_str())
                    });
                Ok(landed.then_some(mid))
            })
            .map_err(Into::into)
    }

    fn extend_broca_numbers(
        &self,
        reference: &str,
        mids: &[&str],
        numbers: &mut Numbers,
    ) -> Result<(), Refusal> {
        for stored in self.store.read(reference, |tx| tx.message_numbers(mids))? {
            if let Stored::Row(Some((low, high))) = stored {
                *numbers =
                    Some(numbers.map_or((low, high), |(min, max)| (min.min(low), max.max(high))));
            }
        }
        Ok(())
    }

    async fn broca_source_index(
        &self,
        reference: &str,
        head: &Head,
        export: &[u8],
    ) -> Result<Vec<Source>, Refusal> {
        let line = if head.session.host.is_none() {
            self.index_line_with(
                reference,
                &head.session,
                u64::MAX,
                Some(&|mids| exported_candidates(export, mids)),
            )
            .await
            .map_err(|why| unavailable(format!("the runner's line can't be read: {why}")))?
        } else {
            self.whole_line(reference, &head.session).await?
        };
        let mut next = head.first;
        let mut index = Vec::new();
        while next < head.end {
            let start = next;
            let page = self.store.snapshot(reference, |tx| {
                tx.entry_page_index(&head.session.lineage, next, SOURCE_PAGE, SOURCE_PAGE_BYTES)
            })?;
            for entry in page
                .entries
                .into_iter()
                .take_while(|entry| entry.ordinal < head.end)
            {
                if entry.ordinal != next {
                    return Err(unavailable(
                        "the source's message index changed while exporting",
                    ));
                }
                index.push(Source {
                    mid: entry.mid,
                    ordinal: line.mapped(entry.ordinal),
                });
                next += 1;
            }
            if next == start {
                return Err(unavailable(
                    "the source's message index changed while exporting",
                ));
            }
            tokio::task::yield_now().await;
        }
        Ok(index)
    }

    pub(super) fn remove_broca_translation(
        &self,
        reference: &str,
        record: &Record,
        keep_hold: bool,
    ) -> Result<(), Refusal> {
        let cut = &record.cut;
        let db = &self.store.cuts.db;
        let aborting = Record {
            cut: cut.clone(),
            folder: record.folder.clone(),
            phase: Phase::Aborting,
        };
        // A release retries erasure through the still-published record. An abort
        // must not answer translate with paths while it is removing their files.
        if !self
            .session(reference)?
            .is_some_and(|session| session.released.is_some())
        {
            db.with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE runner_move_reply SET reply=?3 WHERE cut_id=?1 AND op=?2",
                    params![cut, OP, state::encode(&aborting)?],
                )?;
                Ok(())
            })
            .map_err(unavailable)?;
        }
        record.discard()?;
        db.with_conn_fenced(|tx| {
            crate::agent_data::fences::remove(tx, cut)?;
            if keep_hold {
                tx.execute("DELETE FROM runner_move_freeze WHERE cut_id=?1", [cut])?;
                tx.execute(
                    "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                    params![cut, OP],
                )?;
            } else {
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [cut])?;
            }
            Ok(())
        })
        .map_err(unavailable)?;
        self.store.cuts.gate.thaw(cut, [reference]);
        if !keep_hold {
            self.store.cuts.gate.lift_hold(cut, reference);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct MessageId<'a> {
    #[serde(borrow)]
    id: Option<std::borrow::Cow<'a, str>>,
}

fn exported_candidates(
    raw: &[u8],
    mids: &[String],
) -> Result<HashMap<String, Value>, &'static str> {
    #[derive(Deserialize)]
    struct Export<'a> {
        #[serde(borrow)]
        messages: Vec<&'a RawValue>,
    }
    const UNREADABLE: &str = "the OpenCode 2 export is unreadable";
    let export: Export<'_> = serde_json::from_slice(raw).map_err(|_| UNREADABLE)?;
    let wanted: std::collections::HashSet<_> = mids.iter().map(String::as_str).collect();
    let mut rows = HashMap::new();
    for row in export.messages {
        let fields: MessageId<'_> = serde_json::from_str(row.get()).map_err(|_| UNREADABLE)?;
        if let Some(mid) = fields.id.as_deref().filter(|id| wanted.contains(id)) {
            let row = serde_json::from_str(row.get()).map_err(|_| UNREADABLE)?;
            rows.insert(mid.to_owned(), row);
        }
    }
    Ok(rows)
}

type SourceStamps<'a> = (
    &'a BTreeMap<String, crate::runner::reply_method::ReplyMethod>,
    &'a BTreeMap<String, crate::runner::turn_end_stamp::TurnEndStamp>,
);

fn native_projection(
    raw: &[u8],
    index: &[Source],
    source: Value,
    settled_prompt: Option<&str>,
    (methods, words): SourceStamps<'_>,
    export: &mut impl Write,
    map: &mut impl Write,
) -> Result<String, Refusal> {
    let mut document: BTreeMap<String, &RawValue> =
        serde_json::from_slice(raw).map_err(unavailable)?;
    let info: Value = serde_json::from_str(
        document
            .get("info")
            .ok_or_else(|| unavailable("the OpenCode 2 export has no info"))?
            .get(),
    )
    .map_err(unavailable)?;
    let session = info["id"]
        .as_str()
        .ok_or_else(|| unavailable("the OpenCode 2 export has no session id"))?;
    let messages: Vec<&RawValue> = serde_json::from_str(
        document
            .remove("messages")
            .ok_or_else(|| unavailable("the OpenCode 2 export has no messages"))?
            .get(),
    )
    .map_err(unavailable)?;
    let indexed: std::collections::HashSet<_> = index.iter().map(|row| row.mid.as_str()).collect();
    let mut kept = Vec::with_capacity(index.len());
    let mut kept_mids = Vec::with_capacity(index.len());
    let mut dropped = 0;
    for row in messages {
        let fields: MessageId<'_> = serde_json::from_str(row.get()).map_err(unavailable)?;
        if let Some(mid) = fields.id.as_deref().and_then(|id| indexed.get(id)) {
            kept_mids.push(*mid);
            kept.push(row);
        } else {
            dropped += 1;
        }
    }
    let matched: std::collections::HashSet<_> = kept_mids.iter().copied().collect();
    // An indexed row the export lacks is refused, except one the runner minted for a send
    // that rode a model request and was never stored by the host. Builds before the
    // tool-result ride indexed such a send under its own id; no host message carries it.
    // It is left out of the export and the source map alike.
    if let Some(first_missing) = index.iter().find(|row| {
        !matched.contains(row.mid.as_str()) && (row.ordinal.is_some() || !runner_minted(&row.mid))
    }) {
        return Err(missing_message(&first_missing.mid));
    }
    let expected = index
        .iter()
        .map(|row| row.mid.as_str())
        .filter(|mid| matched.contains(mid));
    if !expected.eq(kept_mids.iter().copied()) {
        return Err(Refusal::new(
            "harness_move_export_order_changed",
            "the OpenCode 2 export does not follow the source entry order",
            None,
        ));
    }
    if let Some(tail) = kept.last() {
        let tail: Value = serde_json::from_str(tail.get()).map_err(unavailable)?;
        let content = tail["content"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        if content
            .iter()
            .any(|part| matches!(part["type"].as_str(), Some("tool" | "tool_result")))
        {
            return Err(Refusal::new(
                "harness_move_newest_has_tools",
                "the newest entry has tool calls or tool results across the cut",
                None,
            ));
        }
        let prompt = tail["type"] == "user"
            && settled_prompt.is_some_and(|mid| tail["id"] == mid)
            && tail["text"]
                .as_str()
                .is_some_and(|text| !text.trim().is_empty());
        if kept.len() >= 2 && (prompt || (tail["type"] == "assistant" && has_text(content))) {
            let rows = index
                .iter()
                .filter(|row| matched.contains(row.mid.as_str()))
                .map(|row| {
                    MapRow::identity(
                        row,
                        methods.get(&row.mid).copied(),
                        words.get(&row.mid).cloned(),
                    )
                })
                .collect::<Result<_, _>>()?;
            write_native_projection(export, document, kept).map_err(unavailable)?;
            #[derive(Serialize)]
            struct SourceMap<'a> {
                source: Value,
                rows: Vec<MapRow<'a>>,
            }
            serde_json::to_writer(&mut *map, &SourceMap { source, rows }).map_err(unavailable)?;
            map.flush().map_err(unavailable)?;
            tracing::debug!(
                dropped,
                "excluded unindexed rows from the OpenCode 2 export"
            );
            return Ok(session.to_owned());
        }
    }
    Err(Refusal::new(
        "harness_move_newest_not_standalone",
        "the newest message must be a standalone answer or a delivered prompt from a finished turn after a nonempty cut",
        None,
    ))
}

pub(super) fn has_text(parts: &[Value]) -> bool {
    parts.iter().any(|part| {
        part["type"] == "text"
            && part["text"]
                .as_str()
                .is_some_and(|text| !text.trim().is_empty())
    })
}

fn write_native_projection(
    export: &mut impl Write,
    document: BTreeMap<String, &RawValue>,
    kept: Vec<&RawValue>,
) -> io::Result<()> {
    export.write_all(b"{\"messages\":")?;
    serde_json::to_writer(&mut *export, &kept)?;
    for (field, raw) in document {
        export.write_all(b",")?;
        serde_json::to_writer(&mut *export, &field)?;
        export.write_all(b":")?;
        export.write_all(raw.get().as_bytes())?;
    }
    export.write_all(b"}")?;
    export.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn app_harness_move_broca_filters_only_unindexed_rows_and_preserves_native_bytes() {
        let project = |raw: &str| {
            let index = [
                Source {
                    mid: "a".into(),
                    ordinal: Some(9),
                },
                Source {
                    mid: "b".into(),
                    ordinal: Some(10),
                },
            ];
            let mut export = Vec::new();
            let mut map = Vec::new();
            let session = native_projection(
                raw.as_bytes(),
                &index,
                json!({"harness":"opencode2","session":"s"}),
                None,
                (&BTreeMap::new(), &BTreeMap::new()),
                &mut export,
                &mut map,
            )?;
            Ok::<_, Refusal>((
                session,
                String::from_utf8(export).unwrap(),
                serde_json::from_slice::<Value>(&map).unwrap(),
            ))
        };
        let user = r#"{ "text": "look\u0020here", "id": "a", "type": "user" }"#;
        let assistant =
            r#"{"id":"b", "type":"assistant", "content":[{"type":"text", "text":"Answer"}]}"#;
        let raw = |messages: &str| format!(r#"{{"info":{{"id":"s"}},"messages":[{messages}]}}"#);
        let (session, export, map) = project(&raw(&format!(r#"{user},{{"type":"compaction","id":"unindexed"}},{assistant},{{"type":"idle","id":"trailing"}}"#))).unwrap();
        assert_eq!(session, "s");
        assert!(
            export.contains(user) && export.contains(assistant),
            "{export}"
        );
        assert!(
            !export.contains("unindexed") && !export.contains("trailing"),
            "{export}"
        );
        assert_eq!(
            map["rows"],
            json!([
                {"id":"a","source_entry":9,"source_mid":"a"},
                {"id":"b","source_entry":10,"source_mid":"b"}
            ])
        );
        let missing = project(&raw(assistant)).unwrap_err();
        assert_eq!(missing.code, "harness_move_missing_export_message");
        assert_eq!(missing.detail, Some(json!({"mid":"a"})));
        let order = project(&raw(&format!("{assistant},{user}"))).unwrap_err();
        assert_eq!(order.code, "harness_move_export_order_changed");
        let tool = r#"{"id":"b","type":"assistant","content":[{"type":"text","text":"Answer"},{"type":"tool"}]}"#;
        let refusal = project(&raw(&format!("{user},{tool}"))).unwrap_err();
        assert_eq!(refusal.code, "harness_move_newest_has_tools");
        let reasoning = r#"{"id":"b","type":"assistant","content":[{"type":"reasoning","text":"Not an answer"}]}"#;
        let refusal = project(&raw(&format!("{user},{reasoning}"))).unwrap_err();
        assert_eq!(refusal.code, "harness_move_newest_not_standalone");
    }

    #[test]
    fn app_harness_move_broca_leaves_out_an_unstored_runner_minted_row() {
        let index = [
            Source {
                mid: "a".into(),
                ordinal: Some(9),
            },
            Source {
                mid: "thalamus-send-0123456789abcdef01234567".into(),
                ordinal: None,
            },
            Source {
                mid: "b".into(),
                ordinal: Some(10),
            },
        ];
        let user = r#"{"id":"a","type":"user","text":"look here"}"#;
        let assistant =
            r#"{"id":"b","type":"assistant","content":[{"type":"text","text":"Answer"}]}"#;
        let raw = format!(r#"{{"info":{{"id":"s"}},"messages":[{user},{assistant}]}}"#);
        let mut export = Vec::new();
        let mut map = Vec::new();
        native_projection(
            raw.as_bytes(),
            &index,
            json!({"harness":"opencode2","session":"s"}),
            None,
            (&BTreeMap::new(), &BTreeMap::new()),
            &mut export,
            &mut map,
        )
        .unwrap();
        let map: Value = serde_json::from_slice(&map).unwrap();
        assert_eq!(
            map["rows"],
            json!([
                {"id":"a","source_entry":9,"source_mid":"a"},
                {"id":"b","source_entry":10,"source_mid":"b"}
            ]),
            "the projection preserves the compaction ordinals of host messages"
        );
        assert!(!String::from_utf8(export)
            .unwrap()
            .contains("thalamus-send-"));

        // A host message the export lacks is still refused, even beside a minted one.
        let index = [
            Source {
                mid: "thalamus-send-0123456789abcdef01234567".into(),
                ordinal: None,
            },
            Source {
                mid: "lost".into(),
                ordinal: Some(9),
            },
            Source {
                mid: "b".into(),
                ordinal: Some(10),
            },
        ];
        let raw = format!(r#"{{"info":{{"id":"s"}},"messages":[{user},{assistant}]}}"#);
        let refusal = native_projection(
            raw.as_bytes(),
            &index,
            json!({"harness":"opencode2","session":"s"}),
            None,
            (&BTreeMap::new(), &BTreeMap::new()),
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(refusal.code, "harness_move_missing_export_message");
        assert_eq!(refusal.detail, Some(json!({"mid":"lost"})));
    }
}
