//! On-demand host history, never a second transcript. Backward reads use one host
//! page plus at most one point read; interior-window reads use no host page. A
//! newer cursor with a known upper boundary replays at most one host page. Forward
//! (including newer cursors without that boundary) use at most 64 page reads,
//! bisecting time and then message ids, never walking from the session's newest row.
use super::read::{FRAME_HEADER, FRAME_LIMIT};
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPage},
    history::{HistoryEntry, HistoryForm, HistoryMode, HistoryPage, HistoryRequest},
    read::{MediaMode, ReadMessage, ReadMode},
};
use serde_json::value::RawValue;
use store::entries::PageFrom;

const PAGE_LIMIT: usize = 200;
const SEEK_PAGES: usize = 64;
const HISTORY_RETRIES: usize = 3;

fn history_changing() -> Refusal {
    // llm-runner's TRANSIENT is retryable: the runner could not answer now for a
    // reason that may clear by itself, including a briefly unavailable store.
    Refusal::transient("session history is changing; retry")
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    time: u64,
    id: String,
}
impl Position {
    fn of(value: &Value) -> Result<Self, Refusal> {
        Ok(Self {
            time: value["info"]["time"]["created"]
                .as_u64()
                .ok_or_else(|| Refusal::transient("host message has no creation time"))?,
            id: value["info"]["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Refusal::transient("host message has no id"))?
                .into(),
        })
    }
    fn host_cursor(&self) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).expect("position is JSON"))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Replay {
    before: Option<Position>,
    count: usize,
    end: Position,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryCursor {
    session: String,
    generation: u64,
    history_version: u64,
    anchor: Position,
    forward: bool,
    inclusive: bool,
    fingerprint: Option<String>,
    replay: Option<Replay>,
}
impl HistoryCursor {
    fn encode(&self) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).expect("cursor is JSON"))
    }
    fn decode(text: &str) -> Result<Self, Refusal> {
        URL_SAFE_NO_PAD
            .decode(text)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Self>(&bytes).ok())
            .filter(|c| {
                c.replay
                    .as_ref()
                    .is_none_or(|r| r.count > 0 && r.count <= PAGE_LIMIT)
            })
            .ok_or_else(|| Refusal::invalid("cursor"))
    }
}

fn fingerprint(row: &Value) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&json!({
                "role":row["info"]["role"], "parent":row["info"]["parentID"], "parts":row["parts"]
            }))
            .expect("host row is JSON")
        )
    )
}

pub(super) fn unknown_mid() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_MID,
        "no such message in the surviving history",
        None,
    )
}
pub(super) fn expired_cursor() -> Refusal {
    Refusal::new(
        errors::CURSOR_EXPIRED,
        "the history cursor no longer names surviving history",
        None,
    )
}
fn value(raw: &RawValue) -> Result<Value, Refusal> {
    serde_json::from_str(raw.get()).map_err(|_| Refusal::transient("host history is not JSON"))
}

fn history_message(row: &Value) -> bool {
    crate::compaction::opencode::counted(row)
        && (row["info"]["role"] != "assistant" || row["info"]["time"]["completed"].is_number())
}

impl Runner {
    async fn history_io<T>(
        &self,
        session: &SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, Refusal> {
        assert!(
            guard.is_some(),
            "history I/O must start with a guarded snapshot"
        );
        drop(guard.take());
        let result = work.await;
        *guard = Some(self.lock(&session.launch.session_ref).await);
        if self
            .session(&session.launch.session_ref)?
            .is_none_or(|current| current.history_version != session.history_version)
        {
            return Err(history_changing());
        }
        Ok(result)
    }

    async fn history_point(
        &self,
        session: &SessionRecord,
        mid: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Value, Refusal> {
        let host = session.host.as_ref().ok_or_else(unknown_mid)?;
        let row = self
            .history_io(
                session,
                guard,
                self.host_for(session)?
                    .history_message(&session.key, &host.id, mid),
            )
            .await?
            .map_err(|_| Refusal::transient("host history anchor unavailable"))?
            .ok_or_else(unknown_mid)?;
        value(&row)
    }

    async fn host_page(
        &self,
        session: &SessionRecord,
        before: Option<&Position>,
        limit: usize,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(Vec<Value>, bool), Refusal> {
        let host = session
            .host
            .as_ref()
            .ok_or_else(|| Refusal::transient("host unavailable"))?;
        let mut before = before.cloned();
        loop {
            let cursor = before.as_ref().map(Position::host_cursor);
            let (rows, more) = self
                .history_io(
                    session,
                    guard,
                    self.host_for(session)?.history_page(
                        &session.key,
                        &host.id,
                        cursor.as_deref(),
                        limit,
                    ),
                )
                .await?
                .map_err(|_| Refusal::transient("host history page unavailable"))?;
            let rows = rows
                .iter()
                .map(|r| value(r))
                .collect::<Result<Vec<_>, _>>()?;
            let positions = rows
                .iter()
                .map(Position::of)
                .collect::<Result<Vec<_>, _>>()?;
            if rows.len() > limit
                || positions.windows(2).any(|pair| pair[0] >= pair[1])
                || before
                    .as_ref()
                    .is_some_and(|bound| positions.last().is_some_and(|last| last >= bound))
            {
                return Err(Refusal::transient("host returned an invalid history page"));
            }
            let oldest = positions.first().cloned();
            let visible: Vec<_> = rows.into_iter().filter(history_message).collect();
            if !visible.is_empty() || !more {
                return Ok((visible, more));
            }
            // Logical marker pairs can fill a small native page before the tail.
            // Skip that control-only page, advancing by its raw oldest position;
            // never hand a caller an empty page that hides older transcript rows.
            before = Some(
                oldest.ok_or_else(|| Refusal::transient("host history cursor did not advance"))?,
            );
        }
    }

    /// Read the same retained window OpenCode gives its transform hook. Page
    /// backward only to the newest completed compaction and its retained tail.
    pub(super) async fn native_window(
        &self,
        session: &SessionRecord,
    ) -> Result<Vec<Value>, Refusal> {
        let mut reverse = Vec::new();
        let mut completed = std::collections::BTreeSet::new();
        let mut retain: Option<String> = None;
        let mut before: Option<Position> = None;
        'pages: loop {
            let host = session
                .host
                .as_ref()
                .ok_or_else(|| Refusal::transient("native host unavailable"))?;
            let cursor = before.as_ref().map(Position::host_cursor);
            let (raw, more) = self
                .host_for(session)?
                .history_page(&session.key, &host.id, cursor.as_deref(), 200)
                .await
                .map_err(|_| Refusal::transient("native window page unavailable"))?;
            let page = raw
                .iter()
                .map(|row| value(row))
                .collect::<Result<Vec<_>, _>>()?;
            if page.len() > 200
                || page
                    .windows(2)
                    .any(|rows| Position::of(&rows[0]).ok() >= Position::of(&rows[1]).ok())
            {
                return Err(Refusal::transient("native window page invalid"));
            }
            let oldest = page.first().map(Position::of).transpose()?;
            if before
                .as_ref()
                .zip(oldest.as_ref())
                .is_some_and(|(before, oldest)| oldest >= before)
            {
                return Err(Refusal::transient("native window page did not advance"));
            }
            for row in page.into_iter().rev() {
                let id = Position::of(&row)?.id;
                reverse.push(row.clone());
                if let Some(retain) = &retain {
                    if *retain == id {
                        break 'pages;
                    }
                    continue;
                }
                if row["info"]["role"] == "user" && completed.contains(&id) {
                    if let Some(part) = row["parts"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|part| part["type"] == "compaction")
                    {
                        let Some(tail) =
                            part["tail_start_id"].as_str().filter(|mid| !mid.is_empty())
                        else {
                            break 'pages;
                        };
                        // A deleted tail_start_id must not make this read scan history
                        // before the cut marker. Refuse the incomplete snapshot instead.
                        self.host_for(session)?
                            .history_message(&session.key, &host.id, tail)
                            .await
                            .map_err(|_| Refusal::transient("native tail unavailable"))?
                            .ok_or_else(|| Refusal::transient("native tail removed"))?;
                        retain = Some(tail.into());
                        if id == tail {
                            break 'pages;
                        }
                    }
                }
                if row["info"]["role"] == "assistant"
                    && row["info"]["summary"] == true
                    && row["info"]["finish"]
                        .as_str()
                        .is_some_and(|finish| !finish.is_empty())
                    && row["info"]["error"].is_null()
                {
                    if let Some(parent) = row["info"]["parentID"].as_str() {
                        completed.insert(parent.to_owned());
                    }
                }
            }
            if !more {
                break;
            }
            before =
                Some(oldest.ok_or_else(|| {
                    Refusal::transient("empty native window page has more history")
                })?);
        }
        reverse.reverse();
        if let Some(compaction) =
            reverse.iter().rposition(|row| {
                row["info"]["role"] == "user"
                    && row["parts"].as_array().into_iter().flatten().any(|part| {
                        part["type"] == "compaction" && !part["tail_start_id"].is_null()
                    })
            })
        {
            let marker = &reverse[compaction];
            let tail = marker["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|part| part["type"] == "compaction" && !part["tail_start_id"].is_null())
                .and_then(|part| part["tail_start_id"].as_str());
            let summary = reverse
                .iter()
                .enumerate()
                .find(|(at, row)| {
                    *at > compaction
                        && row["info"]["role"] == "assistant"
                        && row["info"]["summary"] == true
                        && row["info"]["parentID"] == marker["info"]["id"]
                })
                .map(|(at, _)| at);
            let tail = tail.and_then(|mid| reverse.iter().position(|row| row["info"]["id"] == mid));
            if let (Some(tail), Some(summary)) = (tail, summary) {
                if tail < compaction {
                    return Ok(reverse[compaction..=summary]
                        .iter()
                        .chain(&reverse[tail..compaction])
                        .chain(&reverse[summary + 1..])
                        .cloned()
                        .collect());
                }
            }
        }
        Ok(reverse)
    }

    fn history_window_entry(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinal: u64,
        request: &HistoryRequest,
    ) -> Result<HistoryEntry, Refusal> {
        // Use the read serializer so cleaned message bytes, tags and run envelopes
        // cannot drift between the compaction reader and the history reader.
        let page = self.page(
            reference,
            session,
            ReadMode::Range {
                from_ordinal: ordinal,
            },
            1,
            MAX_BYTES_MAXIMUM as usize,
            request.media.unwrap_or_default(),
            // History entries carry no stamp or display facts; a display row takes its
            // run's stamp in `encode`.
            super::read::ReadOptions::default(),
        )?;
        let page: Value = serde_json::from_str(&page)
            .map_err(|_| Refusal::transient("window page unavailable"))?;
        let entry: ReadMessage = serde_json::from_value(page["messages"][0].clone())
            .map_err(|_| Refusal::transient("window entry unavailable"))?;
        HistoryEntry::from_read(entry)
            .ok_or_else(|| Refusal::transient("window entry has no creation time"))
    }

    fn history_entry(
        &self,
        reference: &str,
        session: &SessionRecord,
        first: u64,
        row: Value,
        request: &HistoryRequest,
    ) -> Result<Option<HistoryEntry>, Refusal> {
        let position = Position::of(&row)?;
        // Native marker pairs are host control records, not transcript entries. The
        // shim excludes them too; exposing them would insert unnumbered rows between
        // numbered entries every time the window is cut.
        if !history_message(&row) {
            return Ok(None);
        }
        let assigned = self
            .store
            .snapshot(reference, |tx| tx.message_assignment(&position.id))?;
        if let Some(assigned) = &assigned {
            if assigned.ordinal >= first
                && self
                    .store
                    .snapshot(reference, |tx| {
                        tx.entry_ordinal(&session.lineage, &position.id)
                    })?
                    .is_some()
            {
                return self
                    .history_window_entry(reference, session, assigned.ordinal, request)
                    .map(Some);
            }
        }
        // Every entry on the active path is numbered (llm-runner 0.8). A host row this
        // runner hasn't indexed yet is newer than its last batch, and isn't served.
        let Some(assigned) = assigned else {
            return Ok(None);
        };
        let mut entry = HistoryEntry::new(assigned.ordinal, position.id, position.time, row);
        if request.media == Some(MediaMode::Descriptors) {
            let (described, _, _) = media::describe(&entry.message, false)
                .map_err(|_| Refusal::transient("host media descriptors unavailable"))?;
            entry.digest = Some(described.digest.clone());
            entry.part_digests = Some(super::media::media_digests(&described.part_digests));
            entry.message = Value::Null;
            let envelope = serde_json::to_vec(&entry).expect("entry is JSON").len() - 4;
            entry.message = described.serve(envelope).map_err(|_| {
                Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "host message structure exceeds the descriptor budget",
                    None,
                )
            })?;
        }
        Ok(Some(entry))
    }

    pub(super) async fn history(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<String, Refusal> {
        let request: HistoryRequest = decode_strict(
            params,
            &[
                "cursor",
                "from_mid",
                "before_mid",
                "from_ordinal",
                "before_ordinal",
                "limit",
                "max_bytes",
                "media",
                "include_originals",
                "view",
                "form",
                "limits",
            ],
        )?;
        request.mode().map_err(Refusal::invalid)?;
        let reference = binding.session_ref()?;
        let mut guard = Some(self.lock(&reference).await);
        for attempt in 0..=HISTORY_RETRIES {
            let version = self.session(&reference)?.map(|s| s.history_version);
            let result = self.history_attempt(binding, &request, &mut guard).await;
            if self.session(&reference)?.map(|s| s.history_version) == version {
                return result;
            }
            // Only a rewrite invalidates native history. Appends, notices and cuts
            // can progress while a page is read without restarting the request.
            if attempt < HISTORY_RETRIES {
                self.history_read_retries
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        self.history_changing_refusals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(history_changing())
    }

    async fn history_attempt(
        &self,
        binding: &Binding,
        request: &HistoryRequest,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<String, Refusal> {
        let mode = request.mode().map_err(Refusal::invalid)?;
        let reference = binding.session_ref()?;
        // The role gate already admitted this caller for `session.history` (the owner,
        // Thalamus's app reader, or the session's compaction provider), as it does for
        // `session.read`.
        let Some(session) = self.session(&reference)? else {
            let (version, incarnation) = self.unwritten_identity(&reference);
            return Ok(
                serde_json::to_string(&HistoryPage::new(version, incarnation, Vec::new()))
                    .expect("page is JSON"),
            );
        };
        let session = self
            .awaken_for_read(&reference, guard)
            .await?
            .unwrap_or(session);
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(&reference, &session))
        {
            return Err(Refusal::expired(at));
        }
        // A harness that pages its own history (Pi) serves the part before the window
        // under its own cursors; the paging below is OpenCode 1's.
        if store::entry_codec::for_session(&session)
            .is_ok_and(|codec| codec.profile() == crate::compaction::PI_SERIALIZER_PROFILE)
        {
            return self.native_history(&reference, &session, request).await;
        }
        let limit = request.limit.unwrap_or(50).clamp(1, PAGE_LIMIT as u64) as usize;
        let cap = request
            .max_bytes
            .unwrap_or(MAX_BYTES_DEFAULT)
            .min(MAX_BYTES_MAXIMUM) as usize;
        let mut replay = None;
        let (anchor, forward, inclusive, newest) = match mode {
            HistoryMode::Newest => (None, false, false, true),
            HistoryMode::Cursor(text) => {
                let cursor = HistoryCursor::decode(text)?;
                if cursor.session != reference {
                    return Err(expired_cursor());
                }
                // A cut changes generation but not history_version. A suffix revert
                // may leave this anchor intact, so validate it instead of expiring
                // every cursor merely because the lineage changed.
                if cursor.history_version != session.history_version {
                    let row = self
                        .history_point(&session, &cursor.anchor.id, guard)
                        .await
                        .map_err(|e| {
                            if e.code == errors::UNKNOWN_MID {
                                expired_cursor()
                            } else {
                                e
                            }
                        })?;
                    if Position::of(&row)? != cursor.anchor
                        || cursor
                            .fingerprint
                            .as_ref()
                            .is_some_and(|f| *f != fingerprint(&row))
                    {
                        return Err(expired_cursor());
                    }
                }
                replay = cursor.replay;
                (Some(cursor.anchor), cursor.forward, cursor.inclusive, false)
            }
            HistoryMode::FromMid(mid) | HistoryMode::BeforeMid(mid) => {
                let row = self.history_point(&session, mid, guard).await?;
                (
                    Some(Position::of(&row)?),
                    matches!(mode, HistoryMode::FromMid(_)),
                    true,
                    false,
                )
            }
            HistoryMode::FromOrdinal(n) | HistoryMode::BeforeOrdinal(n) => {
                if n > i64::MAX as u64 {
                    return Err(Refusal::new(
                        errors::UNKNOWN_ORDINAL,
                        "no such surviving ordinal",
                        None,
                    ));
                }
                let mid = self
                    .store
                    .snapshot(&reference, |tx| tx.indexed_mid(n))?
                    .ok_or_else(|| {
                        Refusal::new(errors::UNKNOWN_ORDINAL, "no such surviving ordinal", None)
                    })?;
                let row = self
                    .history_point(&session, &mid, guard)
                    .await
                    .map_err(|e| {
                        if e.code == errors::UNKNOWN_MID {
                            Refusal::new(errors::UNKNOWN_ORDINAL, "no such surviving ordinal", None)
                        } else {
                            e
                        }
                    })?;
                (
                    Some(Position::of(&row)?),
                    matches!(mode, HistoryMode::FromOrdinal(_)),
                    true,
                    false,
                )
            }
        };
        // A cut can retire the lineage while native I/O is in flight without
        // changing history. Use its current window for projection, not another fetch.
        let session = self
            .readable_snapshot(&reference)?
            .ok_or_else(unknown_mid)?;
        let first = self
            .store
            .snapshot(&reference, |tx| tx.window_first(&session.lineage))?;
        let (rows, more, _upper, fetch_count) = if forward {
            let anchor = anchor.as_ref().expect("forward anchor");
            if let Some(replay) = &replay {
                self.history_backward(
                    &session,
                    first,
                    replay.before.as_ref(),
                    replay.count,
                    replay.before.is_none(),
                    guard,
                )
                .await?
            } else if let Some(ordinal) = self.store.snapshot(&reference, |tx| {
                tx.entry_ordinal(&session.lineage, &anchor.id)
            })? {
                let start = ordinal + u64::from(!inclusive);
                let page = self.store.snapshot(&reference, |tx| {
                    tx.entry_page(
                        &session.lineage,
                        PageFrom::Range(start),
                        limit,
                        store::entries::MAX_ENTRY_BYTES,
                    )
                })?;
                let rows = page
                    .entries
                    .iter()
                    .map(|e| {
                        serde_json::from_str(&e.raw)
                            .map_err(|_| Refusal::transient("window body unavailable"))
                    })
                    .collect::<Result<Vec<Value>, _>>()?;
                let mut more = start > first;
                if !more {
                    more = !self
                        .host_page(&session, Some(anchor), 1, guard)
                        .await?
                        .0
                        .is_empty();
                }
                let upper = rows.last().map(Position::of).transpose()?.map(|mut p| {
                    p.id.push('\0');
                    p
                });
                (rows, more, upper, limit)
            } else {
                let (rows, more, upper) = self
                    .seek_forward(&session, anchor, limit, inclusive, guard)
                    .await?;
                (rows, more, Some(upper), limit.max(2))
            }
        } else {
            self.history_backward(&session, first, anchor.as_ref(), limit, newest, guard)
                .await?
        };
        let session = self
            .readable_snapshot(&reference)?
            .ok_or_else(unknown_mid)?;
        let first = self
            .store
            .snapshot(&reference, |tx| tx.window_first(&session.lineage))?;
        let raw_positions = rows
            .iter()
            .map(Position::of)
            .collect::<Result<Vec<_>, _>>()?;
        let fingerprints: std::collections::BTreeMap<_, _> = rows
            .iter()
            .map(|r| Ok((Position::of(r)?.id, fingerprint(r))))
            .collect::<Result<_, Refusal>>()?;
        let mut entries = Vec::new();
        for row in rows {
            let key = Position::of(&row)?;
            if forward
                && anchor
                    .as_ref()
                    .is_some_and(|a| if inclusive { key < *a } else { key <= *a })
            {
                continue;
            }
            if let Some(entry) = self.history_entry(&reference, &session, first, row, request)? {
                entries.push(entry);
            }
        }
        if forward {
            entries.truncate(limit);
        }
        let cursor = |anchor: Position, forward, inclusive, replay| {
            HistoryCursor {
                session: reference.clone(),
                generation: session.lineage_generation,
                history_version: session.history_version,
                fingerprint: fingerprints.get(&anchor.id).cloned(),
                anchor,
                forward,
                inclusive,
                replay,
            }
            .encode()
        };
        // Measure the requested representation, not the potentially huge raw tool
        // output behind a display row. No caller limits means no private truncation.
        let senders = if request.form() == HistoryForm::Display {
            self.store.snapshot(&reference, |tx| {
                entries
                    .iter()
                    .filter(|entry| entry.message["info"]["role"] == "user")
                    .map(|entry| Ok((entry.mid.clone(), tx.message_send_facts(&entry.mid)?)))
                    .collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()
            })?
        } else {
            std::collections::BTreeMap::new()
        };
        // The stamp of each run that wrote an assistant entry on the page, for its
        // display row: only the replies a stamped run's model wrote carry one.
        let stamps = if request.form() == HistoryForm::Display {
            self.store.snapshot(&reference, |tx| {
                let mut stamps = std::collections::BTreeMap::new();
                for entry in entries
                    .iter()
                    .filter(|entry| entry.message["info"]["role"] == "assistant")
                {
                    let Some(run) = &entry.run else { continue };
                    if !stamps.contains_key(&run.run_id) {
                        let stamp = tx
                            .run_summary::<super::read::RunMeta>(&run.run_id)?
                            .and_then(|run| run.rich_ui);
                        stamps.insert(run.run_id.clone(), stamp);
                    }
                }
                Ok(stamps)
            })?
        } else {
            std::collections::BTreeMap::new()
        };
        let encode = |page: &HistoryPage| -> Result<String, Refusal> {
            if request.form() == HistoryForm::Display {
                let display = DisplayPage::from_history(page, |entry| {
                    let mut row = display::opencode_aisdk(&entry.message, request.limits.as_ref())
                        .map_err(|_| Refusal::transient("host display projection unavailable"))?;
                    let (sender, client_message_id) =
                        senders.get(&entry.mid).cloned().unwrap_or_default();
                    row.sender = sender;
                    row.client_message_id = client_message_id;
                    if entry.message["info"]["role"] == "assistant" {
                        row.rich_ui = entry
                            .run
                            .as_ref()
                            .and_then(|run| stamps.get(&run.run_id).cloned().flatten());
                    }
                    self.store.snapshot(&reference, |tx| {
                        super::call_identity::display(tx, &entry.message, &mut row)?;
                        super::output_refs::display(tx, &entry.mid, &mut row)
                    })?;
                    Ok::<_, Refusal>(row)
                })
                .map_err(|_| Refusal::transient("host display projection unavailable"))?;
                serde_json::to_string(&display)
                    .map_err(|_| Refusal::transient("display page unavailable"))
            } else {
                serde_json::to_string(page)
                    .map_err(|_| Refusal::transient("history page unavailable"))
            }
        };
        let newest_stored = self
            .store
            .snapshot(&reference, |tx| tx.newest_entry(&session.lineage))?;
        let mut dropped_older = false;
        loop {
            let mut page = HistoryPage::new(
                session.history_version,
                session.incarnation(),
                entries.clone(),
            );
            if let Some(oldest) = entries.first() {
                let oldest_key = Position {
                    time: oldest.written_at,
                    id: oldest.mid.clone(),
                };
                let has_older =
                    more || dropped_older || raw_positions.first().is_some_and(|p| p < &oldest_key);
                if has_older {
                    let back_to = entries.last().map(|last| {
                        let end = Position {
                            time: last.written_at,
                            id: last.mid.clone(),
                        };
                        let mut before = end.clone();
                        before.id.push('\0');
                        Replay {
                            before: Some(before),
                            count: fetch_count,
                            end,
                        }
                    });
                    page.older = Some(cursor(oldest_key, false, false, back_to));
                }
            }
            if let Some(last) = entries.last() {
                let last_key = Position {
                    time: last.written_at,
                    id: last.mid.clone(),
                };
                let has_newer = raw_positions.last().is_some_and(|p| p > &last_key)
                    || newest_stored.as_ref().is_some_and(|n| {
                        n.mid != last.mid
                            && (n.written_at, n.mid.as_str()) > (last.written_at, last.mid.as_str())
                    });
                if has_newer {
                    let known = if !forward {
                        replay.clone()
                    } else {
                        replay.clone().filter(|r| last_key < r.end)
                    };
                    page.newer = Some(cursor(last_key, true, false, known));
                }
            }
            if entries.is_empty() {
                if more {
                    page.older = raw_positions
                        .first()
                        .cloned()
                        .or_else(|| anchor.clone())
                        .map(|a| cursor(a, false, false, None));
                }
                if !forward {
                    if let Some(a) = &anchor {
                        page.newer = Some(cursor(a.clone(), true, true, None));
                    }
                } else if let Some(a) = raw_positions.last().or(anchor.as_ref()) {
                    if newest_stored
                        .as_ref()
                        .is_some_and(|n| (n.written_at, n.mid.as_str()) > (a.time, a.id.as_str()))
                    {
                        page.newer = Some(cursor(a.clone(), true, false, None));
                    }
                }
            }
            let encoded = encode(&page)?;
            let framed = crate::wire::runner_reply_body(&encoded)
                .map_err(|_| Refusal::transient("history reply unavailable"))?
                .len() as u64
                + FRAME_HEADER;
            if encoded.len() <= cap && framed <= FRAME_LIMIT {
                return Ok(encoded);
            }
            if entries.len() <= 1 {
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "history entry exceeds the reply byte limit",
                    None,
                ));
            }
            if forward {
                entries.pop();
            } else {
                entries.remove(0);
                dropped_older = true;
            }
        }
    }

    async fn history_backward(
        &self,
        session: &SessionRecord,
        first: u64,
        before: Option<&Position>,
        limit: usize,
        newest: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(Vec<Value>, bool, Option<Position>, usize), Refusal> {
        let reference = &session.launch.session_ref;
        let stored_anchor = match before {
            Some(p) => {
                let exact = self
                    .store
                    .snapshot(reference, |tx| tx.entry_ordinal(&session.lineage, &p.id))?;
                match (exact, p.id.strip_suffix('\0')) {
                    (Some(n), _) => Some(n),
                    (None, Some(mid)) => self
                        .store
                        .snapshot(reference, |tx| tx.entry_ordinal(&session.lineage, mid))?
                        .map(|n| n + 1),
                    _ => None,
                }
            }
            None => None,
        };
        if before.is_some() && stored_anchor.is_none() {
            let (rows, more) = self.host_page(session, before, limit, guard).await?;
            return Ok((rows, more, before.cloned(), limit));
        }
        let catalog = self
            .store
            .snapshot(reference, |tx| tx.entry_catalog(&session.lineage))?;
        let end = stored_anchor.unwrap_or(catalog.entry_count);
        let start = end.saturating_sub(limit as u64).max(first);
        let window = self.store.snapshot(reference, |tx| {
            tx.entry_page(
                &session.lineage,
                PageFrom::Range(start),
                (end - start) as usize,
                store::entries::MAX_ENTRY_BYTES,
            )
        })?;
        let mut rows = window
            .entries
            .iter()
            .map(|entry| {
                serde_json::from_str::<Value>(&entry.raw)
                    .map_err(|_| Refusal::transient("window body unavailable"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut more = start > first;
        if !more {
            let boundary = rows
                .first()
                .map(Position::of)
                .transpose()?
                .or_else(|| before.cloned());
            if let Some(boundary) = boundary {
                let remaining = if newest {
                    1
                } else {
                    limit.saturating_sub(rows.len()).max(1)
                };
                let (mut older, host_more) = self
                    .host_page(session, Some(&boundary), remaining, guard)
                    .await?;
                if newest || rows.len() == limit {
                    more = !older.is_empty() || host_more;
                } else {
                    more = host_more;
                    older.append(&mut rows);
                    rows = older;
                }
            }
        }
        Ok((rows, more, before.cloned(), limit))
    }

    async fn seek_forward(
        &self,
        session: &SessionRecord,
        anchor: &Position,
        limit: usize,
        inclusive: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(Vec<Value>, bool, Position), Refusal> {
        // OpenCode accepts constructed cursors: ids need only start with `msg`.
        // Search the time interval first. When a millisecond contains an entire
        // page, bisect its id interval using the same tie-breaker as the host.
        let count = limit.saturating_add(1).clamp(2, PAGE_LIMIT);
        let mut span = 1u64;
        let mut low = anchor.time;
        let mut high = None;
        let mut bound = Position {
            time: anchor.time.saturating_add(span),
            id: "msg".into(),
        };
        let mut best = None;
        let mut id_high: Option<String> = None;
        let mut id_low = anchor.id.clone();
        for _ in 0..SEEK_PAGES {
            let (rows, more) = self.host_page(session, Some(&bound), count, guard).await?;
            let oldest = rows.first().map(Position::of).transpose()?;
            let after = rows
                .iter()
                .filter(|row| {
                    Position::of(row)
                        .is_ok_and(|p| if inclusive { p >= *anchor } else { p > *anchor })
                })
                .count();
            if oldest.as_ref().is_some_and(|p| p > anchor) {
                if bound.time <= anchor.time + 1 {
                    let upper = oldest.as_ref().expect("oldest");
                    id_high = Some(upper.id.clone());
                    bound = Position {
                        time: anchor.time,
                        id: midpoint(&id_low, id_high.as_deref().expect("upper id")).ok_or_else(
                            || Refusal::transient("history seek id interval exhausted"),
                        )?,
                    };
                } else {
                    high = Some(bound.time);
                    bound.time = low + (bound.time - low) / 2;
                }
                continue;
            }
            if after >= limit {
                return Ok((rows, more, bound));
            }
            if after > 0 {
                best = Some((rows, more, bound.clone()));
            }
            if let Some(high) = &id_high {
                if let Some(best) = best {
                    return Ok(best);
                }
                id_low = bound.id.clone();
                bound.id = midpoint(&id_low, high).ok_or_else(|| {
                    Refusal::transient("history seek could not bracket a successor")
                })?;
                continue;
            }
            if let Some(high) = high {
                low = bound.time;
                if high - low <= 1 {
                    if let Some(best) = best {
                        return Ok(best);
                    }
                    return Err(Refusal::transient("history seek interval exhausted"));
                }
                bound.time = low + (high - low) / 2;
            } else {
                // A bound above the newest retained message is the end of the
                // surviving transcript; no full-history read is needed to find it.
                let reference = &session.launch.session_ref;
                let current = self.readable_snapshot(reference)?.ok_or_else(unknown_mid)?;
                let newest = self
                    .store
                    .snapshot(reference, |tx| tx.newest_entry(&current.lineage))?;
                if newest.as_ref().is_none_or(|n| bound.time > n.written_at) {
                    if let Some(best) = best {
                        return Ok(best);
                    }
                    return Ok((Vec::new(), more, bound));
                }
                span = span.saturating_mul(2);
                bound.time = anchor.time.saturating_add(span).min(9_007_199_254_740_991);
            }
        }
        Err(Refusal::transient(
            "history seek exceeded its page-read limit",
        ))
    }
}

fn midpoint(low: &str, high: &str) -> Option<String> {
    if low >= high {
        return None;
    }
    let mut prefix = String::new();
    let mut a = low.chars();
    let mut b = high.chars();
    loop {
        match (a.next(), b.next()) {
            (Some(x), Some(y)) if x == y => prefix.push(x),
            (Some(x), Some(y)) => {
                let mid = (x as u32 + y as u32) / 2;
                if mid > x as u32 {
                    prefix.push(char::from_u32(mid).unwrap_or('\u{e000}'));
                } else {
                    prefix.push(x);
                    prefix.extend(a);
                    prefix.push('\u{8000}');
                }
                return (prefix.as_str() > low && prefix.as_str() < high).then_some(prefix);
            }
            (None, Some(_)) => {
                prefix.push('\0');
                return (prefix.as_str() < high).then_some(prefix);
            }
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, owner, Fixture};
    use super::*;
    use host::{Host, HostState, Launch, Launched};
    use std::sync::atomic::{AtomicU64, Ordering};
    use store::{
        transcript::NewEntry,
        window::{WindowCut, WindowInput},
    };
    use thalamus_harness::{
        contract::*,
        ledger::{DeliveryRequest, Receipt},
        read_surface::{ReadError, Usage},
    };

    #[tokio::test]
    async fn display_sender_is_joined_per_send_without_changing_raw_reads() {
        let f = fixture();
        let first = f
            .call(
                &owner(),
                "session.send",
                json!({"prompt":"owner input","send_id":"first"}),
            )
            .await
            .unwrap();
        let mut sender = super::super::tests::binding_as("aft");
        sender.stamp = owner().stamp;
        let reference = owner().session_ref().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.senders =
                    serde_json::from_value(json!([{"module":"aft","idle_start":false}])).unwrap();
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
        f.call(
            &sender,
            "session.send",
            json!({"prompt":"sender input","send_id":"steer","delivery":["steer"]}),
        )
        .await
        .unwrap();
        f.confirm_step().await;
        let steer = f
            .call(&sender, "send.status", json!({"send_id":"steer"}))
            .await
            .unwrap();
        assert_eq!(steer["run_id"], first["run_id"]);
        f.host.answer(&f.host.only(), "answer", None);
        let display = f
            .call(
                &owner(),
                "session.history",
                json!({"form":"display","limit":20}),
            )
            .await
            .unwrap();
        let rows = display["messages"].as_array().unwrap();
        let input = |text: &str| {
            rows.iter()
                .find(|entry| entry["row"]["text"] == text)
                .unwrap()["row"]
                .clone()
        };
        assert_eq!(input("owner input")["sender"], "prefrontal-core");
        assert_eq!(input("sender input")["sender"], "aft");
        assert!(rows
            .iter()
            .filter(|entry| entry["row"]["role"] == "assistant")
            .all(|entry| entry["row"].get("sender").is_none()));
        for method in ["session.read", "session.history"] {
            let raw = f.call(&owner(), method, json!({})).await.unwrap();
            assert!(
                raw["messages"].as_array().unwrap().iter().all(|entry| entry
                    .get("sender")
                    .is_none()
                    && entry["message"].get("sender").is_none()
                    && entry["message"]["info"].get("sender").is_none()),
                "{raw}"
            );
        }
    }

    /// A send's `client_message_id` is shown on the display row of the user message it
    /// wrote, and only there: the assistant reply carries none, raw reads stay the host's
    /// own bytes, and a send without one shows none (the `client_message_id` group).
    #[tokio::test]
    async fn a_sends_client_message_id_is_on_its_user_display_row_only() {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"from the phone","send_id":"first","client_message_id":"phone-1_A"}),
        )
        .await
        .unwrap();
        f.confirm_step().await;
        f.host.answer(&f.host.only(), "answer", None);
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"no id","send_id":"second"}),
        )
        .await
        .unwrap();
        let display = f
            .call(
                &owner(),
                "session.history",
                json!({"form":"display","limit":20}),
            )
            .await
            .unwrap();
        let rows = display["messages"].as_array().unwrap();
        let row = |text: &str| {
            rows.iter()
                .find(|entry| entry["row"]["text"] == text)
                .unwrap_or_else(|| panic!("no row {text}: {display}"))["row"]
                .clone()
        };
        assert_eq!(row("from the phone")["client_message_id"], "phone-1_A");
        assert!(rows
            .iter()
            .filter(|entry| entry["row"]["text"] != "from the phone")
            .all(|entry| entry["row"].get("client_message_id").is_none()));
        let raw = f.call(&owner(), "session.read", json!({})).await.unwrap();
        assert!(!raw.to_string().contains("phone-1_A"), "{raw}");
        // An id outside the contract's grammar is refused naming the member.
        let refused = f
            .call(
                &owner(),
                "session.send",
                json!({"prompt":"bad","send_id":"third","client_message_id":"has space"}),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.detail, Some(json!({"field":"client_message_id"})));
    }

    struct PagedHost {
        end: AtomicU64,
        group: u64,
        pages: AtomicU64,
        points: AtomicU64,
        unbounded: AtomicU64,
        overrides: std::sync::Mutex<std::collections::BTreeMap<u64, Value>>,
        on_read: std::sync::Mutex<Option<ReadHook>>,
    }
    type ReadHook = Arc<dyn Fn(&str) + Send + Sync>;
    fn mid(n: u64) -> String {
        format!("msg_{n:012}")
    }
    impl PagedHost {
        fn reading(&self, kind: &str) {
            let hook = self.on_read.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(kind);
            }
        }
        fn row(&self, n: u64) -> Value {
            if let Some(row) = self.overrides.lock().unwrap().get(&n) {
                return row.clone();
            }
            json!({"info":{"id":mid(n),"sessionID":"s1","role":"assistant",
                "time":{"created":1000+n/self.group,"completed":1001+n/self.group},"finish":"stop"},
                "parts":[{"id":format!("p{n}"),"type":"text","text":format!("host {n}")}]})
        }
        fn reset(&self) {
            self.pages.store(0, Ordering::SeqCst);
            self.points.store(0, Ordering::SeqCst);
        }
    }
    #[async_trait::async_trait]
    impl Host for PagedHost {
        async fn model_input(
            &self,
            _: &str,
            _: &SessionId,
            _: &crate::management::OpenModel,
        ) -> Result<cortexkit_role_llm_runner::read::HeadInput, Error> {
            self.reading("model");
            Ok(cortexkit_role_llm_runner::read::HeadInput::new("yes"))
        }
        async fn launch(
            &self,
            _: &str,
            _: &Launch,
            _: Option<&subc_protocol::scope::ScopeStamp>,
        ) -> Result<Launched, Value> {
            panic!("history cannot launch")
        }
        async fn deliver(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
            panic!("history cannot deliver")
        }
        async fn prepare_ids(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
            panic!("history cannot reserve deliveries")
        }
        async fn interrupt(&self, _: &str, _: &SessionId) -> Result<(), InterruptError> {
            panic!("history cannot interrupt")
        }
        async fn message(
            &self,
            _: &str,
            _: &SessionId,
            _: &str,
        ) -> Result<Option<Box<RawValue>>, ReadError> {
            panic!("history cannot reconcile messages")
        }
        async fn newest(&self, _: &str, _: &SessionId) -> Result<Vec<Box<RawValue>>, ReadError> {
            panic!("history cannot reconcile the tail")
        }
        async fn state(
            &self,
            _: &str,
            _: &SessionId,
        ) -> Result<(HostState, Option<Usage>), ReadError> {
            panic!("history cannot reconcile")
        }
        async fn delete(&self, _: &str, _: &SessionId) -> bool {
            false
        }
        async fn stop(&self, _: &str, _: &SessionId) -> Result<(), Error> {
            Ok(())
        }
        async fn history_message(
            &self,
            _: &str,
            _: &SessionId,
            id: &str,
        ) -> Result<Option<Box<RawValue>>, ReadError> {
            self.reading("point");
            self.points.fetch_add(1, Ordering::SeqCst);
            let n = id.strip_prefix("msg_").and_then(|s| s.parse::<u64>().ok());
            Ok(n.filter(|n| *n < self.end.load(Ordering::SeqCst))
                .map(|n| RawValue::from_string(self.row(n).to_string()).unwrap()))
        }
        async fn history_page(
            &self,
            _: &str,
            _: &SessionId,
            before: Option<&str>,
            limit: usize,
        ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
            self.reading("page");
            self.pages.fetch_add(1, Ordering::SeqCst);
            if limit == 0 {
                self.unbounded.fetch_add(1, Ordering::SeqCst);
                return Err(ReadError::InvalidLimit);
            }
            let bound = before.map(|b| {
                serde_json::from_slice::<Position>(&URL_SAFE_NO_PAD.decode(b).unwrap()).unwrap()
            });
            let (mut low, mut high) = (0, self.end.load(Ordering::SeqCst));
            if let Some(bound) = bound {
                while low < high {
                    let n = low + (high - low) / 2;
                    if Position::of(&self.row(n)).unwrap() < bound {
                        low = n + 1;
                    } else {
                        high = n;
                    }
                }
            } else {
                low = high;
            }
            let start = low.saturating_sub(limit as u64);
            Ok((
                (start..low)
                    .map(|n| RawValue::from_string(self.row(n).to_string()).unwrap())
                    .collect(),
                start > 0,
            ))
        }
    }
    struct HistoryFixture {
        f: Fixture,
        runner: Arc<Runner>,
        host: Arc<PagedHost>,
        session: SessionRecord,
        assigned_start: u64,
    }
    impl HistoryFixture {
        async fn page(&self, params: Value) -> Result<Value, Refusal> {
            let text = self
                .runner
                .dispatch(
                    &owner(),
                    json!({"method":"session.history","params":params})
                        .to_string()
                        .as_bytes(),
                )
                .await?;
            Ok(serde_json::from_str(&text).unwrap())
        }
        fn cut(&mut self, n: u64) {
            let first = self
                .runner
                .store
                .snapshot(&self.session.key, |tx| tx.message_assignment(&mid(n)))
                .unwrap()
                .unwrap();
            self.runner
                .store
                .write(&self.session.key, |tx| {
                    tx.ingest_window(
                        &self.session,
                        &[],
                        Some(&WindowCut {
                            marker_written_at: None,
                            fold_seed: None,
                            head: None,
                            first_ordinal: first.ordinal,
                            mid: "msg_marker".into(),
                            summary_mid: "msg_summary".into(),
                            first_mid: mid(n),
                            digest: "digest".into(),
                        }),
                    )
                })
                .unwrap();
        }
    }
    async fn setup(total: u64, adoption: u64, group: u64) -> HistoryFixture {
        let f = fixture();
        f.call(&owner(), "session.send", json!({"send_id":"start","prompt":"hello","model":{"provider":"anthropic","model":"claude-opus-5"}})).await.unwrap();
        let key = owner().session_ref().unwrap();
        let mut session: SessionRecord = f
            .runner
            .store
            .snapshot(&key, |tx| tx.session())
            .unwrap()
            .unwrap();
        session.lineage = "history-test".into();
        session.key = key.clone();
        session.launch.session_ref = key.clone();
        session.render_tags = false;
        let host = Arc::new(PagedHost {
            end: AtomicU64::new(total),
            group,
            pages: AtomicU64::new(0),
            points: AtomicU64::new(0),
            unbounded: AtomicU64::new(0),
            overrides: Default::default(),
            on_read: Default::default(),
        });
        f.runner
            .store
            .write(&key, |tx| {
                tx.create_lineage(&session.lineage)?;
                tx.put_session(&session, 1_000_000)
            })
            .unwrap();
        let raw: Vec<_> = (adoption..total).map(|n| host.row(n).to_string()).collect();
        let inputs: Vec<_> = raw
            .iter()
            .enumerate()
            .map(|(i, raw)| WindowInput {
                entry: NewEntry {
                    raw,
                    written_at: 1000 + (adoption + i as u64) / group,
                    run_id: None,
                    delivered_as: None,
                    tag_rendered: false,
                },
                tags: &[],
            })
            .collect();
        let assigned = f
            .runner
            .store
            .write(&key, |tx| tx.ingest_window(&session, &inputs, None))
            .unwrap();
        let runner = Runner::with_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            host.clone(),
            None,
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        let session = runner.session(&key).unwrap().unwrap();
        HistoryFixture {
            f,
            runner,
            host,
            session,
            assigned_start: assigned[0].ordinal,
        }
    }

    #[tokio::test]
    async fn history_rewrites_retry_the_whole_read_then_return_a_named_bounded_refusal() {
        let h = setup(100, 90, 1).await;
        let runner = h.runner.clone();
        let reference = h.session.key.clone();
        let unlocked = Arc::new(AtomicU64::new(0));
        let observed = unlocked.clone();
        *h.host.on_read.lock().unwrap() = Some(Arc::new(move |kind| {
            let _guard = runner
                .try_lock(&reference)
                .expect("native read held the mutation guard");
            observed.fetch_add(1, Ordering::SeqCst);
            if kind == "page" {
                runner
                    .store
                    .write(&reference, |tx| {
                        let mut session: SessionRecord = tx.session()?.unwrap();
                        let old = session.lineage.clone();
                        session.lineage = format!("history-rewrite-{}", session.history_version);
                        tx.create_lineage(&session.lineage)?;
                        tx.copy_lineage_tail(&old, &session.lineage)?;
                        tx.put_session(&session, runner.now())
                    })
                    .unwrap();
            }
        }));
        let refusal = h
            .runner
            .history(&owner(), &json!({"before_mid":mid(85),"limit":2}))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::TRANSIENT);
        assert_eq!(refusal.message, "session history is changing; retry");
        assert_eq!(
            h.host.points.load(Ordering::SeqCst),
            4,
            "each retry must resolve the anchor again"
        );
        assert_eq!(h.host.pages.load(Ordering::SeqCst), 4);
        assert_eq!(unlocked.load(Ordering::SeqCst), 8);
        let status = h.runner.recovery_status();
        assert_eq!(status["history_read_retries"], 3);
        assert_eq!(status["history_changing_refusals"], 1);
    }

    #[tokio::test]
    async fn history_cut_and_transport_progress_refresh_projection_without_refetching() {
        let h = setup(100, 90, 1).await;
        let runner = h.runner.clone();
        let reference = h.session.key.clone();
        *h.host.on_read.lock().unwrap() = Some(Arc::new(move |kind| {
            let _guard = runner
                .try_lock(&reference)
                .expect("native read held the mutation guard");
            runner
                .store
                .write(&reference, |tx| {
                    let (_, mut transport) = tx.transport()?;
                    transport["progress"] = json!(kind);
                    tx.put_transport(&transport)?;
                    tx.record_renders(1)?;
                    if kind == "page" {
                        let mut current: SessionRecord = tx.session()?.unwrap();
                        let old = current.lineage.clone();
                        current.lineage = "history-cut-during-read".into();
                        current.lineage_generation += 1;
                        tx.create_lineage(&current.lineage)?;
                        tx.copy_lineage_tail(&old, &current.lineage)?;
                        let first = tx.message_assignment(&mid(95))?.unwrap().ordinal;
                        tx.ingest_window(
                            &current,
                            &[],
                            Some(&WindowCut {
                                marker_written_at: None,
                                fold_seed: None,
                                head: None,
                                first_ordinal: first,
                                mid: "msg_marker".into(),
                                summary_mid: "msg_summary".into(),
                                first_mid: mid(95),
                                digest: "digest".into(),
                            }),
                        )?;
                        tx.put_cut_session(&current, runner.now())?;
                    }
                    Ok(())
                })
                .unwrap();
        }));
        let page: Value = serde_json::from_str(
            &h.runner
                .history(&owner(), &json!({"limit":10}))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(page["lineage_id"], "history-cut-during-read");
        assert_eq!(page["history_version"], h.session.history_version);
        let messages = page["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 10);
        assert_eq!(messages[0]["mid"], mid(90));
        assert!(messages[..5].iter().all(|m| m.get("tags").is_none()));
        assert_eq!(messages[9]["mid"], mid(99));
        assert_eq!(h.host.pages.load(Ordering::SeqCst), 1);
        assert_eq!(h.runner.recovery_status()["history_read_retries"], 0);
        assert_eq!(h.runner.recovery_status()["history_changing_refusals"], 0);
    }

    #[tokio::test]
    async fn head_reads_model_input_without_the_mutation_guard_and_refreshes_its_snapshot() {
        let h = setup(100, 90, 1).await;
        let runner = h.runner.clone();
        let reference = h.session.key.clone();
        let reads = Arc::new(AtomicU64::new(0));
        let observed = reads.clone();
        *h.host.on_read.lock().unwrap() = Some(Arc::new(move |kind| {
            assert_eq!(kind, "model");
            let _guard = runner
                .try_lock(&reference)
                .expect("model input held the mutation guard");
            observed.fetch_add(1, Ordering::SeqCst);
            runner
                .store
                .write(&reference, |tx| {
                    let mut current: SessionRecord = tx.session()?.unwrap();
                    let old = current.lineage.clone();
                    current.lineage = "head-cut-during-input".into();
                    tx.create_lineage(&current.lineage)?;
                    tx.copy_lineage_tail(&old, &current.lineage)?;
                    tx.put_cut_session(&current, runner.now())
                })
                .unwrap();
        }));
        let page = h.runner.head(&owner(), &json!({})).await.unwrap();
        assert_eq!(page["lineage_id"], "head-cut-during-input");
        assert_eq!(page["input"]["attachments"], "yes");
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn native_revert_window_paging_stops_at_its_retained_tail() {
        const W: u64 = 32;
        for n in [1_000, 20_000] {
            let h = setup(n, n - W - 2, 1).await;
            let marker = mid(n - 2);
            let summary = mid(n - 1);
            h.host.overrides.lock().unwrap().insert(n-2, json!({"info":{"id":marker,"role":"user","time":{"created":1000+n-2}},"parts":[{"type":"compaction","tail_start_id":mid(n-W-2)}]}));
            h.host.overrides.lock().unwrap().insert(n-1, json!({"info":{"id":summary,"role":"assistant","summary":true,"finish":"stop","parentID":marker,"time":{"created":1000+n-1,"completed":1000+n}},"parts":[]}));
            h.host.reset();
            let values = h.runner.native_window(&h.session).await.unwrap();
            assert_eq!(values.len() as u64, W + 2);
            assert_eq!(values[0]["info"]["id"], marker);
            assert_eq!(values[1]["info"]["id"], summary);
            assert_eq!(values[2]["info"]["id"], mid(n - W - 2));
            assert_eq!(h.host.pages.load(Ordering::SeqCst), 1);
            assert_eq!(h.host.points.load(Ordering::SeqCst), 1);
            assert_eq!(h.host.unbounded.load(Ordering::SeqCst), 0);
            eprintln!(
                "REVERT_NATIVE_WINDOW N={n} W={W} retained={} pages=1 points=1",
                values.len()
            );
        }
    }

    #[tokio::test]
    async fn control_only_native_pages_do_not_hide_older_history() {
        let f = setup(14, 10, 1).await;
        let mut marker = f.host.row(8);
        marker["info"]["role"] = json!("user");
        marker["parts"] = json!([{"type":"compaction"}]);
        let mut summary = f.host.row(9);
        summary["info"]["summary"] = json!(true);
        summary["info"]["parentID"] = json!(mid(8));
        f.host
            .overrides
            .lock()
            .unwrap()
            .extend([(8, marker), (9, summary)]);
        let mut page = f.page(json!({"limit":1})).await.unwrap();
        let mut observed = Vec::new();
        loop {
            let messages = page["messages"].as_array().unwrap();
            assert!(
                !messages.is_empty(),
                "control-only page stranded older history: {page}"
            );
            observed.extend(
                messages
                    .iter()
                    .map(|message| message["mid"].as_str().unwrap().to_owned()),
            );
            assert!(observed.len() <= 12, "cursor did not advance");
            let Some(cursor) = page["older"].as_str() else {
                break;
            };
            page = f.page(json!({"cursor":cursor,"limit":1})).await.unwrap();
        }
        observed.reverse();
        assert_eq!(
            observed,
            (0..14)
                .filter(|n| ![8, 9].contains(n))
                .map(mid)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn history_page_reads_one_page() {
        let mut f = setup(150_000, 149_980, 1).await;
        f.cut(149_990);
        let page = f
            .page(json!({"before_mid":mid(100_000),"limit":50}))
            .await
            .unwrap();
        assert_eq!(page["messages"].as_array().unwrap().len(), 50);
        assert_eq!(f.host.pages.load(Ordering::SeqCst), 1);
        assert!(f.host.points.load(Ordering::SeqCst) <= 1);
        assert_eq!(f.host.unbounded.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn older_entries_carry_no_invented_ordinal() {
        let f = setup(100, 90, 1).await;
        let page = f
            .page(json!({"before_mid":mid(90),"limit":50}))
            .await
            .unwrap();
        assert!(page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m.get("ordinal").is_none()));
    }

    #[tokio::test]
    async fn paging_crosses_window_with_stable_ordinals_and_no_old_tags() {
        let mut f = setup(100, 80, 1).await;
        f.cut(90);
        let page = f.page(json!({"limit":5})).await.unwrap();
        assert_eq!(page["messages"][0]["mid"], mid(95));
        let older = f
            .page(json!({"cursor":page["older"],"limit":10}))
            .await
            .unwrap();
        let messages = older["messages"].as_array().unwrap();
        assert_eq!(messages.first().unwrap()["mid"], mid(85));
        assert_eq!(messages.last().unwrap()["mid"], mid(94));
        for (i, m) in messages.iter().enumerate() {
            assert_eq!(m["ordinal"], f.assigned_start + 5 + i as u64);
            if i < 5 {
                assert!(m.get("tags").is_none());
            }
        }
        let newer = f
            .page(json!({"cursor":older["newer"],"limit":2}))
            .await
            .unwrap();
        assert_eq!(newer["messages"][0]["mid"], mid(95));
        let next = f
            .page(json!({"cursor":newer["newer"],"limit":3}))
            .await
            .unwrap();
        assert_eq!(next["messages"][0]["mid"], mid(97));
    }

    #[tokio::test]
    async fn newest_stops_at_numbered_boundary_and_older_reaches_explicit_start() {
        let f = setup(100, 95, 1).await;
        let newest = f.page(json!({"limit":50})).await.unwrap();
        assert_eq!(newest["messages"].as_array().unwrap().len(), 5);
        assert!(newest["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m.get("ordinal").is_some()));
        let older = f
            .page(json!({"cursor":newest["older"],"limit":100}))
            .await
            .unwrap();
        assert_eq!(older["messages"].as_array().unwrap().len(), 95);
        assert!(older.get("older").is_none());
        assert_eq!(older["messages"][0]["mid"], mid(0));
        assert!(older["messages"]
            .as_array()
            .unwrap()
            .windows(2)
            .all(|w| w[0]["written_at"].as_u64() < w[1]["written_at"].as_u64()));
    }

    #[tokio::test]
    async fn cursors_survive_cuts_and_module_restarts() {
        let mut f = setup(100, 80, 1).await;
        let newest = f.page(json!({"limit":5})).await.unwrap();
        f.cut(95);
        let restarted = Runner::with_clock(
            f.f.store.clone(),
            crate::high_water::test_handle(&f.f.store),
            f.f.ledger.clone(),
            f.host.clone(),
            None,
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        f.runner = restarted;
        let page = f
            .page(json!({"cursor":newest["older"],"limit":5}))
            .await
            .unwrap();
        assert_eq!(page["messages"][0]["mid"], mid(90));
        assert_eq!(page["history_version"], newest["history_version"]);
    }

    #[tokio::test]
    async fn revert_past_cursor_expires_and_removed_mid_is_unknown() {
        let mut f = setup(100, 90, 1).await;
        let newest = f.page(json!({"limit":5})).await.unwrap();
        f.host.end.store(94, Ordering::SeqCst);
        f.session.lineage = "reverted-history".into();
        f.session.lineage_generation += 1;
        f.runner
            .store
            .write(&f.session.key, |tx| tx.put_session(&f.session, 1_000_000))
            .unwrap();
        assert_eq!(
            f.page(json!({"cursor":newest["older"]}))
                .await
                .unwrap_err()
                .code,
            errors::CURSOR_EXPIRED
        );
        assert_eq!(
            f.page(json!({"from_mid":mid(95)})).await.unwrap_err().code,
            errors::UNKNOWN_MID
        );
        assert_eq!(
            f.page(json!({"from_ordinal":f.assigned_start+5}))
                .await
                .unwrap_err()
                .code,
            errors::UNKNOWN_ORDINAL
        );
    }

    #[tokio::test]
    async fn ordinal_seeks_are_exclusive_with_other_positions_and_stay_assigned() {
        let f = setup(100, 90, 1).await;
        assert_eq!(
            f.page(json!({"from_ordinal":f.assigned_start,"before_mid":mid(90)}))
                .await
                .unwrap_err()
                .detail
                .unwrap()["field"],
            "from_ordinal"
        );
        assert_eq!(
            f.page(json!({"before_ordinal":u64::MAX}))
                .await
                .unwrap_err()
                .code,
            errors::UNKNOWN_ORDINAL
        );
        let page = f
            .page(json!({"before_ordinal":f.assigned_start,"limit":5}))
            .await
            .unwrap();
        assert_eq!(page["messages"][0]["mid"], mid(85));
        assert!(page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m.get("ordinal").is_none()));
    }

    #[tokio::test]
    async fn from_mid_seek_cost_does_not_depend_on_history_depth() {
        let f = setup(150_000, 149_980, 1).await;
        let mut counts = Vec::new();
        for n in [149_900, 50_000] {
            f.host.reset();
            let page = f.page(json!({"from_mid":mid(n),"limit":50})).await.unwrap();
            assert_eq!(page["messages"][0]["mid"], mid(n));
            assert_eq!(page["messages"].as_array().unwrap().len(), 50);
            assert_eq!(f.host.points.load(Ordering::SeqCst), 1);
            let count = f.host.pages.load(Ordering::SeqCst);
            assert!(count <= SEEK_PAGES as u64);
            counts.push(count);
            f.host.reset();
            let newer = f
                .page(json!({"cursor":page["newer"],"limit":50}))
                .await
                .unwrap();
            assert_eq!(newer["messages"][0]["mid"], mid(n + 50));
            assert!(f.host.pages.load(Ordering::SeqCst) <= SEEK_PAGES as u64);
        }
        assert!(
            counts[0].abs_diff(counts[1]) <= 2,
            "seek page counts {counts:?}"
        );
        let newest = f.page(json!({"limit":10})).await.unwrap();
        let older = f
            .page(json!({"cursor":newest["older"],"limit":50}))
            .await
            .unwrap();
        f.host.reset();
        let newer = f
            .page(json!({"cursor":older["newer"],"limit":5}))
            .await
            .unwrap();
        assert_eq!(newer["messages"][0]["mid"], mid(149_990));
        assert!(f.host.pages.load(Ordering::SeqCst) <= 1);
    }

    #[tokio::test]
    async fn forward_seek_handles_many_messages_at_the_same_time() {
        let f = setup(10_000, 9_990, 10_000).await;
        let page = f
            .page(json!({"from_mid":mid(100),"limit":50}))
            .await
            .unwrap();
        assert_eq!(page["messages"][0]["mid"], mid(100));
        let count = page["messages"].as_array().unwrap().len();
        assert!(count > 0);
        let newer = f
            .page(json!({"cursor":page["newer"],"limit":50}))
            .await
            .unwrap();
        assert_eq!(newer["messages"][0]["mid"], mid(100 + count as u64));
        assert!(f.host.pages.load(Ordering::SeqCst) <= 2 * SEEK_PAGES as u64);
    }

    #[tokio::test]
    async fn byte_caps_keep_both_directions_contiguous_and_explicit() {
        let f = setup(100, 90, 1).await;
        let initial = f
            .page(json!({"before_mid":mid(90),"limit":100,"max_bytes":5000}))
            .await
            .unwrap();
        assert!(initial.get("older").is_some());
        let oldest = initial["messages"][0]["mid"].as_str().unwrap().to_owned();
        let previous = f
            .page(json!({"cursor":initial["older"],"limit":100,"max_bytes":5000}))
            .await
            .unwrap();
        assert!(
            previous["messages"].as_array().unwrap().last().unwrap()["mid"]
                .as_str()
                .unwrap()
                < oldest.as_str()
        );
        let forward = f
            .page(json!({"from_mid":mid(0),"limit":100,"max_bytes":5000}))
            .await
            .unwrap();
        assert!(forward.get("older").is_none());
        let count = forward["messages"].as_array().unwrap().len();
        let next = f
            .page(json!({"cursor":forward["newer"],"limit":5}))
            .await
            .unwrap();
        assert_eq!(next["messages"][0]["mid"], mid(count as u64));
    }

    #[tokio::test]
    async fn cursor_replay_does_not_skip_when_messages_append() {
        let f = setup(100, 90, 1).await;
        let newest = f.page(json!({"limit":5})).await.unwrap();
        let older = f
            .page(json!({"cursor":newest["older"],"limit":5}))
            .await
            .unwrap();
        f.host.end.store(110, Ordering::SeqCst);
        let raw: Vec<_> = (100..110).map(|n| f.host.row(n).to_string()).collect();
        let inputs: Vec<_> = raw
            .iter()
            .enumerate()
            .map(|(i, raw)| WindowInput {
                entry: NewEntry {
                    raw,
                    written_at: 1100 + i as u64,
                    run_id: None,
                    delivered_as: None,
                    tag_rendered: false,
                },
                tags: &[],
            })
            .collect();
        f.runner
            .store
            .write(&f.session.key, |tx| {
                tx.ingest_window(&f.session, &inputs, None)
            })
            .unwrap();
        let replay = f
            .page(json!({"cursor":older["newer"],"limit":5}))
            .await
            .unwrap();
        assert_eq!(replay["messages"][0]["mid"], mid(95));
        assert_eq!(replay["messages"][4]["mid"], mid(99));
    }

    #[tokio::test]
    async fn rewriting_the_anchor_expires_but_a_newer_suffix_revert_does_not() {
        let mut f = setup(100, 90, 1).await;
        let older = f
            .page(json!({"before_mid":mid(50),"limit":5}))
            .await
            .unwrap();
        f.session.lineage = "suffix-reverted".into();
        f.runner
            .store
            .write(&f.session.key, |tx| tx.put_session(&f.session, 1_000_000))
            .unwrap();
        f.host.end.store(80, Ordering::SeqCst);
        let surviving = f
            .page(json!({"cursor":older["older"],"limit":5}))
            .await
            .unwrap();
        assert_eq!(surviving["messages"][0]["mid"], mid(40));
        let mut row = f.host.row(45);
        row["parts"][0]["text"] = json!("rewritten");
        f.host.overrides.lock().unwrap().insert(45, row);
        assert_eq!(
            f.page(json!({"cursor":older["older"]}))
                .await
                .unwrap_err()
                .code,
            errors::CURSOR_EXPIRED
        );
    }

    #[tokio::test]
    async fn older_media_descriptors_are_computed_without_persisting_history() {
        let f = setup(100, 90, 1).await;
        let mut row = f.host.row(50);
        row["parts"] = json!([{"id":"photo","type":"file","mime":"image/png","url":"data:image/png;base64,AQID"}]);
        f.host.overrides.lock().unwrap().insert(50, row);
        let before = f.f.all_history();
        let page = f
            .page(json!({"from_mid":mid(50),"limit":1,"media":"descriptors"}))
            .await
            .unwrap();
        assert!(page["messages"][0].get("digest").is_some());
        assert!(page["messages"][0]["message"]["parts"][0]["url"].is_object());
        assert_eq!(before, f.f.all_history());
    }

    #[tokio::test]
    async fn display_limits_are_callers_and_absence_keeps_full_content() {
        let f = setup(100, 99, 1).await;
        let mut row = f.host.row(99);
        row["parts"] = json!([
            {"id":"ok","type":"tool","callID":"call-ok","tool":"shell","state":{"status":"completed","input":{"arg":"é".repeat(4000)},"output":"é".repeat(20000)}},
            {"id":"err","type":"tool","callID":"call-err","tool":"shell","state":{"status":"error","input":{},"error":"é".repeat(40000)}}
        ]);
        let raw = row.to_string();
        f.f.store.with_conn(|c| c.execute("UPDATE harness_runner_entry SET raw=?1,raw_bytes=?2 WHERE lineage=?3 AND mid=?4",
            rusqlite::params![raw,raw.len(),f.session.lineage,mid(99)])).unwrap();
        for limits in [Some(display::Limits::new(2048, 16384, 65536)), None] {
            let mut params = json!({"form":"display","limit":1});
            if let Some(limits) = &limits {
                params["limits"] = serde_json::to_value(limits).unwrap();
            }
            let page = f.page(params).await.unwrap();
            let mut expected = display::opencode_aisdk(&row, limits.as_ref()).unwrap();
            for (part, key) in expected
                .parts
                .iter_mut()
                .filter_map(|part| match part {
                    display::DisplayPart::ToolCall(call) => Some(call),
                    _ => None,
                })
                .zip(["ok", "err"])
            {
                part.call_key = Some(key.into());
            }
            assert_eq!(
                page["messages"][0]["row"],
                serde_json::to_value(expected).unwrap()
            );
            let parts = &page["messages"][0]["row"]["parts"];
            if limits.is_some() {
                assert_eq!(parts[0]["arguments"].as_str().unwrap().len(), 2048);
                assert_eq!(parts[1]["content"].as_str().unwrap().len(), 16384);
                assert_eq!(parts[3]["content"].as_str().unwrap().len(), 65536);
            } else {
                assert!(parts[0]["arguments"].as_str().unwrap().len() > 2048);
                assert_eq!(parts[1]["content"].as_str().unwrap().len(), 40000);
                assert_eq!(parts[3]["content"].as_str().unwrap().len(), 80000);
            }
        }
    }
}
