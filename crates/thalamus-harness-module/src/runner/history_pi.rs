//! `session.history` for a session whose harness pages its own history through the
//! session's content reader (Pi). The window comes from the runner's store by ordinal,
//! as for every runner session; history before the window comes from the harness, in
//! the harness's own order and under its own cursors, which the runner carries but
//! never builds or compares.
//!
//! A page holds either window entries or history before the window, never both. A
//! newest page lists only window entries; when the window is empty it is empty, with an
//! `older` cursor into the history before it.
use super::read::{FRAME_HEADER, FRAME_LIMIT};
use super::store::harness_content::{HarnessContent, NativeHistoryError, NativeRow, NativeRows};
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPage},
    history::{HistoryEntry, HistoryForm, HistoryMode, HistoryPage, HistoryRequest},
    read::{MediaMode, ReadMessage, ReadMode},
};

const PAGE_LIMIT: usize = 200;

/// Where the next page starts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Step {
    /// Window entries with ordinals below `before`.
    WindowBefore { before: u64 },
    /// Window entries from ordinal `from` upward.
    WindowFrom { from: u64 },
    /// History before the harness cursor `before`, or before the window when absent.
    NativeBefore { before: Option<String> },
    /// History after the harness cursor `after` (from it, when `inclusive`), up to the
    /// window.
    NativeAfter { after: String, inclusive: bool },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    session: String,
    history_version: u64,
    step: Step,
}

impl Cursor {
    fn encode(&self) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).expect("cursor is JSON"))
    }
    fn decode(text: &str) -> Result<Self, Refusal> {
        URL_SAFE_NO_PAD
            .decode(text)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .ok_or_else(super::history::expired_cursor)
    }
}

/// One served entry and where it sits.
enum At {
    Window(u64),
    Native(String),
}

/// The session's window as the runner's store holds it.
struct Window {
    lineage: String,
    first: u64,
    count: u64,
    first_mid: Option<String>,
}

impl Window {
    fn holds(&self, ordinal: u64) -> bool {
        ordinal >= self.first && ordinal < self.count
    }
}

fn native_refusal(error: NativeHistoryError) -> Refusal {
    match error {
        NativeHistoryError::CursorExpired => super::history::expired_cursor(),
        NativeHistoryError::TooFar => Refusal::new(
            errors::INVALID_PARAMS,
            "the anchor is too far before the window to page forward from; page back from the newest message instead",
            None,
        ),
        NativeHistoryError::Unsupported => Refusal::transient("host history unavailable"),
        NativeHistoryError::Unreadable(detail) => {
            tracing::warn!(target: "runner", %detail, "harness history read failed");
            Refusal::transient("host history page unavailable")
        }
    }
}

impl Runner {
    pub(super) async fn native_history(
        &self,
        reference: &str,
        session: &SessionRecord,
        request: &HistoryRequest,
    ) -> Result<String, Refusal> {
        let limit = request.limit.unwrap_or(50).clamp(1, PAGE_LIMIT as u64) as usize;
        let cap = request
            .max_bytes
            .unwrap_or(MAX_BYTES_DEFAULT)
            .min(MAX_BYTES_MAXIMUM) as usize;
        let window = self.store.snapshot(reference, |tx| {
            let first = tx.window_first(&session.lineage)?;
            let count = tx.entry_catalog(&session.lineage)?.entry_count;
            let first_mid = if count > first {
                tx.indexed_mid(first)?
            } else {
                None
            };
            Ok(Window {
                lineage: session.lineage.clone(),
                first,
                count,
                first_mid,
            })
        })?;
        let reader = self.store.snapshot(reference, |tx| tx.content_reader())?;
        let cursor = |step: Step| {
            Cursor {
                session: reference.to_owned(),
                history_version: session.history_version,
                step,
            }
            .encode()
        };
        let step = match request.mode().map_err(Refusal::invalid)? {
            HistoryMode::Newest => None,
            HistoryMode::Cursor(text) => {
                let decoded = Cursor::decode(text)?;
                if decoded.session != reference
                    || decoded.history_version != session.history_version
                {
                    return Err(super::history::expired_cursor());
                }
                Some(decoded.step)
            }
            HistoryMode::FromMid(mid) => Some(
                self.native_anchor(reference, &window, &reader, mid, true)
                    .await?,
            ),
            HistoryMode::BeforeMid(mid) => Some(
                self.native_anchor(reference, &window, &reader, mid, false)
                    .await?,
            ),
            HistoryMode::FromOrdinal(n) => Some(
                self.ordinal_anchor(reference, &window, &reader, n, true)
                    .await?,
            ),
            HistoryMode::BeforeOrdinal(n) => Some(
                self.ordinal_anchor(reference, &window, &reader, n, false)
                    .await?,
            ),
        };
        let forward = matches!(
            step,
            Some(Step::WindowFrom { .. } | Step::NativeAfter { .. })
        );
        let (mut entries, mut older_more, mut newer_more) = self
            .native_page(reference, session, &window, &reader, step, limit, request)
            .await?;
        // Whether a window page that reaches the window's start has history before it.
        let mut before_window: Option<bool> = None;
        loop {
            let mut page = HistoryPage::new(
                session.history_version,
                session.incarnation(),
                entries.iter().map(|(e, _)| e.clone()).collect(),
            );
            if let Some((_, at)) = entries.first() {
                page.older = match at {
                    At::Window(ordinal) if *ordinal > window.first => {
                        Some(cursor(Step::WindowBefore { before: *ordinal }))
                    }
                    At::Window(_) => {
                        let exists = match before_window {
                            Some(exists) => exists,
                            None => {
                                let first = window.first_mid.clone();
                                let exists = !self
                                    .read_native(&reader, move |r| {
                                        r.history_before(first.as_deref(), None, 1)
                                    })
                                    .await?
                                    .rows
                                    .is_empty();
                                before_window = Some(exists);
                                exists
                            }
                        };
                        exists.then(|| cursor(Step::NativeBefore { before: None }))
                    }
                    At::Native(c) => older_more.then(|| {
                        cursor(Step::NativeBefore {
                            before: Some(c.clone()),
                        })
                    }),
                };
            }
            if let Some((_, at)) = entries.last() {
                page.newer = match at {
                    At::Window(ordinal) => (ordinal + 1 < window.count)
                        .then(|| cursor(Step::WindowFrom { from: ordinal + 1 })),
                    At::Native(c) => newer_more.then(|| {
                        cursor(Step::NativeAfter {
                            after: c.clone(),
                            inclusive: false,
                        })
                    }),
                };
            } else if older_more {
                // An empty newest page: the window holds nothing yet, history is before it.
                page.older = Some(cursor(Step::NativeBefore { before: None }));
            }
            let encoded = self.encode_native_page(reference, &page, request)?;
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
            // Keep the entries nearest the anchor: a forward page keeps its oldest, a
            // backward page its newest. The dropped ones stay reachable through the
            // trimmed side's cursor.
            if forward {
                entries.pop();
                newer_more = true;
            } else {
                entries.remove(0);
                older_more = true;
            }
        }
    }

    async fn ordinal_anchor(
        &self,
        reference: &str,
        window: &Window,
        reader: &Arc<dyn HarnessContent>,
        ordinal: u64,
        forward: bool,
    ) -> Result<Step, Refusal> {
        let unknown = || Refusal::new(errors::UNKNOWN_ORDINAL, "no such surviving ordinal", None);
        let mid = self
            .store
            .snapshot(reference, |tx| tx.indexed_mid(ordinal))?
            .ok_or_else(unknown)?;
        self.native_anchor(reference, window, reader, &mid, forward)
            .await
            .map_err(|e| {
                if e.code == errors::UNKNOWN_MID {
                    unknown()
                } else {
                    e
                }
            })
    }

    /// Where a page anchored at `mid` starts: in the window by ordinal, or in the history
    /// before it at the harness's own cursor.
    async fn native_anchor(
        &self,
        reference: &str,
        window: &Window,
        reader: &Arc<dyn HarnessContent>,
        mid: &str,
        forward: bool,
    ) -> Result<Step, Refusal> {
        if let Some(ordinal) = self
            .store
            .snapshot(reference, |tx| tx.entry_ordinal(&window.lineage, mid))?
            .filter(|ordinal| window.holds(*ordinal))
        {
            return Ok(if forward {
                Step::WindowFrom { from: ordinal }
            } else {
                Step::WindowBefore { before: ordinal }
            });
        }
        let first = window.first_mid.clone();
        let wanted = mid.to_owned();
        let row = self
            .read_native(reader, move |r| r.history_point(first.as_deref(), &wanted))
            .await?
            .ok_or_else(super::history::unknown_mid)?;
        Ok(if forward {
            Step::NativeAfter {
                after: row.cursor,
                inclusive: true,
            }
        } else {
            Step::NativeBefore {
                before: Some(row.cursor),
            }
        })
    }

    /// The page at `step` (the newest window page when absent), with whether more
    /// history lies before its first entry and after its last.
    #[allow(clippy::too_many_arguments)]
    async fn native_page(
        &self,
        reference: &str,
        session: &SessionRecord,
        window: &Window,
        reader: &Arc<dyn HarnessContent>,
        step: Option<Step>,
        limit: usize,
        request: &HistoryRequest,
    ) -> Result<(Vec<(HistoryEntry, At)>, bool, bool), Refusal> {
        let media = request.media.unwrap_or_default();
        let first_mid = window.first_mid.clone();
        match step {
            None => {
                if window.count <= window.first {
                    let exists = !self
                        .read_native(reader, move |r| {
                            r.history_before(first_mid.as_deref(), None, 1)
                        })
                        .await?
                        .rows
                        .is_empty();
                    return Ok((Vec::new(), exists, false));
                }
                let start = window.count.saturating_sub(limit as u64).max(window.first);
                let entries =
                    self.window_entries(reference, session, start, window.count, media)?;
                Ok((entries, true, false))
            }
            Some(Step::WindowBefore { before }) => {
                if before < window.first || before > window.count {
                    return Err(super::history::expired_cursor());
                }
                let start = before.saturating_sub(limit as u64).max(window.first);
                let entries = self.window_entries(reference, session, start, before, media)?;
                Ok((entries, true, true))
            }
            Some(Step::WindowFrom { from }) => {
                if from < window.first || from > window.count {
                    return Err(super::history::expired_cursor());
                }
                let end = (from + limit as u64).min(window.count);
                let entries = self.window_entries(reference, session, from, end, media)?;
                Ok((entries, true, true))
            }
            Some(Step::NativeBefore { before }) => {
                let bounded = before.is_some() || window.count > window.first;
                let rows = self
                    .read_native(reader, move |r| {
                        r.history_before(first_mid.as_deref(), before.as_deref(), limit)
                    })
                    .await?;
                let older = rows.more;
                Ok((
                    self.native_entries(reference, session, rows, request)?,
                    older,
                    bounded,
                ))
            }
            Some(Step::NativeAfter { after, inclusive }) => {
                let rows = self
                    .read_native(reader, move |r| {
                        r.history_after(first_mid.as_deref(), &after, inclusive, limit)
                    })
                    .await?;
                if rows.rows.is_empty() && !rows.more && window.count > window.first {
                    // Nothing between the anchor and the window: the window comes next.
                    let end = (window.first + limit as u64).min(window.count);
                    let entries =
                        self.window_entries(reference, session, window.first, end, media)?;
                    return Ok((entries, true, true));
                }
                let newer = rows.more || window.count > window.first;
                Ok((
                    self.native_entries(reference, session, rows, request)?,
                    true,
                    newer,
                ))
            }
        }
    }

    /// Window entries `[from, to)` as `session.read` serves them, so a window entry reads
    /// the same through both ops.
    fn window_entries(
        &self,
        reference: &str,
        session: &SessionRecord,
        from: u64,
        to: u64,
        media: MediaMode,
    ) -> Result<Vec<(HistoryEntry, At)>, Refusal> {
        if from >= to {
            return Ok(Vec::new());
        }
        let page = self.page(
            reference,
            session,
            ReadMode::Range { from_ordinal: from },
            (to - from) as usize,
            MAX_BYTES_MAXIMUM as usize,
            media,
            // History entries carry no stamp or display facts; a display row takes its
            // run's stamp in the display encoding.
            super::read::ReadOptions::default(),
        )?;
        let page: Value = serde_json::from_str(&page)
            .map_err(|_| Refusal::transient("window page unavailable"))?;
        let mut entries = Vec::new();
        for message in page["messages"].as_array().into_iter().flatten() {
            let entry: ReadMessage = serde_json::from_value(message.clone())
                .map_err(|_| Refusal::transient("window entry unavailable"))?;
            let ordinal = entry.ordinal;
            if ordinal >= to {
                break;
            }
            let entry = HistoryEntry::from_read(entry)
                .ok_or_else(|| Refusal::transient("window entry has no creation time"))?;
            entries.push((entry, At::Window(ordinal)));
        }
        Ok(entries)
    }

    /// History rows before the window, as the harness stores them, decoded by the
    /// session's entry codec. A row the runner already gave an ordinal keeps it; the
    /// runner never assigns one while serving history.
    fn native_entries(
        &self,
        reference: &str,
        session: &SessionRecord,
        rows: NativeRows,
        request: &HistoryRequest,
    ) -> Result<Vec<(HistoryEntry, At)>, Refusal> {
        let codec = store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("host history decoder unavailable"))?;
        let mut entries = Vec::with_capacity(rows.rows.len());
        for NativeRow { value, cursor } in rows.rows {
            let decoded = codec.decode(&value);
            let mid = decoded
                .mid
                .filter(|mid| !mid.is_empty())
                .ok_or_else(|| Refusal::transient("host message has no id"))?
                .to_owned();
            let created = decoded.created;
            // Every entry on the active path is numbered (llm-runner 0.8); an entry this
            // runner hasn't indexed yet isn't served.
            let Some(ordinal) = self
                .store
                .snapshot(reference, |tx| tx.message_assignment(&mid))?
                .map(|assigned| assigned.ordinal)
            else {
                continue;
            };
            let mut entry = HistoryEntry::new(ordinal, mid, created, value);
            if request.media == Some(MediaMode::Descriptors) {
                let (described, _, _) = codec
                    .describe(&entry.message, false)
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
            entries.push((entry, At::Native(cursor)));
        }
        Ok(entries)
    }

    fn encode_native_page(
        &self,
        reference: &str,
        page: &HistoryPage,
        request: &HistoryRequest,
    ) -> Result<String, Refusal> {
        if request.form() != HistoryForm::Display {
            return serde_json::to_string(page)
                .map_err(|_| Refusal::transient("history page unavailable"));
        }
        let display = DisplayPage::from_history(page, |entry| {
            let mut row = display::pi(&entry.message, request.limits.as_ref())
                .map_err(|_| Refusal::transient("host display projection unavailable"))?;
            let (sender, client_message_id) = self
                .store
                .snapshot(reference, |tx| tx.message_send_facts(&entry.mid))?;
            row.sender = sender;
            row.client_message_id = client_message_id;
            if let Some(run) = &entry.run {
                row.rich_ui = self
                    .store
                    .snapshot(reference, |tx| {
                        tx.run_summary::<super::read::RunMeta>(&run.run_id)
                    })?
                    .and_then(|run| run.rich_ui);
            }
            Ok::<_, Refusal>(row)
        })
        .map_err(|_| Refusal::transient("host display projection unavailable"))?;
        serde_json::to_string(&display).map_err(|_| Refusal::transient("display page unavailable"))
    }

    /// Run a harness history read off the async runtime: it reads the harness's files.
    async fn read_native<T: Send + 'static>(
        &self,
        reader: &Arc<dyn HarnessContent>,
        read: impl FnOnce(&dyn HarnessContent) -> Result<T, NativeHistoryError> + Send + 'static,
    ) -> Result<T, Refusal> {
        let reader = reader.clone();
        tokio::task::spawn_blocking(move || read(reader.as_ref()))
            .await
            .map_err(|_| Refusal::transient("host history read failed"))?
            .map_err(native_refusal)
    }
}
