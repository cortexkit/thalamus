//! `session.history`, as `cortexkit-role-llm-runner`'s contract defines it. Every entry
//! of the active path is numbered when it is stored, from ordinal 1, so a history page is
//! a range of the runner's own index: the same entries, ordinals and bytes
//! `session.read` serves, with backward navigation and opaque cursors. Bodies come from
//! the harness's own store, through the same reader as `session.read`.
use super::read::{FRAME_HEADER, FRAME_LIMIT};
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPage},
    history::{HistoryEntry, HistoryForm, HistoryMode, HistoryPage, HistoryRequest},
    read::{ReadMessage, ReadMode},
};

const PAGE_LIMIT: usize = 200;
const HISTORY_RETRIES: usize = 3;

fn history_changing() -> Refusal {
    // llm-runner's TRANSIENT is retryable: the runner could not answer now for a
    // reason that may clear by itself, including a briefly unavailable store.
    Refusal::transient("session history is changing; retry")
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
fn unknown_ordinal() -> Refusal {
    Refusal::new(errors::UNKNOWN_ORDINAL, "no such surviving ordinal", None)
}

/// The entry a cursor was minted next to. The cursor stays valid while that entry is
/// still at its ordinal, unchanged; a rewrite that removes or changes it, or anything
/// older (which would move it), expires the cursor.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Anchor {
    ordinal: u64,
    mid: String,
    digest: String,
}

/// An `older` or `newer` cursor: the page it names starts at `at` (forward) or ends
/// directly before it (backward).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryCursor {
    session: String,
    history_version: u64,
    forward: bool,
    at: u64,
    anchor: Anchor,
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
            .ok_or_else(|| Refusal::invalid("cursor"))
    }
}

/// Which way a page runs from its bound: forward pages start at `from`, backward pages
/// end directly before `end`.
enum Span {
    Forward { from: u64 },
    Backward { end: u64 },
}

/// The entries a page may serve, `from..to`, the side its bound is on, and the bytes its
/// entries may take with the commas between them: the cap less the page's envelope.
struct Bounds {
    from: u64,
    to: u64,
    forward: bool,
    budget: usize,
}

/// One entry read for a page: the entry, its display row when the page is in display
/// form, and its bytes in the page's form.
struct Fitted {
    entry: HistoryEntry,
    row: Option<display::DisplayRow>,
    bytes: usize,
}

/// What a test learns about the work the history reads on its thread did.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
struct HistoryProbe {
    /// For each read of entries, whether the session's lock was free then.
    lock_free: Vec<bool>,
    /// History entries made from what was read.
    entries: usize,
    /// Display rows projected.
    rows: usize,
}

#[cfg(test)]
thread_local! {
    static PROBE: std::cell::RefCell<HistoryProbe> = Default::default();
}

/// The answer for a session this runner holds no record of, whose history is empty: an
/// empty newest page, and for a positioned request the refusal it gets on any empty
/// history. A cursor is still checked first: one that doesn't parse is the caller's
/// mistake, and one that does names an entry this history doesn't hold.
fn unwritten_history(
    mode: HistoryMode<'_>,
    (version, incarnation): (u64, String),
) -> Result<String, Refusal> {
    match mode {
        HistoryMode::Newest => Ok(serde_json::to_string(&HistoryPage::new(
            version,
            incarnation,
            Vec::new(),
        ))
        .expect("page is JSON")),
        HistoryMode::Cursor(text) => {
            HistoryCursor::decode(text)?;
            Err(expired_cursor())
        }
        HistoryMode::FromMid(_) | HistoryMode::BeforeMid(_) => Err(unknown_mid()),
        HistoryMode::FromOrdinal(_) | HistoryMode::BeforeOrdinal(_) => Err(unknown_ordinal()),
    }
}

impl Runner {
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
        super::read::check_media_refs(
            request.media,
            super::groups_for_harness(self.mode, binding.harness()),
        )?;
        let reference = binding.session_ref()?;
        for attempt in 0..=HISTORY_RETRIES {
            // The lock is held while the session is woken and the page's bounds are read;
            // the attempt lets it go before it reads any entry.
            let mut guard = Some(self.lock(&reference).await);
            let version = self.session(&reference)?.map(|s| s.history_version);
            let result = self.history_attempt(&reference, &request, &mut guard).await;
            drop(guard);
            if self.session(&reference)?.map(|s| s.history_version) == version {
                return result;
            }
            // Only a rewrite moves ordinals. Appends and notices can progress while a
            // page is read without restarting the request.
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
        reference: &str,
        request: &HistoryRequest,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<String, Refusal> {
        let mode = request.mode().map_err(Refusal::invalid)?;
        // The role gate already admitted this caller for `session.history` (the owner,
        // a plan-named reader, or the session's compaction provider), as it does for
        // `session.read`.
        let Some(session) = self.session(reference)? else {
            return unwritten_history(mode, self.unwritten_identity(reference));
        };
        let session = self
            .awaken_for_read(reference, guard)
            .await?
            .unwrap_or(session);
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(reference, &session))
        {
            return Err(Refusal::expired(at));
        }
        let session = self.readable_snapshot(reference)?.ok_or_else(unknown_mid)?;
        let catalog = self
            .store
            .snapshot(reference, |tx| tx.entry_catalog(&session.lineage))?;
        // Everything below reads this one history line through store snapshots and the
        // harness. A rewrite meanwhile raises the history version, which the caller checks
        // after the attempt, so the session's lock isn't needed for it: the session's next
        // model request, a send or another read doesn't wait for this page's bodies.
        drop(guard.take());
        let (first, end) = (catalog.first_ordinal, catalog.end);
        let limit = request.limit.unwrap_or(50).clamp(1, PAGE_LIMIT as u64);
        let cap = request
            .max_bytes
            .unwrap_or(MAX_BYTES_DEFAULT)
            .min(MAX_BYTES_MAXIMUM) as usize;
        // An ordinal this runner assigned and still holds.
        let held = |ordinal: u64| ordinal >= first && ordinal < end;
        let ordinal_of = |mid: &str| -> Result<u64, Refusal> {
            self.store
                .snapshot(reference, |tx| tx.entry_ordinal(&session.lineage, mid))?
                .ok_or_else(unknown_mid)
        };
        let span = match mode {
            HistoryMode::Newest => Span::Backward { end },
            HistoryMode::Cursor(text) => {
                let cursor = HistoryCursor::decode(text)?;
                if cursor.session != reference {
                    return Err(expired_cursor());
                }
                // The cursor holds while the entry it was minted beside is still at its
                // ordinal, unchanged. That is checked even at the history version it was
                // minted under: a store restored from an older copy can be back at that
                // version without the entry, and an empty page would wrongly answer it.
                let current = self.store.snapshot(reference, |tx| {
                    tx.entry_identity(&session.lineage, cursor.anchor.ordinal)
                })?;
                if current != Some((cursor.anchor.mid.clone(), cursor.anchor.digest.clone())) {
                    return Err(expired_cursor());
                }
                // A rewrite since then may have changed an entry older than the anchor
                // and left the anchor as it was. One that changed only newer entries, or
                // nothing, leaves the cursor valid.
                if cursor.history_version != session.history_version
                    && !self.store.snapshot(reference, |tx| {
                        tx.history_kept_through(
                            cursor.history_version,
                            session.history_version,
                            cursor.anchor.ordinal,
                        )
                    })?
                {
                    return Err(expired_cursor());
                }
                if cursor.forward {
                    Span::Forward { from: cursor.at }
                } else {
                    Span::Backward { end: cursor.at }
                }
            }
            HistoryMode::FromMid(mid) => Span::Forward {
                from: ordinal_of(mid)?,
            },
            HistoryMode::BeforeMid(mid) => Span::Backward {
                end: ordinal_of(mid)?,
            },
            // 0 aliases the first entry.
            HistoryMode::FromOrdinal(n) => {
                let n = n.max(first);
                if !held(n) {
                    return Err(unknown_ordinal());
                }
                Span::Forward { from: n }
            }
            HistoryMode::BeforeOrdinal(n) => {
                let n = n.max(first);
                if !held(n) {
                    return Err(unknown_ordinal());
                }
                Span::Backward { end: n }
            }
        };
        let (from, to) = match span {
            Span::Forward { from } => (from.max(first), (from.max(first) + limit).min(end)),
            Span::Backward { end: before } => {
                let before = before.min(end);
                (before.saturating_sub(limit).max(first), before)
            }
        };
        let forward = matches!(span, Span::Forward { .. });
        let identity = |entry: &HistoryEntry| -> Result<Anchor, Refusal> {
            let digest = self
                .store
                .snapshot(reference, |tx| {
                    tx.entry_identity(&session.lineage, entry.ordinal)
                })?
                .map(|(_, digest)| digest)
                .ok_or_else(history_changing)?;
            Ok(Anchor {
                ordinal: entry.ordinal,
                mid: entry.mid.clone(),
                digest,
            })
        };
        let cursor = |forward: bool, at: u64, anchor: Anchor| {
            HistoryCursor {
                session: reference.to_owned(),
                history_version: session.history_version,
                forward,
                at,
                anchor,
            }
            .encode()
        };
        let codec = store::entry_codec::for_session(&session)
            .map_err(|_| Refusal::transient("this session's harness has no history projection"))?;
        let profile = codec.profile();
        let display = request.form() == HistoryForm::Display;
        // The page as served. A display page takes each entry's row from `rows`, by
        // ordinal, each row projected once when its entry was read.
        let encode = |page: &HistoryPage,
                      rows: &std::collections::HashMap<u64, display::DisplayRow>|
         -> Result<String, Refusal> {
            if !display {
                return serde_json::to_string(page)
                    .map_err(|_| Refusal::transient("history page unavailable"));
            }
            let display = DisplayPage::from_history(page, |entry| {
                rows.get(&entry.ordinal).cloned().ok_or(())
            })
            .map_err(|_| Refusal::transient("host display projection unavailable"))?;
            serde_json::to_string(&display)
                .map_err(|_| Refusal::transient("display page unavailable"))
        };
        let new_page = || {
            HistoryPage::new(
                session.history_version,
                session.incarnation(),
                Vec::new(),
            )
        };
        let no_rows = std::collections::HashMap::new();
        // A page's bytes are its envelope's (the page with no entries, `[]` included),
        // each entry's own, and a comma between each two: serde writes an entry in a list
        // exactly as it writes it alone. With no cursors the envelope is at its smallest.
        let bare = encode(&new_page(), &no_rows)?.len();
        let fitted = self
            .history_range(
                reference,
                &session,
                Bounds {
                    from,
                    to,
                    forward,
                    budget: cap.saturating_sub(bare),
                },
                request,
                profile,
            )
            .await?;
        let frame = |encoded: &str| -> Result<u64, Refusal> {
            Ok(crate::wire::runner_reply_body(encoded)
                .map_err(|_| Refusal::transient("history reply unavailable"))?
                .len() as u64
                + FRAME_HEADER)
        };
        if fitted.is_empty() {
            // An empty page names the entry on its far side, so a reader can turn around
            // from it; it has an older cursor only if something older exists.
            let mut page = new_page();
            if forward {
                if from > first {
                    if let Some(anchor) = self.anchor_at(reference, &session, from - 1)? {
                        page.older = Some(cursor(false, from, anchor));
                    }
                }
            } else if to < end {
                if let Some(anchor) = self.anchor_at(reference, &session, to)? {
                    page.newer = Some(cursor(true, to, anchor));
                }
            }
            return encode(&page, &no_rows);
        }
        // The page keeps the entries nearest its bound: a forward page its oldest, a
        // backward page its newest. The cursor picks up what was left. `nearest[k]` is
        // the bytes of the `k` entries nearest the bound, with the commas between them.
        let n = fitted.len();
        let mut nearest = vec![0usize; n + 1];
        for k in 1..=n {
            let entry = if forward {
                &fitted[k - 1]
            } else {
                &fitted[n - k]
            };
            nearest[k] = nearest[k - 1] + entry.bytes + usize::from(k > 1);
        }
        // `max_bytes` is soft for one entry, as on `session.read` (llm-runner §4.2; §4.6
        // gives history the read's oversize and `reply_too_large` rules): an entry over
        // the cap is served alone. Only the transport frame is hard. A count too large for
        // the cap even without cursors is passed over without looking its cursors up.
        let mut k = n;
        while k > 1 && bare + nearest[k] > cap {
            k -= 1;
        }
        loop {
            let kept = if forward {
                &fitted[..k]
            } else {
                &fitted[n - k..]
            };
            let (oldest, newest) = (&kept[0].entry, &kept[k - 1].entry);
            let mut page = new_page();
            if oldest.ordinal > first {
                page.older = Some(cursor(false, oldest.ordinal, identity(oldest)?));
            }
            if newest.ordinal + 1 < end {
                page.newer = Some(cursor(true, newest.ordinal + 1, identity(newest)?));
            }
            if encode(&page, &no_rows)?.len() + nearest[k] <= cap || k == 1 {
                page.messages = kept.iter().map(|fitted| fitted.entry.clone()).collect();
                let rows = kept
                    .iter()
                    .filter_map(|fitted| Some((fitted.entry.ordinal, fitted.row.clone()?)))
                    .collect();
                let encoded = encode(&page, &rows)?;
                let framed = frame(&encoded)?;
                if framed <= FRAME_LIMIT {
                    return Ok(encoded);
                }
                if k == 1 {
                    return Err(Refusal::new(
                        errors::REPLY_TOO_LARGE,
                        "the message does not fit one transport frame",
                        Some(json!({"bytes": framed, "limit": FRAME_LIMIT,
                            "subject": {"kind": "message", "session": reference, "ordinal": oldest.ordinal}})),
                    ));
                }
            }
            k -= 1;
        }
    }

    /// The display row of history entry `entry`, whose role the index recorded as
    /// `role`. Each harness's rows project through the contract's own display rules for
    /// the session's serializer profile; the projection itself marks a tool the model
    /// provider ran (`provider_executed`, from OpenCode 2's stored `executed` flag; Pi has
    /// no such tools). The runner then fills what the stored body lacks, from what it
    /// keeps beside it.
    pub(super) fn display_row(
        &self,
        reference: &str,
        session: &SessionRecord,
        profile: &str,
        role: &str,
        entry: &HistoryEntry,
        limits: Option<&display::Limits>,
    ) -> Result<display::DisplayRow, Refusal> {
        let projected = match profile {
            crate::compaction::PI_SERIALIZER_PROFILE => display::pi(&entry.message, limits),
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE => {
                display::opencode_v2(&entry.message, limits)
            }
            crate::compaction::ANTHROPIC_SERIALIZER_PROFILE => {
                display::anthropic_messages(&entry.message, limits)
            }
            _ => display::opencode_aisdk(&entry.message, limits),
        };
        // In a session whose requests show the model a number before each message part,
        // a model sometimes starts its reply by echoing one. The served body already has
        // that number removed (`harness_content::served_message`), so the row needs no
        // cleaning here.
        let mut row =
            projected.map_err(|_| Refusal::transient("host display projection unavailable"))?;
        #[cfg(test)]
        PROBE.with(|probe| probe.borrow_mut().rows += 1);
        if role == "user" {
            let facts = self
                .store
                .snapshot(reference, |tx| tx.message_send_facts(&entry.mid))?;
            row.sender = facts.sender;
            row.client_message_id = facts.client_message_id;
            row.speaks_for = facts.marks.speaks_for;
            row.notice = facts.marks.notice;
        }
        if super::declares_group(&session.harness, groups::NOTICES) {
            row.notices = self.notices_on(reference, session, entry.ordinal, &entry.message)?;
        }
        // Only a run's own assistant replies carry that run's `rich_ui` value.
        if role == "assistant" {
            if let Some(run) = &entry.run {
                row.rich_ui = self
                    .store
                    .snapshot(reference, |tx| {
                        tx.run_summary::<super::read::RunMeta>(&run.run_id)
                    })?
                    .and_then(|run| run.rich_ui);
            }
        }
        // Call keys, schema pins (the tool definition each call ran under) and output
        // references, for OpenCode 1 and 2 rows.
        if profile == crate::compaction::SERIALIZER_PROFILE
            || profile == crate::compaction::OPENCODE2_SERIALIZER_PROFILE
        {
            self.store.snapshot(reference, |tx| {
                super::call_identity::display(tx, &entry.message, &mut row)?;
                // An OpenCode 2 reply that names no reference shows its derived empty set.
                let served = (profile == crate::compaction::OPENCODE2_SERIALIZER_PROFILE)
                    .then_some(&entry.message);
                super::output_refs::display(tx, &entry.mid, served, &mut row)
            })?;
        }
        // A Pi reply's calls: their keys, the tool definitions they ran under, and their
        // times, which are the times Pi stored the reply and each call's result entry.
        if profile == crate::compaction::PI_SERIALIZER_PROFILE && role == "assistant" {
            self.store.snapshot(reference, |tx| {
                super::call_identity::display(tx, &entry.message, &mut row)
            })?;
            let made = super::read::pi_entry_time(&entry.message);
            let answers = self.pi_answer_times(
                reference,
                &session.lineage,
                entry.ordinal,
                row.tool_calls_mut().count(),
            )?;
            for call in row.tool_calls_mut() {
                call.started_at = made;
                call.finished_at = answers.get(&call.tool_call_id).copied();
            }
        }
        Ok(row)
    }

    /// The anchor of the entry at `ordinal`, if the line still holds it.
    fn anchor_at(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinal: u64,
    ) -> Result<Option<Anchor>, Refusal> {
        Ok(self
            .store
            .snapshot(reference, |tx| tx.entry_identity(&session.lineage, ordinal))?
            .map(|(mid, digest)| Anchor {
                ordinal,
                mid,
                digest,
            }))
    }

        /// The entries of `bounds` a page can hold, oldest first, each read, projected and
    /// measured once. They are read from the page's bound outwards a run at a time, until
    /// what was read fills `bounds.budget`: the entries past that can't share the page.
    /// A run takes the entries whose stored sizes fit what is left of the budget, at
    /// least one, so the bodies read follow the bytes the page can carry rather than its
    /// count. Each entry is read through the `session.read` serializer, so bytes, run
    /// envelopes and digests cannot drift between the two methods.
    async fn history_range(
        &self,
        reference: &str,
        session: &SessionRecord,
        bounds: Bounds,
        request: &HistoryRequest,
        profile: &str,
    ) -> Result<Vec<Fitted>, Refusal> {
        let Bounds {
            from,
            to,
            forward,
            budget,
        } = bounds;
        let sizes: Vec<usize> = self.store.snapshot(reference, |tx| {
            (from..to)
                .map(|ordinal| Ok(tx.entry_size(&session.lineage, ordinal)?.unwrap_or(0)))
                .collect::<rusqlite::Result<_>>()
        })?;
        let stored = |ordinal: u64| sizes[(ordinal - from) as usize];
        let mut taken: Vec<Fitted> = Vec::new();
        // The bytes of the entries taken, with the commas between them.
        let mut used = 0usize;
        let (mut low, mut high) = (from, to);
        while low < high && (taken.is_empty() || used < budget) {
            let room = budget.saturating_sub(used + usize::from(!taken.is_empty()));
            let (start, stop) = if forward {
                let (mut stop, mut bytes) = (low, 0);
                while stop < high && (stop == low || bytes + stored(stop) <= room) {
                    bytes += stored(stop);
                    stop += 1;
                }
                (low, stop)
            } else {
                let (mut start, mut bytes) = (high, 0);
                while start > low && (start == high || bytes + stored(start - 1) <= room) {
                    bytes += stored(start - 1);
                    start -= 1;
                }
                (start, high)
            };
            let (read, blocked) = self
                .history_run(reference, session, start..stop, forward, request)
                .await?;
            let mut run = Vec::with_capacity(read.len());
            for (entry, role) in read {
                let row = match request.form() {
                    HistoryForm::Display => Some(self.display_row(
                        reference,
                        session,
                        profile,
                        &role,
                        &entry,
                        request.limits.as_ref(),
                    )?),
                    _ => None,
                };
                let bytes = match &row {
                    Some(row) => serde_json::to_string(&display::DisplayEntry::from_history(
                        &entry,
                        row.clone(),
                    )),
                    None => serde_json::to_string(&entry),
                }
                .map_err(|_| Refusal::transient("history entry unavailable"))?
                .len();
                used += bytes + usize::from(!taken.is_empty() || !run.is_empty());
                run.push(Fitted { entry, row, bytes });
            }
            let empty = run.is_empty();
            if forward {
                taken.extend(run);
            } else {
                taken.splice(0..0, run);
            }
            match blocked {
                // The entry nearest the bound is too large for a frame: the page is refused.
                Some(refusal) if taken.is_empty() => return Err(refusal),
                // The page ends before an entry too large for a frame.
                Some(_) => break,
                None if empty => break,
                None => {}
            }
            if forward {
                low = stop;
            } else {
                high = start;
            }
        }
        Ok(taken)
    }

    /// The entries with ordinals in `ordinals` as `session.read` serves them, each with
    /// the role the index recorded: the run of them nearest the page's bound. An entry
    /// too large for one transport frame ends that run, as it ends a `session.read` page:
    /// a forward run stops before it, and a backward run keeps only the entries after it.
    /// The refusal for that entry comes back beside the run, for a page with no entry
    /// nearer its bound to serve instead.
    async fn history_run(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinals: std::ops::Range<u64>,
        forward: bool,
        request: &HistoryRequest,
    ) -> Result<(Vec<(HistoryEntry, String)>, Option<Refusal>), Refusal> {
        let to = ordinals.end;
        let mut out = Vec::new();
        let mut blocked = None;
        let mut next = ordinals.start;
        while next < to {
            #[cfg(test)]
            self.probe_history_read(reference);
            // The read serializer, so bytes, run envelopes and digests cannot drift
            // between `session.read` and `session.history`. History entries carry no
            // run stamp or display facts, but do carry the sender and display marks of
            // the send that wrote them; a display row takes its run's stamp separately.
            let page = match self
                .page(
                    reference,
                    session,
                    ReadMode::Range { from_ordinal: next },
                    (to - next) as usize,
                    MAX_BYTES_MAXIMUM as usize,
                    request.media.unwrap_or_default(),
                    super::read::ReadOptions {
                        senders: super::declares_group(&session.harness, groups::MESSAGE_SENDERS),
                        display_rows: request.form() == HistoryForm::Display,
                        ..super::read::ReadOptions::default()
                    },
                )
                .await
            {
                Ok(page) => page,
                // The read refuses an entry too large for a frame only when it is the
                // first one it would serve, so the refusal names the entry at `next` or
                // the first after it.
                Err(refusal) if refusal.code == errors::REPLY_TOO_LARGE => {
                    if forward {
                        return Ok((out, Some(refusal)));
                    }
                    let at = refusal
                        .detail
                        .as_ref()
                        .and_then(|detail| detail["subject"]["ordinal"].as_u64())
                        .unwrap_or(next)
                        .max(next);
                    out.clear();
                    blocked = Some(refusal);
                    next = at + 1;
                    continue;
                }
                Err(refusal) => return Err(refusal),
            };
            let page: Value = serde_json::from_str(&page)
                .map_err(|_| Refusal::transient("history page unavailable"))?;
            let messages = page["messages"].as_array().cloned().unwrap_or_default();
            if messages.is_empty() {
                break;
            }
            for message in messages {
                let message: ReadMessage = serde_json::from_value(message)
                    .map_err(|_| Refusal::transient("history entry unavailable"))?;
                if message.ordinal >= to {
                    return Ok((out, blocked));
                }
                next = message.ordinal + 1;
                let role = message.role.clone().unwrap_or_default();
                let entry = HistoryEntry::from_read(message)
                    .ok_or_else(|| Refusal::transient("history entry has no creation time"))?;
                #[cfg(test)]
                PROBE.with(|probe| probe.borrow_mut().entries += 1);
                out.push((entry, role));
            }
        }
        Ok((out, blocked))
    }

    /// For tests: note on this thread whether the session's lock was free when a history
    /// read went to read entries.
    #[cfg(test)]
    fn probe_history_read(&self, reference: &str) {
        let free = self.try_lock(reference).is_some();
        PROBE.with(|probe| probe.borrow_mut().lock_free.push(free));
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, owner, Fixture};
    use super::*;
    use store::entries::EntryInput;
    use store::entries::SourceCheckpoint;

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
        // No sender ever enters a stored body. A default read carries none beside it
        // either; raw history entries carry it beside the body (llm-runner 0.8.11).
        for method in ["session.read", "session.history"] {
            let raw = f.call(&owner(), method, json!({})).await.unwrap();
            let entries = raw["messages"].as_array().unwrap();
            assert!(
                entries
                    .iter()
                    .all(|entry| entry["message"].get("sender").is_none()
                        && entry["message"]["info"].get("sender").is_none()),
                "{raw}"
            );
            let senders: Vec<&Value> = entries.iter().map(|entry| &entry["sender"]).collect();
            if method == "session.read" {
                assert!(senders.iter().all(|sender| sender.is_null()), "{raw}");
            } else {
                assert_eq!(
                    senders,
                    [&json!("prefrontal-core"), &json!("aft"), &Value::Null],
                    "{raw}"
                );
            }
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

    /// A session holding a prompt, its answer and assistant steps through ordinal
    /// `count`, each step named after its ordinal; the host holds the same rows.
    async fn seeded(count: u64) -> Fixture {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"start"}),
        )
        .await
        .unwrap();
        f.confirm_step().await;
        f.host.answer(&f.host.only(), "answer", None);
        f.observe(&owner().session_ref().unwrap()).await;
        seed(&f, count);
        f
    }

    fn seed(f: &Fixture, count: u64) {
        let key = owner().session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        f.runner
            .store
            .write(&key, |tx| {
                let start = tx.entry_catalog(&session.lineage)?.end;
                for ordinal in start..=count {
                    let mid = format!("seed-{ordinal}");
                    let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop"},
                        "parts":[{"id":format!("part-{ordinal}"),"type":"text","text":format!("step {ordinal}")}]}).to_string();
                    tx.append_entries(
                        &session.lineage,
                        &[EntryInput {
                            mid: &mid, raw: &raw, written_at: ordinal, role: "assistant", parent_mid: None,
                            origin: "host", host_semantic_digest: "seed", entry_digest: &format!("digest-{ordinal}"),
                            run_id: None, delivered_as: None, anchor_mid: None, tag_rendered: false,
                        }],
                        SourceCheckpoint::default(),
                    )?;
                    f.host.push_raw(&raw);
                }
                Ok(())
            })
            .unwrap();
    }

    async fn history(f: &Fixture, params: Value) -> Result<Value, Refusal> {
        f.call(&owner(), "session.history", params).await
    }

    /// What the history reads on this thread did since the last call.
    fn probe() -> HistoryProbe {
        PROBE.with(|probe| std::mem::take(&mut *probe.borrow_mut()))
    }

    /// A session this runner holds no record of has an empty history, which holds no
    /// position: its newest page is empty, but a cursor that doesn't parse is still
    /// refused `invalid_params`, one that does is expired, and a seek by id or ordinal is
    /// refused as it would be on any history without that entry.
    #[tokio::test]
    async fn an_unwritten_session_still_checks_its_cursor_and_seeks() {
        let f = fixture();
        let newest = history(&f, json!({})).await.unwrap();
        assert_eq!(ordinals(&newest), Vec::<u64>::new());
        let cursor = HistoryCursor {
            session: owner().session_ref().unwrap(),
            history_version: 0,
            forward: false,
            at: 3,
            anchor: Anchor {
                ordinal: 3,
                mid: "gone".into(),
                digest: "digest".into(),
            },
        }
        .encode();
        for (params, code) in [
            (json!({"cursor": "not a cursor"}), errors::INVALID_PARAMS),
            (json!({"cursor": cursor}), errors::CURSOR_EXPIRED),
            (json!({"from_mid": "unknown"}), errors::UNKNOWN_MID),
            (json!({"before_mid": "unknown"}), errors::UNKNOWN_MID),
            (json!({"from_ordinal": 0}), errors::UNKNOWN_ORDINAL),
            (json!({"before_ordinal": 9}), errors::UNKNOWN_ORDINAL),
        ] {
            let answer = history(&f, params.clone()).await;
            assert_eq!(
                answer.as_ref().map_err(|refusal| refusal.code.as_str()),
                Err(code),
                "{params}: {answer:?}"
            );
        }
    }

    /// A history read takes the session's lock only to wake the session and read the
    /// page's bounds. The session's next model request, a send or another read doesn't
    /// wait while the page's entries are read.
    #[tokio::test]
    async fn a_history_read_reads_its_entries_with_the_session_lock_free() {
        let f = seeded(20).await;
        probe();
        for params in [
            json!({"limit": 5}),
            json!({"from_ordinal": 3, "limit": 5}),
            json!({"limit": 5, "form": "display"}),
        ] {
            history(&f, params.clone()).await.unwrap();
            let reads = probe().lock_free;
            assert!(
                !reads.is_empty() && reads.iter().all(|free| *free),
                "{params}: lock free at each read: {reads:?}"
            );
        }
    }

    /// A page over its byte cap is cut to fit once: only the entries the cap can hold
    /// (and one past them) are read, and each is projected once, however many the
    /// request's limit names.
    #[tokio::test]
    async fn a_capped_history_page_reads_and_projects_each_entry_once() {
        let f = seeded(60).await;
        probe();
        let page = history(&f, json!({"limit": 50, "max_bytes": 1, "form": "display"}))
            .await
            .unwrap();
        assert_eq!(ordinals(&page), [60]);
        let done = probe();
        assert!(done.entries <= 2, "entries read: {done:?}");
        assert_eq!(done.rows, done.entries, "rows projected: {done:?}");
        let page = history(&f, json!({"from_ordinal": 5, "limit": 50, "max_bytes": 1}))
            .await
            .unwrap();
        assert_eq!(ordinals(&page), [5]);
        assert!(probe().entries <= 2);
        // A cap that holds a few entries reads about that many, not the limit's fifty.
        let one = history(&f, json!({"limit": 1})).await.unwrap().to_string().len() as u64;
        probe();
        let page = history(&f, json!({"limit": 50, "max_bytes": one * 3}))
            .await
            .unwrap();
        let served = ordinals(&page).len();
        assert!((2..10).contains(&served), "{page}");
        let done = probe();
        assert!(done.entries < 25, "{served} served: {done:?}");
    }

    /// An entry too large for one transport frame ends a page before it, as on
    /// `session.read`, when the page has entries nearer its bound; the page that would
    /// start with it is refused `reply_too_large`, naming it.
    #[tokio::test]
    async fn a_page_ends_before_an_entry_too_large_for_a_frame() {
        let f = seeded(10).await;
        let key = owner().session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        let raw = json!({"info":{"id":"seed-huge","role":"assistant","time":{"created":11,"completed":11},"finish":"stop"},
            "parts":[{"id":"part-huge","type":"text","text":"x".repeat(FRAME_LIMIT as usize)}]})
        .to_string();
        f.runner
            .store
            .write(&key, |tx| {
                tx.append_entries(
                    &session.lineage,
                    &[EntryInput {
                        mid: "seed-huge",
                        raw: &raw,
                        written_at: 11,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "digest-huge",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )
            })
            .unwrap();
        f.host.push_raw(&raw);
        seed(&f, 14);
        let newest = history(&f, json!({"limit": 10})).await.unwrap();
        assert_eq!(ordinals(&newest), [12, 13, 14]);
        let refused = history(&f, json!({"cursor": newest["older"], "limit": 10}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
        assert_eq!(refused.detail.unwrap()["subject"]["ordinal"], 11);
        let forward = history(&f, json!({"from_ordinal": 8, "limit": 10}))
            .await
            .unwrap();
        assert_eq!(ordinals(&forward), [8, 9, 10]);
        let refused = history(&f, json!({"cursor": forward["newer"], "limit": 10}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
    }

    fn ordinals(page: &Value) -> Vec<u64> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["ordinal"].as_u64().unwrap())
            .collect()
    }

    /// Every entry carries its ordinal from 1, and walking the cursors back from the
    /// newest page and forward again covers the session without overlap or gap.
    #[tokio::test]
    async fn cursors_cover_every_entry_from_one_without_overlap_or_gap() {
        let f = seeded(20).await;
        let newest = history(&f, json!({"limit": 5})).await.unwrap();
        assert_eq!(ordinals(&newest), [16, 17, 18, 19, 20]);
        assert!(newest.get("newer").is_none(), "{newest}");
        let mut back = ordinals(&newest);
        let mut page = newest;
        while let Some(older) = page.get("older").cloned() {
            page = history(&f, json!({"cursor": older, "limit": 5}))
                .await
                .unwrap();
            back.splice(0..0, ordinals(&page));
        }
        assert_eq!(back, (1..=20).collect::<Vec<_>>());
        let mut forward = ordinals(&page);
        while let Some(newer) = page.get("newer").cloned() {
            page = history(&f, json!({"cursor": newer, "limit": 5}))
                .await
                .unwrap();
            forward.extend(ordinals(&page));
        }
        assert_eq!(forward, (1..=20).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn seeks_by_id_and_ordinal_are_inclusive_forward_and_exclusive_backward() {
        let f = seeded(20).await;
        let first = history(&f, json!({"from_ordinal": 0, "limit": 3}))
            .await
            .unwrap();
        assert_eq!(ordinals(&first), [1, 2, 3], "0 aliases the first entry");
        let from = history(&f, json!({"from_mid": "seed-10", "limit": 3}))
            .await
            .unwrap();
        assert_eq!(ordinals(&from), [10, 11, 12]);
        let before = history(&f, json!({"before_mid": "seed-10", "limit": 3}))
            .await
            .unwrap();
        assert_eq!(ordinals(&before), [7, 8, 9]);
        let at_start = history(&f, json!({"before_ordinal": 1})).await.unwrap();
        assert_eq!(ordinals(&at_start), Vec::<u64>::new());
        assert!(at_start.get("older").is_none(), "{at_start}");
        let after = history(&f, json!({"cursor": at_start["newer"], "limit": 2}))
            .await
            .unwrap();
        assert_eq!(ordinals(&after), [1, 2]);
        for (params, code) in [
            (json!({"from_ordinal": 21}), errors::UNKNOWN_ORDINAL),
            (json!({"before_ordinal": 99}), errors::UNKNOWN_ORDINAL),
            (json!({"from_mid": "msg_none"}), errors::UNKNOWN_MID),
            (
                json!({"from_mid": "seed-3", "from_ordinal": 3}),
                errors::INVALID_PARAMS,
            ),
            (json!({"cursor": "not a cursor"}), errors::INVALID_PARAMS),
        ] {
            assert_eq!(
                history(&f, params.clone()).await.unwrap_err().code,
                code,
                "{params}"
            );
        }
    }

    /// A byte cap keeps the entries nearest the page's bound, and the cursor picks up
    /// exactly what was left out.
    #[tokio::test]
    async fn a_byte_cap_keeps_the_nearest_entries_and_the_cursor_resumes_there() {
        let f = seeded(20).await;
        // The size of a one-entry page as the runner encodes it, before it is wrapped
        // in the reply; a cap just above it leaves room for exactly that entry.
        let size = |params: Value| {
            let f = &f;
            async move {
                let body = json!({"method": "session.history", "params": params}).to_string();
                f.runner
                    .dispatch(&owner(), body.as_bytes())
                    .await
                    .unwrap()
                    .len() as u64
            }
        };
        let newest_one = size(json!({"limit": 1})).await;
        let capped = history(&f, json!({"limit": 5, "max_bytes": newest_one + 10}))
            .await
            .unwrap();
        assert_eq!(ordinals(&capped), [20]);
        let older = history(&f, json!({"cursor": capped["older"], "limit": 2}))
            .await
            .unwrap();
        assert_eq!(ordinals(&older), [18, 19]);
        let forward_one = size(json!({"from_ordinal": 5, "limit": 1})).await;
        let forward = history(
            &f,
            json!({"from_ordinal": 5, "limit": 5, "max_bytes": forward_one + 10}),
        )
        .await
        .unwrap();
        assert_eq!(ordinals(&forward), [5]);
        let next = history(&f, json!({"cursor": forward["newer"], "limit": 2}))
            .await
            .unwrap();
        assert_eq!(ordinals(&next), [6, 7]);
    }

    /// `max_bytes` is soft for one entry, as on `session.read`: an entry larger than the
    /// cap is served alone, with a cursor to the entries past it, forward and backward. An
    /// entry too large for one transport frame is still refused `reply_too_large`, and the
    /// refusal names it.
    #[tokio::test]
    async fn an_entry_over_the_byte_cap_is_served_alone_but_one_over_the_frame_is_refused() {
        let f = seeded(10).await;
        let forward = history(&f, json!({"from_ordinal": 5, "limit": 5, "max_bytes": 1}))
            .await
            .unwrap();
        assert_eq!(ordinals(&forward), [5]);
        let next = history(&f, json!({"cursor": forward["newer"], "limit": 2}))
            .await
            .unwrap();
        assert_eq!(ordinals(&next), [6, 7]);
        let newest = history(&f, json!({"limit": 5, "max_bytes": 1}))
            .await
            .unwrap();
        assert_eq!(ordinals(&newest), [10]);
        let older = history(&f, json!({"cursor": newest["older"], "limit": 2}))
            .await
            .unwrap();
        assert_eq!(ordinals(&older), [8, 9]);

        let key = owner().session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        let raw = json!({"info":{"id":"seed-huge","role":"assistant","time":{"created":11,"completed":11},"finish":"stop"},
            "parts":[{"id":"part-huge","type":"text","text":"x".repeat(FRAME_LIMIT as usize)}]})
        .to_string();
        f.runner
            .store
            .write(&key, |tx| {
                tx.append_entries(
                    &session.lineage,
                    &[EntryInput {
                        mid: "seed-huge",
                        raw: &raw,
                        written_at: 11,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "digest-huge",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )
            })
            .unwrap();
        f.host.push_raw(&raw);
        let refused = history(&f, json!({"from_ordinal": 11, "limit": 1}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
        let detail = refused.detail.unwrap();
        assert_eq!(detail["limit"], FRAME_LIMIT);
        assert_eq!(detail["subject"]["ordinal"], 11, "{detail}");
    }

    /// A cursor survives appends and a rewrite that leaves its entry untouched, and
    /// expires when its entry changed or it names another session.
    #[tokio::test]
    async fn a_cursor_expires_only_when_its_entry_changed() {
        let mut f = seeded(20).await;
        let newest = history(&f, json!({"limit": 5})).await.unwrap();
        let older = newest["older"].clone();
        seed(&f, 25);
        let page = history(&f, json!({"cursor": older.clone(), "limit": 5}))
            .await
            .unwrap();
        assert_eq!(
            ordinals(&page),
            [11, 12, 13, 14, 15],
            "an append moved the cursor"
        );
        let key = owner().session_ref().unwrap();
        // A rewrite moves the session to a new line of the same entries, which raises
        // its history version, and then changes one entry's stored checksum there. The
        // restart drops the runner's cached session record.
        let rewrite = |f: &mut Fixture, sql: &str| {
            f.runner
                .store
                .write(&key, |tx| {
                    let mut session: SessionRecord = tx.session()?.unwrap();
                    let line = format!("{}-rewritten", session.lineage);
                    tx.copy_lineage(&session.lineage, &line)?;
                    session.lineage = line;
                    tx.put_session(&session, 1)
                })
                .unwrap();
            f.store.with_conn(|conn| conn.execute(sql, [])).unwrap();
            f.restart();
        };
        // A rewrite above the cursor's entry (ordinal 16) leaves it valid.
        rewrite(
            &mut f,
            "UPDATE harness_runner_entry SET entry_digest='changed' WHERE ordinal=24",
        );
        let page = history(&f, json!({"cursor": older.clone(), "limit": 5}))
            .await
            .unwrap();
        assert_eq!(ordinals(&page), [11, 12, 13, 14, 15]);
        // Changing the entry it was minted next to expires it.
        rewrite(
            &mut f,
            "UPDATE harness_runner_entry SET entry_digest='changed' WHERE ordinal=16",
        );
        let error = history(&f, json!({"cursor": older, "limit": 5}))
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::CURSOR_EXPIRED);
        let mut foreign: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(newest["older"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        foreign["session"] = json!("another-session");
        let foreign = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&foreign).unwrap());
        let error = history(&f, json!({"cursor": foreign})).await.unwrap_err();
        assert_eq!(error.code, errors::CURSOR_EXPIRED);
    }

    /// Moves the session to a new line of its entries with the entry at `ordinal`
    /// changed there, through the store's own move, which raises the history version and
    /// records what the move changed. The restart drops the runner's cached record.
    fn move_changing(f: &mut Fixture, ordinal: u64) {
        let key = owner().session_ref().unwrap();
        let line = f
            .runner
            .store
            .write(&key, |tx| {
                let session: SessionRecord = tx.session()?.unwrap();
                let line = format!("{}-moved", session.lineage);
                tx.copy_lineage(&session.lineage, &line)?;
                Ok(line)
            })
            .unwrap();
        f.store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE harness_runner_entry SET entry_digest=entry_digest||'+' WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    rusqlite::params![key, line, ordinal],
                )
            })
            .unwrap();
        f.runner
            .store
            .write(&key, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.lineage = line.clone();
                tx.put_session(&session, 1)
            })
            .unwrap();
        f.restart();
    }

    /// A rewrite that changes an entry older than a cursor's anchor, and leaves the
    /// anchor as it was, expires the cursor (llm-runner §4.6): the walk it would continue
    /// is no longer the history it started on. Forward cursors too.
    #[tokio::test]
    async fn a_cursor_expires_when_a_rewrite_changes_an_entry_older_than_its_anchor() {
        let mut f = seeded(20).await;
        let newest = history(&f, json!({"limit": 5})).await.unwrap();
        let older = newest["older"].clone();
        let first = history(&f, json!({"from_ordinal": 1, "limit": 8}))
            .await
            .unwrap();
        let newer = first["newer"].clone();
        move_changing(&mut f, 3);
        for cursor in [older, newer] {
            let error = history(&f, json!({"cursor": cursor, "limit": 5}))
                .await
                .unwrap_err();
            assert_eq!(error.code, errors::CURSOR_EXPIRED);
        }
    }

    /// A rewrite that changes only entries newer than a cursor's anchor leaves the cursor
    /// valid, through any number of such rewrites; one that changes an older entry later
    /// still expires it.
    #[tokio::test]
    async fn a_cursor_survives_rewrites_that_change_only_newer_entries() {
        let mut f = seeded(20).await;
        let newest = history(&f, json!({"limit": 5})).await.unwrap();
        let older = newest["older"].clone();
        move_changing(&mut f, 18);
        move_changing(&mut f, 20);
        let page = history(&f, json!({"cursor": older.clone(), "limit": 5}))
            .await
            .unwrap();
        assert_eq!(ordinals(&page), [11, 12, 13, 14, 15]);
        move_changing(&mut f, 15);
        let error = history(&f, json!({"cursor": older, "limit": 5}))
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::CURSOR_EXPIRED);
    }

    /// A store restored from another copy can be back at the history version a cursor
    /// names while holding a different entry where the cursor's was. The cursor expires
    /// then too, rather than paging on from an entry that isn't the one it was minted
    /// beside.
    #[tokio::test]
    async fn a_cursor_expires_when_its_entry_differs_at_its_own_version() {
        let f = seeded(20).await;
        let newest = history(&f, json!({"limit": 5})).await.unwrap();
        let older = newest["older"].clone();
        let key = owner().session_ref().unwrap();
        let before = f.runner.session(&key).unwrap().unwrap().history_version;
        f.store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE harness_runner_entry SET entry_digest='restored' WHERE session_ref=?1 AND ordinal=16",
                    [&key],
                )
            })
            .unwrap();
        assert_eq!(
            f.runner.session(&key).unwrap().unwrap().history_version,
            before
        );
        let error = history(&f, json!({"cursor": older, "limit": 5}))
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::CURSOR_EXPIRED);
    }

    /// A tool the model provider ran itself, such as a hosted web search, is stored by
    /// OpenCode 2 with its tool item marked `executed: true`. Its display row says so on
    /// both the call and the result (`provider_executed`), so a reader knows the result
    /// text isn't something the model read as a tool result. A tool the runner ran carries
    /// no flag, and the call keys the runner adds leave the flag as it is.
    #[tokio::test]
    async fn an_opencode2_tool_the_provider_ran_is_marked_on_its_display_row() {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"a"}),
        )
        .await
        .unwrap();
        let reference = owner().session_ref().unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.harness = crate::opencode2::HARNESS.into();
        let stored = json!({"id":"msg_a","type":"assistant","finish":"stop",
            "time":{"created":1,"completed":3},"model":{"providerID":"openai","id":"gpt-5"},
            "content":[
                {"type":"tool","id":"ws_1","name":"web_search","executed":true,
                    "state":{"status":"completed","input":{"query":"news"},
                        "content":[{"type":"text","text":"search results"}]},
                    "time":{"created":1,"ran":1,"completed":2}},
                {"type":"tool","id":"call_2","name":"read",
                    "state":{"status":"completed","input":{"path":"a.txt"},
                        "content":[{"type":"text","text":"file"}]},
                    "time":{"created":2,"ran":2,"completed":3}},
                {"type":"text","text":"done"}]});
        let entry = HistoryEntry::new(2, "msg_a", 1, stored);
        let row = f
            .runner
            .display_row(
                &reference,
                &session,
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                "assistant",
                &entry,
                None,
            )
            .unwrap();
        let parts = serde_json::to_value(&row).unwrap()["parts"].clone();
        let shown: Vec<(Value, Value, Value)> = parts
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| matches!(part["type"].as_str(), Some("tool_call" | "tool_result")))
            .map(|part| {
                (
                    part["type"].clone(),
                    part["tool_call_id"].clone(),
                    part["provider_executed"].clone(),
                )
            })
            .collect();
        assert_eq!(
            shown,
            [
                (json!("tool_call"), json!("ws_1"), json!(true)),
                (json!("tool_result"), json!("ws_1"), json!(true)),
                (json!("tool_call"), json!("call_2"), Value::Null),
                (json!("tool_result"), json!("call_2"), Value::Null),
            ],
            "{parts}"
        );
        assert_eq!(parts[0]["call_key"], "msg_a/ws_1", "{parts}");
    }

    /// `session.history` serves the same entries, ordinals and bytes as `session.read`.
    #[tokio::test]
    async fn history_entries_match_the_read_of_the_same_messages() {
        let f = seeded(8).await;
        let read = f
            .call(&owner(), "session.read", json!({"from_ordinal": 1}))
            .await
            .unwrap();
        let history = history(&f, json!({"from_ordinal": 1, "limit": 50}))
            .await
            .unwrap();
        let reads: Vec<ReadMessage> = serde_json::from_value(read["messages"].clone()).unwrap();
        let entries: Vec<HistoryEntry> =
            serde_json::from_value(history["messages"].clone()).unwrap();
        assert_eq!(reads.len(), entries.len());
        for (read, entry) in reads.iter().zip(&entries) {
            assert!(entry.matches_read(read), "{entry:?} against {read:?}");
        }
        assert_eq!(read["history_version"], history["history_version"]);
        assert_eq!(read["incarnation"], history["incarnation"]);
    }
}
