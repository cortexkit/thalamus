//! `session.history`, as `cortexkit-role-llm-runner`'s contract defines it. Every entry
//! of the active path is numbered when it is stored, from ordinal 1, so a history page is
//! a range of the runner's own index: the same entries, ordinals and bytes
//! `session.read` serves, with backward navigation and opaque cursors. Bodies come from
//! the harness's own store, through the same reader as `session.read`.
use super::closed::read::{not_requested, Form, Members, Named, Span as ClosedSpan};
use super::harness_move::border::Border;
use super::read::sealed_first::{self, Asked};
use super::read::{FRAME_HEADER, FRAME_LIMIT};
use super::store::moved_messages::Beside;
use super::*;
#[cfg(any(test, feature = "test-seams"))]
use crate::sqlite_integer::sql_i64;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPage},
    history::{HistoryEntry, HistoryForm, HistoryMode, HistoryPage, HistoryRequest},
    read::{MediaMode, ReadMessage, ReadMode},
};

const PAGE_LIMIT: usize = 200;
const HISTORY_RETRIES: usize = 3;

pub(super) fn history_changing() -> Refusal {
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
pub(super) fn unknown_ordinal() -> Refusal {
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

/// The digest of an anchor that stands for the chat's border: the cursor names closed messages,
/// which never change, so it holds as long as the chat has this border.
const SEALED: &str = "sealed";

fn sealed_anchor(border: &Border) -> Anchor {
    Anchor {
        ordinal: border.ordinal,
        mid: border.mid.clone(),
        digest: SEALED.to_owned(),
    }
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

/// The attempts to read a history that isn't rewritten meanwhile.
#[derive(Default)]
pub(super) struct Steady {
    attempts: usize,
    version: Option<u64>,
}

/// One entry read for a page: the entry, its display row when the page is in display
/// form, and its bytes in the page's form.
struct Fitted {
    entry: HistoryEntry,
    row: Option<display::DisplayRow>,
    bytes: usize,
}

struct HistoryRead {
    entry: HistoryEntry,
    /// The entry as `session.read` has it, without the message, for a reader of its facts.
    raw: Option<Box<ReadMessage>>,
    row: Option<Result<display::DisplayRow, Refusal>>,
}

struct HistoryReader<'a> {
    request: &'a HistoryRequest,
    profile: &'a str,
    neutral_roles: bool,
    /// Only the facts beside each message are wanted, and its display row.
    facts: bool,
}

/// A message's display row, and whether display pages leave the message out.
struct Projected {
    row: Result<display::DisplayRow, Refusal>,
    /// An empty reply that ended with an abort. Pages leave it out when a submitted result ended
    /// the run that way.
    empty_abort: bool,
    /// Words that Claude Code may have written itself. Pages leave them out unless a model said
    /// them.
    unspoken: bool,
}

/// Rows projected from the original message, before encoding the intermediate page with
/// media refs. The display profile supplies its own reference fields and part keys.
pub(super) struct DisplayRows<'a> {
    profile: &'a str,
    limits: Option<&'a display::Limits>,
    projected: BTreeMap<u64, Projected>,
}

impl DisplayRows<'_> {
    pub(super) fn project(
        &mut self,
        runner: &Runner,
        reference: &str,
        session: &SessionRecord,
        read: &super::read::Entry<'_>,
        message: Value,
        moved: Option<&Beside>,
    ) {
        let empty_abort = store::entry_codec::pi_delivery::empty_abort(&message);
        let unspoken = session.harness == super::host::CLAUDE_CODE
            && store::entry_codec::anthropic::reads_as_unspoken(&message);
        let mut entry = HistoryEntry::new(read.ordinal, read.mid, read.written_at, message);
        entry.run.clone_from(&read.run);
        let row = match moved {
            Some(beside) => runner.moved_display_row(
                reference,
                session,
                self.profile,
                read.role,
                &entry,
                self.limits,
                beside,
            ),
            None => runner.display_row(
                reference,
                session,
                self.profile,
                read.role,
                &entry,
                self.limits,
            ),
        };
        let row = row.and_then(|mut row| {
            super::read::sealed::bind_display(reference, read, &mut row)?;
            row.runner_entry.clone_from(&read.runner_entry);
            row.reply_method = read.reply_method;
            row.turn_end_word.clone_from(&read.turn_end_word);
            Ok(row)
        });
        let projected = Projected {
            row,
            empty_abort,
            unspoken,
        };
        self.projected.insert(read.ordinal, projected);
    }
}

/// What a test learns about the work the history reads on its thread did.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Debug, Default)]
struct HistoryProbe {
    /// For each read of entries, whether the session's lock was free then.
    lock_free: Vec<bool>,
    /// History entries made from what was read.
    entries: usize,
    /// Display rows projected.
    rows: usize,
}

#[cfg(any(test, feature = "test-seams"))]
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
        HistoryMode::Newest => {
            Ok(
                serde_json::to_string(&HistoryPage::new(version, incarnation, Vec::new()))
                    .expect("page is JSON"),
            )
        }
        HistoryMode::Cursor(text) => {
            HistoryCursor::decode(text)?;
            Err(expired_cursor())
        }
        HistoryMode::FromMid(_) | HistoryMode::BeforeMid(_) => Err(unknown_mid()),
        HistoryMode::FromOrdinal(_) | HistoryMode::BeforeOrdinal(_) => Err(unknown_ordinal()),
    }
}

impl Runner {
    pub async fn history(&self, binding: &Binding, params: &Value) -> Result<String, Refusal> {
        let (params, asked) = self.sealed_asked(params)?;
        let request: HistoryRequest = decode_strict(
            &params,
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
        super::read::check_media_refs(request.media, super::groups_for_harness(binding.harness()))?;
        let reference = binding.session_ref()?;
        let mut steady = Steady::default();
        while let Some(mut guard) = self.steady(&reference, &mut steady).await? {
            let neutral_roles = binding.neutral_roles;
            let page = self
                .history_attempt(&reference, &request, asked, neutral_roles, &mut guard)
                .await;
            drop(guard);
            if self.was_steady(&reference, &steady)? {
                return page;
            }
        }
        Err(history_changing())
    }

    /// Begin the next attempt to read a history that isn't rewritten meanwhile, or `None` after
    /// too many. The lock is held while the session is woken and the page's bounds are read; the
    /// attempt lets it go before it reads any entry.
    pub(super) async fn steady(
        &self,
        reference: &str,
        steady: &mut Steady,
    ) -> Result<Option<Option<super::session_lock::SessionGuard>>, Refusal> {
        use std::sync::atomic::Ordering;
        if steady.attempts > HISTORY_RETRIES {
            self.history_changing_refusals
                .fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        if steady.attempts > 0 {
            self.history_read_retries.fetch_add(1, Ordering::Relaxed);
        }
        steady.attempts += 1;
        let guard = self.lock(reference).await;
        steady.version = self.session(reference)?.map(|s| s.history_version);
        Ok(Some(Some(guard)))
    }

    /// Whether the history is still the one that the attempt began with. Only a rewrite moves
    /// ordinals. Appends and notices can progress while a page is read without restarting the
    /// request.
    pub(super) fn was_steady(&self, reference: &str, steady: &Steady) -> Result<bool, Refusal> {
        Ok(self.session(reference)?.map(|s| s.history_version) == steady.version)
    }

    async fn history_attempt(
        &self,
        reference: &str,
        request: &HistoryRequest,
        asked: Asked,
        neutral_roles: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<String, Refusal> {
        let Some((session, bounds)) = self.history_line(reference, guard).await? else {
            let mode = request.mode().map_err(Refusal::invalid)?;
            let mut page = unwritten_history(mode, self.unwritten_identity(reference))?;
            sealed_first::say(&mut page, asked.through(None));
            return Ok(page);
        };
        let ends = self.sealed_ends(reference, &session, bounds.0, asked)?;
        let mut ends = ends.into_iter().peekable();
        while let Some(border) = ends.next() {
            let page = self
                .history_page(
                    reference,
                    request,
                    asked,
                    neutral_roles,
                    &session,
                    bounds,
                    border,
                )
                .await;
            if !(ends.peek().is_some() && sealed_first::harness_stands_in(reference, &page)) {
                return page;
            }
        }
        Err(Refusal::transient("history page unavailable"))
    }

    /// The session as its history is read: with the numbers of the first message that the harness
    /// has and of the one after the newest. `None` for a session without a record. The role gate
    /// already admitted this caller (the owner, a plan-named reader, or the session's
    /// compaction provider), as it does for `session.read`.
    pub(super) async fn history_line(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<(SessionRecord, (u64, u64))>, Refusal> {
        let Some(session) = self.session(reference)? else {
            return Ok(None);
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
        Ok(Some((session, (catalog.first_ordinal, catalog.end))))
    }

    /// The page of a history whose messages up to `border` are answered from sealed files, and
    /// whose other messages, from `first` up to but not including `end`, the harness has.
    #[allow(clippy::too_many_arguments)]
    async fn history_page(
        &self,
        reference: &str,
        request: &HistoryRequest,
        asked: Asked,
        neutral_roles: bool,
        session: &SessionRecord,
        (first, end): (u64, u64),
        border: Option<Border>,
    ) -> Result<String, Refusal> {
        let sealed_through = asked.through(border.as_ref());
        // The harness can have sealed messages, too.
        let first = border
            .as_ref()
            .map_or(first, |border| first.max(border.ordinal + 1));
        let limit = request.limit.unwrap_or(50).clamp(1, PAGE_LIMIT as u64);
        let cap = request
            .max_bytes
            .unwrap_or(MAX_BYTES_DEFAULT)
            .min(MAX_BYTES_MAXIMUM) as usize;
        let mode = request.mode().map_err(Refusal::invalid)?;
        // An ordinal this runner assigned and still holds.
        let held = |ordinal: u64| ordinal >= first && ordinal < end;
        // A closed message, or the place right after the newest one.
        let closed = |ordinal: u64| border.as_ref().is_some_and(|b| ordinal <= b.ordinal);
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
                let sealed = cursor.anchor.digest == SEALED;
                let holds = if sealed {
                    self.sealed_anchor_holds(reference, session, border.as_ref(), &cursor.anchor)?
                } else {
                    self.store.snapshot(reference, |tx| {
                        tx.entry_identity(&session.lineage, cursor.anchor.ordinal)
                    })? == Some((cursor.anchor.mid.clone(), cursor.anchor.digest.clone()))
                };
                if !holds {
                    return Err(expired_cursor());
                }
                // A rewrite since then may have changed an entry older than the anchor
                // and left the anchor as it was. One that changed only newer entries, or
                // nothing, leaves the cursor valid.
                if !sealed
                    && cursor.history_version != session.history_version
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
            HistoryMode::FromMid(mid) | HistoryMode::BeforeMid(mid) => {
                let held = self
                    .store
                    .snapshot(reference, |tx| tx.entry_ordinal(&session.lineage, mid))?;
                let at = match (held, &border) {
                    (Some(ordinal), _) => ordinal,
                    (None, None) => return Err(unknown_mid()),
                    (None, Some(border)) => {
                        self.closed_named(reference, border, Named::Mid(mid))
                            .await?
                            .ok_or_else(unknown_mid)?
                            .closed
                            .entry
                            .ordinal
                    }
                };
                if matches!(mode, HistoryMode::FromMid(_)) {
                    Span::Forward { from: at }
                } else {
                    Span::Backward { end: at }
                }
            }
            // 0 aliases the first entry.
            HistoryMode::FromOrdinal(n) if closed(n) => Span::Forward { from: n },
            HistoryMode::FromOrdinal(n) => {
                let n = n.max(first);
                if !held(n) {
                    return Err(unknown_ordinal());
                }
                Span::Forward { from: n }
            }
            HistoryMode::BeforeOrdinal(n) if closed(n) => Span::Backward { end: n },
            HistoryMode::BeforeOrdinal(n) => {
                let n = n.max(first);
                if !held(n) {
                    return Err(unknown_ordinal());
                }
                Span::Backward { end: n }
            }
        };
        if let Some(border) = &border {
            let span = match span {
                Span::Forward { from } if from <= border.ordinal => Some(ClosedSpan::From(from)),
                Span::Backward { end } if end <= first => Some(ClosedSpan::Before(end)),
                _ => None,
            };
            if let Some(span) = span {
                if !asked.include {
                    return Err(not_requested(border));
                }
                return self
                    .closed_history_page(
                        reference,
                        session,
                        border,
                        span,
                        end,
                        (limit as usize, cap),
                        request,
                        sealed_through,
                    )
                    .await;
            }
        }
        let (from, to) = match span {
            Span::Forward { from } => (from.max(first), (from.max(first) + limit).min(end)),
            Span::Backward { end: before } => {
                let before = before.min(end);
                (before.saturating_sub(limit).max(first), before)
            }
        };
        let forward = matches!(span, Span::Forward { .. });
        if request.form() == HistoryForm::Display && to == end {
            self.await_fresh_output_refs(reference).await;
        }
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
        let codec = store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("this session's harness has no history projection"))?;
        let profile = codec.profile();
        let display = request.form() == HistoryForm::Display;
        // The page as served. A display page takes each entry's row from `rows`, by
        // ordinal, each row projected once when its entry was read.
        let encode = |page: &HistoryPage,
                      rows: &std::collections::HashMap<u64, display::DisplayRow>|
         -> Result<String, Refusal> {
            let mut encoded = if display {
                let display = DisplayPage::from_history(page, |entry| {
                    rows.get(&entry.ordinal).cloned().ok_or(())
                })
                .map_err(|_| Refusal::transient("host display projection unavailable"))?;
                serde_json::to_string(&display)
                    .map_err(|_| Refusal::transient("display page unavailable"))?
            } else {
                serde_json::to_string(page)
                    .map_err(|_| Refusal::transient("history page unavailable"))?
            };
            sealed_first::say(&mut encoded, sealed_through);
            Ok(encoded)
        };
        let new_page =
            || HistoryPage::new(session.history_version, session.incarnation(), Vec::new());
        let no_rows = std::collections::HashMap::new();
        // A page's bytes are its envelope's (the page with no entries, `[]` included),
        // each entry's own, and a comma between each two: serde writes an entry in a list
        // exactly as it writes it alone. With no cursors the envelope is at its smallest.
        let bare = encode(&new_page(), &no_rows)?.len();
        let fitted = self
            .history_range(
                reference,
                session,
                Bounds {
                    from,
                    to,
                    forward,
                    budget: cap.saturating_sub(bare),
                },
                &HistoryReader {
                    request,
                    profile,
                    neutral_roles: neutral_roles && !display,
                    facts: false,
                },
            )
            .await?;
        let frame = |encoded: &str| -> Result<u64, Refusal> {
            Ok(crate::runner::runner_reply_body(encoded)
                .map_err(|_| Refusal::transient("history reply unavailable"))?
                .len() as u64
                + FRAME_HEADER)
        };
        if fitted.is_empty() {
            // An empty page names the entry on its far side, so a reader can turn around
            // from it; it has an older cursor only if something older exists.
            let mut page = new_page();
            if forward {
                // Below the first entry only sealed messages are older; the entry itself is
                // then the anchor.
                let beside = if from > first {
                    Some(from - 1)
                } else {
                    border.is_some().then_some(from)
                };
                let anchor = match beside {
                    Some(beside) => self.anchor_at(reference, session, beside)?,
                    None => None,
                };
                // With nothing after the border yet, the border itself is the anchor.
                let anchor = anchor.or_else(|| {
                    border
                        .as_ref()
                        .filter(|border| from == border.ordinal + 1)
                        .map(sealed_anchor)
                });
                if let Some(anchor) = anchor {
                    page.older = Some(cursor(false, from, anchor));
                }
            } else if to < end {
                if let Some(anchor) = self.anchor_at(reference, session, to)? {
                    page.newer = Some(cursor(true, to, anchor));
                }
            }
            // The page's own places can all belong to replies that were left out of the chat,
            // with messages beyond them: the reader goes on past those.
            if from < to {
                if forward && to < end {
                    if let Some(anchor) = self.anchor_at(reference, session, to)? {
                        page.newer = Some(cursor(true, to, anchor));
                    }
                } else if !forward && (from > first || border.is_some()) {
                    if let Some(anchor) = self.anchor_at(reference, session, from)? {
                        page.older = Some(cursor(false, from, anchor));
                    }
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
            // Older messages also exist when the first entry follows a border.
            if oldest.ordinal > first || border.is_some() {
                page.older = Some(cursor(false, oldest.ordinal, identity(oldest)?));
            }
            if newest.ordinal + 1 < end {
                page.newer = Some(cursor(true, newest.ordinal + 1, identity(newest)?));
            }
            if encode(&page, &no_rows)?.len() + nearest[k] <= cap || k == 1 {
                page.messages = kept.iter().map(|fitted| fitted.entry.clone()).collect();
                let mut rows: std::collections::HashMap<_, _> = kept
                    .iter()
                    .filter_map(|fitted| Some((fitted.entry.ordinal, fitted.row.clone()?)))
                    .collect();
                let mut encoded = encode(&page, &rows)?;
                let mut framed = frame(&encoded)?;
                // A single message that fits only without the reasoning beside it is served
                // without it, as on `session.read`.
                if framed > FRAME_LIMIT && k == 1 && rows.values_mut().any(super::thinking::hide) {
                    encoded = encode(&page, &rows)?;
                    framed = frame(&encoded)?;
                }
                if framed <= FRAME_LIMIT {
                    return Ok(encoded);
                }
                if k == 1 {
                    return Err(Refusal::new(
                        errors::REPLY_TOO_LARGE,
                        "the message does not fit one transport frame",
                        Some(json!({"bytes": framed, "limit": FRAME_LIMIT,
                            "subject": {"kind": "message", "session": session.session, "ordinal": oldest.ordinal}})),
                    ));
                }
            }
            k -= 1;
        }
    }

    /// Whether a cursor beside sealed messages still holds: its message is still sealed in the
    /// chat. The chat can have sealed more since, which moved `border`.
    fn sealed_anchor_holds(
        &self,
        reference: &str,
        session: &SessionRecord,
        border: Option<&Border>,
        anchor: &Anchor,
    ) -> Result<bool, Refusal> {
        let Some(border) = border.filter(|border| anchor.ordinal <= border.ordinal) else {
            return Ok(false);
        };
        if anchor.ordinal == border.ordinal {
            return Ok(anchor.mid == border.mid);
        }
        let held = self.store.snapshot(reference, |tx| {
            let left_behind = tx.border()?.map(|border| (border.ordinal, border.mid));
            let here = tx.entry_identity(&session.lineage, anchor.ordinal)?;
            let here = here.map(|(mid, _)| (anchor.ordinal, mid));
            Ok([left_behind, here])
        })?;
        let wanted = (anchor.ordinal, anchor.mid.clone());
        Ok(held.contains(&Some(wanted)))
    }

    /// A page of closed rows, with cursors that also lead across the border. `end` is the number
    /// after the session's newest message.
    #[allow(clippy::too_many_arguments)]
    async fn closed_history_page(
        &self,
        reference: &str,
        session: &SessionRecord,
        border: &Border,
        span: ClosedSpan<'_>,
        end: u64,
        bounds: (usize, usize),
        request: &HistoryRequest,
        sealed_through: Option<u64>,
    ) -> Result<String, Refusal> {
        let cursor = |forward: bool, at: u64| {
            HistoryCursor {
                session: reference.to_owned(),
                history_version: session.history_version,
                forward,
                at,
                anchor: sealed_anchor(border),
            }
            .encode()
        };
        self.closed_page_of(
            reference,
            session,
            border,
            span,
            bounds,
            match request.form() {
                HistoryForm::Display => Form::Display(request.limits.as_ref()),
                _ => Form::Rows(Members {
                    media: request.media.unwrap_or_default(),
                    ..Members::default()
                }),
            },
            |page, answer| {
                if page.first > 1 {
                    answer["older"] = json!(cursor(false, page.first));
                }
                if page.next < end {
                    answer["newer"] = json!(cursor(true, page.next));
                }
                sealed_first::say_in(answer, sealed_through);
                Ok(())
            },
        )
        .await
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
        let projected = super::block_order::project(profile, &entry.message, limits);
        // In a session whose requests show the model a number before each message part,
        // a model sometimes starts its reply by echoing one. The served body already has
        // that number removed (`harness_content::served_message`), so the row needs no
        // cleaning here.
        let mut row =
            projected.map_err(|_| Refusal::transient("host display projection unavailable"))?;
        #[cfg(any(test, feature = "test-seams"))]
        PROBE.with(|probe| probe.borrow_mut().rows += 1);
        // A photo sent to Pi without words can be stored beside an empty text, which is
        // nobody's words. The other parts keep the keys the projection gave them.
        if session.harness == crate::runner::host::PI
            && store::entry_codec::pi_delivery::holds_empty_text(&entry.message)
        {
            row.parts.retain(
                |part| !matches!(part, display::DisplayPart::Text(text) if text.text.is_empty()),
            );
        }
        // A recorded steer reads as its sender's own message with its wrapper marked.
        let steer = self.steer_row(reference, session, &entry.mid, &entry.message)?;
        if let Some(steer) = &steer {
            row = steer.project(profile, &entry.message, limits)?;
        }
        if role == "user" || steer.is_some() {
            let (facts, joined) = match steer {
                Some(steer) => (steer.facts, steer.joined),
                None => self.sent_beside(reference, session, &entry.mid, &entry.message)?,
            };
            row.joined_sends = joined;
            let sent = facts.wrote_message;
            row.sender = facts.sender;
            row.client_message_id = facts.client_message_id;
            row.speaks_for = facts.marks.speaks_for;
            row.notice = facts.marks.notice;
            row.keep = facts.marks.keep;
            row.changed_by = facts.changed_by;
            // The parts the host wrote, the same facts an opted-in read lists as
            // `host_parts` (none while the switch is off), named by the row's own part keys.
            let host = if facts.reminder {
                super::answer_check::host_parts(session, &entry.message)?
            } else {
                self.host_parts_of(reference, session, &entry.mid, role, &entry.message, sent)?
            };
            super::host_parts::mark_row(&mut row, &host);
        }
        if super::declares_group(&session.harness, groups::LIVE_IDS) {
            row.live_id = self
                .store
                .snapshot(reference, |tx| tx.live_id_of(&entry.mid))?;
        }
        let reasoning = self.reasoning_beside(reference, &entry.message, None)?;
        super::thinking::show(&mut row, profile, &entry.message, &reasoning)?;
        if role == "assistant" {
            let facts =
                self.stored_server_fallback_facts(reference, session, role, &entry.message)?;
            super::host_parts::mark_fallback_row(&mut row, facts);
        }
        if super::declares_group(&session.harness, groups::NOTICES) {
            row.notices = self.notices_on(reference, session, entry.ordinal, &entry.message)?;
        }
        // Only a run's own assistant replies carry the stamp of the step that wrote them.
        if role == "assistant" {
            if let Some(run) = &entry.run {
                if let Some(run) = self.store.snapshot(reference, |tx| {
                    tx.run_summary::<super::read::RunMeta>(&run.run_id)
                })? {
                    row.rich_ui = run.rich_ui_at(entry.ordinal).cloned();
                }
                if profile == crate::compaction::GEMINI_SERIALIZER_PROFILE {
                    let run = Some(run.run_id.as_str());
                    row.model = self
                        .reply_model(reference, session, &entry.mid, &entry.message, run, None)?
                        .map(|wrote| wrote.model);
                }
            }
        }
        let keys = super::call_identity::CallKeys::of(session);
        if profile == crate::compaction::GEMINI_SERIALIZER_PROFILE && role == "assistant" {
            self.store.snapshot(reference, |tx| {
                for call in row.tool_calls_mut() {
                    let keyed = keys.step_call(tx, &entry.mid, &call.tool_call_id)?;
                    let times = keyed.times(tx)?;
                    call.started_at = times.dispatched_at;
                    call.finished_at = times.answered_at;
                    // The pin of the definition the lane dispatched the call against, as
                    // its tool time on `session.read` carries it; none for a call the lane
                    // never ran.
                    let id = call.tool_call_id.clone();
                    let dispatched =
                        super::call_identity::dispatch_or_refusal_of(tx, &keyed, &id, false)?;
                    super::call_identity::show_dispatch(call, dispatched);
                    call.call_carrier = keyed.carrier;
                    call.call_key = Some(keyed.key);
                }
                Ok(())
            })?;
        }
        // Call keys and schema pins (the tool definition each call ran under), for OpenCode 2
        // rows.
        if profile == crate::compaction::OPENCODE2_SERIALIZER_PROFILE {
            self.store.snapshot(reference, |tx| {
                super::call_identity::display(tx, &keys, &entry.message, &mut row)
            })?;
        }
        // The lane records the times of Pi's plan calls apart from the journal rows.
        if profile == crate::compaction::PI_SERIALIZER_PROFILE && role == "assistant" {
            // Pi can name the model even on replies written before the runner managed the chat.
            if row.model.is_none() {
                row.model = entry.message["message"]["model"]
                    .as_str()
                    .filter(|model| !model.is_empty())
                    .map(str::to_owned);
            }
            self.store.snapshot(reference, |tx| {
                super::call_identity::display(tx, &keys, &entry.message, &mut row)
            })?;
        }
        if profile == crate::compaction::ANTHROPIC_SERIALIZER_PROFILE && role == "assistant" {
            let facts = self.claude_display_facts(reference, &entry.mid)?;
            // A call that never got a result carries the reason in `unanswered`, as the
            // call's tool times on `session.read` do.
            let unanswered = self.claude_unanswered(reference, &entry.mid, &facts)?;
            if row.model.is_none() && facts.model != "<synthetic>" && !facts.model.is_empty() {
                row.model = Some(facts.model);
            }
            for call in row.tool_calls_mut() {
                let own = format!("{}/{}", entry.mid, call.tool_call_id);
                // A call a moved session imported is served under the key its previous
                // runner gave it, naming that runner as its carrier, as on OpenCode 2 and Pi.
                let keyed = if session.imported_calls.is_empty() {
                    super::call_identity::Keyed::own(own.clone())
                } else {
                    self.store.snapshot(reference, |tx| {
                        keys.claude_code(
                            &super::call_identity::index_of(tx),
                            &entry.mid,
                            &call.tool_call_id,
                        )
                    })?
                };
                call.schema_pin = match self.claude_call_pin(reference, &keyed.key)? {
                    None if keyed.key != own => self.claude_call_pin(reference, &own)?,
                    pin => pin,
                };
                call.call_carrier = keyed.carrier;
                let times = self
                    .store
                    .snapshot(reference, |tx| tx.call_times(&keyed.key))?;
                call.call_key = Some(keyed.key);
                call.started_at = times.dispatched_at;
                call.finished_at = times.answered_at;
                if let Some(why) = &times.refused {
                    call.unanswered = Some(store::pre_tool::unanswered(why).to_owned());
                }
                if call.unanswered.is_none() {
                    call.unanswered = unanswered
                        .get(&call.tool_call_id)
                        .map(|why| (*why).to_owned());
                }
            }
        }
        // A call a caller's stop of its run cut off before its provider answered says so,
        // on each host whose calls carry keys.
        if matches!(
            profile,
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE
                | crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
        ) && role == "assistant"
        {
            let run = entry.run.as_ref().map(|run| run.run_id.as_str());
            self.store.snapshot(reference, |tx| {
                for call in row.tool_calls_mut() {
                    if call.unanswered.is_some() {
                        continue;
                    }
                    if let Some(key) = call.call_key.as_deref() {
                        if super::call_records::unanswered_by_stop(tx, key, run)? {
                            call.unanswered = Some(
                                cortexkit_role_llm_runner::live::tool_outcomes::CANCELLED
                                    .to_owned(),
                            );
                        }
                    }
                }
                Ok(())
            })?;
        }
        self.store.snapshot(reference, |tx| {
            let names = super::model_names::ModelNames::for_session(session);
            for call in row.tool_calls_mut() {
                let bare = if profile == crate::compaction::ANTHROPIC_SERIALIZER_PROFILE {
                    super::output_refs::claude_code_tool_name(&call.name)
                } else {
                    &call.name
                };
                call.name = names.of_keyed_call(tx, bare, call.call_key.as_deref())?;
            }
            // The sets of a reply's calls are placed by the calls' keys, which are set by now.
            if super::declares_group(&session.harness, groups::OUTPUT_REFS) {
                super::output_refs::display(tx, &entry.mid, &entry.message, &mut row)?;
            }
            self.show_result_cuts(tx, session, entry, &mut row)?;
            // Last, because everything above is found by the key this session gives a call.
            super::read::kept::display(tx, &entry.mid, &mut row)
        })?;
        Ok(row)
    }

    /// [`Self::display_row`] of a message that a change of harness brought into this session:
    /// the projection of the body as this harness stores it, with what the runner keeps `beside`
    /// it for what the runner fills in.
    #[allow(clippy::too_many_arguments)]
    fn moved_display_row(
        &self,
        reference: &str,
        session: &SessionRecord,
        profile: &str,
        role: &str,
        entry: &HistoryEntry,
        limits: Option<&display::Limits>,
        beside: &Beside,
    ) -> Result<display::DisplayRow, Refusal> {
        let facts = &beside.facts;
        #[cfg(any(test, feature = "test-seams"))]
        PROBE.with(|probe| probe.borrow_mut().rows += 1);
        let mut row = match &facts.host_frames {
            Some(frames) => {
                let frames = if self.serve_host_frame_lists() {
                    crate::neutral::FrameFacts::List(frames.clone())
                } else {
                    let first = frames.first().cloned();
                    first.map_or_else(
                        || crate::neutral::FrameFacts::List(Vec::new()),
                        crate::neutral::FrameFacts::Single,
                    )
                };
                let facts = Default::default();
                super::steer_rows::SteerRow {
                    frames,
                    facts,
                    joined: Vec::new(),
                }
                .project(profile, &entry.message, limits)?
            }
            None => match &facts.attribution {
                Some(sender) => {
                    let facts = display::ProjectionFacts::default().with_attribution(sender);
                    display::project_with_facts(profile, &entry.message, limits, &facts)
                }
                None => super::block_order::project(profile, &entry.message, limits),
            }
            .map_err(|_| Refusal::transient("host display projection unavailable"))?,
        };
        super::host_parts::mark_parts(&mut row, &facts.host_parts);
        row.sender.clone_from(&facts.sender);
        row.client_message_id.clone_from(&facts.client_message_id);
        row.speaks_for.clone_from(&facts.speaks_for);
        row.notice = facts.notice;
        row.keep = facts.keep;
        row.changed_by.clone_from(&beside.changed_by);
        row.notices.clone_from(&facts.notices);
        row.rich_ui.clone_from(&facts.rich_ui);
        row.model_fallback.clone_from(&facts.model_fallback);
        row.model = facts
            .reply_model
            .as_ref()
            .map(cortexkit_role_llm_runner::read::ReplyModel::display);
        // The facts have one item for each call, in the calls' order.
        for (call, time) in row.tool_calls_mut().zip(&facts.tool_times) {
            if let Some(name) = &time.name {
                call.name.clone_from(name);
            }
            call.call_key.clone_from(&time.call_key);
            call.call_carrier.clone_from(&time.call_carrier);
            call.schema_pin.clone_from(&time.schema_pin);
            call.started_at = time.started_at;
            call.finished_at = time.finished_at;
            call.outcome.clone_from(&time.outcome);
            call.output_bytes = time.output_bytes;
            call.unanswered.clone_from(&time.unanswered);
            call.provider_executed = time.provider_executed;
        }
        for part in &mut row.parts {
            match part {
                display::DisplayPart::ToolResult(result) => {
                    result.provider_executed = facts.tool_times.iter().any(|time| {
                        time.provider_executed && time.tool_call_id == result.tool_call_id
                    });
                }
                display::DisplayPart::File(file) => {
                    let mut names = facts.file_names.iter();
                    let named = names.find(|named| named.part.to_string() == file.part);
                    if let Some(named) = named.filter(|_| file.filename.is_none()) {
                        file.filename = Some(named.name.clone());
                    }
                }
                _ => {}
            }
        }
        if row.model.is_none()
            && role == "assistant"
            && profile == crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
        {
            let model = self.claude_display_facts(reference, &entry.mid)?.model;
            row.model = Some(model).filter(|m| m != "<synthetic>" && !m.is_empty());
        }
        self.store.snapshot(reference, |tx| {
            if super::declares_group(&session.harness, groups::OUTPUT_REFS) {
                super::output_refs::display(tx, &entry.mid, &entry.message, &mut row)?;
            }
            self.show_result_cuts(tx, session, entry, &mut row)
        })?;
        let reasoning = self.reasoning_beside(reference, &entry.message, Some(beside))?;
        super::thinking::show(&mut row, profile, &entry.message, &reasoning)?;
        Ok(row)
    }

    /// Say on each result of `row` that is held apart from its call what the runner's cut left
    /// out of it, bound to this message's part when the host's intake stored it.
    fn show_result_cuts(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        entry: &HistoryEntry,
        row: &mut display::DisplayRow,
    ) -> rusqlite::Result<()> {
        let apart =
            |part: &display::DisplayPart| matches!(part, display::DisplayPart::ToolResult(_));
        if !row.parts.iter().any(apart) {
            return Ok(());
        }
        let codec = store::entry_codec::for_session(session)?;
        super::call_records::show_bound_cuts(tx, &entry.mid, codec, &entry.message, row)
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
        reader: &HistoryReader<'_>,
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
                .history_run(reference, session, start..stop, forward, reader)
                .await?;
            let mut run = Vec::with_capacity(read.len());
            for HistoryRead { entry, row, .. } in read {
                let row = row.transpose()?;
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

    /// The messages `ordinals` that display pages show, oldest first: each with its display row, and
    /// as `session.read` has it, but without the message itself.
    pub(super) async fn display_range(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinals: std::ops::Range<u64>,
    ) -> Result<Vec<(display::DisplayEntry, ReadMessage)>, Refusal> {
        let codec = store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("this session's harness has no history projection"))?;
        let request = HistoryRequest::default().with_form(HistoryForm::Display);
        let reader = HistoryReader {
            request: &request,
            profile: codec.profile(),
            neutral_roles: false,
            facts: true,
        };
        let (read, blocked) = self
            .history_run(reference, session, ordinals, true, &reader)
            .await?;
        if let Some(refusal) = blocked {
            return Err(refusal);
        }
        let mut shown = Vec::with_capacity(read.len());
        for HistoryRead { entry, raw, row } in read {
            if let (Some(row), Some(raw)) = (row, raw) {
                shown.push((display::DisplayEntry::from_history(&entry, row?), *raw));
            }
        }
        Ok(shown)
    }

    /// Whether display pages leave out message `mid` of run `run`.
    fn unshown(
        &self,
        reference: &str,
        mid: &str,
        run: Option<&str>,
        projected: &Projected,
    ) -> Result<bool, Refusal> {
        // A model can say the same words. Only Claude Code's own rows name no real model.
        if projected.unspoken && self.claude_display_facts(reference, mid)?.model == "<synthetic>" {
            return Ok(true);
        }
        let Some(run) = run.filter(|_| projected.empty_abort) else {
            return Ok(false);
        };
        Ok(self.store.snapshot(reference, |tx| {
            Ok(tx.run_state::<super::RunRecord>(run)?.is_some_and(|run| {
                let mut submits = run.accepted_submits.iter();
                submits.any(|submit| submit.omit_abort.as_deref() == Some(mid))
            }))
        })?)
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
        reader: &HistoryReader<'_>,
    ) -> Result<(Vec<HistoryRead>, Option<Refusal>), Refusal> {
        let request = reader.request;
        let to = ordinals.end;
        let display = request.form() == HistoryForm::Display;
        // Descriptors can also replace text and arguments. Only the media bytes need
        // replacing in the intermediate read; raw history keeps the caller's media mode.
        let media = if display {
            MediaMode::MediaRefs
        } else {
            request.media.unwrap_or_default()
        };
        let mut out = Vec::new();
        let mut blocked = None;
        let mut next = ordinals.start;
        while next < to {
            #[cfg(any(test, feature = "test-seams"))]
            self.probe_history_read(reference);
            // The read serializer, so bytes, run envelopes and digests cannot drift
            // between `session.read` and `session.history`. History entries carry no
            // run stamp or display facts, but do carry the display marks of the send that
            // wrote them, and its sender where the runner declares `message_senders`.
            let mut rows = display.then(|| DisplayRows {
                profile: reader.profile,
                limits: request.limits.as_ref(),
                projected: BTreeMap::new(),
            });
            let page = match self
                .page_with_display(
                    reference,
                    session,
                    ReadMode::Range { from_ordinal: next },
                    (to - next) as usize,
                    MAX_BYTES_MAXIMUM as usize,
                    media,
                    super::read::ReadOptions {
                        neutral_roles: reader.neutral_roles,
                        senders: super::declares_group(&session.harness, groups::MESSAGE_SENDERS),
                        marks: super::declares_group(&session.harness, groups::MESSAGE_MARKS),
                        display_rows: display,
                        display_facts: reader.facts,
                        without_body: reader.facts,
                        turn_end_word: display && self.serves_turn_end_stamps(),
                        ..super::read::ReadOptions::default()
                    },
                    rows.as_mut(),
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
                let projected = rows
                    .as_mut()
                    .and_then(|rows| rows.projected.remove(&message.ordinal));
                if let Some(projected) = &projected {
                    let run = message.run.as_ref().map(|run| run.run_id.as_str());
                    if self.unshown(reference, &message.mid, run, projected)? {
                        continue;
                    }
                }
                let raw = reader.facts.then(|| Box::new(message.clone()));
                let entry = HistoryEntry::from_read(message)
                    .ok_or_else(|| Refusal::transient("history entry has no creation time"))?;
                // Only surface a projection error for a row the history run keeps.
                let row = display.then(|| match projected {
                    Some(projected) => projected.row,
                    None => Err(Refusal::transient("host display projection unavailable")),
                });
                #[cfg(any(test, feature = "test-seams"))]
                PROBE.with(|probe| probe.borrow_mut().entries += 1);
                out.push(HistoryRead { entry, raw, row });
            }
        }
        Ok((out, blocked))
    }

    /// For tests: note on this thread whether the session's lock was free when a history
    /// read went to read entries.
    #[cfg(any(test, feature = "test-seams"))]
    fn probe_history_read(&self, reference: &str) {
        let free = self.try_lock(reference).is_some();
        PROBE.with(|probe| probe.borrow_mut().lock_free.push(free));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner, Fixture};
    use store::entries::{EntryInput, SourceCheckpoint};

    // A 1x1 PNG.
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=";

    /// A finished OpenCode 2 reply saying `text`, written at `ordinal`.
    fn reply(mid: &str, ordinal: u64, text: &str) -> Value {
        json!({"id": mid, "type": "assistant", "finish": "stop",
            "time": {"created": ordinal, "completed": ordinal},
            "content": [{"type": "text", "text": text}]})
    }

    /// Store `row` after the session's entries, and give the host the same row.
    fn append(f: &Fixture, row: Value, ordinal: u64) {
        let key = owner().session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        let raw = row.to_string();
        let mid = row["id"].as_str().unwrap().to_owned();
        f.runner
            .store
            .write(&key, |tx| {
                tx.append_entries_as(
                    crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                    &session.lineage,
                    &[EntryInput {
                        mid: &mid,
                        raw: &raw,
                        written_at: ordinal,
                        role: row["type"].as_str().unwrap(),
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: &format!("digest-{ordinal}"),
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )
            })
            .unwrap();
        f.host.push(row);
    }

    /// A session holding a prompt, its answer and replies through ordinal `count`, each
    /// named after its ordinal; the host holds the same rows.
    async fn seeded(count: u64) -> Fixture {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "start"}),
        )
        .await
        .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "answer");
        f.observe(&owner().session_ref().unwrap()).await;
        seed(&f, count);
        f
    }

    /// Append replies after the session's entries through ordinal `through`, each named
    /// after its ordinal; the host holds the same rows.
    fn seed(f: &Fixture, through: u64) {
        let key = owner().session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        let start = f
            .runner
            .store
            .snapshot(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end;
        for ordinal in start..=through {
            append(
                f,
                reply(
                    &format!("seed-{ordinal}"),
                    ordinal,
                    &format!("step {ordinal}"),
                ),
                ordinal,
            );
        }
    }

    async fn history(f: &Fixture, params: Value) -> Result<Value, Refusal> {
        f.call(&owner(), "session.history", params).await
    }

    fn image(data: &str) -> Value {
        json!({"id": "photo", "type": "user", "time": {"created": 3}, "text": "A photo",
            "files": [{"data": data, "mime": "image/png", "name": "photo.png", "source": {"type": "inline"}}]})
    }

    mod sealed_cards;

    #[tokio::test]
    async fn gemini_reader_cleans_by_ingest_scope_before_computing_all_page_forms() {
        use super::super::read::ReadOptions;
        let rig = seeded(2).await;
        let reference = owner().session_ref().unwrap();
        let mut session = rig.runner.session(&reference).unwrap().unwrap();
        session.harness = super::super::host::ANTIGRAVITY.into();
        let sign = '\u{a7}';
        let text = format!("{sign}7{sign} answer");
        let profile = crate::compaction::GEMINI_SERIALIZER_PROFILE;
        for (n, clean) in [(3, true), (4, false)] {
            let mid = format!("step-{}", n - 1);
            let original = json!({"id":mid,"kind":"model","role":"model","status":3,"stepDigest":"untouched","createdAt":1,"finishedAt":2,
                "parts":[{"text":text,"thoughtSignature":"AQ=="},{"text":text,"thought":true}]});
            let raw = original.to_string();
            let seal = store::harness_content::entry_digest(&original);
            rig.runner
                .store
                .write(&reference, |tx| {
                    tx.put_session(&session, 1)?;
                    tx.append_entries_as(
                        profile,
                        &session.lineage,
                        &[EntryInput {
                            mid: &mid,
                            raw: &raw,
                            written_at: n,
                            role: "assistant",
                            parent_mid: None,
                            origin: "host",
                            host_semantic_digest: &seal,
                            entry_digest: &seal,
                            run_id: None,
                            delivered_as: None,
                            anchor_mid: None,
                            tag_rendered: clean,
                        }],
                        SourceCheckpoint::default(),
                    )
                })
                .unwrap();
            let mut shown = original.clone();
            if clean {
                shown["parts"][0]["text"] = json!("answer");
            }
            let codec = store::entry_codec::for_session(&session).unwrap();
            let (expected, parts, _) = codec.describe(&shown, clean).unwrap();
            for media in [
                MediaMode::Inline,
                MediaMode::MediaRefs,
                MediaMode::Descriptors,
                MediaMode::Blocks,
            ] {
                let raw_page = rig
                    .runner
                    .page(
                        &reference,
                        &session,
                        ReadMode::Range { from_ordinal: n },
                        1,
                        1 << 20,
                        media,
                        ReadOptions::default(),
                    )
                    .await
                    .unwrap();
                let page: Value = serde_json::from_str(&raw_page).unwrap();
                let item = &page["messages"][0];
                assert_eq!(item["message"], shown, "{media:?}");
                assert_eq!(item["role"], "assistant");
                if matches!(media, MediaMode::Descriptors | MediaMode::Blocks) {
                    assert_eq!(item["digest"], expected.digest);
                    for (i, part) in parts.iter().enumerate() {
                        assert_eq!(item["part_digests"][i]["digest"], part.digest);
                    }
                }
            }
            assert_eq!(
                rig.runner
                    .stored_entry_by_mid(&reference, &mid)
                    .unwrap()
                    .unwrap()
                    .entry_digest,
                seal
            );
        }
    }

    /// Gives every reply the same thinking.
    struct Thinks(String);
    impl store::harness_content::HarnessContent for Thinks {
        fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
            Err("the runner holds these messages".into())
        }
        fn profile(&self) -> &'static str {
            crate::compaction::GEMINI_SERIALIZER_PROFILE
        }
        fn thinking(&self, _: &Value) -> Result<Option<String>, String> {
            Ok(Some(self.0.clone()))
        }
    }

    /// The reasoning beside a message counts towards a page's bytes. An entry that fits a
    /// frame only without it is served without it, and the read isn't refused.
    #[tokio::test]
    async fn antigravity_reasoning_beside_a_message_never_refuses_the_read() {
        use super::super::read::ReadOptions;
        let rig = seeded(2).await;
        let reference = owner().session_ref().unwrap();
        let mut session = rig.runner.session(&reference).unwrap().unwrap();
        session.harness = super::super::host::ANTIGRAVITY.into();
        rig.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1)?;
                for n in [3, 4] {
                    let mid = format!("step-{}", n - 1);
                    let body = json!({"id":mid,"kind":"model","role":"model","status":3,
                        "stepDigest":"seal","createdAt":1,"finishedAt":2,"parts":[{"text":"answer"}]});
                    let raw = body.to_string();
                    let seal = store::harness_content::entry_digest(&body);
                    tx.append_entries_as(
                        crate::compaction::GEMINI_SERIALIZER_PROFILE,
                        &session.lineage,
                        &[EntryInput {
                            mid: &mid,
                            raw: &raw,
                            written_at: n,
                            role: "assistant",
                            parent_mid: None,
                            origin: "host",
                            host_semantic_digest: &seal,
                            entry_digest: &seal,
                            run_id: None,
                            delivered_as: None,
                            anchor_mid: None,
                            tag_rendered: false,
                        }],
                        SourceCheckpoint::default(),
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let read = async |facts: bool, max_bytes: usize| -> Vec<Value> {
            let options = ReadOptions {
                display_facts: facts,
                ..ReadOptions::default()
            };
            let mode = ReadMode::Range { from_ordinal: 3 };
            let page = rig
                .runner
                .page(
                    &reference,
                    &session,
                    mode,
                    2,
                    max_bytes,
                    MediaMode::Inline,
                    options,
                )
                .await
                .unwrap();
            let page: Value = serde_json::from_str(&page).unwrap();
            page["messages"].as_array().unwrap().clone()
        };
        let whole = MAX_BYTES_MAXIMUM as usize;
        let member = super::super::thinking::FIELD;
        let think = |size: usize| {
            let reader = std::sync::Arc::new(Thinks("t".repeat(size)));
            rig.runner.store.install_test_reader(&reference, reader);
        };

        think(5000);
        let rows = read(true, whole).await;
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0][member],
            json!([{"part": "thought", "before": 0, "text": "t".repeat(5000)}])
        );
        assert!(read(false, whole)
            .await
            .iter()
            .all(|row| row.get(member).is_none()));
        assert_eq!(read(false, 6000).await.len(), 2);
        assert_eq!(read(true, 6000).await.len(), 1, "it counts");

        think(FRAME_LIMIT as usize);
        let rows = read(true, whole).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["mid"], "step-2");
        assert_eq!(rows[0]["message"]["parts"][0]["text"], "answer");
        assert!(rows[0].get(member).is_none());
    }

    fn antigravity_projection(body: &Value) -> Value {
        serde_json::to_value(
            super::super::block_order::project(
                crate::compaction::GEMINI_SERIALIZER_PROFILE,
                body,
                None,
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn antigravity_display_projects_v1_journal_prompt_model_and_tool_steps() {
        let v1: Value = serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/test-vectors/thalamus-antigravity-chat-v1/session-read.json"
        ))
        .unwrap();
        let rows: Vec<_> = v1["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| antigravity_projection(&entry["message"]))
            .collect();
        let [prompt, model, tool, reply] = rows.as_slice() else {
            panic!("expected the four steps of the recorded chat: {rows:?}");
        };
        assert_eq!(prompt["role"], "user");
        assert_eq!(
            prompt["parts"],
            json!([{
                "type": "text", "part": "0", "text": "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text."
            }])
        );
        assert_eq!(model["role"], "assistant");
        assert_eq!(
            model["parts"],
            json!([
                {"type": "text", "part": "0", "text": "I will echo the sample text."},
                {"type": "tool_call", "part": "1", "tool_call_id": "f4a61f17-5197-4a71-9cae-962d18a2c9e8",
                 "name": "echo", "arguments": "{\"text\":\"sample text\",\"toolSummary\":\"Echo text\"}"}
            ])
        );
        assert_eq!(tool["role"], "tool");
        assert_eq!(
            tool["parts"],
            json!([{
                "type": "tool_result", "part": "0", "tool_call_id": "f4a61f17-5197-4a71-9cae-962d18a2c9e8", "content": "ECHO_RECOVERED"
            }])
        );
        assert_eq!(reply["role"], "assistant");
        assert_eq!(
            reply["parts"],
            json!([
                {"type": "text", "part": "0", "text": "The echo is complete."}
            ])
        );
    }

    #[test]
    fn antigravity_display_projects_checkpoint_as_system_note_and_other_as_empty() {
        // The v1 chat has neither step, so use the contract's constructed examples.
        let vectors: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("display-gemini-steps.json").unwrap(),
        )
        .unwrap();
        for name in ["constructed-checkpoint", "constructed-other"] {
            let case = vectors["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["name"] == name)
                .unwrap();
            assert_eq!(antigravity_projection(&case["body"]), case["row"], "{name}");
        }
    }

    #[tokio::test]
    async fn antigravity_display_names_the_run_model_only_when_bound() {
        let f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let accepted = f
            .call(
                &binding,
                "session.send",
                json!({"prompt": "hello", "send_id": "start"}),
            )
            .await
            .unwrap();
        let run_id = accepted["run_id"].as_str().unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.harness = super::super::host::ANTIGRAVITY.into();
        session.frozen.make_mut().insert(
            "model".into(),
            json!({"provider": "google", "model": "session-model"}),
        );
        let entry = HistoryEntry::new(
            2,
            "step-1",
            1,
            json!({"kind": "model", "parts": [{"text": "hello"}]}),
        )
        .with_run(cortexkit_role_llm_runner::read::RunAttribution {
            run_id: run_id.to_owned(),
            episode: "1".into(),
            is_final: false,
        });
        let display = || {
            f.runner
                .display_row(
                    &reference,
                    &session,
                    crate::compaction::GEMINI_SERIALIZER_PROFILE,
                    "assistant",
                    &entry,
                    None,
                )
                .unwrap()
        };
        assert_eq!(display().model, None, "no model was bound to this run");

        f.runner
            .record_bound_model(
                &reference,
                run_id,
                &thalamus_harness::ledger::RunModel {
                    provider: "google".into(),
                    model: "bound-model".into(),
                    variant: None,
                },
            )
            .unwrap();
        assert_eq!(display().model.as_deref(), Some("bound-model"));
    }

    /// On Antigravity, which declares `call_identity`, each call of a step is keyed
    /// `<step id>/<call id>` on its display row and on its tool time on `session.read`,
    /// and both carry the same stored facts: the schema pin the lane dispatched it under
    /// and the times the lane recorded. A call the lane never ran (one of the agent's own
    /// tools) carries its key alone, and a call not yet answered has no finish time.
    #[tokio::test]
    async fn antigravity_display_and_read_carry_each_calls_key_pin_and_times() {
        let f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        f.call(
            &binding,
            "session.send",
            json!({"prompt": "hello", "send_id": "start"}),
        )
        .await
        .unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.harness = super::super::host::ANTIGRAVITY.into();
        f.runner
            .store
            .write(&reference, |tx| {
                for (key, pin, dispatched) in [
                    ("step-1/answered", "tp1:echo:digest-a:s", 1_000),
                    ("step-1/running", "tp1:echo:digest-b:s", 1_500),
                ] {
                    tx.record_call_dispatch(key, "prefrontal-core", pin)?;
                    tx.record_call_dispatched_at(key, dispatched)?;
                }
                tx.record_call_answered_at("step-1/answered", 2_000)
            })
            .unwrap();
        let message = json!({"id": "step-1", "kind": "model", "role": "model", "status": 3,
            "parts": [
            {"text": "I will echo."},
            {"functionCall": {"id": "answered", "name": "mcp_thalamus_echo", "args": {}}},
            {"functionCall": {"id": "running", "name": "mcp_thalamus_echo", "args": {}}},
            {"functionCall": {"id": "native", "name": "view_file", "args": {}}},
        ]});
        let facts = [
            json!({"tool_call_id": "answered", "call_key": "step-1/answered",
                "schema_pin": "tp1:echo:digest-a:s", "started_at": 1_000, "finished_at": 2_000}),
            json!({"tool_call_id": "running", "call_key": "step-1/running",
                "schema_pin": "tp1:echo:digest-b:s", "started_at": 1_500}),
            json!({"tool_call_id": "native", "call_key": "step-1/native"}),
        ];

        let beside = f
            .runner
            .beside(
                &reference,
                &session,
                2,
                "step-1",
                "assistant",
                &message,
                None,
                super::super::read::ReadOptions {
                    display_facts: true,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(&beside.tool_times).unwrap(),
            // Plan calls also carry the plan's name, as live frames name them; the agent's
            // own tool keeps its stored name, so it carries none.
            json!(facts
                .iter()
                .map(|fact| {
                    let mut fact = fact.clone();
                    if fact["tool_call_id"] != "native" {
                        fact["name"] = json!("echo");
                    }
                    fact
                })
                .collect::<Vec<_>>())
        );

        let entry = HistoryEntry::new(2, "step-1", 1, message);
        let mut row = f
            .runner
            .display_row(
                &reference,
                &session,
                crate::compaction::GEMINI_SERIALIZER_PROFILE,
                "assistant",
                &entry,
                None,
            )
            .unwrap();
        let shown: Vec<Value> = row
            .tool_calls_mut()
            .map(|call| {
                let mut call = serde_json::to_value(&*call).unwrap();
                let call = call.as_object_mut().unwrap();
                for projected in ["type", "part", "name", "arguments"] {
                    call.remove(projected);
                }
                Value::Object(call.clone())
            })
            .collect();
        assert_eq!(shown, facts);
    }

    #[tokio::test]
    async fn history_display_preserves_the_inline_opencode2_image_row() {
        let f = seeded(2).await;
        let message = image(PNG);
        let expected = display::opencode_v2(&message, None).unwrap();
        append(&f, message, 3);
        let page: DisplayPage = serde_json::from_value(
            history(
                &f,
                json!({"form": "display", "from_ordinal": 3, "limit": 1}),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(page.messages[0].mid, "photo");
        assert_eq!(
            serde_json::to_vec(&page.messages[0].row).unwrap(),
            serde_json::to_vec(&expected).unwrap(),
            "display must keep the original image's part key and reference fields"
        );
    }

    #[tokio::test]
    async fn history_display_serves_an_image_over_the_transport_frame() {
        use base64::engine::general_purpose::STANDARD;

        let f = seeded(2).await;
        let data = STANDARD.encode(vec![7; FRAME_LIMIT as usize]);
        append(&f, image(&data), 3);
        let page = history(
            &f,
            json!({"form": "display", "from_ordinal": 3, "limit": 1}),
        )
        .await
        .expect("display must not frame the inline image bytes");
        assert_eq!(ordinals(&page), [3]);
        let file = &page["messages"][0]["row"]["parts"][1];
        assert_eq!(file["media"]["type"], "media_ref", "{file}");
        assert_eq!(file["media"]["byte_size"], FRAME_LIMIT, "{file}");

        let inline = history(
            &f,
            json!({"media": "inline", "from_ordinal": 3, "limit": 1}),
        )
        .await
        .unwrap();
        assert!(inline["messages"][0]["message"]["files"][0]["text"]
            .as_str()
            .unwrap()
            .contains("reason=not_requested"));
        let blocks = history(
            &f,
            json!({"media": "blocks", "from_ordinal": 3, "limit": 1}),
        )
        .await
        .unwrap_err();
        assert_eq!(blocks.code, errors::REPLY_TOO_LARGE);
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
        let one = history(&f, json!({"limit": 1}))
            .await
            .unwrap()
            .to_string()
            .len() as u64;
        probe();
        let page = history(&f, json!({"limit": 50, "max_bytes": one * 3}))
            .await
            .unwrap();
        let served = ordinals(&page).len();
        assert!((2..10).contains(&served), "{page}");
        let done = probe();
        assert!(done.entries < 25, "{served} served: {done:?}");
    }

    /// A reply that was stopped or cut off is left out of every read but keeps its place. A
    /// reader is never sent to read on for such replies alone (it would get the same empty
    /// page again and again), and it isn't stopped by them when messages follow.
    #[tokio::test]
    async fn pages_end_or_go_on_past_replies_that_were_left_out() {
        let f = seeded(8).await;
        let key = owner().session_ref().unwrap();
        let mut session = f.runner.session(&key).unwrap().unwrap();
        session.excluded_message_ids = ["seed-4", "seed-5", "seed-7", "seed-8"]
            .map(String::from)
            .into();
        f.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1))
            .unwrap();

        let read = async |params: Value| f.call(&owner(), "session.read", params).await.unwrap();
        for from in [6, 7, 8] {
            let page = read(json!({"from_ordinal": from})).await;
            let expected: &[u64] = if from == 6 { &[6] } else { &[] };
            assert_eq!(ordinals(&page), expected, "from {from}");
            assert!(page["next_from_ordinal"].is_null(), "from {from}: {page}");
        }
        assert!(read(json!({})).await["next_from_ordinal"].is_null());
        let mut from = 1;
        let mut seen = Vec::new();
        loop {
            let page = read(json!({"from_ordinal": from, "limit": 1})).await;
            seen.extend(ordinals(&page));
            match page["next_from_ordinal"].as_u64() {
                Some(next) if next > from => from = next,
                Some(next) => panic!("page {from} names {next} as the next one"),
                None => break,
            }
        }
        assert_eq!(seen, [1, 2, 3, 6]);

        for (mut page, on, expected) in [
            (
                history(&f, json!({"from_ordinal": 1, "limit": 1}))
                    .await
                    .unwrap(),
                "newer",
                [1, 2, 3, 6],
            ),
            (
                history(&f, json!({"limit": 1})).await.unwrap(),
                "older",
                [6, 3, 2, 1],
            ),
        ] {
            let mut seen = ordinals(&page);
            for _ in 0..12 {
                if page[on].is_null() {
                    break;
                }
                page = history(&f, json!({"cursor": page[on], "limit": 1}))
                    .await
                    .unwrap();
                seen.extend(ordinals(&page));
            }
            assert!(page[on].is_null(), "reading {on} never ended");
            assert_eq!(seen, expected, "reading {on}");
        }
    }

    /// An entry too large for one transport frame ends a page before it, as on
    /// `session.read`, when the page has entries nearer its bound; the page that would
    /// start with it is refused `reply_too_large`, naming it.
    #[tokio::test]
    async fn a_page_ends_before_an_entry_too_large_for_a_frame() {
        let f = seeded(10).await;
        append(
            &f,
            reply("seed-huge", 11, &"x".repeat(FRAME_LIMIT as usize)),
            11,
        );
        seed(&f, 14);
        let newest = history(&f, json!({"limit": 10})).await.unwrap();
        assert_eq!(ordinals(&newest), [12, 13, 14]);
        let refused = history(&f, json!({"cursor": newest["older"], "limit": 10}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
        assert_eq!(
            refused.detail.unwrap()["subject"],
            json!({"kind": "message", "session": owner().identity.session, "ordinal": 11})
        );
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

        append(
            &f,
            reply("seed-huge", 11, &"x".repeat(FRAME_LIMIT as usize)),
            11,
        );
        for (method, file) in [
            ("session.history", "01-session-history.json"),
            ("session.read", "02-session-read.json"),
        ] {
            let binding = owner();
            let refused = f
                .call(
                    &binding,
                    method,
                    json!({"media": "inline", "from_ordinal": 11, "limit": 1}),
                )
                .await
                .unwrap_err();
            assert_eq!(refused.code, errors::REPLY_TOO_LARGE, "{method}");
            let detail = refused.detail.as_ref().unwrap();
            assert_eq!(detail["limit"], FRAME_LIMIT);
            assert_eq!(
                detail["subject"],
                json!({"kind": "message", "session": binding.identity.session, "ordinal": 11}),
                "{method}: {detail}"
            );
            // The error frame serializes Refusal itself, with no other body fields.
            let body = format!("{}\n", serde_json::to_string_pretty(&refused).unwrap());
            if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
                let dir = std::path::Path::new(&dir);
                std::fs::create_dir_all(dir).unwrap();
                std::fs::write(dir.join(file), body).unwrap();
            } else {
                let dir = concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../thalamus-harness-module/test-vectors/refusal-subject-session-v1"
                );
                assert_eq!(
                    body,
                    std::fs::read_to_string(std::path::Path::new(dir).join(file)).unwrap()
                );
            }
        }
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
                    rusqlite::params![key, line, sql_i64(ordinal)?],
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
        session.harness = crate::runner::host::OPENCODE2.into();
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

    /// Each tool call on an OpenCode 2 display row carries its own times, the ones
    /// OpenCode stored on its tool item (`time.ran`, `time.completed`) and that the call's
    /// tool time on `session.read` carries too. A call OpenCode recorded no time for
    /// carries none: a running call has no finish yet, and an item with no times has
    /// neither. Nothing is taken from the message's own times.
    #[tokio::test]
    async fn an_opencode2_display_row_carries_each_calls_stored_times() {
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
        session.harness = crate::runner::host::OPENCODE2.into();
        let tool = |id: &str, status: &str, time: Value| {
            json!({"type":"tool","id":id,"name":"read",
                "state":{"status":status,"input":{"path":id},
                    "content":[{"type":"text","text":"file"}]},
                "time":time})
        };
        let stored = json!({"id":"msg_t","type":"assistant","finish":"tool-calls",
            "time":{"created":1000,"completed":9000},"model":{"providerID":"openai","id":"gpt-5"},
            "content":[
                tool("call_1", "completed", json!({"created":1001,"ran":1002,"completed":1500})),
                tool("call_2", "completed", json!({"created":1001,"ran":1003,"completed":4700})),
                tool("call_3", "running", json!({"created":1001,"ran":1004})),
                tool("call_4", "pending", json!({}))]});
        let entry = HistoryEntry::new(2, "msg_t", 1, stored);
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
        let times: Vec<(Value, Value, Value)> = parts
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool_call")
            .map(|part| {
                (
                    part["tool_call_id"].clone(),
                    part["started_at"].clone(),
                    part["finished_at"].clone(),
                )
            })
            .collect();
        assert_eq!(
            times,
            [
                (json!("call_1"), json!(1002), json!(1500)),
                (json!("call_2"), json!(1003), json!(4700)),
                (json!("call_3"), json!(1004), Value::Null),
                (json!("call_4"), Value::Null, Value::Null),
            ],
            "{parts}"
        );
        // An absent time is left out of the row, never written as null.
        let call_4 = &parts.as_array().unwrap()[parts
            .as_array()
            .unwrap()
            .iter()
            .position(|part| part["tool_call_id"] == "call_4")
            .unwrap()];
        assert!(call_4.get("started_at").is_none(), "{call_4}");
        assert!(call_4.get("finished_at").is_none(), "{call_4}");
    }

    /// A message a module's send wrote names, beside its sender, the `send_id` that send
    /// carried (llm-runner `send_ids`): on a read with display facts and on its raw history
    /// entry, for the owner's send and a plan-named sender's alike. The key is the
    /// sender's own, never the record's sender-qualified key. A default read serves
    /// neither fact, the message's bytes are the same either way, and the model's replies
    /// carry no send id.
    #[tokio::test]
    async fn a_sent_message_names_its_sends_own_key_beside_its_sender() {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "from core", "send_id": "core-1",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
        f.host.answer(&f.host.only(), "done");
        let reference = owner().session_ref().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.senders =
                    serde_json::from_value(json!([{"module": "aft", "idle_start": true}])).unwrap();
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
        f.observe(&reference).await;
        f.call(
            &crate::runner::stand_in::binding_as("aft"),
            "session.send",
            json!({"prompt": "from aft", "send_id": "wake-7", "delivery": ["idle_start"]}),
        )
        .await
        .unwrap();
        f.host.answer(&f.host.only(), "seen");
        f.observe(&reference).await;

        let facts = f
            .call(
                &owner(),
                "session.read",
                json!({"from_ordinal": 1, "include_display_facts": true}),
            )
            .await
            .unwrap();
        let plain = f
            .call(&owner(), "session.read", json!({"from_ordinal": 1}))
            .await
            .unwrap();
        let raw = history(&f, json!({"limit": 50})).await.unwrap();
        let entry = |page: &Value, prompt: &str| {
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["message"]["text"] == prompt)
                .cloned()
                .unwrap_or_else(|| panic!("no entry holds {prompt}: {page}"))
        };
        for (prompt, sender, key) in [
            ("from core", "prefrontal-core", "core-1"),
            ("from aft", "aft", "wake-7"),
        ] {
            for (surface, served) in [
                ("read", entry(&facts, prompt)),
                ("history", entry(&raw, prompt)),
            ] {
                assert_eq!(served["sender"], sender, "{surface}: {served}");
                assert_eq!(served["send_id"], key, "{surface}: {served}");
            }
            let default = entry(&plain, prompt);
            assert!(default.get("send_id").is_none(), "{default}");
            assert!(default.get("sender").is_none(), "{default}");
            assert_eq!(entry(&facts, prompt)["message"], default["message"]);
            assert_eq!(entry(&raw, prompt)["message"], default["message"]);
        }
        for page in [&facts, &raw] {
            for served in page["messages"].as_array().unwrap() {
                if served["role"] != "user" {
                    assert!(served.get("send_id").is_none(), "{served}");
                }
            }
        }
        assert_eq!(facts["history_version"], plain["history_version"]);
    }
}
