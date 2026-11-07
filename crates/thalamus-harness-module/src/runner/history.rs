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
        let mut guard = Some(self.lock(&reference).await);
        for attempt in 0..=HISTORY_RETRIES {
            let version = self.session(&reference)?.map(|s| s.history_version);
            let result = self.history_attempt(&reference, &request, &mut guard).await;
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
            let (version, incarnation) = self.unwritten_identity(reference);
            return Ok(
                serde_json::to_string(&HistoryPage::new(version, incarnation, Vec::new()))
                    .expect("page is JSON"),
            );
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
        let mut entries = self
            .history_range(reference, &session, from, to, request)
            .await?;
        // The roles the index recorded, for the display rows' run stamps.
        let roles: std::collections::BTreeMap<String, String> = entries
            .iter()
            .map(|(entry, role)| (entry.mid.clone(), role.clone()))
            .collect();
        let mut entries: Vec<HistoryEntry> = entries.drain(..).map(|(entry, _)| entry).collect();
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
        let encode = |page: &HistoryPage| -> Result<String, Refusal> {
            if request.form() != HistoryForm::Display {
                return serde_json::to_string(page)
                    .map_err(|_| Refusal::transient("history page unavailable"));
            }
            let display = DisplayPage::from_history(page, |entry| {
                let role = roles
                    .get(&entry.mid)
                    .map(String::as_str)
                    .unwrap_or_default();
                self.display_row(
                    reference,
                    &session,
                    profile,
                    role,
                    entry,
                    request.limits.as_ref(),
                )
            })
            .map_err(|_| Refusal::transient("host display projection unavailable"))?;
            serde_json::to_string(&display)
                .map_err(|_| Refusal::transient("display page unavailable"))
        };
        loop {
            let mut page = HistoryPage::new(
                session.history_version,
                session.incarnation(),
                entries.clone(),
            );
            match (entries.first(), entries.last()) {
                (Some(oldest), Some(newest)) => {
                    if oldest.ordinal > first {
                        page.older = Some(cursor(false, oldest.ordinal, identity(oldest)?));
                    }
                    if newest.ordinal + 1 < end {
                        page.newer = Some(cursor(true, newest.ordinal + 1, identity(newest)?));
                    }
                }
                // An empty page names the entry on its far side, so a reader can turn
                // around from it; it has an older cursor only if something older exists.
                _ => {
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
                }
            }
            let encoded = encode(&page)?;
            let framed = crate::wire::runner_reply_body(&encoded)
                .map_err(|_| Refusal::transient("history reply unavailable"))?
                .len() as u64
                + FRAME_HEADER;
            // `max_bytes` is soft for one entry, as on `session.read` (llm-runner §4.2; §4.6
            // gives history the read's oversize and `reply_too_large` rules): an entry over
            // the cap is served alone. Only the transport frame is hard.
            if framed <= FRAME_LIMIT && (encoded.len() <= cap || entries.len() <= 1) {
                return Ok(encoded);
            }
            if entries.len() <= 1 {
                let ordinal = entries.first().map_or(from, |entry| entry.ordinal);
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the message does not fit one transport frame",
                    Some(json!({"bytes": framed, "limit": FRAME_LIMIT,
                        "subject": {"kind": "message", "session": reference, "ordinal": ordinal}})),
                ));
            }
            // Keep the entries nearest the page's bound: a forward page keeps its
            // oldest, a backward page its newest. The cursor picks up what was left.
            if forward {
                entries.pop();
            } else {
                entries.remove(0);
            }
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

    /// The entries with ordinals in `from..to`, as `session.read` serves them, each with
    /// the role the index recorded.
    async fn history_range(
        &self,
        reference: &str,
        session: &SessionRecord,
        from: u64,
        to: u64,
        request: &HistoryRequest,
    ) -> Result<Vec<(HistoryEntry, String)>, Refusal> {
        let mut out = Vec::new();
        let mut next = from;
        while next < to {
            // The read serializer, so bytes, run envelopes and digests cannot drift
            // between `session.read` and `session.history`. History entries carry no
            // run stamp or display facts, but do carry the sender and display marks of
            // the send that wrote them; a display row takes its run's stamp below.
            let page = self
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
                .await?;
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
                    return Ok(out);
                }
                next = message.ordinal + 1;
                let role = message.role.clone().unwrap_or_default();
                let entry = HistoryEntry::from_read(message)
                    .ok_or_else(|| Refusal::transient("history entry has no creation time"))?;
                out.push((entry, role));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner, Fixture};
    use store::entries::{EntryInput, SourceCheckpoint};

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
                        role: "assistant",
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
        f.host.answer(&f.host.only(), "answer");
        let key = owner().session_ref().unwrap();
        f.observe(&key).await;
        let session = f.runner.session(&key).unwrap().unwrap();
        let start = f
            .runner
            .store
            .snapshot(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end;
        for ordinal in start..=count {
            append(
                &f,
                reply(
                    &format!("seed-{ordinal}"),
                    ordinal,
                    &format!("step {ordinal}"),
                ),
                ordinal,
            );
        }
        f
    }

    async fn history(f: &Fixture, params: Value) -> Result<Value, Refusal> {
        f.call(&owner(), "session.history", params).await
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
        let refused = history(&f, json!({"from_ordinal": 11, "limit": 1}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
        let detail = refused.detail.unwrap();
        assert_eq!(detail["limit"], FRAME_LIMIT);
        assert_eq!(detail["subject"]["ordinal"], 11, "{detail}");
    }
}
