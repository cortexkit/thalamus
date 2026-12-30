//! The sends of a message that Claude Code writes together with a later one.
//!
//! A message whose turn ended without an answer stands alone in Claude Code's session only until
//! the next one arrives. From then on both are one message with a new id, and the runner stores
//! that one in place of the first. The receipt of the first message's send still names the message
//! that is gone. Left so, the joined message would count as the later sender's alone: a notice that
//! arrives after the person's unanswered words would make them the notice's.
//!
//! So a write that removes a message and stores another with the same words makes the receipts
//! follow the words. They are found by the digest of the text that was sent.
//!
//! Versions up to 0.1.5 left those receipts behind. Each time the module starts, it goes through
//! the Claude Code chats and ties what is left to the message that holds the words
//! ([`Runner::tie_strayed_sends`]).

use super::{params, Error, Store, Tx};
use crate::{
    runner::{host, joined_sends, Runner, SessionRecord},
    sqlite_integer::read_u64,
};
use rusqlite::Row;
use serde_json::Value;
use std::collections::BTreeMap;
use thalamus_harness::ledger::delivery_text_sha256;

/// The landed deliveries that wrote message `?2`, in the order they were handed over. Found from
/// the message, as [`super::records::MESSAGE_SEND_FACTS`] finds them.
const LANDED_IN: &str = "SELECT d.id, json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(d.receipt,'$.request.text')
    FROM harness_delivery d INDEXED BY harness_delivery_message
    CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery
    WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2 AND d.state='landed'
      AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id
    ORDER BY d.rowid";

/// The landed deliveries whose message line `?2` no longer has, with the time each landed. The
/// first four columns are those of [`LANDED_IN`], with the message.
const STRAYED: &str = "SELECT d.id, json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(d.receipt,'$.request.text'),
        json_extract(d.receipt,'$.host_metadata.message_id') AS message,
        json_extract(d.receipt,'$.updated_at')
    FROM harness_runner_send s
    CROSS JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
    WHERE s.session_ref=?1 AND d.state='landed' AND message IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e
          WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=message)
    ORDER BY d.rowid";

/// How much earlier than a send's landing the file can date the message that its words joined.
/// Claude Code writes the line first, and the runner reads it later.
const READ_LATER_MS: u64 = 10_000;
/// The messages from there on that are searched for a send's words.
const SEARCHED: usize = 3;

/// One delivery whose message this write removed.
pub(super) struct CutSend {
    mid: String,
    delivery: String,
    text_sha256: String,
}

impl CutSend {
    /// The delivery of a row of [`LANDED_IN`] or [`STRAYED`] that wrote `mid`. `None` when
    /// nothing says what was sent.
    fn read(row: &Row<'_>, mid: String) -> rusqlite::Result<Option<Self>> {
        let recorded: Option<String> = row.get(1)?;
        let text: Option<String> = row.get(2)?;
        let digest = recorded.or_else(|| text.as_deref().map(delivery_text_sha256));
        let Some(text_sha256) = digest else {
            return Ok(None);
        };
        Ok(Some(Self {
            mid,
            delivery: row.get(0)?,
            text_sha256,
        }))
    }
}

/// The deliveries of the messages a write removed, until it ends.
pub(super) type CutSends = std::cell::RefCell<Vec<CutSend>>;

impl Tx<'_> {
    /// Remember which deliveries wrote the messages `mids`, which leave `session`. A later part
    /// of this write can store their words again ([`Self::carry_sends`]).
    pub(super) fn cut_sends_of(
        &self,
        session: &SessionRecord,
        mids: &[&str],
    ) -> rusqlite::Result<()> {
        if session.harness != host::CLAUDE_CODE {
            return Ok(());
        }
        let mut cut = self.cut_sends.borrow_mut();
        let mut query = self.tx.prepare_cached(LANDED_IN)?;
        for mid in mids {
            let mut rows = query.query(params![self.session_ref, mid])?;
            while let Some(row) = rows.next()? {
                cut.extend(CutSend::read(row, (*mid).to_owned())?);
            }
        }
        Ok(())
    }

    /// Let the receipts of the removed messages name the message of `stored`, `(id, body)`, that
    /// now holds their words beside those of another. Answers how many did.
    pub(super) fn carry_sends(&self, stored: &[(&str, &Value)]) -> rusqlite::Result<usize> {
        let mut carried = 0;
        let mut cut = self.cut_sends.borrow_mut();
        // A message stored again under its own id still has its sends.
        cut.retain(|send| stored.iter().all(|(mid, _)| *mid != send.mid));
        for (mid, message) in stored {
            if cut.is_empty() {
                break;
            }
            if message["role"] != "user" {
                continue;
            }
            let digests = cut.iter().map(|send| send.text_sha256.clone()).collect();
            for at in joined_sends::beside_others(message, digests)
                .into_iter()
                .rev()
            {
                let send = cut.remove(at);
                self.tx.execute(
                    "UPDATE harness_delivery
                     SET receipt=json_set(receipt,'$.host_metadata.message_id',?2) WHERE id=?1",
                    params![send.delivery, mid],
                )?;
                carried += 1;
            }
        }
        Ok(carried)
    }

    /// The deliveries whose message `lineage` no longer has, each with the time it landed.
    fn strayed_sends(&self, lineage: &str) -> rusqlite::Result<Vec<(CutSend, u64)>> {
        let mut query = self.tx.prepare_cached(STRAYED)?;
        let mut rows = query.query(params![self.session_ref, lineage])?;
        let mut strayed = Vec::new();
        while let Some(row) = rows.next()? {
            if let Some(send) = CutSend::read(row, row.get(3)?)? {
                strayed.push((send, read_u64(row, 4)?));
            }
        }
        Ok(strayed)
    }

    /// The user messages of `lineage` that can hold the words of `strayed`, oldest first. Words
    /// without an answer join the next message, so only the first ones after each landing count.
    fn may_hold(
        &self,
        lineage: &str,
        strayed: &[(CutSend, u64)],
    ) -> rusqlite::Result<BTreeMap<u64, String>> {
        let mut found = BTreeMap::new();
        if strayed.is_empty() {
            return Ok(found);
        }
        let mut query = self.tx.prepare_cached(
            "SELECT ordinal, written_at, mid FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND role='user' ORDER BY ordinal",
        )?;
        let messages: Vec<(u64, u64, String)> = query
            .query_map(params![self.session_ref, lineage], |row| {
                Ok((read_u64(row, 0)?, read_u64(row, 1)?, row.get(2)?))
            })?
            .collect::<Result<_, _>>()?;
        for (_, landed_at) in strayed {
            let from = landed_at.saturating_sub(READ_LATER_MS);
            let first = messages.iter().position(|(_, at, _)| *at >= from);
            let next = messages.iter().skip(first.unwrap_or(messages.len()));
            found.extend(next.take(SEARCHED).map(|(at, _, mid)| (*at, mid.clone())));
        }
        Ok(found)
    }
}

impl Store {
    /// The Claude Code chats in use, each with its line of messages.
    fn claude_code_chats(&self) -> Result<Vec<(String, String)>, Error> {
        Ok(self.db.with_read(|conn| {
            conn.prepare(
                "SELECT session_ref, json_extract(record,'$.lineage') FROM harness_runner_session
                 WHERE json_extract(record,'$.harness')=?1
                   AND json_extract(record,'$.expired_at') IS NULL
                   AND json_extract(record,'$.lineage') IS NOT NULL",
            )?
            .query_map([host::CLAUDE_CODE], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })?)
    }
}

impl Runner {
    /// Tie the sends that an earlier version left at a message that is gone to the one that holds
    /// their words now. A chat where none is left behind costs one query, so this needs no mark
    /// that it is done.
    pub(in crate::runner) async fn tie_strayed_sends(&self) {
        let chats = match self.store.claude_code_chats() {
            Ok(chats) => chats,
            Err(error) => {
                tracing::warn!(target: "runner", %error, "the chats can't be searched for sends of joined messages");
                return;
            }
        };
        for (session_ref, lineage) in chats {
            match self.tie_strayed_sends_of(&session_ref, &lineage).await {
                Ok(0) => {}
                Ok(sends) => {
                    tracing::info!(target: "runner", session = %session_ref, sends,
                        "messages that Claude Code had joined with a later one have their senders again");
                }
                Err(error) => {
                    tracing::info!(target: "runner", session = %session_ref, %error,
                        "a chat's sends of joined messages stay as they are until the next start");
                }
            }
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn tie_strayed_sends_for_test(&self) {
        self.tie_strayed_sends().await;
    }

    async fn tie_strayed_sends_of(&self, session_ref: &str, lineage: &str) -> Result<usize, Error> {
        let candidates = self.store.snapshot(session_ref, |tx| {
            let strayed = tx.strayed_sends(lineage)?;
            tx.may_hold(lineage, &strayed)
        })?;
        let mut bodies = Vec::new();
        for mid in candidates.into_values() {
            let index = |tx: &Tx<'_>| tx.entry_index_by_mid(lineage, &mid);
            if let Some(entry) = self.store.entry_later(session_ref, false, index).await? {
                bodies.push((mid, serde_json::from_str::<Value>(&entry.raw)?));
            }
        }
        if bodies.is_empty() {
            return Ok(0);
        }
        let now = self.now();
        self.store.write(session_ref, |tx| {
            // The chat went on meanwhile: what counts is what is stored now.
            let mut stored = Vec::new();
            for (mid, body) in &bodies {
                if tx.entry_ordinal(lineage, mid)?.is_some() {
                    stored.push((mid.as_str(), body));
                }
            }
            let strayed = tx.strayed_sends(lineage)?;
            tx.cut_sends
                .borrow_mut()
                .extend(strayed.into_iter().map(|(send, _)| send));
            let tied = tx.carry_sends(&stored)?;
            if tied > 0 {
                // Apps keep pages of a chat for as long as its history version stays.
                tx.raise_history_version(now)?;
            }
            Ok(tied)
        })
    }
}

#[cfg(test)]
mod tests;
