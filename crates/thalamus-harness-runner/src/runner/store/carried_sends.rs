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

use super::{entries, params, Error, Store, Tx};
use crate::{
    runner::{host, joined_sends, Runner, SessionRecord},
    sqlite_integer::{read_u64, sql_i64},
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

/// The landed deliveries whose message line `?2` no longer has. Keep the receipt as read so
/// that a repair cannot overwrite a concurrent change to it.
const STRAYED: &str = "SELECT d.id, json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(d.receipt,'$.request.text'),
        json_extract(d.receipt,'$.host_metadata.message_id') AS message,
        json_extract(d.receipt,'$.updated_at'), d.receipt, s.send_id
    FROM harness_runner_send s
    CROSS JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
    WHERE s.session_ref=?1 AND d.state='landed' AND message IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e
          WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=message)
    ORDER BY d.rowid";

/// How much earlier than a send's landing the file can date the message that its words joined.
/// Claude Code writes the line first, and the runner reads it later.
const READ_LATER_MS: u64 = 10_000;
/// Read only a few of the harness's bodies before releasing them and looking for more.
const BODIES_PER_BATCH: i64 = 16;

/// One delivery whose message this write removed.
pub(super) struct CutSend {
    mid: String,
    delivery: String,
    text_sha256: String,
}

struct StrayedSend {
    cut: CutSend,
    receipt: String,
    send_id: String,
}
type Strays = BTreeMap<(u64, usize), StrayedSend>;

struct Tie {
    send: StrayedSend,
    ordinal: u64,
    mid: String,
    digest: String,
    written_at: u64,
}

/// Tool results use the user role too. A result-only row can't hold a send or close its range.
fn can_hold_words(message: &Value) -> bool {
    match &message["content"] {
        Value::String(_) => true,
        Value::Array(parts) => parts.iter().any(|part| part["type"] != "tool_result"),
        _ => false,
    }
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

    /// Of the removed messages, those that this write stores again under their own ids still have
    /// their sends. Say so before the first of `mids` is stored: Claude Code can write the same
    /// words twice, a stopped prompt in a joined message and the prompt that was sent anew after
    /// it, and the first of the two would take the send of the second.
    pub(super) fn keep_sends_of(&self, mids: &[&str]) {
        self.cut_sends
            .borrow_mut()
            .retain(|send| !mids.contains(&send.mid.as_str()));
    }

    /// Let the receipts of the removed messages name the message of `stored`, `(id, body)`, that
    /// now holds their words beside those of another. Answers how many did.
    pub(super) fn carry_sends(&self, stored: &[(&str, &Value)]) -> rusqlite::Result<usize> {
        let mut carried = 0;
        let mut cut = self.cut_sends.borrow_mut();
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
    fn strayed_sends(&self, lineage: &str) -> rusqlite::Result<Strays> {
        let mut query = self.tx.prepare_cached(STRAYED)?;
        let mut rows = query.query(params![self.session_ref, lineage])?;
        let mut strayed = BTreeMap::new();
        while let Some(row) = rows.next()? {
            if let Some(send) = CutSend::read(row, row.get(3)?)? {
                strayed.insert(
                    (read_u64(row, 4)?, strayed.len()),
                    StrayedSend {
                        cut: send,
                        receipt: row.get(5)?,
                        send_id: row.get(6)?,
                    },
                );
            }
        }
        Ok(strayed)
    }

    /// Walk the ordered user index once for the chat, rather than starting over for each send.
    fn may_hold(
        &self,
        lineage: &str,
        after: i64,
        from: u64,
    ) -> rusqlite::Result<Vec<entries::Entry>> {
        self.tx
            .prepare_cached(&format!(
                "SELECT {} FROM harness_runner_entry INDEXED BY harness_runner_entry_role
             WHERE session_ref=?1 AND lineage=?2 AND role='user' AND ordinal>?3 AND written_at>=?4
             ORDER BY ordinal LIMIT ?5",
                entries::COLUMNS,
            ))?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    after,
                    sql_i64(from)?,
                    BODIES_PER_BATCH
                ],
                entries::extract,
            )?
            .collect()
    }

    fn tie_unchanged(&self, lineage: &str, ties: Vec<Tie>) -> rusqlite::Result<usize> {
        let current: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                           AND json_extract(record,'$.lineage')=?2)",
            params![self.session_ref, lineage],
            |row| row.get(0),
        )?;
        if !current {
            return Ok(0);
        }
        let mut update = self.tx.prepare_cached(
            "UPDATE harness_delivery SET receipt=json_set(receipt,'$.host_metadata.message_id',?3)
             WHERE id=?1 AND state='landed' AND receipt=?2
               AND EXISTS(SELECT 1 FROM harness_runner_entry WHERE session_ref=?4 AND lineage=?5
                          AND ordinal=?6 AND mid=?3 AND entry_digest=?7 AND written_at=?8)
               AND NOT EXISTS(SELECT 1 FROM harness_runner_entry WHERE session_ref=?4 AND lineage=?5 AND mid=?9)
               AND EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?4 AND send_id=?10
                          AND json_extract(record,'$.delivery_id')=?1)",
        )?;
        let mut tied = 0;
        for tie in ties {
            tied += update.execute(params![
                tie.send.cut.delivery,
                tie.send.receipt,
                tie.mid,
                self.session_ref,
                lineage,
                sql_i64(tie.ordinal)?,
                tie.digest,
                sql_i64(tie.written_at)?,
                tie.send.cut.mid,
                tie.send.send_id,
            ])?;
        }
        Ok(tied)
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
        let mut strayed = self
            .store
            .snapshot(session_ref, |tx| tx.strayed_sends(lineage))?;
        let mut after = -1;
        let mut ties = Vec::new();
        while let Some((&(first, _), _)) = strayed.first_key_value() {
            let (_, batch) = self
                .store
                .entries_later(session_ref, false, |tx| {
                    Ok((
                        (),
                        tx.may_hold(lineage, after, first.saturating_sub(READ_LATER_MS))?,
                    ))
                })
                .await?;
            if batch.is_empty() {
                break;
            }
            for entry in batch {
                after = sql_i64(entry.ordinal)?;
                let body = serde_json::from_str::<Value>(&entry.raw)?;
                if !can_hold_words(&body) {
                    continue;
                }
                let latest = (entry.written_at.saturating_add(READ_LATER_MS), usize::MAX);
                let mut candidates: Vec<_> =
                    strayed.range(..=latest).map(|(&key, _)| key).collect();
                // Equal text is attributed in delivery order, not in timestamp order.
                candidates.sort_unstable_by_key(|key| key.1);
                let digests = candidates
                    .iter()
                    .map(|key| strayed[key].cut.text_sha256.clone())
                    .collect();
                for at in joined_sends::beside_others(&body, digests) {
                    if let Some(send) = strayed.remove(&candidates[at]) {
                        ties.push(Tie {
                            send,
                            ordinal: entry.ordinal,
                            mid: entry.mid.clone(),
                            digest: entry.entry_digest.clone(),
                            written_at: entry.written_at,
                        });
                    }
                }
                // The first later prompt may itself contain the joined words. After testing it,
                // stop: a prompt beyond the same ten-second observation slack is a new turn,
                // and the words should not be attributed to an even later repetition.
                if !super::entry_codec::anthropic_formats::is_merged_steer(&body) {
                    let clearly_before = entry.written_at.saturating_sub(READ_LATER_MS);
                    while strayed
                        .first_key_value()
                        .is_some_and(|(&(landed, _), _)| landed < clearly_before)
                    {
                        strayed.pop_first();
                    }
                }
                if strayed.is_empty() {
                    break;
                }
            }
        }
        if ties.is_empty() {
            return Ok(0);
        }
        let now = self.now();
        self.store.write(session_ref, |tx| {
            let tied = tx.tie_unchanged(lineage, ties)?;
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
