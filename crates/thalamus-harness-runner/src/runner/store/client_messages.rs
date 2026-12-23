//! Which message of a chat a caller means when it repeats a send from before a move.
//!
//! A caller that misses the answer to a send repeats it. Within one session the repeat is known
//! by its `send_id`, but the list of accepted sends doesn't move with a chat. On another
//! computer the session keeps its name, so the caller repeats the same `send_id`. After a
//! change of harness the session has another name, and callers make their `send_id`s from it:
//! there only the `client_message_id` that an app gave the message still names it. Either id
//! counts only together with the sender.
//!
//! `harness_runner_client_message` holds these ids for the messages that came with the chat.
//! It is filled when a staged chat becomes this runner's session, from what the move stored
//! beside its messages, and never travels itself. A message that stayed behind in a closed
//! part is found through the send that the chat's earlier session recorded.

use super::{closed_parts::ClosedSession, params, OptionalExtension, Tx};
use crate::sqlite_integer::read_u64;
use rusqlite::Connection;
use std::collections::BTreeMap;
use thalamus_harness::ledger::delivery_text_sha256;
use thalamus_harness_archive::HARNESSES;

#[cfg(test)]
mod tests;

/// The two ids that can name a message, as [`FILL`] stores them.
#[derive(Clone, Copy)]
enum NamedBy {
    ClientMessageId,
    SendId,
}

impl NamedBy {
    fn stored(self) -> &'static str {
        match self {
            Self::ClientMessageId => "client_message_id",
            Self::SendId => "send_id",
        }
    }
}

/// The message that a caller's id names, and what is known of the words it was sent with.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NamedMessage {
    /// Its id in the chat as it is now.
    pub mid: String,
    /// The digest of the text as the host got it. `None` when nobody knows it, as for a message
    /// that a move split into several.
    pub text_sha256: Option<String>,
    /// The digests of the request's members, by name, when this runner recorded the send. They
    /// are of the request as the caller made it, before a hook or a template changed its text.
    pub fields: Option<BTreeMap<String, String>>,
}

/// A session that the chat was in before, and the last number of its messages that stayed there.
struct EarlierSession {
    session_ref: String,
    last: u64,
}

/// A send of one session that names a message.
struct RecordedSend {
    mid: String,
    text_sha256: Option<String>,
    fields: BTreeMap<String, String>,
}

/// When two messages have the same sender and id, one that is in the history wins over one that
/// isn't, because a send whose message was undone also has a receipt. Among those the first one
/// in the chat wins. Only a move between computers brings the history's index along; after a
/// change of harness the messages have no number yet, and the time they were written stands in
/// for it.
///
/// `?3` says that the chat came from another computer. A `send_id` counts only then, and not
/// for a message that a change of harness brought there: that id was made for another session.
const FILL: &str = "INSERT OR IGNORE INTO harness_runner_client_message
     (session_ref,sender,named_by,id,mid,text_sha256)
     SELECT ?1,b.sender,k.column1,
            CASE k.column1 WHEN 'client_message_id' THEN b.client
                 ELSE CASE WHEN ?3 AND w.mid IS NULL THEN b.send END END AS id,
            b.mid,b.digest
     FROM (
         SELECT json_extract(f.value,'$.sender') AS sender,
                json_extract(f.value,'$.client_message_id') AS client,
                json_extract(f.value,'$.send_id') AS send,
                d.id AS mid, json_extract(f.value,'$.text_sha256') AS digest, f.key AS nth
         FROM harness_runner_imported_display d, json_each(d.facts) f
         WHERE d.session_ref=?1 AND d.kind='message'
         UNION ALL
         SELECT m.sender,m.client_message_id,NULL,m.mid,NULL,0
         FROM harness_runner_moved_message m
         WHERE m.session_ref=?1 AND m.client_message_id IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM harness_runner_imported_display d
                          WHERE d.session_ref=?1 AND d.kind='message' AND d.id=m.mid)
     ) b
     CROSS JOIN (VALUES ('client_message_id'),('send_id')) k
     LEFT JOIN harness_runner_entry e ON e.session_ref=?1 AND e.lineage=?2 AND e.mid=b.mid
     LEFT JOIN harness_runner_moved_message w ON w.session_ref=?1 AND w.mid=b.mid
     WHERE b.sender IS NOT NULL AND id IS NOT NULL
     ORDER BY e.ordinal IS NULL,e.ordinal,w.written_at,b.mid,b.nth";

const BROUGHT: &str = "SELECT mid,text_sha256 FROM harness_runner_client_message
     WHERE session_ref=?1 AND sender=?2 AND named_by=?3 AND id=?4";

const RECORDED: &str = "SELECT json_extract(d.receipt,'$.host_metadata.message_id'),
         json_extract(d.receipt,'$.request.text_sha256'),
         json_extract(d.receipt,'$.request.text'),json_extract(s.record,'$.fields')
     FROM harness_runner_send s INDEXED BY harness_runner_send_client
     JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
     WHERE s.session_ref=?1 AND json_extract(s.record,'$.client_message_id')=?3
       AND json_extract(s.record,'$.client_message_id') IS NOT NULL
       AND COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender'))=?2
       AND json_type(d.receipt,'$.host_metadata.message_id')='text'
     ORDER BY s.seq";

const LEFT_SESSIONS: &str = "SELECT session_ref,last FROM harness_runner_closed_session
     WHERE part=?1 AND session_ref<>?2 AND last IS NOT NULL ORDER BY first,last";

const MOVED_TAIL: &str = "SELECT json_extract(views,'$.translated_seed.tail_mid')
     FROM runner_compaction_session WHERE session_ref=?1 AND json_valid(views)";

/// Take the ids of the messages that came with the chat from what the move stored beside them.
/// Part of the write that makes the staged rows those of `session_ref`, whose history is
/// `lineage`.
pub(crate) fn fill(
    conn: &Connection,
    session_ref: &str,
    lineage: &str,
    from_another_computer: bool,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_client_message WHERE session_ref=?1",
        [session_ref],
    )?;
    conn.execute(FILL, params![session_ref, lineage, from_another_computer])?;
    Ok(())
}

impl Tx<'_> {
    fn brought_message(
        &self,
        sender: &str,
        named_by: NamedBy,
        id: &str,
    ) -> rusqlite::Result<Option<(String, Option<String>)>> {
        self.tx
            .prepare_cached(BROUGHT)?
            .query_row(
                params![self.session_ref, sender, named_by.stored(), id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
    }

    /// The message that came with the chat under `id`, unless an undo took it out since.
    fn brought_in_use(
        &self,
        lineage: &str,
        senders: &[&str],
        named_by: NamedBy,
        id: &str,
    ) -> rusqlite::Result<Option<(String, Option<String>)>> {
        for sender in senders {
            if let Some((mid, digest)) = self.brought_message(sender, named_by, id)? {
                if self.is_in_use(lineage, &mid)? {
                    return Ok(Some((mid, digest)));
                }
            }
        }
        Ok(None)
    }

    fn recorded_sends(&self, sender: &str, client: &str) -> rusqlite::Result<Vec<RecordedSend>> {
        self.tx
            .prepare_cached(RECORDED)?
            .query_map(params![self.session_ref, sender, client], |row| {
                let text: Option<String> = row.get(2)?;
                Ok(RecordedSend {
                    mid: row.get(0)?,
                    // A receipt whose words were erased has an empty text and no digest.
                    text_sha256: row.get::<_, Option<String>>(1)?.or_else(|| {
                        text.filter(|text| !text.is_empty())
                            .map(|text| delivery_text_sha256(&text))
                    }),
                    fields: super::decode(&row.get::<_, String>(3)?)?,
                })
            })?
            .collect()
    }

    /// Whether message `mid`, which came with the chat, is in the history `lineage`.
    fn is_in_use(&self, lineage: &str, mid: &str) -> rusqlite::Result<bool> {
        Ok(self.line_assignment(lineage, mid)?.is_some() || self.awaits_moved_history(lineage)?)
    }

    /// Whether the first report of a chat that changed its harness is still to be taken in.
    /// Until then the history has no entries, only the number of its newest message, which the
    /// move stored. An undo of that message forgets the number too.
    fn awaits_moved_history(&self, lineage: &str) -> rusqlite::Result<bool> {
        let tail: Option<String> = self
            .tx
            .prepare_cached(MOVED_TAIL)?
            .query_row([self.session_ref], |row| row.get(0))
            .optional()?
            .flatten();
        let Some(tail) = tail else {
            return Ok(false);
        };
        Ok(self.message_assignment(&tail)?.is_some()
            && self.line_assignment(lineage, &tail)?.is_none())
    }

    /// The sessions of this runner that the chat was in before this one, oldest first. They all
    /// wrote in this session's own part, or in one of the parts before it.
    fn earlier_sessions(&self) -> rusqlite::Result<Vec<EarlierSession>> {
        let Some(ClosedSession { part, earlier, .. }) = self.closed_session()? else {
            return Ok(Vec::new());
        };
        let mut parts = Vec::new();
        for named in earlier.iter().filter(|named| named.store == HARNESSES) {
            parts.extend(self.closed_part_at(&named.locator)?.map(|part| part.part));
        }
        parts.push(part.part);
        let mut query = self.tx.prepare_cached(LEFT_SESSIONS)?;
        let mut sessions = Vec::new();
        for part in parts {
            let rows = query.query_map(params![part, self.session_ref], |row| {
                Ok(EarlierSession {
                    session_ref: row.get(0)?,
                    last: read_u64(row, 1)?,
                })
            })?;
            for session in rows {
                sessions.push(session?);
            }
        }
        Ok(sessions)
    }

    fn current_line(&self) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT json_extract(record,'$.lineage') FROM harness_runner_session
                 WHERE session_ref=?1",
                [self.session_ref],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
    }
}

impl super::Store {
    /// The message of the chat in `session_ref`, whose history is `lineage`, that one of
    /// `senders` sent before the chat came into this session: under the same `send_id` on
    /// another computer, or under its own id `client`. A message that an undo took out of the
    /// chat isn't found.
    pub(crate) fn message_named(
        &self,
        session_ref: &str,
        lineage: &str,
        senders: &[&str],
        send_id: &str,
        client: Option<&str>,
    ) -> Result<Option<NamedMessage>, super::Error> {
        self.snapshot(session_ref, |tx| {
            // The same send is the surer sign: an app can give two messages one id.
            if let Some((mid, text_sha256)) =
                tx.brought_in_use(lineage, senders, NamedBy::SendId, send_id)?
            {
                return Ok(Some(NamedMessage {
                    mid,
                    text_sha256,
                    fields: None,
                }));
            }
            let Some(client) = client else {
                return Ok(None);
            };
            let brought = tx.brought_in_use(lineage, senders, NamedBy::ClientMessageId, client)?;
            let earlier = tx.earlier_sessions()?;
            if let Some((mid, text_sha256)) = brought {
                let fields = self.fields_of(tx, &earlier, senders, client, text_sha256.as_deref());
                return Ok(Some(NamedMessage {
                    mid,
                    fields: fields?,
                    text_sha256,
                }));
            }
            for session in &earlier {
                let found = self.closed_message(tx, session, &earlier, senders, client)?;
                if found.is_some() {
                    return Ok(found);
                }
            }
            Ok(None)
        })
    }

    /// The first message that stayed behind in `session`. One after the last number that stayed
    /// moved on under another id, so the next session answers for it: also with nothing, when
    /// it was undone there.
    fn closed_message(
        &self,
        tx: &Tx<'_>,
        session: &EarlierSession,
        earlier: &[EarlierSession],
        senders: &[&str],
        client: &str,
    ) -> rusqlite::Result<Option<NamedMessage>> {
        let at = self.reading(tx.tx, &session.session_ref);
        let Some(lineage) = at.current_line()? else {
            return Ok(None);
        };
        let mut first: Option<(u64, NamedMessage)> = None;
        let mut offer = |message: NamedMessage| -> rusqlite::Result<()> {
            let ordinal = at
                .line_assignment(&lineage, &message.mid)?
                .map(|assigned| assigned.ordinal)
                .filter(|ordinal| *ordinal <= session.last);
            if let Some(ordinal) = ordinal {
                if first.as_ref().is_none_or(|(known, _)| ordinal < *known) {
                    first = Some((ordinal, message));
                }
            }
            Ok(())
        };
        for sender in senders {
            if let Some((mid, text_sha256)) =
                at.brought_message(sender, NamedBy::ClientMessageId, client)?
            {
                let fields = self.fields_of(tx, earlier, senders, client, text_sha256.as_deref());
                offer(NamedMessage {
                    mid,
                    fields: fields?,
                    text_sha256,
                })?;
            }
            for sent in at.recorded_sends(sender, client)? {
                offer(NamedMessage {
                    mid: sent.mid,
                    text_sha256: sent.text_sha256,
                    fields: Some(sent.fields),
                })?;
            }
        }
        Ok(first.map(|(_, message)| message))
    }

    /// The request behind a message that came with the chat, when an earlier session here
    /// recorded it. It is the send whose receipt has the message's digest `text_sha256`.
    fn fields_of(
        &self,
        tx: &Tx<'_>,
        earlier: &[EarlierSession],
        senders: &[&str],
        client: &str,
        text_sha256: Option<&str>,
    ) -> rusqlite::Result<Option<BTreeMap<String, String>>> {
        let Some(digest) = text_sha256 else {
            return Ok(None);
        };
        for session in earlier {
            let at = self.reading(tx.tx, &session.session_ref);
            for sender in senders {
                let sent = at.recorded_sends(sender, client)?;
                let same = |sent: &RecordedSend| sent.text_sha256.as_deref() == Some(digest);
                if let Some(sent) = sent.into_iter().find(same) {
                    return Ok(Some(sent.fields));
                }
            }
        }
        Ok(None)
    }
}
