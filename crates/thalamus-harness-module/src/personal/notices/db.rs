use super::{now, Incoming, KEEP_MS};
use crate::runner::Refusal;
use cortexkit_role_llm_runner::{
    delivery_order, errors,
    send::{delivered_as, states, Delivered, SendReply},
};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::Value;
use thalamus_harness::process_identity::ProcessIdentity;

const CHAIN: &str = "thalamus-personal-notices";
const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("schema.sql"),
}];

pub(crate) fn migrate(store: &SqliteStore) -> Result<(), crate::Error> {
    use thalamus_high_water::restore_install::VerifyError;
    thalamus_high_water::restore_install::apply(store, CHAIN, MIGRATIONS).map_err(|error| {
        match error {
            VerifyError::Ahead {
                recorded, chain, ..
            } => format!(
                "personal notice storage is at version {recorded}; this build knows up to {chain}"
            )
            .into(),
            VerifyError::Other(message) => message.into(),
        }
    })
}

pub(crate) fn chain_version() -> (&'static str, u32) {
    (
        CHAIN,
        MIGRATIONS
            .last()
            .expect("there is a notice migration")
            .version,
    )
}

fn unavailable() -> Refusal {
    Refusal::transient("CortexKit could not open the personal notice store.")
}

const FIELDS: &str = "receipt, digest, text, label, source, modes, expires_at_ms, message_id, \
                      handing_to, window_closed, stored_id, state, ended_at_ms, pi_offset, process_identity";

pub(super) struct Stored {
    pub receipt: i64,
    digest: Vec<u8>,
    pub text: Option<String>,
    pub label: String,
    pub source: String,
    pub modes: String,
    expires: Option<u64>,
    pub message_id: String,
    pub handing_to: Option<String>,
    pub window_closed: bool,
    pub pi_offset: Option<i64>,
    pub process_identity: Option<ProcessIdentity>,
    stored_id: Option<String>,
    state: String,
    ended: Option<i64>,
}

fn stored(row: &Row<'_>) -> rusqlite::Result<Stored> {
    Ok(Stored {
        receipt: row.get(0)?,
        digest: row.get(1)?,
        text: row.get(2)?,
        label: row.get(3)?,
        source: row.get(4)?,
        modes: row.get(5)?,
        expires: row.get::<_, Option<[u8; 8]>>(6)?.map(u64::from_be_bytes),
        message_id: row.get(7)?,
        handing_to: row.get(8)?,
        window_closed: row.get(9)?,
        stored_id: row.get(10)?,
        state: row.get(11)?,
        ended: row.get(12)?,
        pi_offset: row.get(13)?,
        process_identity: row
            .get::<_, Option<String>>(14)?
            .map(|identity| serde_json::from_str(&identity))
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    14,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?,
    })
}

impl Stored {
    fn kept(&self, now: i64) -> bool {
        self.state == "delivered"
            || self
                .ended
                .is_none_or(|ended| ended > now.saturating_sub(KEEP_MS))
    }

    pub fn answer(&self, now: i64) -> Value {
        let reply = match self.state.as_str() {
            "pending"
                if self.handing_to.is_none() && self.expires.is_some_and(|at| at <= now as u64) =>
            {
                SendReply::new(states::NOT_DELIVERED).with_reason(states::EXPIRED)
            }
            "pending" => SendReply::new(states::PENDING).with_submission_id(&self.message_id),
            "delivered" => {
                let id = self
                    .stored_id
                    .as_deref()
                    .expect("a delivered notice has a stored entry");
                SendReply::new("delivered")
                    .with_delivered(Delivered::new(delivered_as::STEP).with_ref(id))
            }
            "superseded" => SendReply::new(states::SUPERSEDED),
            reason => SendReply::new(states::NOT_DELIVERED).with_reason(reason),
        };
        serde_json::to_value(reply).expect("notice receipts are JSON")
    }
}

pub(super) struct Accepted {
    pub row: Stored,
    pub new: bool,
}

pub(super) fn accept(
    db: &SqliteStore,
    chat: &str,
    caller: &str,
    incoming: Incoming,
    at: i64,
) -> Result<Accepted, Refusal> {
    db.with_conn_fenced(|tx| {
        maintain(tx, at)?;
        if !tx.query_row("SELECT EXISTS(SELECT 1 FROM personal_app_chat WHERE session=?1)", [chat], |row| row.get::<_, bool>(0))? {
            return Ok(Err(Refusal::new("personal_chat_not_found", "The app hasn't opened that chat.", None)));
        }
        if let Some(old) = lookup(tx, chat, caller, &incoming.send_id)? {
            return Ok(if old.digest == incoming.digest {
                Ok(Accepted { row: old, new: false })
            } else {
                Err(Refusal::new(errors::SEND_ID_REUSE, "That send id names another message.", None))
            });
        }
        if let Some(key) = &incoming.order.dedupe_key {
            // These are precisely the sends the delivery order can replace: queued,
            // not handed over, in the same sender's namespace and under the same key.
            tx.execute("UPDATE personal_notice SET state='superseded',text=NULL,ended_at_ms=?4
                        WHERE chat=?1 AND caller=?2 AND dedupe_key=?3 AND state='pending' AND handing_to IS NULL",
                params![chat, caller, key, at])?;
        }
        let message = format!("msg_{}", uuid::Uuid::new_v4().simple());
        let deadline = incoming.order.expires_at_ms;
        let expired = delivery_order::expired(deadline, at as u64);
        let modes = serde_json::to_string(&incoming.order.modes).expect("notice modes are JSON");
        let row = tx.query_row(
            &format!("INSERT INTO personal_notice(chat, caller, send_id, digest, text, label, source,
                     modes, dedupe_key, expires_at_ms, message_id, state, ended_at_ms)
                     VALUES(?1,?2,?3,?4,?5,?6,?2,?7,?8,?9,?10,?11,?12) RETURNING {FIELDS}"),
            params![chat, caller, incoming.send_id, incoming.digest, (!expired).then_some(incoming.text),
                format!("Notice from {}", super::super::plan::name(caller)), modes, incoming.order.dedupe_key,
                deadline.map(u64::to_be_bytes), message, if expired { "expired" } else { "pending" }, expired.then_some(at)],
            stored,
        )?;
        Ok(Ok(Accepted { row, new: !expired }))
    }).map_err(|_| unavailable())?
}

fn lookup(db: &Connection, chat: &str, caller: &str, id: &str) -> rusqlite::Result<Option<Stored>> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM personal_notice WHERE chat=?1 AND caller=?2 AND send_id=?3"),
        params![chat, caller, id],
        stored,
    )
    .optional()
}

pub(super) fn status(
    db: &SqliteStore,
    chat: &str,
    caller: &str,
    key: &str,
) -> Result<Option<Value>, Refusal> {
    let at = now();
    db.with_read(|db| {
        Ok(lookup(db, chat, caller, key)?
            .filter(|row| row.kept(at))
            .map(|row| row.answer(at)))
    })
    .map_err(|_| unavailable())
}

pub(super) fn retract(
    db: &SqliteStore,
    chat: &str,
    caller: &str,
    id: &str,
) -> Result<Option<&'static str>, Refusal> {
    db.with_conn_fenced(|tx| {
        let at = now();
        maintain(tx, at)?;
        let Some(row) = tx.query_row(&format!("SELECT {FIELDS} FROM personal_notice WHERE chat=?1 AND caller=?2 AND message_id=?3"),
            params![chat, caller, id], stored).optional()? else { return Ok(None) };
        if row.state == "delivered" || row.handing_to.is_some() {
            return Ok(Some("already_started"));
        }
        if row.state != "pending" {
            return Ok(Some("not_pending"));
        }
        retire(tx, row.receipt, "retracted", None, at)?;
        Ok(Some("retracted"))
    }).map_err(|_| unavailable())
}

fn retire(
    tx: &Connection,
    receipt: i64,
    state: &str,
    stored_id: Option<&str>,
    at: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE personal_notice SET state=?2,stored_id=?3,ended_at_ms=?4,text=NULL,handing_to=NULL,pi_offset=NULL,process_identity=NULL
                WHERE receipt=?1 AND state='pending'",
        params![receipt, state, stored_id, at],
    )?;
    Ok(())
}

fn maintain(tx: &Connection, at: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM personal_notice WHERE state<>'delivered' AND ended_at_ms<=?1",
        [at.saturating_sub(KEEP_MS)],
    )?;
    tx.execute(
        "UPDATE personal_notice SET state='expired',text=NULL,ended_at_ms=?2
                WHERE state='pending' AND handing_to IS NULL AND expires_at_ms<=?1",
        params![(at as u64).to_be_bytes(), at],
    )?;
    Ok(())
}

#[cfg(test)]
pub(in crate::personal) fn maintain_for_test(db: &SqliteStore) {
    db.with_conn_fenced(|tx| maintain(tx, now())).unwrap();
}

pub(super) fn chats(db: &SqliteStore, at: i64) -> Result<Vec<(String, String)>, Refusal> {
    db.with_conn_fenced(|tx| {
        maintain(tx, at)?;
        let mut query = tx.prepare("SELECT DISTINCT n.chat, c.harness FROM personal_notice n
                                    JOIN personal_app_chat c ON c.session=n.chat WHERE n.state='pending'")?;
        let rows = query.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }).map_err(|_| unavailable())
}

pub(super) fn waiting(db: &SqliteStore, chat: &str) -> Result<Vec<Stored>, Refusal> {
    db.with_read(|db| {
        let mut query = db.prepare(&format!("SELECT {FIELDS} FROM personal_notice WHERE chat=?1 AND state='pending' ORDER BY receipt"))?;
        let rows = query.query_map([chat], stored)?;
        rows.collect()
    }).map_err(|_| unavailable())
}

pub(super) fn hand(
    db: &SqliteStore,
    receipt: i64,
    process: &str,
    pi_offset: Option<i64>,
    identity: Option<&ProcessIdentity>,
) -> Result<bool, Refusal> {
    let identity = identity
        .map(serde_json::to_string)
        .transpose()
        .map_err(|_| unavailable())?;
    db.with_conn_fenced(|tx| {
        let at = now();
        maintain(tx, at)?;
        tx.execute(
            "UPDATE personal_notice SET handing_to=coalesce(handing_to,?2),
                     pi_offset=coalesce(pi_offset, ?3), process_identity=coalesce(process_identity, ?4)
                     WHERE receipt=?1 AND state='pending'
                       AND (?3 IS NULL OR (NOT window_closed AND (handing_to IS NULL OR handing_to=?2)))",
            params![receipt, process, pi_offset, identity],
        )
        .map(|n| n == 1)
    })
    .map_err(|_| unavailable())
}

pub(super) fn unhand(db: &SqliteStore, receipt: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE personal_notice SET handing_to=NULL,window_closed=0,pi_offset=NULL,process_identity=NULL
                     WHERE receipt=?1 AND state='pending'",
            [receipt],
        )?;
        maintain(tx, now())
    })
    .map_err(|_| unavailable())
}

pub(super) fn advance_pi(db: &SqliteStore, chat: &str, offset: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE personal_notice SET pi_offset=?2
             WHERE chat=?1 AND state='pending' AND handing_to IS NOT NULL AND pi_offset IS NOT ?2",
            params![chat, offset],
        )?;
        Ok(())
    })
    .map_err(|_| unavailable())
}

pub(in crate::personal) fn window_closed(
    db: &SqliteStore,
    chat: &str,
    process: &str,
) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE personal_notice SET window_closed=1
                    WHERE chat=?1 AND handing_to=?2 AND state='pending'",
            params![chat, process],
        )?;
        Ok(())
    })
    .map_err(|_| unavailable())
}

pub(super) fn delivered(db: &SqliteStore, receipt: i64, id: &str) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| retire(tx, receipt, "delivered", Some(id), now()))
        .map_err(|_| unavailable())
}

pub(super) fn gone(db: &SqliteStore, receipt: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute("UPDATE personal_notice SET state='gone',ended_at_ms=?2,text=NULL,handing_to=NULL,pi_offset=NULL,process_identity=NULL
                    WHERE chat=(SELECT chat FROM personal_notice WHERE receipt=?1) AND state='pending'",
            params![receipt, now()])?;
        Ok(())
    }).map_err(|_| unavailable())
}

pub(in crate::personal) fn pi_observed(
    db: &SqliteStore,
    chat: &str,
    message: &str,
    entry: &str,
) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute("UPDATE personal_notice SET state='delivered',stored_id=?3,ended_at_ms=?4,text=NULL,handing_to=NULL,pi_offset=NULL,process_identity=NULL
                    WHERE chat=?1 AND message_id=?2 AND handing_to IS NOT NULL AND state='pending'",
            params![chat, message, entry, now()])?;
        Ok(())
    }).map_err(|_| unavailable())
}
