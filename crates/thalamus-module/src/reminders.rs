//! Reminder sends from Magic Context, the context-management module. Each reminder is
//! rendered from a template Magic Context declared when the gateway attached, frozen
//! for the session and checked by digest. It is delivered only as a steer: the Claude
//! Code plugin writes it into Claude Code's own history beside a tool result inside a
//! running turn, so Claude Code stores it as an ordinary message.

use cortexkit_role_llm_runner::{delivery_order as order, errors, send};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};
use thalamus_core::steer_ledger::{
    SendDelivery, SteerLedger, SteerRecord, SteerRefusal, SteerState, SteerTakePolicy,
};

use crate::runner_read::Refusal;

pub(crate) const NAMESPACE: &str = "cc_reminders";
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE cc_reminder_template_set(digest TEXT PRIMARY KEY, frozen TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE cc_reminder_templates(
 session_ref TEXT PRIMARY KEY, set_digest TEXT NOT NULL REFERENCES cc_reminder_template_set(digest)
) WITHOUT ROWID;
CREATE INDEX cc_reminder_templates_by_set ON cc_reminder_templates(set_digest);
CREATE TABLE cc_reminder_send(
 session_ref TEXT NOT NULL, send_id TEXT NOT NULL, steer_id TEXT NOT NULL UNIQUE,
 identity TEXT NOT NULL, dedupe_key TEXT, expires_at_ms INTEGER NOT NULL,
 terminal TEXT, step_allowed INTEGER NOT NULL, PRIMARY KEY(session_ref,send_id)
) WITHOUT ROWID;
",
}];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct FrozenSet {
    sender: order::PlanSender,
    ttl_ms: u64,
}

/// Validate the provider extension without trusting its digest or slot declarations.
/// Missing extensions remain compatible with providers that do not send reminders.
pub(crate) fn templates_from_describe(value: &Value) -> Result<Option<FrozenSet>, String> {
    let Some(raw) = value.get("reminder_templates") else {
        return Ok(None);
    };
    let invalid = || "invalid_reminder_templates".to_owned();
    let sender: order::PlanSender =
        serde_json::from_value(raw["sender"].clone()).map_err(|_| invalid())?;
    if sender.module != crate::runner_read::PROVIDER || sender.idle_start {
        return Err(invalid());
    }
    order::plan_senders(json!({"senders":[sender]}).as_object().unwrap()).map_err(|_| invalid())?;
    let ttl_ms = raw["ttl_ms"]
        .as_u64()
        .filter(|n| *n > 0 && *n <= i64::MAX as u64)
        .ok_or_else(invalid)?;
    let declarations = raw["templates"].as_array().ok_or_else(invalid)?;
    let mut seen = BTreeSet::new();
    for declaration in declarations {
        let id = declaration["id"].as_str().ok_or_else(invalid)?;
        if !seen.insert(id) {
            return Err(invalid());
        }
        let template = sender
            .templates
            .iter()
            .find(|t| t.id == id)
            .ok_or_else(invalid)?;
        if declaration["digest"].as_str() != Some(order::template_digest(template).as_str()) {
            return Err(format!("reminder_template_digest_mismatch: {id}"));
        }
        let modes: Vec<order::Mode> =
            serde_json::from_value(declaration["delivery"].clone()).map_err(|_| invalid())?;
        if modes.is_empty() {
            return Err(invalid());
        }
    }
    if seen.len() != sender.templates.len() {
        return Err(invalid());
    }
    Ok(Some(FrozenSet { sender, ttl_ms }))
}

#[derive(Clone)]
pub(crate) struct Reminders {
    store: Arc<SqliteStore>,
    ledger: SteerLedger,
}

impl Reminders {
    pub(crate) fn open(store: Arc<SqliteStore>) -> Result<Self, String> {
        if store
            .migrate(NAMESPACE, MIGRATIONS)
            .map_err(|e| e.to_string())?
            .store_ahead()
        {
            return Err("reminder schema is ahead of this binary".into());
        }
        let ledger = SteerLedger::from_shared(store.clone())
            .map_err(|e| e.to_string())?
            .with_take_policy(Arc::new(ReminderPolicy));
        Ok(Self { store, ledger })
    }

    pub(crate) fn ledger(&self) -> SteerLedger {
        self.ledger.clone()
    }

    pub(crate) fn freeze(&self, reference: &str, set: &FrozenSet) -> Result<(), String> {
        let encoded = serde_json::to_string(set).map_err(|e| e.to_string())?;
        let digest = format!("{:x}", Sha256::digest(encoded.as_bytes()));
        self.store
            .with_conn_fenced(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO cc_reminder_template_set VALUES (?1,?2)",
                    params![digest, encoded],
                )?;
                conn.execute(
                    "INSERT OR IGNORE INTO cc_reminder_templates VALUES (?1,?2)",
                    params![reference, digest],
                )?;
                // Sessions keep their first snapshot. Rejected replacements and other
                // unreferenced sets can be removed cheaply through the reference index.
                conn.execute("DELETE FROM cc_reminder_template_set WHERE NOT EXISTS (SELECT 1 FROM cc_reminder_templates WHERE set_digest=cc_reminder_template_set.digest)", [])?;
                Ok(())
            })
            .map_err(|e| e.to_string())
    }

    pub(crate) fn submit(
        &self,
        reference: &str,
        session: &str,
        agent: Option<&str>,
        params: &Value,
        assigned: impl Fn(u64) -> bool,
    ) -> Result<send::SendReply, Refusal> {
        let now = crate::cc_step_lane::now_ms();
        if params["send_id"].as_str().is_none_or(str::is_empty) {
            return Err(Refusal::invalid("send_id"));
        }
        let request: send::SendRequest = serde_json::from_value(params.clone()).map_err(|e| {
            Refusal::invalid(if e.to_string().contains("delivery") {
                "delivery"
            } else {
                "template"
            })
        })?;
        if request.send_id.is_empty() {
            return Err(Refusal::invalid("send_id"));
        }
        let delivery = request
            .delivery_order()
            .map_err(Refusal::invalid)?
            .ok_or_else(|| Refusal::unsupported(request.delivery()))?;
        // The gateway can deliver a reminder only as a steer. A delivery list without
        // steer could never land here, so it is refused delivery_unsupported at once,
        // echoing the caller's list, instead of being queued until it expires. Runner
        // contract 0.3.6 makes this the rule; until the gateway links that version,
        // the check lives here.
        if !delivery.modes.contains(&order::Mode::Steer) {
            return Err(Refusal::unsupported_list(&params["delivery"]));
        }
        let identity = serde_json::to_string(params).map_err(Refusal::unavailable)?;
        let steer_id = format!(
            "mc-reminder:{:x}",
            Sha256::digest(
                serde_json::to_vec(&(reference, &request.send_id)).map_err(Refusal::unavailable)?
            )
        );
        // Retries use the recorded identity and status without rendering again, so a
        // template slot naming an old tag cannot prevent reading the send's receipt.
        if let Some(record) = self.lookup(reference, &request.send_id)? {
            check_identity(&record.identity, params)?;
            return self.status(reference, session, agent, &request.send_id);
        }
        let frozen: Option<String> = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT frozen FROM cc_reminder_templates JOIN cc_reminder_template_set ON set_digest=digest WHERE session_ref=?1",
                    [reference],
                    |r| r.get(0),
                )
                .optional()
            })
            .map_err(Refusal::unavailable)?;
        let frozen: FrozenSet =
            serde_json::from_str(&frozen.ok_or_else(|| Refusal::invalid("template"))?)
                .map_err(Refusal::unavailable)?;
        let text = if let Some(use_) = &delivery.template {
            order::render(&frozen.sender.templates, use_, assigned)
                .map_err(|_| Refusal::invalid("template"))?
        } else {
            request.prompt_text().to_owned()
        };
        let expiry = now
            .saturating_add(frozen.ttl_ms)
            .min(delivery.expires_at_ms.unwrap_or(u64::MAX));
        if expiry > i64::MAX as u64 {
            return Err(Refusal::invalid("expires_at_ms"));
        }
        let result = self.store.with_conn_fenced(|conn| {
            if let Some(existing) = lookup(conn, reference, &request.send_id)? {
                return Ok(check_identity(&existing.identity, params).map_err(AdmissionRefusal::Request));
            }
            // The ledger checks identity before writing. A refusal therefore returns
            // without recording metadata or superseding another send.
            if let Err(refusal) = SteerLedger::accept_in_transaction(conn, session, agent, &steer_id, SendDelivery::Steer, &text, now as i64)? {
                return Ok(Err(AdmissionRefusal::Ledger(refusal)));
            }
            if let Some(key) = &delivery.dedupe_key {
                conn.execute("UPDATE cc_reminder_send SET terminal='superseded' WHERE session_ref=?1 AND dedupe_key=?2 AND terminal IS NULL AND expires_at_ms>?3 AND steer_id IN (SELECT send_id FROM steer_send WHERE state='accepted')", params![reference,key,crate::cc_step_lane::now_ms()])?;
            }
            conn.execute("INSERT INTO cc_reminder_send VALUES (?1,?2,?3,?4,?5,?6,NULL,?7)",
                params![reference,request.send_id,steer_id,identity,delivery.dedupe_key,expiry,delivery.modes.contains(&order::Mode::Steer)])?;
            Ok(Ok(()))
        }).map_err(Refusal::unavailable)?;
        result.map_err(AdmissionRefusal::into_refusal)?;
        self.status(reference, session, agent, &request.send_id)
    }

    fn lookup(&self, reference: &str, id: &str) -> Result<Option<Record>, Refusal> {
        self.store
            .with_read(|conn| lookup(conn, reference, id))
            .map_err(Refusal::unavailable)
    }

    pub(crate) fn status(
        &self,
        reference: &str,
        session: &str,
        agent: Option<&str>,
        id: &str,
    ) -> Result<send::SendReply, Refusal> {
        let record = self
            .lookup(reference, id)?
            .ok_or_else(|| Refusal::new(errors::UNKNOWN_SEND))?;
        if let Some(state) = record.terminal {
            return Ok(send::SendReply::new(state));
        }
        let steer = self
            .ledger
            .record(session, agent, &record.steer_id)
            .map_err(Refusal::unavailable)?
            .ok_or_else(|| Refusal::new(errors::TRANSIENT))?;
        Ok(match steer.state {
            SteerState::Accepted
                if order::expired(Some(record.expires_at_ms), crate::cc_step_lane::now_ms()) =>
            {
                send::SendReply::new("expired")
            }
            SteerState::Accepted => {
                send::SendReply::new("pending").with_submission_id(record.steer_id)
            }
            SteerState::Taken | SteerState::Unknown => {
                send::SendReply::new("active").with_delivered(send::Delivered::new("unknown"))
            }
            SteerState::Delivered => {
                let mut delivered =
                    send::Delivered::new(steer.delivered_as.map_or("unknown", |d| d.as_str()));
                if let Some(row) = steer.row_ref {
                    delivered = delivered.with_ref(row);
                }
                send::SendReply::new("active").with_delivered(delivered)
            }
        })
    }
}

struct Record {
    steer_id: String,
    identity: String,
    terminal: Option<String>,
    expires_at_ms: u64,
}

fn lookup(conn: &Connection, reference: &str, id: &str) -> rusqlite::Result<Option<Record>> {
    conn.query_row("SELECT steer_id,identity,terminal,expires_at_ms FROM cc_reminder_send WHERE session_ref=?1 AND send_id=?2",
        params![reference,id], |r| Ok(Record { steer_id:r.get(0)?, identity:r.get(1)?, terminal:r.get(2)?, expires_at_ms:r.get(3)? })).optional()
}

enum AdmissionRefusal {
    Request(Refusal),
    Ledger(SteerRefusal),
}

impl AdmissionRefusal {
    fn into_refusal(self) -> Refusal {
        match self {
            Self::Request(refusal) => refusal,
            Self::Ledger(SteerRefusal::SendIdReuse { field }) => Refusal::reuse(field.as_str()),
            Self::Ledger(_) => Refusal::invalid("send_id"),
        }
    }
}

fn check_identity(recorded: &str, requested: &Value) -> Result<(), Refusal> {
    let old: Value = serde_json::from_str(recorded).map_err(Refusal::unavailable)?;
    let old = old
        .as_object()
        .ok_or_else(|| Refusal::new(errors::TRANSIENT))?;
    let new = requested
        .as_object()
        .ok_or_else(|| Refusal::invalid("params"))?;
    for field in old.keys().chain(new.keys()) {
        if old.get(field) != new.get(field) {
            return Err(Refusal::reuse(field));
        }
    }
    Ok(())
}

/// Only the plugin's authenticated step take can collect a reminder. Idle polling
/// omits the delivery filter, whereas a completed tool call asks only for steers.
struct ReminderPolicy;
impl SteerTakePolicy for ReminderPolicy {
    fn allows(
        &self,
        conn: &Connection,
        record: &SteerRecord,
        only: Option<SendDelivery>,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let metadata: Option<(u64,Option<String>,bool)> = conn.query_row(
            "SELECT expires_at_ms,terminal,step_allowed FROM cc_reminder_send WHERE steer_id=?1", [&record.send_id],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((expiry, terminal, step_allowed)) = metadata else {
            return Ok(true);
        };
        if terminal.is_some() {
            return Ok(false);
        }
        if order::expired(Some(expiry), now.max(0) as u64) {
            conn.execute(
                "UPDATE cc_reminder_send SET terminal='expired' WHERE steer_id=?1",
                [&record.send_id],
            )?;
            return Ok(false);
        }
        Ok(step_allowed && only == Some(SendDelivery::Steer))
    }
}

#[cfg(test)]
mod tests;
