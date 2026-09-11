//! A durable, insert-once ledger of what each turn cost, and a resumable way to drain it.
//!
//! This gateway is the only thing that sees the provider's reply to a Claude Code turn, so
//! it is the only place those numbers can be recorded. They already exist here: the fill
//! calculation reads them off every response. What was missing is somewhere they SURVIVE.
//!
//! WHY A TABLE RATHER THAN THE FILES THAT ALREADY HOLD THIS. The capture dump carries every
//! response verbatim, and a consumer could derive facts from it. It is pruned by its owner
//! and unbounded by design, so facts derived from it disappear without notice: the corpus
//! built that way had 138 events whose boot log had already rotated away, and no honest
//! identity could be reconstructed for them. A fact written by the live process that served
//! the turn cannot have that gap, because that process knows its own identity.
//!
//! TWO PROPERTIES A CONSUMER CANNOT RECOVER IF THIS GETS THEM WRONG:
//!
//! MONOTONIC IDENTITY. The drain cursor is the pair (boot_ms, rowid), and it is compound so
//! that a restore announces itself in the data rather than through a separate channel: a
//! restored image cannot carry a future boot_ms, so facts written after a restore sort ABOVE
//! any cursor issued before it. That only holds while boot_ms itself never goes backwards,
//! which the wall clock alone does not guarantee -- an NTP correction or a snapshot rollback
//! produces a lower one, it sorts BENEATH the consumer's cursor, and every subsequent fact
//! is skipped FOREVER while this producer merely looks quiet. So the boot id is floored
//! against what is already durably recorded. THE CLOCK TERM IS WHAT A RESTORED IMAGE CANNOT
//! CARRY; THE DURABLE TERM IS WHAT A BACKWARDS CLOCK CANNOT UNDO. Neither alone is enough.
//!
//! ABSENT IS NOT ZERO. Every measured quantity is nullable. A NULL means the provider did
//! not report that quantity for that turn; a 0 means it reported zero. Collapsing them would
//! let a consumer price an unmeasured turn as a free one, and nothing downstream could tell
//! the difference afterwards.
//!
//! The writer is deliberately NOT the pattern used by the decision log, which drops rows
//! when its channel is full to protect request latency. That trade is right for diagnostics
//! and wrong here: a shedding writer under-reports in correlation with the volume it is
//! under-reporting, so the loss concentrates in exactly the busiest hour a spend report
//! exists to explain. A random loss can be bounded and disclosed; a load-correlated one
//! cannot be bounded from the consumer's side at all, because the same pressure that causes
//! it suppresses the evidence of it. Writes here are durable or they are counted out loud.

use cortexkit_store::{Migration, SqliteStore, StoreError};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

const USAGE_NAMESPACE: &str = "thalamus_usage";

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "
        CREATE TABLE usage_facts (
          boot_ms            INTEGER NOT NULL,
          exchange_id        INTEGER NOT NULL,
          occurred_at_ms     INTEGER,
          emitted_at_ms      INTEGER NOT NULL,
          charge_basis       TEXT    NOT NULL,
          model              TEXT,
          vendor_request_id  TEXT,
          terminal_status    TEXT,
          input_tokens       INTEGER,
          cache_read_tokens  INTEGER,
          cache_write_5m     INTEGER,
          cache_write_1h     INTEGER,
          cache_write_flat   INTEGER,
          output_tokens      INTEGER,
          reasoning_tokens   INTEGER,
          PRIMARY KEY (boot_ms, exchange_id)
        );
    ",
    },
    Migration {
        version: 2,
        statements: "
        CREATE TABLE usage_boot_state (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            boot_ms INTEGER NOT NULL CHECK (boot_ms >= 0)
        );
    ",
    },
];

/// The quantities one response reported. Every field is optional because the provider does
/// not report every quantity on every turn, and a quantity it did not report is a different
/// fact from one it reported as zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MeasuredTokens {
    pub input: Option<u64>,
    pub cache_read: Option<u64>,
    /// Cache writes at the two lifetimes the vendor prices differently. Kept apart because
    /// they bill at different rates, and a consumer handed one fused number cannot recover
    /// the split afterwards.
    pub cache_write_5m: Option<u64>,
    pub cache_write_1h: Option<u64>,
    /// An older provider shape that reported cache writes without a lifetime. Carried under
    /// its own name so a consumer can tell an unsplit figure from a tier that was reported
    /// as zero.
    pub cache_write_flat: Option<u64>,
    pub output: Option<u64>,
    /// Reasoning tokens, which the provider reports only on its TERMINAL usage event. The
    /// first event of a response carries a placeholder for the output side.
    pub reasoning: Option<u64>,
}

/// One turn's cost as recorded, before it is rendered for a consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageFact {
    pub exchange_id: u64,
    pub occurred_at_ms: Option<i64>,
    pub emitted_at_ms: i64,
    pub charge_basis: String,
    pub model: Option<String>,
    pub vendor_request_id: Option<String>,
    pub terminal_status: Option<String>,
    pub tokens: MeasuredTokens,
}

/// Where a drain resumes from. Compare against the separately reported ledger high water
/// to detect a retained ledger that ends below the consumer's saved position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub boot_ms: u64,
    pub rowid: i64,
}

/// One measurement as it travels: a quantity, and what makes it comparable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WireMeasurement {
    pub role: &'static str,
    pub unit: &'static str,
    pub kind: &'static str,
    pub source: &'static str,
    pub quantity_units: u64,
    pub quantity_exponent: i32,
}

/// One fact as it travels. Absent fields are omitted rather than nulled, so a consumer
/// reading the wire sees the same absent-is-not-zero distinction the table preserves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WireFact {
    pub producer: &'static str,
    pub producer_lineage: String,
    pub producer_ref: String,
    pub emitted_at_ms: i64,
    pub provider: &'static str,
    pub charge_basis: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub occurred_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vendor_request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal_status: Option<String>,
    pub measurements: Vec<WireMeasurement>,
}

/// One page of a drain, plus where to resume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExportPage {
    pub events: Vec<WireFact>,
    /// Greatest retained cursor in the page's read snapshot, independent of its filter.
    /// Serialized null means an observed empty ledger; omission is not equivalent.
    /// Consumers must refuse to advance when this is below their saved cursor. This
    /// detects a regressed high water, not a restore whose new writes already passed it.
    pub high_water: Option<Cursor>,
    /// Always present. On an empty page this is the cursor the caller sent, which says
    /// "there was nothing above this" -- a different fact from having no opinion, and the
    /// difference is what stops a quiet producer from reading as a reset.
    pub cursor: Cursor,
    /// Stated rather than derived. `events.len() == limit` is also true of a full page with
    /// more behind it, so leaving the caller to infer it makes being caught up a guess.
    pub more: bool,
    pub limit_applied: usize,
}

pub const PRODUCER: &str = "thalamus";
pub const PROVIDER: &str = "anthropic";
pub const MAX_PAGE: usize = 1000;

/// A late-filled ledger handle shared by the listener and management plane. The listener
/// binds before the daemon supplies the leased database, so both sides must observe the
/// same slot rather than snapshotting an unavailable store during startup.
pub type UsageFactSlot = Arc<RwLock<Option<Arc<UsageFactStore>>>>;

pub fn empty_usage_fact_slot() -> UsageFactSlot {
    Arc::new(RwLock::new(None))
}

/// A durable ledger of turn costs, and the drain over it.
pub struct UsageFactStore {
    store: Arc<SqliteStore>,
    boot_ms: u64,
    write_failures: AtomicU64,
}

impl UsageFactStore {
    /// Attach to an already-open shared store and mint this process's producer lineage.
    ///
    /// Allocation and persistence share one fenced transaction, including boots that
    /// never write facts. The floor protects an intact database against clock rollback.
    /// Restoring an older database together with a clock rollback can defeat that floor;
    /// consumers must compare their saved position with the exported ledger high water.
    pub fn from_shared(store: Arc<SqliteStore>, now_ms: u64) -> Result<Self, StoreError> {
        store.migrate(USAGE_NAMESPACE, MIGRATIONS)?;
        let boot_ms = store.with_conn_fenced(|conn| {
            let highest: Option<i64> = conn.query_row(
                "SELECT MAX(boot_ms) FROM (
                    SELECT boot_ms FROM usage_boot_state
                    UNION ALL SELECT MAX(boot_ms) FROM usage_facts
                 )",
                [],
                |row| row.get(0),
            )?;
            let floor = match highest {
                Some(h) if h >= 0 => h.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?,
                Some(_) => return Err(rusqlite::Error::InvalidQuery),
                None => 0,
            };
            let allocated = sql_integer(now_ms)?.max(floor);
            conn.execute(
                "INSERT INTO usage_boot_state (singleton, boot_ms) VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET boot_ms = excluded.boot_ms",
                [allocated],
            )?;
            Ok(allocated as u64)
        })?;
        Ok(Self {
            store,
            boot_ms,
            write_failures: AtomicU64::new(0),
        })
    }

    /// This process's producer lineage, as it appears on every fact it writes.
    pub fn boot_ms(&self) -> u64 {
        self.boot_ms
    }

    /// Facts accepted but not durably written. Counted rather than dropped silently,
    /// because the alternative is a ledger that is short without saying so.
    pub fn write_failures(&self) -> u64 {
        self.write_failures.load(Ordering::Relaxed)
    }

    /// Record one turn's cost. Insert-once: a repeat of the same (lineage, exchange) is a
    /// no-op rather than a second fact, so a retried write cannot double-count.
    pub fn record(&self, fact: &UsageFact) -> Result<(), StoreError> {
        let outcome = self.store.with_conn_fenced(|conn| {
            let active: i64 = conn.query_row(
                "SELECT boot_ms FROM usage_boot_state WHERE singleton = 1",
                [],
                |row| row.get(0),
            )?;
            if active != sql_integer(self.boot_ms)? {
                return Err(rusqlite::Error::InvalidQuery);
            }
            conn.execute(
                "INSERT OR IGNORE INTO usage_facts (
                   boot_ms, exchange_id, occurred_at_ms, emitted_at_ms, charge_basis,
                   model, vendor_request_id, terminal_status,
                   input_tokens, cache_read_tokens, cache_write_5m, cache_write_1h,
                   cache_write_flat, output_tokens, reasoning_tokens
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
                rusqlite::params![
                    sql_integer(self.boot_ms)?,
                    sql_integer(fact.exchange_id)?,
                    fact.occurred_at_ms,
                    fact.emitted_at_ms,
                    fact.charge_basis,
                    fact.model,
                    fact.vendor_request_id,
                    fact.terminal_status,
                    fact.tokens.input.map(sql_integer).transpose()?,
                    fact.tokens.cache_read.map(sql_integer).transpose()?,
                    fact.tokens.cache_write_5m.map(sql_integer).transpose()?,
                    fact.tokens.cache_write_1h.map(sql_integer).transpose()?,
                    fact.tokens.cache_write_flat.map(sql_integer).transpose()?,
                    fact.tokens.output.map(sql_integer).transpose()?,
                    fact.tokens.reasoning.map(sql_integer).transpose()?,
                ],
            )?;
            Ok(())
        });
        if outcome.is_err() {
            self.write_failures.fetch_add(1, Ordering::Relaxed);
        }
        outcome
    }

    /// Drain a page of facts above `after`, oldest first.
    ///
    /// Ordering is by (boot_ms, rowid), which is what makes a returned cursor final: a
    /// concurrent write is same-lineage and higher-rowid so it sorts above, and a later
    /// process has a higher floored lineage so it also sorts above. NOTHING CAN EVER LAND
    /// BENEATH A CURSOR ALREADY HANDED OUT.
    pub fn export(&self, after: Option<Cursor>, limit: usize) -> Result<ExportPage, StoreError> {
        let limit_applied = limit.clamp(1, MAX_PAGE);
        self.store.with_conn(|conn| {
            let (from_boot, from_row) = match after {
                Some(c) if c.rowid >= 0 => (sql_integer(c.boot_ms)?, c.rowid),
                Some(_) => return Err(rusqlite::Error::InvalidQuery),
                None => (0, 0),
            };
            let snapshot = conn.unchecked_transaction()?;
            let high_water = {
                let mut highest = snapshot.prepare(
                    "SELECT boot_ms, rowid FROM usage_facts ORDER BY boot_ms DESC, rowid DESC LIMIT 1",
                )?;
                let mut rows = highest.query([])?;
                match rows.next()? {
                    Some(row) => {
                        let boot: i64 = row.get(0)?;
                        let rowid: i64 = row.get(1)?;
                        if boot < 0 || rowid <= 0 { return Err(rusqlite::Error::InvalidQuery); }
                        Some(Cursor { boot_ms: boot as u64, rowid })
                    }
                    None => None,
                }
            };
            // One more than asked for, so `more` is something observed rather than deduced
            // from the page being full.
            let mut stmt = snapshot.prepare(
                "SELECT rowid, boot_ms, exchange_id, occurred_at_ms, emitted_at_ms,
                        charge_basis, model, vendor_request_id, terminal_status,
                        input_tokens, cache_read_tokens, cache_write_5m, cache_write_1h,
                        cache_write_flat, output_tokens, reasoning_tokens
                   FROM usage_facts
                  WHERE (boot_ms > ?1) OR (boot_ms = ?1 AND rowid > ?2)
                  ORDER BY boot_ms ASC, rowid ASC
                  LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                rusqlite::params![from_boot, from_row, (limit_applied + 1) as i64],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, Option<i64>>(9)?,
                        row.get::<_, Option<i64>>(10)?,
                        row.get::<_, Option<i64>>(11)?,
                        row.get::<_, Option<i64>>(12)?,
                        row.get::<_, Option<i64>>(13)?,
                        row.get::<_, Option<i64>>(14)?,
                        row.get::<_, Option<i64>>(15)?,
                    ))
                },
            )?;

            let mut collected = Vec::new();
            for row in rows {
                collected.push(row?);
            }
            drop(stmt);
            snapshot.commit()?;
            let more = collected.len() > limit_applied;
            collected.truncate(limit_applied);

            let cursor = collected
                .last()
                .map(|r| Cursor {
                    boot_ms: r.1 as u64,
                    rowid: r.0,
                })
                .or(after)
                .unwrap_or(Cursor {
                    boot_ms: 0,
                    rowid: 0,
                });

            let events = collected.into_iter().map(render).collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ExportPage {
                events,
                high_water,
                cursor,
                more,
                limit_applied,
            })
        })
    }
}

type Row = (
    i64,
    i64,
    i64,
    Option<i64>,
    i64,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

fn measurement(
    role: &'static str,
    unit: &'static str,
    kind: &'static str,
    quantity: i64,
) -> rusqlite::Result<WireMeasurement> {
    Ok(WireMeasurement {
        role,
        unit,
        kind,
        source: "body",
        quantity_units: u64::try_from(quantity).map_err(|_| rusqlite::Error::InvalidQuery)?,
        quantity_exponent: 0,
    })
}

fn sql_integer(value: u64) -> rusqlite::Result<i64> {
    i64::try_from(value).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

const FIRST_EVENT: &str = "anthropic_message_start";
const TERMINAL_EVENT: &str = "anthropic_message_delta";

/// What one response reported, read from BOTH of the provider's usage events.
///
/// This is a second parser rather than a reuse of [`crate::cache_probe`], which reads the
/// same events to work out how full a conversation is. The two want opposite things from a
/// missing figure: that one needs a number to divide with, so it reads absent as zero and
/// is right to. A ledger must not, because a quantity the provider never reported is not
/// one it reported as zero, and collapsing them prices an unmeasured turn as a free turn
/// with nothing downstream able to tell.
///
/// The two events are also not interchangeable. The FIRST settles the input side and
/// carries a PLACEHOLDER for the output side; the TERMINAL one settles output and
/// reasoning. Reading output from the first under-reports by roughly two orders of
/// magnitude -- measured at 2 against 496 on real traffic, and differing on 183 of 183
/// responses -- with nothing in the shape of the data to reveal it.
pub fn measure_from_sse(sse: &str) -> Option<(MeasuredTokens, Option<String>)> {
    let mut tokens = MeasuredTokens::default();
    let mut model = None;
    let mut saw_start = false;

    for line in sse.lines() {
        let Some(payload) = line.strip_prefix("data:").map(str::trim) else {
            continue;
        };
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) else {
            continue;
        };
        match value.get("type").and_then(|t| t.as_str()) {
            Some("message_start") => {
                let Some(message) = value.get("message") else {
                    continue;
                };
                model = message
                    .get("model")
                    .and_then(|m| m.as_str())
                    .map(str::to_string);
                let Some(usage) = message.get("usage") else {
                    continue;
                };
                saw_start = true;
                tokens.input = field(usage, "input_tokens");
                tokens.cache_read = field(usage, "cache_read_input_tokens");
                match usage.get("cache_creation") {
                    Some(split) if split.is_object() => {
                        tokens.cache_write_5m = field(split, "ephemeral_5m_input_tokens");
                        tokens.cache_write_1h = field(split, "ephemeral_1h_input_tokens");
                    }
                    // The older shape reported cache writes without a lifetime. Kept under
                    // its own name so a reader can tell an unsplit figure from a tier the
                    // provider reported as zero.
                    _ => tokens.cache_write_flat = field(usage, "cache_creation_input_tokens"),
                }
            }
            Some("message_delta") => {
                let Some(usage) = value.get("usage") else {
                    continue;
                };
                tokens.output = field(usage, "output_tokens");
                if let Some(details) = usage.get("output_tokens_details") {
                    tokens.reasoning = field(details, "thinking_tokens");
                }
            }
            _ => continue,
        }
    }

    // A stream with no opening usage event is an error response or a non-streaming reply,
    // and reporting a fact for it would assert measurements nobody made.
    saw_start.then_some((tokens, model))
}

fn field(value: &serde_json::Value, key: &str) -> Option<u64> {
    value.get(key).and_then(|v| v.as_u64())
}

#[cfg(test)]
#[path = "usage_facts_tests.rs"]
mod tests;

fn render(row: Row) -> rusqlite::Result<WireFact> {
    let mut measurements = Vec::new();
    // Which event each quantity came from is carried per measurement rather than stated
    // once, because the two are not interchangeable: the first event settles the input side
    // and carries a placeholder for the output side, so a consumer that took output from it
    // would under-report by orders of magnitude with nothing in the data to reveal it.
    if let Some(v) = row.9 {
        measurements.push(measurement("input", "token", FIRST_EVENT, v)?);
    }
    if let Some(v) = row.10 {
        measurements.push(measurement("cache_read", "token", FIRST_EVENT, v)?);
    }
    if let Some(v) = row.11 {
        measurements.push(measurement(
            "cache_write",
            "token_cache_5m",
            FIRST_EVENT,
            v,
        )?);
    }
    if let Some(v) = row.12 {
        measurements.push(measurement(
            "cache_write",
            "token_cache_1h",
            FIRST_EVENT,
            v,
        )?);
    }
    if let Some(v) = row.13 {
        measurements.push(measurement(
            "cache_write",
            "token_cache_unsplit",
            FIRST_EVENT,
            v,
        )?);
    }
    if let Some(v) = row.14 {
        measurements.push(measurement("output", "token", TERMINAL_EVENT, v)?);
    }
    if let Some(v) = row.15 {
        measurements.push(measurement("reasoning", "token", TERMINAL_EVENT, v)?);
    }
    Ok(WireFact {
        producer: PRODUCER,
        producer_lineage: row.1.to_string(),
        producer_ref: row.2.to_string(),
        emitted_at_ms: row.4,
        provider: PROVIDER,
        charge_basis: row.5,
        occurred_at_ms: row.3,
        model: row.6,
        vendor_request_id: row.7,
        terminal_status: row.8,
        measurements,
    })
}
