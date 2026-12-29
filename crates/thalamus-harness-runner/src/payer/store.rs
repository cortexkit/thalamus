//! The payer store's file: `<module data folder>/payer/payer.db`, written by this module
//! alone and read by Astrocyte. See the payer store section of `docs/data-model.md`
//! for the payer facts and deletion rule.
//!
//! It is a store of its own, beside the runner's `store.db`: Astrocyte opens it read-only
//! and closes it after every read, so it never meets the runner's long-lived connections,
//! and its rows hold only payer facts. Its tables are the contract's DDL, created by this
//! namespace's migrations; a build that predates this store never opens the file.
use super::report::Row;
use cortexkit_store::{Isolation, Migration, SqliteStore, StorageBackend, StorageDescriptor};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};
use thalamus_high_water::{HighWater, Scrub};

mod carried;

pub const NAMESPACE: &str = "payer";
pub(crate) const VERSION: u32 = 2;

/// The contract's tables, word for word, and the two meta rows written when the store is
/// created: the schema version, and the store's first incarnation, a random id.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "CREATE TABLE payer_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE payer_session (
  harness         TEXT NOT NULL,
  session         TEXT NOT NULL,
  owner_principal TEXT,
  declared_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (harness, session)
);
CREATE TABLE payer_record (
  seq                  INTEGER PRIMARY KEY AUTOINCREMENT,
  attempt_id           TEXT NOT NULL UNIQUE,
  harness              TEXT NOT NULL,
  session              TEXT NOT NULL,
  request_kind         TEXT NOT NULL,
  step_ref             TEXT,
  recorded_at_ms       INTEGER NOT NULL,
  provider             TEXT NOT NULL,
  model                TEXT NOT NULL,
  charge_basis         TEXT,
  auth_selection       TEXT NOT NULL,
  account_ref          TEXT,
  outcome              TEXT,
  provider_request_id  TEXT,
  provider_response_id TEXT,
  usage_json           TEXT
);
INSERT INTO payer_meta(key, value) VALUES ('schema_version', '1');
INSERT INTO payer_meta(key, value) VALUES ('incarnation', lower(hex(randomblob(16))));",
    },
    Migration {
        version: VERSION,
        statements: "ALTER TABLE payer_record ADD COLUMN admission_id TEXT;
UPDATE payer_meta SET value='2' WHERE key='schema_version';",
    },
];

// Keep the payer chain at version 2 so older builds can still open and write the store.
const RUNS_NAMESPACE: &str = "payer_runs";
const RUNS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "ALTER TABLE payer_record ADD COLUMN run_id TEXT;
ALTER TABLE payer_record ADD COLUMN turn_id TEXT;",
}];

const PAYER_CHAINS: [(&str, &[Migration], &str); 2] = [
    (NAMESPACE, MIGRATIONS, "payer store schema ahead"),
    (RUNS_NAMESPACE, RUNS_MIGRATIONS, "payer runs schema ahead"),
];

// Enable only after the Spending Tracker can read the payer-paid-credits-v1 samples.
pub(super) const WRITE_PAID_CREDITS: bool = false;
const PAID_CREDITS_CHAIN: (&str, &[Migration], &str) = (
    "payer_paid_credits",
    &[Migration {
        version: 1,
        statements: "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER CHECK (paid_credits = 1);
ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER CHECK (provider_paid_credits IN (0, 1));",
    }],
    "payer paid credits schema ahead",
);

const SIGN_IN_CHAIN: (&str, &[Migration], &str) = (
    "payer_sign_in",
    &[Migration {
        version: 1,
        statements: "ALTER TABLE payer_record ADD COLUMN sign_in_provider TEXT;
ALTER TABLE payer_record ADD COLUMN sign_in_method TEXT;",
    }],
    "payer sign-in facts schema ahead",
);

fn payer_chains(
    paid_credits: bool,
) -> impl Iterator<Item = (&'static str, &'static [Migration], &'static str)> {
    PAYER_CHAINS
        .into_iter()
        .chain(paid_credits.then_some(PAID_CREDITS_CHAIN))
        .chain(paid_credits.then_some(SIGN_IN_CHAIN))
}

/// One number for the payer store's schema that grows with every migration: its chains'
/// versions added up.
pub fn schema_number() -> u32 {
    payer_chains(WRITE_PAID_CREDITS)
        .filter_map(|(_, chain, _)| Some(chain.last()?.version))
        .sum()
}

/// Highest supported versions for the chains applied when the payer store opens.
pub fn chain_versions() -> impl Iterator<Item = (&'static str, u32)> {
    payer_chains(WRITE_PAID_CREDITS)
        .map(|(name, chain, _)| (name, chain))
        .chain([
            (
                crate::fact_events::NAMESPACE,
                crate::fact_events::MIGRATIONS,
            ),
            (
                thalamus_high_water::PAYER_NAMESPACE,
                thalamus_high_water::PAYER_MIGRATIONS,
            ),
        ])
        .map(|(name, chain)| (name, chain.last().map_or(0, |migration| migration.version)))
}

/// The payer store's one counter family: every `payer_record` row inserted is counted on
/// it, so the restore check sees a copy older than the rows it handed out.
pub(crate) const ROWS: thalamus_high_water::Family = thalamus_high_water::Family {
    name: "payer_records",
    block: 4_096,
    unbounded: thalamus_high_water::Unbounded::WallClock,
};
pub(crate) const FAMILIES: &[thalamus_high_water::Family] = &[ROWS];

/// How long after a row was written Astrocyte's watermark must have passed it before
/// the row may be deleted.
pub const GRACE_MS: u64 = 60_000;

/// The key of the moment, in Unix milliseconds, at which this store was last found restored.
/// Its reader may have read the store before that, up to a moment after the rows in the copy
/// were written, and never have seen them. So they all count as written at this moment.
const RESTORED_AT: &str = "restored_at_ms";

/// Where the payer store lives under the module's data root.
pub fn path(module_root: &Path) -> std::path::PathBuf {
    module_root.join("payer").join("payer.db")
}

/// Open the payer store at `path`, creating it on first use, and run its restore check.
/// A restore of an older copy gives the store a new incarnation, so Astrocyte reads it
/// again from the lowest `seq` instead of skipping the rows the copy reuses numbers for.
pub fn open(path: &Path) -> Result<(Arc<SqliteStore>, Arc<HighWater>), crate::Error> {
    open_configured(path, WRITE_PAID_CREDITS)
}

pub(super) fn open_configured(
    path: &Path,
    paid_credits: bool,
) -> Result<(Arc<SqliteStore>, Arc<HighWater>), crate::Error> {
    let directory = path.parent().ok_or("payer store path has no parent")?;
    #[cfg(unix)]
    std::fs::create_dir_all(directory)?;
    #[cfg(windows)]
    {
        broca_owner_only::create_dir_all(directory)?;
        broca_owner_only::repair(directory)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
    }
    let store = Arc::new(cortexkit_store::open_sqlite(&StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: format!("{}-payer", crate::MODULE_ID),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })?);
    crate::removals::flush_checkpoints_fully(&store)?;
    for (name, chain, refused) in payer_chains(paid_credits) {
        if store.migrate(name, chain)?.store_ahead() {
            return Err(refused.into());
        }
    }
    crate::fact_events::enable_payer(&store)?;
    // Payer bus facts have no reader. A rollback build would only publish these
    // queued copies to a subject with no consumer; Astrocyte reads payer_record directly.
    store.with_conn_fenced(|tx| {
        tx.execute(
            "DELETE FROM harness_fact_outbox WHERE event_name='payer_row'",
            [],
        )?;
        Ok(())
    })?;
    let handle = thalamus_high_water::check_payer(
        &store,
        &thalamus_high_water::Config::new(crate::MODULE_ID, path, FAMILIES),
    )?
    .finish(store.clone(), repair)?;
    if handle.report().is_warning() {
        tracing::warn!(target: "payer", path = %path.display(), report = ?handle.report(),
            "payer store restored from an older copy, or its restore check found an anomaly");
    }
    carried::take_over(directory, &store, &handle, paid_credits);
    Ok((store, handle))
}

/// With the intact sidecar from a terminal stop, detected row loss gives the restored payer
/// store a new incarnation, and notes when that was ([`RESTORED_AT`]). The repair also
/// advances an existing `payer_record` SQLite
/// sequence. A copy made before the first payer row has no sequence to advance; readers
/// must key their cursor by incarnation and sequence. A copy with no loss keeps its
/// incarnation.
fn repair(tx: &Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO payer_meta(key, value) VALUES ('incarnation', lower(hex(randomblob(16))))
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        [],
    )?;
    set_restored_at(tx, crate::now().0 as i64)?;
    let seq: Option<i64> = tx
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='payer_record'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(seq) = seq {
        let raised = scrub.raise(ROWS.name).apply(seq.max(0) as u64);
        tx.execute(
            "UPDATE sqlite_sequence SET seq=?1 WHERE name='payer_record'",
            [i64::try_from(raised).unwrap_or(i64::MAX)],
        )?;
    }
    Ok(())
}

fn set_restored_at(tx: &Transaction<'_>, now_ms: i64) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO payer_meta(key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![RESTORED_AT, now_ms.to_string()],
    )?;
    Ok(())
}

/// The store's current incarnation.
#[cfg(any(test, feature = "test-seams"))]
pub fn incarnation(store: &SqliteStore) -> Result<String, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.query_row(
            "SELECT value FROM payer_meta WHERE key='incarnation'",
            [],
            |r| r.get(0),
        )
    })?)
}

/// Record that `session` of `harness` exists, owned by `owner`, before any of its
/// requests is written. A session declared again keeps its first declaration time; its
/// owner follows the latest declaration (an adopted head's owner is its adopter).
pub fn declare(
    store: &SqliteStore,
    harness: &str,
    session: &str,
    owner: Option<&str>,
    now_ms: u64,
) -> Result<(), crate::Error> {
    store.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO payer_session(harness, session, owner_principal, declared_at_ms)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(harness, session) DO UPDATE SET owner_principal=excluded.owner_principal
             WHERE owner_principal IS NOT excluded.owner_principal",
            params![harness, session, owner, now_ms as i64],
        )?;
        Ok(())
    })?;
    Ok(())
}

fn keep_declaration(
    tx: &Transaction<'_>,
    harness: &str,
    session: &str,
    owner: Option<&str>,
    at_ms: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO payer_session(harness, session, owner_principal, declared_at_ms)
         VALUES (?1, ?2, ?3, ?4) ON CONFLICT(harness, session) DO NOTHING",
        params![harness, session, owner, at_ms],
    )
}

/// What [`insert`] did with the rows it was given.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Inserted {
    /// How many rows were new.
    pub new: usize,
    /// Rows left unwritten because their `attempt_id` already names another request.
    pub reused: Vec<Reused>,
}

/// An `attempt_id` offered for a second request. The first request's row stays and the
/// second has none, so the second request's payer is lost: an `attempt_id` identifies
/// one provider attempt for good, and a reporter that hands one out twice (a counter
/// that starts again with its process, say) loses every later row this way.
#[derive(Debug, PartialEq, Eq)]
pub struct Reused {
    pub attempt_id: String,
    pub harness: String,
    /// The session of the row already stored.
    pub stored_session: String,
    /// The session of the row left unwritten.
    pub session: String,
}

/// Write `rows` in one transaction at `now_ms`. A row whose `attempt_id` is already
/// stored is left as it is: a row is never rewritten once written. Such a row is either
/// the same request offered again (a queue replayed after a restore, say), which is
/// expected and says nothing, or another request under an id already used, which is
/// answered in [`Inserted::reused`].
pub fn insert(
    store: &SqliteStore,
    high_water: &HighWater,
    rows: &[Row],
    now_ms: u64,
) -> Result<Inserted, crate::Error> {
    insert_configured(store, high_water, rows, now_ms, WRITE_PAID_CREDITS)
}

pub(super) fn insert_configured(
    store: &SqliteStore,
    high_water: &HighWater,
    rows: &[Row],
    now_ms: u64,
    paid_credits: bool,
) -> Result<Inserted, crate::Error> {
    write_rows(
        store,
        high_water,
        rows.iter().map(|row| WriteRow {
            row,
            recorded_at_ms: now_ms as i64,
            declaration: None,
            provider_paid_credits: None,
        }),
        paid_credits,
        None,
    )
}

struct WriteRow<'a> {
    row: &'a Row,
    recorded_at_ms: i64,
    declaration: Option<&'a carried::Declaration>,
    provider_paid_credits: Option<bool>,
}

fn write_rows<'a>(
    store: &SqliteStore,
    high_water: &HighWater,
    rows: impl Iterator<Item = WriteRow<'a>> + Clone,
    paid_credits: bool,
    restored_at_ms: Option<i64>,
) -> Result<Inserted, crate::Error> {
    let mut failure = None;
    let mut reused = Vec::new();
    let written = store.with_conn_fenced(|tx| {
        let mut written = 0;
        reused.clear();
        for WriteRow {
            row,
            recorded_at_ms,
            declaration,
            provider_paid_credits,
        } in rows.clone()
        {
            if restored_at_ms.is_some()
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM payer_record WHERE attempt_id=?1)",
                    [&row.attempt_id],
                    |r| r.get::<_, bool>(0),
                )?
            {
                continue;
            }
            let new = tx.execute(
                "INSERT OR IGNORE INTO payer_record(attempt_id, harness, session, request_kind,
                    step_ref, recorded_at_ms, provider, model, charge_basis, auth_selection,
                    account_ref, outcome, provider_request_id, provider_response_id, usage_json,
                    admission_id, run_id, turn_id)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
                params![
                    row.attempt_id,
                    row.harness,
                    row.session,
                    row.request_kind,
                    row.step_ref,
                    recorded_at_ms,
                    row.provider,
                    row.model,
                    row.charge_basis,
                    row.auth_selection,
                    row.account_ref,
                    row.outcome,
                    row.provider_request_id,
                    row.provider_response_id,
                    row.usage_json,
                    row.admission_id,
                    row.run_id,
                    row.turn_id,
                ],
            )?;
            written += new;
            if new == 0 {
                reused.extend(other_request(tx, row)?);
            } else if paid_credits
                && (row.paid_credits || provider_paid_credits.is_some() || row.sign_in.is_some())
            {
                let sign_in = row.sign_in.as_ref();
                tx.execute(
                    "UPDATE payer_record SET paid_credits=?1, provider_paid_credits=?2,
                     sign_in_provider=?3, sign_in_method=?4 WHERE seq=?5",
                    params![
                        row.paid_credits.then_some(1),
                        provider_paid_credits,
                        sign_in.and_then(|s| s.provider.as_deref()),
                        sign_in.and_then(|s| s.auth_method.as_deref()),
                        tx.last_insert_rowid()
                    ],
                )?;
            }
            if let Some(session) = declaration.filter(|_| new > 0) {
                keep_declaration(
                    tx,
                    &row.harness,
                    &row.session,
                    session.owner.as_deref(),
                    session.at_ms,
                )?;
            }
        }
        if written > 0 {
            if let Some(at) = restored_at_ms {
                set_restored_at(tx, at)?;
            }
            if let Err(error) = high_water.admit(tx, ROWS.name, written as u64) {
                failure = Some(error);
                return Err(rusqlite::Error::InvalidQuery);
            }
        }
        Ok(written)
    });
    match (written, failure) {
        (_, Some(error)) => Err(error.into()),
        (written, None) => Ok(Inserted {
            new: written?,
            reused,
        }),
    }
}

/// The stored row under `row`'s `attempt_id`, when it is for another request than `row`.
/// The same request offered again agrees on its host, its session and the provider's
/// request and response ids; a row that differs in any of them is a second request.
fn other_request(tx: &Transaction<'_>, row: &Row) -> rusqlite::Result<Option<Reused>> {
    type Stored = (String, String, Option<String>, Option<String>);
    let stored: Option<Stored> = tx
        .query_row(
            "SELECT harness, session, provider_request_id, provider_response_id
             FROM payer_record WHERE attempt_id=?1",
            params![row.attempt_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    Ok(
        stored.and_then(|(harness, session, request_id, response_id)| {
            let same = harness == row.harness
                && session == row.session
                && request_id == row.provider_request_id
                && response_id == row.provider_response_id;
            (!same).then(|| Reused {
                attempt_id: row.attempt_id.clone(),
                harness: row.harness.clone(),
                stored_session: session,
                session: row.session.clone(),
            })
        }),
    )
}

/// How one payer row was paid: its login, account and charge basis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Billed {
    pub auth_selection: String,
    pub account_ref: Option<String>,
    pub charge_basis: Option<String>,
}

/// How the newest row of `session` (`harness`) was paid, among its rows on `account`
/// when one is named.
pub(crate) fn newest_billed(
    store: &SqliteStore,
    harness: &str,
    session: &str,
    account: Option<&str>,
) -> Result<Option<Billed>, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.query_row(
            "SELECT auth_selection, account_ref, charge_basis FROM payer_record
             WHERE harness=?1 AND session=?2 AND (?3 IS NULL OR account_ref=?3)
             ORDER BY seq DESC LIMIT 1",
            params![harness, session, account],
            |r| {
                Ok(Billed {
                    auth_selection: r.get(0)?,
                    account_ref: r.get(1)?,
                    charge_basis: r.get(2)?,
                })
            },
        )
        .optional()
    })?)
}

/// Every session the store holds rows or a declaration for.
#[cfg(any(test, feature = "test-seams"))]
pub fn sessions(store: &SqliteStore) -> Result<Vec<(String, String)>, crate::Error> {
    Ok(store.with_read(|conn| {
        let mut query = conn.prepare(
            "SELECT harness, session FROM payer_session
             UNION SELECT harness, session FROM payer_record",
        )?;
        let rows = query
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        Ok(rows)
    })?)
}

fn restored_at(store: &SqliteStore) -> Result<i64, crate::Error> {
    let at: Option<String> = store.with_read(|conn| {
        conn.query_row(
            "SELECT value FROM payer_meta WHERE key=?1",
            [RESTORED_AT],
            |row| row.get(0),
        )
        .optional()
    })?;
    Ok(at.map(|at| at.parse()).transpose()?.unwrap_or(0))
}

/// Delete what Astrocyte (the billing module that reads this store) has read of finished
/// sessions, going by the read watermark it reports: each row once the watermark is at
/// least [`GRACE_MS`] past the row's recorded time, and a session's declaration once no row
/// of it is left. A declaration with no rows at all goes once the watermark is at least
/// [`GRACE_MS`] past its declaration time. After a restore both count from the restore on
/// ([`RESTORED_AT`]). Returns how many rows were deleted.
pub fn delete_read(
    store: &SqliteStore,
    watermark_ms: u64,
    done: impl Fn(&str, &str) -> bool,
) -> Result<usize, crate::Error> {
    let Some(bound) = watermark_ms.checked_sub(GRACE_MS) else {
        return Ok(0);
    };
    let bound = i64::try_from(bound).unwrap_or(i64::MAX);
    if bound < restored_at(store)? {
        return Ok(0);
    }
    // Test on a reader so a sweep with nothing to delete never opens a write transaction.
    if store.with_read(|conn| Ok(read_plan(conn, bound, &done, true)?.is_empty()))? {
        return Ok(0);
    }
    Ok(store.with_conn_fenced(|tx| {
        // A writer could have added rows after the probe. Classify them under the same
        // fence as the deletes, then address both tables by their primary keys.
        let plan = read_plan(tx, bound, &done, false)?;
        let deleted = if plan.records.is_empty() {
            0
        } else {
            tx.execute(
                "DELETE FROM payer_record WHERE seq IN (SELECT value FROM json_each(?1))",
                [serde_json::to_string(&plan.records).expect("record keys serialize")],
            )?
        };
        let declarations: Vec<_> = plan
            .declarations
            .iter()
            .flat_map(|(harness, sessions)| sessions.iter().map(move |session| (harness, session)))
            .collect();
        if !declarations.is_empty() {
            tx.execute(
                "DELETE FROM payer_session WHERE (harness, session) IN
                 (SELECT value->>0, value->>1 FROM json_each(?1))",
                [serde_json::to_string(&declarations).expect("declaration keys serialize")],
            )?;
        }
        Ok(deleted)
    })?)
}

#[derive(Default)]
struct ReadPlan {
    records: Vec<i64>,
    declarations: HashMap<String, HashSet<String>>,
}

impl ReadPlan {
    fn is_empty(&self) -> bool {
        self.records.is_empty() && self.declarations.values().all(HashSet::is_empty)
    }
}

/// Classify a snapshot in one scan of the records. Begin with the declarations old enough
/// to delete, then take out each one that still has a row left after the planned deletes.
/// The read-only probe can stop as soon as it finds a deletable record.
fn read_plan(
    conn: &Connection,
    bound: i64,
    done: &impl Fn(&str, &str) -> bool,
    probe: bool,
) -> rusqlite::Result<ReadPlan> {
    let mut plan = ReadPlan::default();
    let mut declare =
        conn.prepare("SELECT harness, session FROM payer_session WHERE declared_at_ms <= ?1")?;
    let mut declarations = declare.query([bound])?;
    while let Some(row) = declarations.next()? {
        let harness: String = row.get(0)?;
        let session: String = row.get(1)?;
        if done(&harness, &session) {
            plan.declarations
                .entry(harness)
                .or_default()
                .insert(session);
        }
    }

    // Newer rows can only affect the plan if they keep a declaration alive.
    let mut select = conn.prepare(
        "SELECT seq, harness, session, recorded_at_ms <= ?1 FROM payer_record
         WHERE recorded_at_ms <= ?1 OR ?2",
    )?;
    let mut records = select.query(params![bound, !plan.declarations.is_empty()])?;
    while let Some(row) = records.next()? {
        let harness: String = row.get(1)?;
        let session: String = row.get(2)?;
        if row.get::<_, bool>(3)? && done(&harness, &session) {
            plan.records.push(row.get(0)?);
            if probe {
                return Ok(plan);
            }
        } else if let Some(sessions) = plan.declarations.get_mut(&harness) {
            sessions.remove(&session);
        }
    }
    Ok(plan)
}
