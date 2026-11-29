//! Opening a store: the check against its sidecar, the scrub that repairs a rewound store,
//! and the handle every later allocation is counted through.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use cortexkit_store::SqliteStore;
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use crate::classify::{classify, Case, Classified, Deficit, Marker, Observed, Reason};
use crate::schema::{MIGRATIONS, NAMESPACE};
use crate::sidecar::{self, Body, FamilyRecord, FileId, Found, State, FORMAT};
use crate::{Error, Family, Raise, Unbounded};

/// The current wall-clock time in milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// What the open check needs to know about the module and its store.
#[derive(Debug, Clone)]
pub struct Config<'a> {
    /// The module's id, recorded in the sidecar so another module's file is not trusted.
    pub module_id: &'a str,
    /// The path of `store.db`. The sidecar lives in the same directory.
    pub store_path: &'a Path,
    /// Every family the module allocates through this store.
    pub families: &'a [Family],
    /// This boot's identity, normally [`crate::boot_identity`].
    pub boot: Option<String>,
    /// The wall-clock time, normally [`now_ms`]; the floor for the wall-clock rule.
    pub now_ms: u64,
}

impl<'a> Config<'a> {
    pub fn new(module_id: &'a str, store_path: &'a Path, families: &'a [Family]) -> Self {
        Self {
            module_id,
            store_path,
            families,
            boot: crate::boot_identity(),
            now_ms: now_ms(),
        }
    }
}

/// One family's line in the open report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyReport {
    pub family: &'static str,
    /// The store's clock when the check read it, before any repair.
    pub clock: u64,
    pub deficit: Deficit,
    /// What the scrub did to the family's counters; `By(0)` when nothing.
    pub raise: Raise,
}

/// What the open found and did, for the module's log line and health metrics. A scrub
/// is never a reason to report the module degraded: a degraded report can make a
/// supervisor restart the module and cut off live traffic, and the repair is complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub case: Case,
    /// This open's generation, also in the marker row and the sidecar.
    pub generation: u64,
    /// The generation of the latest scrub this store recorded, or 0 for none.
    pub last_scrub_generation: u64,
    /// The opaque subscriber fence, independent of the rewindable generation and
    /// clock. Absent only until the store has ever been scrubbed.
    pub last_scrub_epoch: Option<String>,
    /// True when this open ran a scrub.
    pub scrubbed: bool,
    /// Why no usable sidecar was found, when none was.
    pub sidecar_problem: Option<&'static str>,
    pub families: Vec<FamilyReport>,
    pub reasons: Vec<Reason>,
}

impl Report {
    /// Operational information only; a completed scrub is not degraded health.
    pub fn metrics(&self) -> serde_json::Value {
        serde_json::json!({
            "generation": self.generation,
            "last_scrub_generation": self.last_scrub_generation,
            "last_scrub_epoch": self.last_scrub_epoch,
            "scrubbed": self.scrubbed,
            "case": self.case.code(),
            "reasons": self.reason_codes(),
            "families": self.families.iter().map(|f| (f.family.to_string(), serde_json::json!({
                "clock": f.clock, "deficit": deficit_text(f.deficit),
            }))).collect::<serde_json::Map<_, _>>(),
        })
    }
    /// True when the open is worth a warning: a scrub, or an anomaly.
    pub fn is_warning(&self) -> bool {
        self.scrubbed || !self.reasons.is_empty()
    }

    pub fn reason_codes(&self) -> Vec<&'static str> {
        self.reasons.iter().map(|reason| reason.code()).collect()
    }
}

/// The result of [`check`]: the classification, before anything is written.
#[derive(Debug)]
pub struct Opening {
    module_id: String,
    store_path: PathBuf,
    sidecar_path: PathBuf,
    families: Vec<Family>,
    boot: Option<String>,
    now_ms: u64,
    sidecar: Option<Body>,
    sidecar_problem: Option<&'static str>,
    marker: Option<Marker>,
    clocks: BTreeMap<String, u64>,
    store_file: FileId,
    classified: Classified,
}

fn store_value(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn sql_value(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn table_exists(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )
}

fn read_clocks(conn: &Connection) -> rusqlite::Result<BTreeMap<String, u64>> {
    let mut query = conn.prepare("SELECT family, value FROM high_water_clock")?;
    let rows = query.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, store_value(row.get(1)?)))
    })?;
    rows.collect()
}

fn read_floors(conn: &Connection) -> rusqlite::Result<BTreeMap<String, u64>> {
    let mut query = conn.prepare("SELECT family, floor FROM high_water_floor")?;
    let rows = query.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, store_value(row.get(1)?)))
    })?;
    rows.collect()
}

/// Classify the store against its sidecar. Applies the high-water migrations and reads;
/// writes nothing else.
///
/// Run it first, right after the store is opened and before any other write: the
/// writer-fence cross-check reads the epoch the previous run left, and a write that
/// allocates before [`Opening::finish`] would not be reserved.
pub fn check(store: &SqliteStore, config: &Config<'_>) -> Result<Opening, Error> {
    check_namespace(store, config, NAMESPACE, MIGRATIONS)
}

/// Classify the separate payer database, which keeps its original high-water chain.
pub fn check_payer(store: &SqliteStore, config: &Config<'_>) -> Result<Opening, Error> {
    check_namespace(
        store,
        config,
        crate::schema::PAYER_NAMESPACE,
        crate::schema::PAYER_MIGRATIONS,
    )
}

fn check_namespace(
    store: &SqliteStore,
    config: &Config<'_>,
    namespace: &str,
    migrations: &[cortexkit_store::Migration],
) -> Result<Opening, Error> {
    for (at, family) in config.families.iter().enumerate() {
        assert!(
            family.block > 0,
            "family {} has an empty block",
            family.name
        );
        assert!(
            config.families[..at].iter().all(|f| f.name != family.name),
            "family {} is registered twice",
            family.name
        );
    }
    let outcome = store.migrate(namespace, migrations)?;
    if outcome.store_ahead() {
        return Err(Error::SchemaAhead {
            recorded: outcome.recorded,
            chain: outcome.chain_max,
        });
    }
    let sidecar_path = sidecar::sidecar_path(config.store_path);
    let found = sidecar::read(&sidecar_path, config.module_id);
    let (marker, clocks, fence_epoch) = store.with_read(|conn| {
        let marker = conn
            .query_row(
                "SELECT store_uuid, generation FROM high_water_marker WHERE id = 0",
                [],
                |row| {
                    Ok(Marker {
                        store_uuid: row.get(0)?,
                        generation: store_value(row.get(1)?),
                    })
                },
            )
            .optional()?;
        let fence_epoch = if table_exists(conn, "cortexkit_fence")? {
            conn.query_row(
                "SELECT COALESCE((SELECT epoch FROM cortexkit_fence WHERE id = 0), 0)",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(store_value)?
        } else {
            0
        };
        Ok((marker, read_clocks(conn)?, fence_epoch))
    })?;
    let store_file = FileId::of(config.store_path).map_err(|source| Error::StoreFile {
        path: config.store_path.to_path_buf(),
        source,
    })?;
    let (sidecar, sidecar_problem) = match found {
        Found::Usable(body)
            if marker
                .as_ref()
                .is_none_or(|marker| marker.store_uuid == body.store_uuid) =>
        {
            (Some(body), None)
        }
        Found::Usable(_) => (None, Some("other_store")),
        Found::Unusable(problem) => (None, Some(problem)),
        Found::Missing => (None, Some("missing")),
    };
    let classified = classify(
        config.families,
        &Observed {
            sidecar: sidecar.as_ref(),
            marker: marker.as_ref(),
            clocks: &clocks,
            store_file,
            boot: config.boot.as_deref(),
            fence_epoch,
        },
    );
    Ok(Opening {
        module_id: config.module_id.into(),
        store_path: config.store_path.to_path_buf(),
        sidecar_path,
        families: config.families.to_vec(),
        boot: config.boot.clone(),
        now_ms: config.now_ms,
        sidecar,
        sidecar_problem,
        marker,
        clocks,
        store_file,
        classified,
    })
}

/// The scrub's instructions to a repair, inside the scrub's transaction.
#[derive(Debug)]
pub struct Scrub {
    generation: u64,
    case: Case,
    raises: BTreeMap<&'static str, Raise>,
}

impl Scrub {
    /// The open's generation, which the scrub record carries.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn case(&self) -> Case {
        self.case
    }

    /// How to move the family's per-session counters. `By(0)` for a family that lost
    /// nothing or is not registered.
    pub fn raise(&self, family: &str) -> Raise {
        self.raises.get(family).copied().unwrap_or(Raise::By(0))
    }

    /// Raise the family's floor past every number it could have handed out to a
    /// session this store does not know: the higher of the old floor and `highest`
    /// (the family's largest per-session counter before the repair), raised like the
    /// counters. A family that lost nothing keeps its floor. Returns the floor.
    pub fn lift_floor(&self, tx: &Connection, family: &str, highest: u64) -> rusqlite::Result<u64> {
        let old: u64 = tx
            .query_row(
                "SELECT floor FROM high_water_floor WHERE family = ?1",
                [family],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .map(store_value)
            .unwrap_or(0);
        let raise = self.raise(family);
        if raise.is_noop() {
            return Ok(old);
        }
        let floor = raise.apply(old.max(highest));
        tx.execute(
            "INSERT INTO high_water_floor (family, floor) VALUES (?1, ?2) \
             ON CONFLICT(family) DO UPDATE SET floor = MAX(floor, excluded.floor)",
            params![family, sql_value(floor)],
        )?;
        Ok(floor)
    }

    /// Record that `owner` must still repair `subject` outside the store, such as a
    /// session that has to continue under a new lineage. See [`HighWater::affected`].
    pub fn mark_affected(
        &self,
        tx: &Connection,
        owner: &str,
        subject: &str,
    ) -> rusqlite::Result<()> {
        tx.execute(
            "INSERT INTO high_water_affected (owner, subject, generation) VALUES (?1, ?2, ?3) \
             ON CONFLICT(owner, subject) DO UPDATE SET generation = excluded.generation",
            params![owner, subject, sql_value(self.generation)],
        )?;
        Ok(())
    }
}

fn raise_for(deficit: Deficit, family: &Family, now_ms: u64) -> Raise {
    match deficit {
        Deficit::Exact(amount) | Deficit::Bound(amount) => Raise::By(amount),
        Deficit::Unbounded => match family.unbounded {
            Unbounded::Jump(amount) => Raise::By(amount),
            Unbounded::WallClock => Raise::AtLeast(now_ms),
        },
    }
}

fn new_store_uuid(store_path: &Path, file: FileId) -> String {
    let mut hash = Sha256::new();
    hash.update(store_path.to_string_lossy().as_bytes());
    hash.update(file.dev.to_le_bytes());
    hash.update(file.ino.to_le_bytes());
    hash.update(std::process::id().to_le_bytes());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    hash.update(nanos.to_le_bytes());
    hash.finalize()[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn deficit_text(deficit: Deficit) -> String {
    match deficit {
        Deficit::Exact(amount) => format!("exact:{amount}"),
        Deficit::Bound(amount) => format!("bound:{amount}"),
        Deficit::Unbounded => "unbounded".into(),
    }
}

fn new_epoch() -> Result<String, Error> {
    let mut bytes = [0_u8; 16];
    rand::rngs::OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(Error::Entropy)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

impl Opening {
    pub fn case(&self) -> Case {
        self.classified.case
    }

    pub fn deficit(&self, family: &str) -> Option<Deficit> {
        self.classified.deficits.get(family).copied()
    }

    /// True when [`Self::finish`] will run a scrub.
    pub fn needs_scrub(&self) -> bool {
        self.classified.needs_scrub()
    }

    /// Repair the store if it needs it, record this open, then reserve fresh blocks.
    ///
    /// When there is a deficit, one fenced transaction raises every family's clock by
    /// its raise, runs `repair` (which moves the per-session counters, discards state
    /// and marks affected subjects), writes the scrub record and the marker. A crash
    /// after it commits leaves nothing to repair: the clocks already count the skipped
    /// numbers as handed out. Then the sidecar is written open with a new reservation,
    /// and only then is the handle returned. If any step fails, the module must not
    /// serve.
    pub fn finish(
        self,
        store: Arc<SqliteStore>,
        repair: impl FnOnce(&Transaction<'_>, &Scrub) -> rusqlite::Result<()>,
    ) -> Result<Arc<HighWater>, Error> {
        let generation = self
            .sidecar
            .as_ref()
            .map_or(0, |body| body.generation)
            .max(self.marker.as_ref().map_or(0, |marker| marker.generation))
            .saturating_add(1);
        let scrubbing = self.classified.needs_scrub();
        let previous: Option<(i64, String)> = store.with_read(|conn| {
            conn.query_row(
                "SELECT generation, detail FROM high_water_scrub ORDER BY generation DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        })?;
        let previous_epoch = previous.as_ref().and_then(|(_, detail)| {
            serde_json::from_str::<serde_json::Value>(detail)
                .ok()?
                .get("epoch")?
                .as_str()
                .map(str::to_owned)
        });
        // A restored generation or clock cannot supply a fresh subscriber epoch.
        // If an earlier scrub lacks an epoch, create one now so cursors carrying
        // only numeric positions cannot resume across that repair.
        let replace_epoch = scrubbing || (previous.is_some() && previous_epoch.is_none());
        let epoch = if replace_epoch {
            Some(new_epoch()?)
        } else {
            previous_epoch
        };
        let raises: BTreeMap<&'static str, Raise> = self
            .families
            .iter()
            .map(|family| {
                let deficit = self.classified.deficits[family.name];
                let raise = if scrubbing {
                    raise_for(deficit, family, self.now_ms)
                } else {
                    Raise::By(0)
                };
                (family.name, raise)
            })
            .collect();
        let store_uuid = self
            .marker
            .as_ref()
            .map(|marker| marker.store_uuid.clone())
            .or_else(|| self.sidecar.as_ref().map(|body| body.store_uuid.clone()))
            .unwrap_or_else(|| new_store_uuid(&self.store_path, self.store_file));
        let reason = self
            .classified
            .reasons
            .first()
            .map_or(self.classified.case.code(), |reason| reason.code());
        let detail = serde_json::json!({
            "epoch": epoch,
            "case": self.classified.case.code(),
            "sidecar_problem": self.sidecar_problem,
            "reasons": self.classified.reasons.iter().map(|r| r.code()).collect::<Vec<_>>(),
            "families": self.families.iter().map(|family| {
                (family.name.to_string(), serde_json::json!({
                    "clock": self.clocks.get(family.name).copied().unwrap_or(0),
                    "deficit": deficit_text(self.classified.deficits[family.name]),
                }))
            }).collect::<serde_json::Map<_, _>>(),
        })
        .to_string();
        let now_ms = self.now_ms;
        let (clocks, floors, last_scrub) = store.with_conn_fenced(|tx| {
            for family in &self.families {
                tx.execute(
                    "INSERT OR IGNORE INTO high_water_clock (family, value) VALUES (?1, 0)",
                    [family.name],
                )?;
            }
            if scrubbing {
                for family in &self.families {
                    let current: i64 = tx.query_row(
                        "SELECT value FROM high_water_clock WHERE family = ?1",
                        [family.name],
                        |row| row.get(0),
                    )?;
                    let raised = raises[family.name].apply(store_value(current));
                    tx.execute(
                        "UPDATE high_water_clock SET value = ?2 WHERE family = ?1",
                        params![family.name, sql_value(raised)],
                    )?;
                }
                repair(
                    tx,
                    &Scrub {
                        generation,
                        case: self.classified.case,
                        raises: raises.clone(),
                    },
                )?;
                tx.execute(
                    "INSERT INTO high_water_scrub (generation, at_ms, reason, detail) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![sql_value(generation), sql_value(now_ms), reason, detail],
                )?;
            } else if replace_epoch {
                tx.execute("UPDATE high_water_scrub SET detail=json_set(detail, '$.epoch', ?1) WHERE generation=?2", params![epoch, previous.as_ref().expect("legacy scrub exists").0])?;
            }
            tx.execute(
                "INSERT INTO high_water_marker (id, store_uuid, created_at_ms, generation) \
                 VALUES (0, ?1, ?2, ?3) \
                 ON CONFLICT(id) DO UPDATE SET generation = excluded.generation",
                params![store_uuid, sql_value(now_ms), sql_value(generation)],
            )?;
            let last_scrub: i64 = tx.query_row(
                "SELECT COALESCE(MAX(generation), 0) FROM high_water_scrub",
                [],
                |row| row.get(0),
            )?;
            Ok((read_clocks(tx)?, read_floors(tx)?, store_value(last_scrub)))
        })?;

        let old = self.sidecar.as_ref().map(|body| &body.families);
        let families = self
            .families
            .iter()
            .map(|family| {
                let clock = clocks.get(family.name).copied().unwrap_or(0);
                let previous_end = old
                    .and_then(|records| records.get(family.name))
                    .map_or(0, |record| record.reserved_end);
                let record = FamilyRecord {
                    reserved_end: previous_end.max(clock).saturating_add(family.block),
                    reserved_at: clock,
                    closed_value: None,
                };
                (family.name.to_string(), record)
            })
            .collect();
        let body = Body {
            format: FORMAT.into(),
            module_id: self.module_id.clone(),
            store_uuid,
            store_file: self.store_file,
            boot: self.boot.clone().unwrap_or_default(),
            generation,
            fence_epoch: store.epoch(),
            state: State::Open,
            families,
        };
        let writer = sidecar::Writer::default();
        writer
            .write(&self.sidecar_path, &body)
            .map_err(|source| Error::Sidecar {
                path: self.sidecar_path.clone(),
                source,
            })?;
        let report = Report {
            case: self.classified.case,
            generation,
            last_scrub_generation: last_scrub,
            last_scrub_epoch: epoch,
            scrubbed: scrubbing,
            sidecar_problem: self.sidecar_problem,
            families: self
                .families
                .iter()
                .map(|family| FamilyReport {
                    family: family.name,
                    clock: self.clocks.get(family.name).copied().unwrap_or(0),
                    deficit: self.classified.deficits[family.name],
                    raise: raises[family.name],
                })
                .collect(),
            reasons: self.classified.reasons.clone(),
        };
        Ok(Arc::new(HighWater {
            writer,
            store,
            path: self.sidecar_path,
            families: self
                .families
                .iter()
                .map(|family| (family.name, *family))
                .collect(),
            floors,
            report,
            inner: Mutex::new(Inner {
                body,
                closed: false,
            }),
        }))
    }
}

/// A subject a scrub repaired in the store whose owner still has to repair it outside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Affected {
    pub subject: String,
    /// The scrub's generation; [`HighWater::settle`] removes the row only for this one,
    /// so a later scrub's mark is never lost to an earlier one's acknowledgement.
    pub generation: u64,
}

struct Inner {
    /// The sidecar as last written.
    body: Body,
    /// Set by [`HighWater::close`]: the exact values are recorded, so nothing more may
    /// be handed out through this handle.
    closed: bool,
}

/// The open store's reservations. One per store, shared by everything that allocates
/// from it.
pub struct HighWater {
    writer: sidecar::Writer,
    store: Arc<SqliteStore>,
    path: PathBuf,
    families: BTreeMap<&'static str, Family>,
    floors: BTreeMap<String, u64>,
    report: Report,
    inner: Mutex<Inner>,
}

impl std::fmt::Debug for HighWater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HighWater")
            .field("path", &self.path)
            .field("report", &self.report)
            .finish_non_exhaustive()
    }
}

impl HighWater {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// What the open found and did.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// Actual atomic replacements by this handle, including open, top-up and close.
    /// Counted immediately after rename, even if the subsequent directory sync fails.
    pub fn sidecar_replacements(&self) -> u64 {
        self.writer.replacements()
    }

    #[cfg(test)]
    pub(crate) fn fail_next_directory_sync(&self) {
        self.writer.fail_next_directory_sync();
    }

    pub fn has_family(&self, family: &str) -> bool {
        self.families.contains_key(family)
    }

    /// A new session's starting value. Intact sidecar evidence fences numbers that
    /// were handed out before restore; unbounded loss uses only the configured
    /// best-effort floor. Zero until a scrub.
    pub fn floor(&self, family: &str) -> u64 {
        self.floors.get(family).copied().unwrap_or(0)
    }

    /// The committed clock, read through a separate reader so an allocation earlier in
    /// the caller's own uncommitted transaction is not counted: a reservation that
    /// recorded a value the store never committed would make the next start after a
    /// crash mistake the store for a replaced one.
    fn committed_clock(&self, family: &str) -> Result<u64, Error> {
        let value: Option<i64> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT value FROM high_water_clock WHERE family = ?1",
                [family],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(value.map_or(0, store_value))
    }

    fn write(&self, body: &Body) -> Result<(), Error> {
        self.writer
            .write(&self.path, body)
            .map_err(|source| Error::Sidecar {
                path: self.path.clone(),
                source,
            })
    }

    /// Count `n` numbers of `family` as handed out, inside the transaction that hands
    /// them out. Call it before that transaction commits, and roll the transaction back
    /// if it fails.
    ///
    /// When the clock would pass the reserved end, the sidecar is first written with a
    /// new block, flushed to the drive. Since the transaction has not committed, no
    /// number from the new block exists anywhere before the reservation is durable. A
    /// failed write fails the call, so the transaction commits nothing.
    pub fn admit(&self, tx: &Connection, family: &str, n: u64) -> Result<(), Error> {
        let spec = *self
            .families
            .get(family)
            .ok_or_else(|| Error::UnknownFamily(family.into()))?;
        if n == 0 {
            return Ok(());
        }
        let current: i64 = tx
            .query_row(
                "SELECT value FROM high_water_clock WHERE family = ?1",
                [family],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| Error::UnknownFamily(family.into()))?;
        let value = i64::try_from(n)
            .ok()
            .and_then(|step| current.checked_add(step))
            .ok_or_else(|| Error::Exhausted(family.into()))?;
        let mut inner = self.lock();
        if inner.closed {
            return Err(Error::Closed);
        }
        let value_u64 = store_value(value);
        let reserved_end = inner
            .body
            .families
            .get(family)
            .map_or(0, |record| record.reserved_end);
        if value_u64 > reserved_end {
            // One block past the clock this transaction started from, so a crash before
            // it commits wastes at most one block; never short of the value itself.
            let next_end = store_value(current)
                .saturating_add(spec.block)
                .max(value_u64);
            let mut next = inner.body.clone();
            next.families.insert(
                family.into(),
                FamilyRecord {
                    reserved_end: next_end,
                    reserved_at: self.committed_clock(family)?,
                    closed_value: None,
                },
            );
            self.write(&next)?;
            inner.body = next;
        }
        drop(inner);
        tx.execute(
            "UPDATE high_water_clock SET value = ?2 WHERE family = ?1",
            params![family, value],
        )?;
        Ok(())
    }

    /// Reserve the next block ahead of need for every family whose clock has passed
    /// three quarters of its current block, so the synchronous write in [`Self::admit`]
    /// is rarely on an allocation's path. Meant for a background task; returns whether
    /// it wrote.
    pub fn top_up(&self) -> Result<bool, Error> {
        let mut inner = self.lock();
        if inner.closed {
            return Ok(false);
        }
        let mut next = inner.body.clone();
        let mut due = false;
        for (name, family) in &self.families {
            let committed = self.committed_clock(name)?;
            let Some(record) = next.families.get_mut(*name) else {
                continue;
            };
            if committed.saturating_add(family.block - family.block * 3 / 4) >= record.reserved_end
            {
                record.reserved_end = record.reserved_end.saturating_add(family.block);
                record.reserved_at = committed;
                due = true;
            }
        }
        if due {
            self.write(&next)?;
            inner.body = next;
        }
        Ok(due)
    }

    /// Record a clean stop: every clock's exact value, so the next start can tell a
    /// restored store's loss exactly. The handle is permanently sealed first, even
    /// if the write fails after publishing a closed file. Modules must stop on error.
    pub fn close(&self) -> Result<(), Error> {
        {
            let mut inner = self.lock();
            if inner.closed {
                return Ok(());
            }
            inner.closed = true;
        }
        let mut failure = None;
        // Read the clocks under the store's writer lock, so no allocation can commit
        // between the read and the recorded close.
        let outcome = self.store.with_conn_fenced(|tx| {
            let mut inner = self.lock();
            let clocks = read_clocks(tx)?;
            let mut next = inner.body.clone();
            next.state = State::Closed;
            next.fence_epoch = self.store.epoch();
            for (name, record) in next.families.iter_mut() {
                record.closed_value = Some(clocks.get(name).copied().unwrap_or(0));
            }
            if let Err(error) = self.write(&next) {
                failure = Some(error);
                return Err(rusqlite::Error::InvalidQuery);
            }
            inner.body = next;
            Ok(())
        });
        match (outcome, failure) {
            (_, Some(error)) => Err(error),
            (Err(error), None) => Err(error.into()),
            (Ok(()), None) => Ok(()),
        }
    }

    /// Subjects a scrub marked for `owner` that it has not settled yet. Call at every
    /// open, not only after a scrub: a crash may have left some from an earlier one.
    pub fn affected(&self, owner: &str) -> Result<Vec<Affected>, Error> {
        Ok(self.store.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT subject, generation FROM high_water_affected \
                 WHERE owner = ?1 ORDER BY subject",
            )?;
            let rows = query.query_map([owner], |row| {
                Ok(Affected {
                    subject: row.get(0)?,
                    generation: store_value(row.get(1)?),
                })
            })?;
            rows.collect()
        })?)
    }

    /// Record that `owner` has repaired `subject` for the scrub of `generation`.
    pub fn settle(&self, owner: &str, affected: &Affected) -> Result<(), Error> {
        self.store
            .with_conn_fenced(|tx| Self::settle_in(tx, owner, affected))?;
        Ok(())
    }

    /// [`HighWater::settle`], inside the caller's own transaction on the store this handle
    /// checks, so the settle commits with the repair's own writes or not at all.
    pub fn settle_in(
        tx: &Transaction<'_>,
        owner: &str,
        affected: &Affected,
    ) -> rusqlite::Result<()> {
        tx.execute(
            "DELETE FROM high_water_affected \
             WHERE owner = ?1 AND subject = ?2 AND generation = ?3",
            params![owner, affected.subject, sql_value(affected.generation)],
        )?;
        Ok(())
    }
}
