//! A session record holds a few large members that change only when its plan does: the
//! tool definitions and system text it froze, its plan's senders and tool selections, and
//! the same members of a plan change waiting to apply. For a long-running session with a
//! full plan (an agent's main session) they are almost all of the record's bytes (about
//! 400 of 450 KB), yet nearly every operation on the session reads its record, and many
//! write it back.
//!
//! So each such member is a [`Shared`] value. In memory it is reference-counted, so a copy
//! of a record copies pointers. In the store it is kept once, under the SHA-256 of its
//! JSON, in `harness_runner_session_part`, and the record row holds `{"$part": "<sha256>"}`
//! in its place. Decoded parts are kept in memory by digest, so reading a record parses
//! only its small members. A record written by an older build holds these members inline;
//! it reads as before, and its next write moves them out. A build without this change
//! can't read a record that holds parts, so rolling back past it needs the store as it was
//! before.
use super::*;
use serde::{
    de::Error as _, ser::Error as _, ser::SerializeMap, Deserialize, Deserializer, Serializer,
};
use sha2::{Digest, Sha256};
use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, OnceLock};

/// The member a record row holds in place of a part.
const PART_KEY: &str = "$part";

/// A large member of a session record that changes rarely: shared in memory, and kept
/// once by digest in the store (see the module comment).
pub struct Shared<T>(Arc<Inner<T>>);

struct Inner<T> {
    value: T,
    /// The SHA-256 of `value`'s JSON, once known: read from the record that named it, or
    /// computed the first time the value was written.
    digest: OnceLock<String>,
}

impl<T: Clone> Clone for Inner<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            digest: self.digest.clone(),
        }
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> std::ops::Deref for Shared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0.value
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.value.fmt(f)
    }
}

impl<T: PartialEq> PartialEq for Shared<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.value == other.0.value
    }
}
impl<T: Eq> Eq for Shared<T> {}

impl<T: Default> Default for Shared<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> From<T> for Shared<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T> Shared<T> {
    pub fn new(value: T) -> Self {
        Self(Arc::new(Inner {
            value,
            digest: OnceLock::new(),
        }))
    }
}

impl<T: Clone> Shared<T> {
    /// The value to change. A copy is made when another record shares it, and the
    /// changed value is stored under its own digest when the record is next written.
    pub fn make_mut(&mut self) -> &mut T {
        let inner = Arc::make_mut(&mut self.0);
        inner.digest = OnceLock::new();
        &mut inner.value
    }
}

impl<T: Serialize> Inner<T> {
    fn json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&self.value)
    }

    fn digest(&self) -> Result<String, serde_json::Error> {
        if let Some(digest) = self.digest.get() {
            return Ok(digest.clone());
        }
        let json = self.json()?;
        let digest = format!("{:x}", Sha256::digest(json.as_bytes()));
        Ok(self.digest.get_or_init(|| digest).clone())
    }
}

/// A part a record write refers to, so the write can store it when the store lacks it.
pub(crate) struct Pending {
    pub digest: String,
    source: Arc<dyn PartSource>,
}

trait PartSource: Send + Sync {
    fn json(&self) -> Result<String, serde_json::Error>;
    /// The decoded value, for the in-memory cache.
    fn shared(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
    fn type_id_of_value(&self) -> TypeId;
}

impl<T: Serialize + Send + Sync + 'static> PartSource for Inner<T> {
    fn json(&self) -> Result<String, serde_json::Error> {
        Inner::json(self)
    }
    fn shared(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
    fn type_id_of_value(&self) -> TypeId {
        TypeId::of::<T>()
    }
}

/// How a [`Shared`] value serializes on this thread: inline (its whole value, for anything
/// but a stored record), or as a part reference, collecting the parts a record write
/// needs when `Some`.
enum Mode {
    Inline,
    Parts(Option<Vec<Pending>>),
}

thread_local! {
    static MODE: RefCell<Mode> = const { RefCell::new(Mode::Inline) };
    /// The parts a record being decoded on this thread names, read by [`Tx::session`]
    /// before decoding so no decode needs the store.
    static LOADED: RefCell<HashMap<String, Arc<str>>> = RefCell::new(HashMap::new());
}

impl<T: Serialize + Send + Sync + 'static> Serialize for Shared<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let as_part = MODE.with(|mode| matches!(*mode.borrow(), Mode::Parts(_)));
        if !as_part {
            return self.0.value.serialize(serializer);
        }
        let digest = self.0.digest().map_err(S::Error::custom)?;
        MODE.with(|mode| {
            if let Mode::Parts(Some(pending)) = &mut *mode.borrow_mut() {
                pending.push(Pending {
                    digest: digest.clone(),
                    source: self.0.clone(),
                });
            }
        });
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(PART_KEY, &digest)?;
        map.end()
    }
}

impl<'de, T> Deserialize<'de> for Shared<T>
where
    T: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if let Some(digest) = part_digest(&value) {
            return resolve(digest).map_err(D::Error::custom);
        }
        // A member stored inline: by an older build, or a value that never went through
        // a record write (a plan arriving over the wire).
        T::deserialize(value)
            .map(Self::new)
            .map_err(D::Error::custom)
    }
}

fn part_digest(value: &Value) -> Option<&str> {
    let object = value.as_object()?;
    if object.len() != 1 {
        return None;
    }
    object.get(PART_KEY)?.as_str()
}

/// Parts in memory, shared by every session (identical values share one copy).
///
/// `json` holds the JSON of every part the store holds: all of them are read when the
/// store opens ([`Store::load_parts`]) and each new one when it is stored. So any code
/// can decode a record row, whatever path read it, without asking the store first; a
/// process that has just started reads records exactly as the one that wrote them. Parts
/// removed on retirement are evicted from both caches.
///
/// `decoded` holds decoded values by digest and type, and is emptied past
/// [`CACHE_LIMIT`] entries; a value it no longer holds is decoded again from `json`.
#[derive(Default)]
struct Cache {
    json: HashMap<String, Arc<str>>,
    decoded: HashMap<(String, TypeId), Arc<dyn Any + Send + Sync>>,
}

/// Past this many decoded values held, they are dropped rather than grown.
const CACHE_LIMIT: usize = 512;

fn cache() -> &'static Mutex<Cache> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    CACHE.get_or_init(Mutex::default)
}

fn remember(digest: &str, json: Arc<str>, source: Arc<dyn PartSource>) {
    let mut cache = cache().lock().unwrap_or_else(|p| p.into_inner());
    if cache.decoded.len() >= CACHE_LIMIT {
        cache.decoded.clear();
    }
    cache.json.entry(digest.to_owned()).or_insert(json);
    let kind = source.type_id_of_value();
    cache
        .decoded
        .insert((digest.to_owned(), kind), source.shared());
}

fn resolve<T>(digest: &str) -> Result<Shared<T>, String>
where
    T: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    let key = (digest.to_owned(), TypeId::of::<T>());
    let json = {
        let cache = cache().lock().unwrap_or_else(|p| p.into_inner());
        if let Some(found) = cache.decoded.get(&key) {
            if let Ok(inner) = found.clone().downcast::<Inner<T>>() {
                return Ok(Shared(inner));
            }
        }
        cache.json.get(digest).cloned()
    };
    let json = json
        .or_else(|| LOADED.with(|loaded| loaded.borrow().get(digest).cloned()))
        .ok_or_else(|| format!("session record part {digest} is not stored"))?;
    let value: T = serde_json::from_str(&json).map_err(|e| e.to_string())?;
    let inner = Arc::new(Inner {
        value,
        digest: OnceLock::from(digest.to_owned()),
    });
    let mut cache = cache().lock().unwrap_or_else(|p| p.into_inner());
    // A snapshot can still read a part that retirement removed. It may use the value
    // for its own read, but must not put that deleted content back in the cache.
    if cache
        .json
        .get(digest)
        .is_some_and(|current| Arc::ptr_eq(current, &json))
    {
        if cache.decoded.len() >= CACHE_LIMIT {
            cache.decoded.clear();
        }
        cache.decoded.insert(key, inner.clone());
    }
    Ok(Shared(inner))
}

/// `serialize`'s result with every [`Shared`] value as a part reference, and the parts it
/// refers to. A record write stores those parts beside the row.
pub(crate) fn as_parts<R>(
    serialize: impl FnOnce() -> Result<R, serde_json::Error>,
) -> Result<(R, Vec<Pending>), serde_json::Error> {
    let previous = MODE.with(|mode| mode.replace(Mode::Parts(Some(Vec::new()))));
    let result = serialize();
    let mode = MODE.with(|mode| mode.replace(previous));
    let pending = match mode {
        Mode::Parts(Some(pending)) => pending,
        _ => Vec::new(),
    };
    result.map(|value| (value, pending))
}

/// `value` as a record row would hold it: [`Shared`] members as part references. Two
/// records with the same members compare equal without serializing any part twice, as
/// a part's digest is computed once and kept with it.
pub(crate) fn row_bytes<T: Serialize>(value: &T) -> Option<Vec<u8>> {
    let previous = MODE.with(|mode| mode.replace(Mode::Parts(None)));
    let bytes = serde_json::to_vec(value).ok();
    MODE.with(|mode| mode.replace(previous));
    bytes
}

/// Each part digest a record row names.
pub(crate) fn digests_in(row: &str) -> BTreeSet<String> {
    #[cfg(any(test, feature = "test-seams"))]
    let _cost = super::super::tests_sweep_cost::work("digests_in substring scan");
    let needle = format!("{{\"{PART_KEY}\":\"");
    let mut found = BTreeSet::new();
    let mut rest = row;
    while let Some(at) = rest.find(&needle) {
        rest = &rest[at + needle.len()..];
        let digest = rest.get(..64).unwrap_or_default();
        if digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            found.insert(digest.to_owned());
        }
    }
    found
}

impl Tx<'_> {
    /// Pin the parts while decoding in case retirement evicts them concurrently.
    pub(crate) fn decode_row<T: DeserializeOwned>(&self, row: &str) -> rusqlite::Result<T> {
        decode_record_row(self.tx, row)
    }

    /// Store each part a record write refers to that the store doesn't hold yet. The JSON of
    /// a part in memory isn't read from the store again, but the store is still asked whether
    /// it holds the part: the write that put the part in memory may have been rolled back.
    pub(crate) fn store_parts(&self, parts: Vec<Pending>) -> rusqlite::Result<()> {
        for part in parts {
            let cached = cache()
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .json
                .get(&part.digest)
                .cloned();
            let json = match cached {
                Some(json) if self.holds_part(&part.digest)? => json,
                _ => self.store_part(&part)?,
            };
            remember(&part.digest, json, part.source);
        }
        Ok(())
    }

    fn holds_part(&self, digest: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_session_part WHERE digest=?1)",
            [digest],
            |r| r.get(0),
        )
    }

    /// The JSON of `part` as the store holds it, stored now if it wasn't.
    fn store_part(&self, part: &Pending) -> rusqlite::Result<Arc<str>> {
        let stored: Option<String> = self
            .tx
            .query_row(
                "SELECT json FROM harness_runner_session_part WHERE digest=?1",
                [&part.digest],
                |r| r.get(0),
            )
            .optional()?;
        let json = match stored {
            Some(json) => json,
            None => {
                let json = part
                    .source
                    .json()
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                self.tx.execute(
                    "INSERT INTO harness_runner_session_part(digest, json) VALUES (?1, ?2)",
                    params![part.digest, json],
                )?;
                json
            }
        };
        Ok(Arc::from(json))
    }

    pub(crate) fn reclaim_retired_parts(&self) -> rusqlite::Result<()> {
        let removed = drop_unnamed_parts(self.tx)?;
        if !removed.is_empty() {
            let mut cache = cache().lock().unwrap_or_else(|p| p.into_inner());
            cache.json.retain(|digest, _| !removed.contains(digest));
            cache
                .decoded
                .retain(|(digest, _), _| !removed.contains(digest));
        }
        Ok(())
    }
}

/// Drop the parts with `digests` from memory, as if this process had just started.
#[cfg(test)]
pub(crate) fn forget_in_memory(digests: &BTreeSet<String>) {
    let mut cache = cache().lock().unwrap_or_else(|p| p.into_inner());
    cache.json.retain(|digest, _| !digests.contains(digest));
    cache
        .decoded
        .retain(|(digest, _), _| !digests.contains(digest));
}

/// A session record row decoded on `c`, the read or transaction that read the row. Each
/// part the row names is taken from memory, or else from `c`'s own view of the store: a
/// snapshot can still hold a record whose parts a retirement committed after it removed
/// and evicted from memory, and the record must still decode.
pub(crate) fn decode_record_row<T: DeserializeOwned>(
    c: &rusqlite::Connection,
    row: &str,
) -> rusqlite::Result<T> {
    let mut loaded = HashMap::new();
    for digest in digests_in(row) {
        let cached = cache()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .json
            .get(&digest)
            .cloned();
        if let Some(json) = cached {
            loaded.insert(digest, json);
            continue;
        }
        let json: Option<String> = c
            .query_row(
                "SELECT json FROM harness_runner_session_part WHERE digest=?1",
                [&digest],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(json) = json {
            loaded.insert(digest, Arc::<str>::from(json));
        }
    }
    LOADED.with(|cell| *cell.borrow_mut() = loaded);
    let decoded = decode(row);
    LOADED.with(|cell| cell.borrow_mut().clear());
    decoded
}

/// Build the reverse index once on the writer connection. A temporary trigger
/// sees raw SQL updates too, and its changes roll back with the record. It only
/// marks the session: repeated writes cost one record read at the next cleanup.
fn drop_unnamed_parts(c: &rusqlite::Transaction<'_>) -> rusqlite::Result<BTreeSet<String>> {
    c.execute_batch(include_str!("session_part_refs.sql"))?;
    // Another writer cannot run under the module lease. If an offline operation
    // did commit on another connection, its writes bypassed our temporary triggers.
    let version: i64 = c.query_row("PRAGMA main.data_version", [], |r| r.get(0))?;
    if !c.query_row(
        "SELECT EXISTS(SELECT 1 FROM part_snapshot WHERE version=?1)",
        [version],
        |r| r.get::<_, bool>(0),
    )? {
        c.execute_batch("DELETE FROM part_snapshot;
                         DELETE FROM part_refs;
                         INSERT OR IGNORE INTO part_dirty SELECT session_ref FROM harness_runner_session;
                         INSERT OR IGNORE INTO part_candidates SELECT digest FROM harness_runner_session_part;")?;
        c.execute("INSERT INTO part_snapshot VALUES (?1)", [version])?;
    }
    c.execute_batch("INSERT OR IGNORE INTO part_candidates
                     SELECT digest FROM part_refs WHERE session_ref IN (SELECT session_ref FROM part_dirty);
                     DELETE FROM part_refs WHERE session_ref IN (SELECT session_ref FROM part_dirty);")?;
    let mut rows = c.prepare("SELECT d.session_ref,s.record FROM part_dirty d
                              CROSS JOIN harness_runner_session s WHERE s.session_ref=d.session_ref")?;
    let mut insert = c.prepare("INSERT INTO part_refs VALUES (?1,?2)")?;
    let mut records = rows.query([])?;
    while let Some(row) = records.next()? {
        let session: String = row.get(0)?;
        for digest in digests_in(&row.get::<_, String>(1)?) {
            insert.execute(params![session, digest])?;
        }
    }
    // Drive the deletion from changed digests only. A shared part survives as
    // long as any session, including a frozen move source, still names it.
    let removed = c
        .prepare(
            "DELETE FROM harness_runner_session_part WHERE digest IN (
            SELECT d.digest FROM part_candidates d WHERE NOT EXISTS (
                SELECT 1 FROM part_refs r WHERE r.digest=d.digest)) RETURNING digest",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<BTreeSet<String>>>()?;
    c.execute_batch("DELETE FROM part_dirty; DELETE FROM part_candidates;")?;
    Ok(removed)
}

/// A record row longer than this that names no part was written before parts and still
/// holds its plan members inline; a record with parts is a few kilobytes.
const INLINE_RECORD_BYTES: i64 = 32 * 1024;

impl Store {
    /// Read every stored part into memory, so a record decodes on any path. At open,
    /// after [`Store::drop_unnamed_parts`]. Each part goes into the cache as its row is
    /// read: a list of all of them first would hold their text a second time.
    #[track_caller]
    pub(crate) fn load_parts(&self) -> Result<usize, Error> {
        let _timing = super::WriterTiming::at_open();
        Ok(self.db.with_conn(|c| {
            let mut parts = c.prepare("SELECT digest, json FROM harness_runner_session_part")?;
            let mut rows = parts.query([])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                let digest: String = row.get(0)?;
                let mut cache = cache().lock().unwrap_or_else(|p| p.into_inner());
                if let Entry::Vacant(slot) = cache.json.entry(digest) {
                    let json: String = row.get(1)?;
                    slot.insert(Arc::from(json));
                }
                count += 1;
            }
            Ok(count)
        })?)
    }

    /// At start: rewrite each record written before parts that still holds its plan
    /// members inline, so they move to the parts table now. A record moves them at its
    /// next write anyway, but an idle session can go days without one, and until then
    /// every read of its record parses its whole plan.
    #[track_caller]
    pub(crate) fn move_inline_parts<T: DeserializeOwned + Serialize + 'static>(
        &self,
        now: u64,
    ) -> Result<usize, Error> {
        let _timing = super::WriterTiming::at_open();
        let inline: Vec<String> = self.db.with_conn(|c| {
            c.prepare(
                "SELECT session_ref FROM harness_runner_session
                 WHERE length(record) > ?1 AND instr(record, '\"$part\"') = 0",
            )?
            .query_map([INLINE_RECORD_BYTES], |r| r.get(0))?
            .collect()
        })?;
        let mut moved = 0;
        for reference in inline {
            let wrote = self.change_at_open(&reference, |tx| match tx.session::<T>()? {
                Some(record) => tx.put_session(&record, now).map(|()| true),
                None => Ok(false),
            });
            moved += usize::from(wrote == Some(true));
        }
        Ok(moved)
    }

    /// Remove the parts no session record names any more (a plan replaced, a session
    /// erased). At start, before anything reads or writes a record.
    #[track_caller]
    pub(crate) fn drop_unnamed_parts(&self) -> Result<usize, Error> {
        let _timing = super::WriterTiming::at_open();
        Ok(self
            .db
            .with_conn_fenced(|c| drop_unnamed_parts(c).map(|dropped| dropped.len()))?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Record {
        small: u64,
        big: Shared<Vec<String>>,
        #[serde(default)]
        other: Option<Shared<String>>,
    }

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        (dir, Store::open(db).unwrap())
    }

    fn row(store: &Store, reference: &str) -> String {
        store
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                    [reference],
                    |r| r.get(0),
                )
            })
            .unwrap()
    }

    #[test]
    fn retirement_work_skips_unchanged_session_rows() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::cell::Cell;

        thread_local! { static STEPS: Cell<i32> = const { Cell::new(0) }; }
        fn count(event: TraceEvent<'_>) {
            if let TraceEvent::Profile(stmt, _) = event {
                STEPS.set(STEPS.get() + stmt.get_status(rusqlite::StatementStatus::VmStep));
            }
        }
        fn cost(n: usize) -> i32 {
            let (_dir, store) = store();
            let shared = Shared::new(vec!["common".to_string()]);
            let old = Shared::new(format!("only on the retiring session {n}"));
            let unique = old.0.digest().unwrap();
            let s = Record {
                small: 1,
                big: shared,
                other: Some(old),
            };
            store.write("retire", |tx| tx.put_session(&s, 1)).unwrap();
            store.db.with_conn_fenced(|tx| {
                let mut insert = tx.prepare("INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,1)")?;
                for i in 0..n {
                    insert.execute(params![format!("other-{i}"),json!({"small":i,"nested":[{"$part":s.big.0.digest().unwrap()}],"padding":"x".repeat(2048)}).to_string()])?;
                }
                Ok(())
            }).unwrap();
            assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
            store
                .db
                .with_conn_mut(|conn| {
                    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(count))
                })
                .unwrap();
            let start = std::time::Instant::now();
            store
                .write("retire", |tx| {
                    tx.tx.execute(
                        "DELETE FROM harness_runner_session WHERE session_ref='retire'",
                        [],
                    )?;
                    STEPS.set(0);
                    tx.reclaim_retired_parts()?;
                    Ok(())
                })
                .unwrap();
            let steps = STEPS.get();
            println!(
                "retirement with {n} unchanged peers: {steps} VM steps, {:?}",
                start.elapsed()
            );
            let left = store
                .db
                .with_read(|conn| {
                    conn.prepare("SELECT digest FROM harness_runner_session_part")?
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap();
            assert!(!left.contains(&unique));
            assert_eq!(left, [s.big.0.digest().unwrap()]);
            assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
            steps
        }
        let short = cost(2);
        let long = cost(10_000);
        assert!(short > 0 && long <= short * 2, "short={short}, long={long}");
    }

    #[test]
    fn rollback_and_external_writes_keep_part_ownership_exact() {
        let (dir, store) = store();
        let original = Record {
            small: 1,
            big: Shared::new(vec!["original".into()]),
            other: None,
        };
        let replaced = Record {
            small: 2,
            big: Shared::new(vec!["replacement".into()]),
            other: None,
        };
        store
            .write("first", |tx| tx.put_session(&original, 1))
            .unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
        // A failed retirement must roll back both the deletions and the index.
        let result = store.write("first", |tx| {
            tx.put_session(&replaced, 2)?;
            assert_eq!(drop_unnamed_parts(tx.tx)?.len(), 1);
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(result.is_err());
        assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
        // A second connection doesn't have the original writer's temporary triggers.
        let other = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        other.execute("INSERT INTO harness_runner_session SELECT 'second',record,updated_at FROM harness_runner_session WHERE session_ref='first'",[]).unwrap();
        store
            .write("first", |tx| tx.put_session(&replaced, 3))
            .unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
        assert_eq!(
            store
                .read::<Option<Record>>("second", |tx| tx.session())
                .unwrap()
                .unwrap(),
            original
        );
        other
            .execute(
                "DELETE FROM harness_runner_session WHERE session_ref='second'",
                [],
            )
            .unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 1);
        assert_eq!(
            store
                .read::<Option<Record>>("first", |tx| tx.session())
                .unwrap()
                .unwrap(),
            replaced
        );
    }

    #[test]
    fn superseded_and_reused_parts_between_cleanups() {
        let (_dir, store) = store();
        let mut record = Record {
            small: 1,
            big: Shared::new(vec!["original".into()]),
            other: None,
        };
        store.write("a", |tx| tx.put_session(&record, 1)).unwrap();
        let original = record.clone();
        record.big.make_mut().push("new".into());
        store.write("a", |tx| tx.put_session(&record, 2)).unwrap();
        store.write("b", |tx| tx.put_session(&original, 2)).unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
        record.big.make_mut().push("unreferenced".into());
        store.write("a", |tx| tx.put_session(&record, 3)).unwrap();
        store.write("a", |tx| tx.put_session(&original, 4)).unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 2);
        assert_eq!(store.drop_unnamed_parts().unwrap(), 0);
    }

    #[test]
    fn a_record_whose_part_left_memory_still_decodes_from_the_store_read() {
        let (_dir, store) = store();
        let record = Record {
            small: 7,
            big: Shared::new(vec![
                format!("only here {}", std::process::id()),
                "x".repeat(64),
            ]),
            other: None,
        };
        store
            .write("evicted", |tx| tx.put_session(&record, 1))
            .unwrap();
        let raw = row(&store, "evicted");
        let digest = record.big.0.digest().unwrap();
        // A retirement removes a part from memory once no record of its store names it; a
        // read that took its snapshot before that retirement committed still holds the
        // record. Here the part leaves memory while the store keeps it.
        cache().lock().unwrap().json.remove(&digest);
        cache()
            .lock()
            .unwrap()
            .decoded
            .retain(|(cached, _), _| cached != &digest);
        assert!(
            decode::<Record>(&raw).is_err(),
            "the part is still in memory, so this proves nothing"
        );
        let read: Record = store.db.with_read(|c| decode_record_row(c, &raw)).unwrap();
        assert_eq!(read, record);
    }

    #[tokio::test]
    async fn retirement_reclaims_unreferenced_parts_and_evicts_them_from_memory() {
        use crate::runner::stand_in::{fixture, owner};

        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"first"}),
        )
        .await
        .unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.launch.bootstrap.make_mut().system = Some(format!("private text at {reference}"));
        let unique = session.launch.bootstrap.0.digest().unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, 1))
            .unwrap();

        let shared = session.launch.selections.0.digest().unwrap();
        f.runner
            .store
            .write("live-peer", |tx| {
                tx.put_session(
                    &BTreeMap::from([("selections", session.launch.selections.clone())]),
                    1,
                )
            })
            .unwrap();
        let in_db = |digest: &str| {
            f.store
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM harness_runner_session_part WHERE digest=?1)",
                        [digest],
                        |row| row.get::<_, bool>(0),
                    )
                })
                .unwrap()
        };
        assert!(in_db(&unique));
        assert!(cache().lock().unwrap().json.contains_key(&unique));
        f.runner
            .retire(&reference, &mut session, f.runner.now())
            .unwrap();

        assert!(
            !in_db(&unique),
            "retirement left an unreferenced part on disk"
        );
        assert!(in_db(&shared), "retirement deleted a live session's part");
        let cache = cache().lock().unwrap();
        assert!(!cache.json.contains_key(&unique));
        assert!(!cache.decoded.keys().any(|(digest, _)| digest == &unique));
    }

    #[test]
    fn a_record_row_holds_its_parts_by_digest_and_reads_back_whole() {
        let (_dir, store) = store();
        let big: Vec<String> = (0..2000).map(|n| format!("tool definition {n}")).collect();
        let record = Record {
            small: 1,
            big: Shared::new(big.clone()),
            other: Some(Shared::new("system text".into())),
        };
        store.write("s", |tx| tx.put_session(&record, 1)).unwrap();
        let stored = row(&store, "s");
        assert!(
            stored.len() < 1_000,
            "the row holds part references only: {stored}"
        );
        assert_eq!(digests_in(&stored).len(), 2);
        let read: Record = store.read("s", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(*read.big, big);
        assert_eq!(
            read.other.as_deref().map(String::as_str),
            Some("system text")
        );
        assert_eq!(read.small, 1);
        // Inline everywhere else: what the record says over the wire is unchanged.
        let wire = serde_json::to_value(&read).unwrap();
        assert_eq!(wire["big"][1999], json!("tool definition 1999"));
    }

    #[test]
    fn two_sessions_with_one_plan_store_it_once_and_a_replaced_part_is_dropped_at_start() {
        let (_dir, store) = store();
        let big = Shared::new(vec!["the same tools".to_owned(); 100]);
        for reference in ["a", "b"] {
            let record = Record {
                small: 1,
                big: big.clone(),
                other: None,
            };
            store
                .write(reference, |tx| tx.put_session(&record, 1))
                .unwrap();
        }
        let count = || {
            store
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT COUNT(*) FROM harness_runner_session_part",
                        [],
                        |r| r.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        assert_eq!(count(), 1);
        let mut changed: Record = store.read("a", |tx| tx.session()).unwrap().unwrap();
        changed.big.make_mut().push("one more tool".into());
        store.write("a", |tx| tx.put_session(&changed, 2)).unwrap();
        assert_eq!(count(), 2);
        let mut b: Record = store.read("b", |tx| tx.session()).unwrap().unwrap();
        b.big = changed.big.clone();
        store.write("b", |tx| tx.put_session(&b, 3)).unwrap();
        assert_eq!(store.drop_unnamed_parts().unwrap(), 1, "the replaced part");
        assert_eq!(count(), 1);
        let read: Record = store.read("b", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(read.big.last().map(String::as_str), Some("one more tool"));
    }

    #[test]
    fn a_record_an_older_build_wrote_inline_reads_and_moves_its_parts_out_on_write() {
        let (_dir, store) = store();
        let inline = json!({"small": 7, "big": ["a", "b"], "other": "text"});
        store
            .db
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO harness_runner_session(session_ref, record, updated_at) VALUES ('old', ?1, 0)",
                    [inline.to_string()],
                )
                .map(drop)
            })
            .unwrap();
        let read: Record = store.read("old", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(*read.big, vec!["a".to_owned(), "b".to_owned()]);
        store.write("old", |tx| tx.put_session(&read, 1)).unwrap();
        assert_eq!(digests_in(&row(&store, "old")).len(), 2);
    }

    #[test]
    fn a_write_rolled_back_after_its_part_was_digested_stores_the_part_next_time() {
        let (_dir, store) = store();
        let record = Record {
            small: 1,
            big: Shared::new(vec!["x".into()]),
            other: None,
        };
        let failed: Result<(), _> = store.write("s", |tx| {
            tx.put_session(&record, 1)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(failed.is_err());
        // The same values, their digests now known, written again.
        store.write("s", |tx| tx.put_session(&record, 2)).unwrap();
        let read: Record = store.read("s", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(*read.big, vec!["x".to_owned()]);
    }

    /// A write that changes only a small member asks whether the store holds the large ones,
    /// and reads none of them.
    #[test]
    fn a_write_with_unchanged_parts_reads_no_part() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};

        let (dir, store) = store();
        let mut record = Record {
            small: 1,
            big: Shared::new(vec![format!("tools of {:?}", dir.path())]),
            other: Some(Shared::new(format!("system text of {:?}", dir.path()))),
        };
        store.write("s", |tx| tx.put_session(&record, 1)).unwrap();
        let answered = Arc::new(Mutex::new(Vec::new()));
        let seen = answered.clone();
        let note = move |event: TraceEvent<'_>| {
            if let TraceEvent::Row(statement) = event {
                let sql = statement.sql();
                if sql.contains("harness_runner_session_part") {
                    seen.lock().unwrap().push(sql.into_owned());
                }
            }
        };
        store
            .db
            .with_conn_mut(|conn| conn.trace_v2(TraceEventCodes::SQLITE_TRACE_ROW, Some(note)))
            .unwrap();
        record.small = 2;
        store.write("s", |tx| tx.put_session(&record, 2)).unwrap();
        let answered = answered.lock().unwrap();
        assert_eq!(answered.len(), 2, "{answered:?}");
        assert!(
            answered.iter().all(|sql| !sql.contains("json")),
            "{answered:?}"
        );
        let read: Record = store.read("s", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(read, record);
    }

    /// A process that has just started reads records it never wrote, through any path,
    /// including those that decode a row without asking the store for its parts.
    #[test]
    fn a_new_process_decodes_records_an_earlier_one_wrote_on_any_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        // Content no other test writes, so no earlier write in this process holds it.
        let unique = format!(
            "tool definition written by an earlier process {:?}",
            dir.path()
        );
        let part = serde_json::to_string(&vec![unique.clone()]).unwrap();
        let digest = format!("{:x}", Sha256::digest(part.as_bytes()));
        {
            let (db, _ledger) = crate::tests::open(&path);
            let store = Store::open(db).unwrap();
            store
                .db
                .with_conn(|c| {
                    c.execute(
                        "INSERT INTO harness_runner_session_part(digest, json) VALUES (?1, ?2)",
                        params![digest, part],
                    )?;
                    c.execute(
                        "INSERT INTO harness_runner_session(session_ref, record, updated_at) VALUES ('s', ?1, 0)",
                        [json!({"small": 1, "big": {"$part": digest}}).to_string()],
                    )
                    .map(drop)
                })
                .unwrap();
        }
        let (db, _ledger) = crate::tests::open(&path);
        let store = Store::open(db).unwrap();
        let row = row(&store, "s");
        // Decoded directly, as code does that reads a record without asking the store for
        // its parts.
        let read: Record = serde_json::from_str(&row).unwrap();
        assert_eq!(*read.big, vec![unique]);
    }

    /// At open each part is in memory before the next one is read, so the text of no more
    /// than one is held beside the cache.
    #[test]
    fn parts_are_put_in_memory_one_by_one_at_open() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};

        let (dir, store) = store();
        let parts: Vec<(String, String)> = (0..20)
            .map(|n| {
                let json = json!(format!("part {n} of {:?}", dir.path())).to_string();
                (format!("{:x}", Sha256::digest(json.as_bytes())), json)
            })
            .collect();
        store
            .db
            .with_conn(|c| {
                for (digest, json) in &parts {
                    c.execute(
                        "INSERT INTO harness_runner_session_part(digest, json) VALUES (?1, ?2)",
                        params![digest, json],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let outside = Arc::new(Mutex::new(Vec::new()));
        let seen = outside.clone();
        let mut read = 0;
        let note = move |event: TraceEvent<'_>| {
            if let TraceEvent::Row(statement) = event {
                if statement
                    .sql()
                    .contains("json FROM harness_runner_session_part")
                {
                    read += 1;
                    let cache = cache().lock().unwrap_or_else(|p| p.into_inner());
                    let held = parts
                        .iter()
                        .filter(|(digest, _)| cache.json.contains_key(digest))
                        .count();
                    seen.lock().unwrap().push(read - held);
                }
            }
        };
        store
            .db
            .with_conn_mut(|conn| conn.trace_v2(TraceEventCodes::SQLITE_TRACE_ROW, Some(note)))
            .unwrap();
        assert_eq!(store.load_parts().unwrap(), 20);
        assert_eq!(*outside.lock().unwrap(), [1; 20]);
    }

    #[test]
    fn a_record_written_whole_has_its_parts_moved_out_at_start() {
        let (_dir, store) = store();
        let big: Vec<String> = (0..4000).map(|n| format!("tool definition {n}")).collect();
        let inline = json!({"small": 7, "big": big, "other": "text"});
        store
            .db
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO harness_runner_session(session_ref, record, updated_at) VALUES ('old', ?1, 0)",
                    [inline.to_string()],
                )
                .map(drop)
            })
            .unwrap();
        assert_eq!(store.move_inline_parts::<Record>(1).unwrap(), 1);
        let stored = row(&store, "old");
        assert!(stored.len() < 1_000, "{stored}");
        assert_eq!(
            store.move_inline_parts::<Record>(2).unwrap(),
            0,
            "once is enough"
        );
        let read: Record = store.read("old", |tx| tx.session()).unwrap().unwrap();
        assert_eq!(read.big.len(), 4000);
    }

    #[test]
    fn row_bytes_compare_records_by_their_parts_digests() {
        let one = Record {
            small: 1,
            big: Shared::new(vec!["x".into()]),
            other: None,
        };
        let mut two = one.clone();
        assert_eq!(row_bytes(&one), row_bytes(&two));
        two.big.make_mut().push("y".into());
        assert_ne!(row_bytes(&one), row_bytes(&two));
    }
}
