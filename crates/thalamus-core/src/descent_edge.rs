//! The record of which conversation each new one descended from.
//!
//! A conversation whose history the harness replaced starts under a fresh key with no
//! memory of what came before. The replacement is visible exactly once, in the
//! transaction that mints the new key, and the epoch it replaced is overwritten in that
//! same transaction — so unless the pair is written down as it happens, the link is
//! gone for good rather than merely delayed.
//!
//! Recorded durably for that reason. The observation of a summary request can be lost
//! on restart and cost only a conversation that declines to inherit, but losing the
//! link itself would strand the earlier conversation's history permanently, with
//! nothing left to reconstruct it from.
//!
//! WHY HOPS ARE KEPT SEPARATELY FROM WHAT IS SENT. A conversation can be replaced again
//! before the consumer has acknowledged the previous replacement, and each replacement
//! is its own hop. Sending them one at a time deadlocks: the consumer answers about the
//! conversation it was told about, which by then is no longer the current one, so the
//! oldest hop can never be acknowledged and every later one queues behind it. Instead
//! the whole outstanding run is composed into a single link from the oldest replaced
//! conversation to the current one at the moment it is sent, which is always a link
//! whose far end is the conversation actually in use.
//!
//! The intermediate keys travel with it because the consumer may already hold work
//! against one of them: it descends from the newest it recognises, so an acknowledgement
//! lost after that work was committed does not cause the work to be redone from further
//! back.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use cortexkit_store::{Migration, SqliteStore, StoreError};

pub const DESCENT_NAMESPACE: &str = "descent_edges";

/// How many intermediate keys travel with a composed link.
///
/// They are an optimisation — each one is a chance for the consumer to resume from work
/// it already holds — so the bound is on the wire and the retention yields to it. At the
/// cap the oldest is dropped, because the consumer can always fall back to the
/// originating conversation, which it holds by construction; the cost is repeated work,
/// never lost work.
pub const MAX_CONSTITUENTS: usize = 5;

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE lineage_descent_seq (
          session_id TEXT PRIMARY KEY,
          high_water INTEGER NOT NULL
        );
        CREATE TABLE lineage_descent_hops (
          session_id           TEXT NOT NULL,
          hop_seq              INTEGER NOT NULL,
          prior_key            TEXT NOT NULL,
          prior_epoch          INTEGER NOT NULL,
          new_key              TEXT NOT NULL,
          new_epoch            INTEGER NOT NULL,
          compaction_observed  INTEGER NOT NULL,
          created_at_ms        INTEGER NOT NULL,
          PRIMARY KEY (session_id, hop_seq)
        );
        CREATE TABLE lineage_descent_delivery (
          session_id         TEXT PRIMARY KEY,
          edge_id            INTEGER NOT NULL,
          covers_through_seq INTEGER NOT NULL,
          delivered_at_ms    INTEGER NOT NULL
        );
    ",
}];

/// One replacement: the conversation that ended and the one that took its place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hop {
    pub prior_key: String,
    pub prior_epoch: u64,
    pub new_key: String,
    pub new_epoch: u64,
    /// Whether a summary request was seen immediately before this replacement, which is
    /// what separates a compaction from a rewind or a resumed session.
    pub compaction_observed: bool,
}

/// One hop as it travels on the wire: the conversation that ended, the one that took
/// its place, and the epoch the successor was minted under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireHop(pub String, pub String, pub u64);

/// An outstanding run of replacements, composed into a single link to send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComposedEdge {
    pub edge_id: u64,
    /// The conversation the run started from. Always sent, never dropped by the cap,
    /// because it is the fallback the consumer is guaranteed to recognise.
    pub root_key: String,
    pub root_epoch: u64,
    /// The conversation currently in use, which is what makes this link answerable.
    pub current_key: String,
    pub current_epoch: u64,
    /// The hops this link covers, oldest first. The consumer walks them newest-first
    /// looking for one it already holds work against, so it can resume from there
    /// rather than repeating the whole run. Bounded by [`MAX_CONSTITUENTS`].
    pub constituents: Vec<WireHop>,
    /// True only if EVERY replacement in the run followed a summary request. A run
    /// containing an unexplained replacement cannot claim to be a compaction, since
    /// inheriting across it could restore content that was deliberately removed.
    pub compaction_observed: bool,
}

/// Durable record of replacements awaiting acknowledgement.
pub struct DescentEdgeStore {
    store: std::sync::Arc<SqliteStore>,
}

impl DescentEdgeStore {
    pub fn from_shared(store: std::sync::Arc<SqliteStore>) -> Result<Self, StoreError> {
        store.migrate(DESCENT_NAMESPACE, MIGRATIONS)?;
        Ok(Self { store })
    }

    /// Record a replacement.
    ///
    /// A convenience over [`Self::record_hop_in_conn`] for callers that do not already
    /// hold the connection. Prefer the in-connection form where the replacement's own
    /// transaction is available: recorded separately, this write can be lost while the
    /// replacement commits, which strands the earlier conversation's history.
    pub fn record_hop(&self, session_id: &str, hop: &Hop, now_ms: i64) -> Result<(), StoreError> {
        self.store.with_conn(|conn| {
            Self::record_hop_in_conn(conn, session_id, hop, now_ms)?;
            Ok(())
        })
    }

    /// Record a replacement inside the transaction that performed it.
    ///
    /// Taking the caller's connection is what makes the record atomic with the
    /// replacement itself. Written separately it could be lost while the replacement
    /// committed, which is the one failure this whole mechanism exists to prevent.
    pub fn record_hop_in_conn(
        conn: &Connection,
        session_id: &str,
        hop: &Hop,
        now_ms: i64,
    ) -> rusqlite::Result<i64> {
        let next_seq: i64 = conn
            .query_row(
                "SELECT COALESCE(MAX(hop_seq), 0) + 1 FROM lineage_descent_hops
                 WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .unwrap_or(1);

        conn.execute(
            "INSERT INTO lineage_descent_hops
               (session_id, hop_seq, prior_key, prior_epoch, new_key, new_epoch,
                compaction_observed, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                session_id,
                next_seq,
                hop.prior_key,
                hop.prior_epoch as i64,
                hop.new_key,
                hop.new_epoch as i64,
                i64::from(hop.compaction_observed),
                now_ms,
            ],
        )?;

        // A replacement that arrives while an earlier link is still unanswered makes
        // that link obsolete: its far end is no longer the conversation in use, so no
        // answer to it can be acted on. Retiring it here means a late answer finds
        // nothing to match and is ignored, rather than being applied to a conversation
        // that has since moved on.
        conn.execute(
            "DELETE FROM lineage_descent_delivery WHERE session_id = ?1",
            params![session_id],
        )?;

        Ok(next_seq)
    }

    /// Compose everything outstanding for a conversation into one link to send.
    ///
    /// Answers `None` when nothing is outstanding. Composing marks the run as sent, so
    /// a second call without an intervening replacement returns the same link rather
    /// than a second one competing with it.
    pub fn compose_for_delivery(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<ComposedEdge>, StoreError> {
        self.store.with_conn(|conn| {
            let hops = load_hops(conn, session_id)?;
            let Some((first, last)) = hops.first().zip(hops.last()) else {
                return Ok(None);
            };

            if let Some(existing) = load_delivery(conn, session_id)? {
                if existing.covers_through_seq >= last.0 {
                    return Ok(Some(rebuild(&hops, &existing)));
                }
            }

            let edge_id = mint_edge_id(conn, session_id)?;
            let composed = compose(&hops, edge_id);

            conn.execute(
                "INSERT INTO lineage_descent_delivery
                   (session_id, edge_id, covers_through_seq, delivered_at_ms)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(session_id) DO UPDATE SET
                   edge_id = excluded.edge_id,
                   covers_through_seq = excluded.covers_through_seq,
                   delivered_at_ms = excluded.delivered_at_ms",
                params![session_id, edge_id as i64, last.0, now_ms],
            )?;

            let _ = first;
            Ok(Some(composed))
        })
    }

    /// Retire a link the consumer has answered.
    ///
    /// Answers only to the exact identifier sent. An answer to a link that a later
    /// replacement already retired matches nothing and is ignored, which is what stops
    /// a slow answer from clearing replacements it never covered.
    pub fn acknowledge(&self, session_id: &str, edge_id: u64) -> Result<bool, StoreError> {
        self.store.with_conn(|conn| {
            let Some(delivery) = load_delivery(conn, session_id)? else {
                return Ok(false);
            };
            if delivery.edge_id != edge_id {
                return Ok(false);
            }
            conn.execute(
                "DELETE FROM lineage_descent_hops WHERE session_id = ?1 AND hop_seq <= ?2",
                params![session_id, delivery.covers_through_seq],
            )?;
            conn.execute(
                "DELETE FROM lineage_descent_delivery WHERE session_id = ?1",
                params![session_id],
            )?;
            Ok(true)
        })
    }

    /// How many replacements are outstanding, for status reporting.
    pub fn outstanding(&self, session_id: &str) -> Result<usize, StoreError> {
        self.store
            .with_conn(|conn| Ok(load_hops(conn, session_id)?.len()))
    }
}

struct Delivery {
    edge_id: u64,
    covers_through_seq: i64,
}

fn load_delivery(conn: &Connection, session_id: &str) -> rusqlite::Result<Option<Delivery>> {
    conn.query_row(
        "SELECT edge_id, covers_through_seq FROM lineage_descent_delivery
         WHERE session_id = ?1",
        params![session_id],
        |row| {
            let edge_id: i64 = row.get(0)?;
            Ok(Delivery {
                edge_id: u64::try_from(edge_id)
                    .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, edge_id))?,
                covers_through_seq: row.get(1)?,
            })
        },
    )
    .optional()
}

fn load_hops(conn: &Connection, session_id: &str) -> rusqlite::Result<Vec<(i64, Hop)>> {
    let mut statement = conn.prepare(
        "SELECT hop_seq, prior_key, prior_epoch, new_key, new_epoch, compaction_observed
         FROM lineage_descent_hops WHERE session_id = ?1 ORDER BY hop_seq",
    )?;
    let rows = statement.query_map(params![session_id], |row| {
        let prior_epoch: i64 = row.get(2)?;
        let new_epoch: i64 = row.get(4)?;
        Ok((
            row.get::<_, i64>(0)?,
            Hop {
                prior_key: row.get(1)?,
                // A negative epoch cannot be written by this code and means the row was
                // damaged from outside. Refusing here rather than casting keeps a
                // damaged row from naming a conversation that never existed.
                prior_epoch: u64::try_from(prior_epoch)
                    .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(2, prior_epoch))?,
                new_key: row.get(3)?,
                new_epoch: u64::try_from(new_epoch)
                    .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(4, new_epoch))?,
                compaction_observed: row.get::<_, i64>(5)? != 0,
            },
        ))
    })?;
    rows.collect()
}

/// Build the link that covers an outstanding run.
fn compose(hops: &[(i64, Hop)], edge_id: u64) -> ComposedEdge {
    let first = &hops[0].1;
    let last = &hops[hops.len() - 1].1;

    // Past the bound the oldest hops are MERGED, never dropped.
    //
    // The consumer walks this list checking that each entry continues where the last one
    // ended, so a list with anything missing from the middle is refused outright. That
    // makes deletion unusable at any position: dropping the oldest leaves the declared
    // origin unreachable, and dropping an interior one leaves a hole. Collapsing a run of
    // adjacent replacements into one entry spanning them keeps the chain unbroken, since
    // a conversation that went from A to B to C did go from A to C.
    //
    // What is lost is the intermediate names: the consumer can no longer resume from one
    // of them and falls back to an older starting point. That costs repeated work, never
    // lost work, which is the trade the bound exists to make.
    let constituents =
        if hops.len() <= MAX_CONSTITUENTS {
            hops.iter()
                .map(|(_, hop)| WireHop(hop.prior_key.clone(), hop.new_key.clone(), hop.new_epoch))
                .collect()
        } else {
            // The oldest run collapses into one entry; the newest survive individually,
            // because those are the ones the consumer is most likely to already hold.
            let merged_through = hops.len() - (MAX_CONSTITUENTS - 1);
            let span_end = &hops[merged_through - 1].1;
            let mut list = Vec::with_capacity(MAX_CONSTITUENTS);
            list.push(WireHop(
                first.prior_key.clone(),
                span_end.new_key.clone(),
                span_end.new_epoch,
            ));
            list.extend(hops[merged_through..].iter().map(|(_, hop)| {
                WireHop(hop.prior_key.clone(), hop.new_key.clone(), hop.new_epoch)
            }));
            list
        };

    ComposedEdge {
        edge_id,
        root_key: first.prior_key.clone(),
        root_epoch: first.prior_epoch,
        current_key: last.new_key.clone(),
        current_epoch: last.new_epoch,
        constituents,
        // One unexplained replacement in the run is enough to withhold the claim: the
        // run as a whole is only a compaction if every step of it was.
        compaction_observed: hops.iter().all(|(_, hop)| hop.compaction_observed),
    }
}

fn rebuild(hops: &[(i64, Hop)], delivery: &Delivery) -> ComposedEdge {
    let covered: Vec<(i64, Hop)> = hops
        .iter()
        .filter(|(seq, _)| *seq <= delivery.covers_through_seq)
        .cloned()
        .collect();
    compose(&covered, delivery.edge_id)
}

/// Mint a name for a link, greater than every name minted for this conversation before.
///
/// Strictly increasing per conversation because the consumer discards answers naming a
/// link it has already moved past, which it can only do if later links sort after
/// earlier ones. A durable counter rather than a clock: two links minted inside the
/// same millisecond would collide, and the ordering would silently stop meaning
/// anything at exactly the moment replacements are arriving fast enough to matter.
fn mint_edge_id(conn: &Connection, session_id: &str) -> rusqlite::Result<u64> {
    conn.execute(
        "INSERT INTO lineage_descent_seq (session_id, high_water) VALUES (?1, 1)
         ON CONFLICT(session_id) DO UPDATE SET high_water = high_water + 1",
        params![session_id],
    )?;
    let minted: i64 = conn.query_row(
        "SELECT high_water FROM lineage_descent_seq WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    u64::try_from(minted).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, minted))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

    fn store(name: &str) -> std::sync::Arc<SqliteStore> {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "thalamus-descent-{name}-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        std::sync::Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())
    }

    fn hop(prior: &str, new: &str, observed: bool) -> Hop {
        Hop {
            prior_key: prior.to_string(),
            prior_epoch: 1,
            new_key: new.to_string(),
            new_epoch: 2,
            compaction_observed: observed,
        }
    }

    fn record(edges: &DescentEdgeStore, session: &str, hop: &Hop) {
        edges
            .store
            .with_conn(|conn| {
                DescentEdgeStore::record_hop_in_conn(conn, session, hop, 1_000)?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn nothing_outstanding_composes_nothing() {
        let edges = DescentEdgeStore::from_shared(store("empty")).unwrap();
        assert_eq!(edges.compose_for_delivery("s1", 1_000).unwrap(), None);
    }

    #[test]
    fn a_single_replacement_composes_to_itself() {
        let edges = DescentEdgeStore::from_shared(store("single")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));

        let composed = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        assert_eq!(composed.root_key, "k-a");
        assert_eq!(composed.current_key, "k-b");
        assert_eq!(
            composed.constituents,
            vec![WireHop("k-a".into(), "k-b".into(), 2)],
            "the single hop travels so the consumer can match on it"
        );
        assert!(composed.compaction_observed);
    }

    /// The property the composition exists for. Sent one at a time, the oldest link
    /// names a conversation that is no longer current and can never be answered.
    #[test]
    fn a_run_composes_to_a_link_ending_at_the_current_conversation() {
        let edges = DescentEdgeStore::from_shared(store("run")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));
        record(&edges, "s1", &hop("k-b", "k-c", true));
        record(&edges, "s1", &hop("k-c", "k-d", true));

        let composed = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        assert_eq!(composed.root_key, "k-a", "the run started here");
        assert_eq!(composed.current_key, "k-d", "and ends where we are now");
        assert_eq!(
            composed.constituents,
            vec![
                WireHop("k-a".into(), "k-b".into(), 2),
                WireHop("k-b".into(), "k-c".into(), 2),
                WireHop("k-c".into(), "k-d".into(), 2),
            ],
            "every hop travels, oldest first, so the consumer can resume from any of them"
        );
    }

    /// One unexplained replacement withholds the claim for the whole run, because
    /// inheriting across it could restore content that was deliberately removed.
    #[test]
    fn an_unexplained_replacement_in_the_run_withholds_the_claim() {
        let edges = DescentEdgeStore::from_shared(store("mixed")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));
        record(&edges, "s1", &hop("k-b", "k-c", false));

        let composed = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        assert!(
            !composed.compaction_observed,
            "a run is only a compaction if every step of it was"
        );
    }

    #[test]
    fn an_answer_retires_the_run_it_covered() {
        let edges = DescentEdgeStore::from_shared(store("ack")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));
        let composed = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();

        assert!(edges.acknowledge("s1", composed.edge_id).unwrap());
        assert_eq!(edges.outstanding("s1").unwrap(), 0);
        assert_eq!(edges.compose_for_delivery("s1", 3_000).unwrap(), None);
    }

    /// A replacement arriving while a link is unanswered makes that link obsolete: its
    /// far end is no longer the conversation in use. A late answer must not clear the
    /// newer replacement it never covered.
    #[test]
    fn a_late_answer_to_a_retired_link_is_ignored() {
        let edges = DescentEdgeStore::from_shared(store("stale")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));
        let first = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();

        record(&edges, "s1", &hop("k-b", "k-c", true));

        assert!(
            !edges.acknowledge("s1", first.edge_id).unwrap(),
            "the link was retired when the conversation moved on"
        );
        assert_eq!(
            edges.outstanding("s1").unwrap(),
            2,
            "and neither replacement was cleared by it"
        );

        let recomposed = edges.compose_for_delivery("s1", 3_000).unwrap().unwrap();
        assert_ne!(recomposed.edge_id, first.edge_id);
        assert_eq!(recomposed.current_key, "k-c");
    }

    /// An answer names the link it is answering, and a link superseded by a later one
    /// must not be cleared by an answer to its predecessor.
    ///
    /// The retirement on replacement is not enough on its own: once the run is composed
    /// again there IS a current link, so a late answer naming the old one finds a row to
    /// match against and is refused only by comparing which link it names.
    #[test]
    fn an_answer_naming_a_superseded_link_is_refused() {
        let edges = DescentEdgeStore::from_shared(store("superseded")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));
        let first = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();

        record(&edges, "s1", &hop("k-b", "k-c", true));
        let second = edges.compose_for_delivery("s1", 3_000).unwrap().unwrap();
        assert_ne!(
            first.edge_id, second.edge_id,
            "the run was composed again, so a different link is outstanding"
        );

        assert!(
            !edges.acknowledge("s1", first.edge_id).unwrap(),
            "an answer to the superseded link is not an answer to this one"
        );
        assert_eq!(
            edges.outstanding("s1").unwrap(),
            2,
            "and it cleared nothing"
        );

        assert!(
            edges.acknowledge("s1", second.edge_id).unwrap(),
            "the answer naming the outstanding link is accepted"
        );
        assert!(
            second.edge_id > first.edge_id,
            "a later link must sort after the one it supersedes"
        );
        assert_eq!(edges.outstanding("s1").unwrap(), 0);
    }

    /// Sending twice without an intervening replacement must not create two competing
    /// links for the same run.
    #[test]
    fn composing_twice_returns_the_same_link() {
        let edges = DescentEdgeStore::from_shared(store("idempotent")).unwrap();
        record(&edges, "s1", &hop("k-a", "k-b", true));

        let first = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        let second = edges.compose_for_delivery("s1", 3_000).unwrap().unwrap();
        assert_eq!(first, second);
    }

    /// The wire bound holds however long the run grows. The originating conversation is
    /// sent in its own right, so the consumer can always fall back to it.
    /// The chain must reach from the declared origin to the conversation in use with no
    /// gap at any position, however many replacements it covers. A consumer checks that
    /// each entry continues where the last one ended and refuses the whole descent
    /// otherwise, so a list that merely CONTAINS the right endpoints is not enough.
    ///
    /// This is the case the bound exists for, and the only one where the composed list
    /// differs from the hops recorded: below the bound they are identical, so a test that
    /// stays under it cannot see this at all.
    #[test]
    fn a_chain_longer_than_the_bound_still_reaches_from_end_to_end() {
        let edges = DescentEdgeStore::from_shared(store("contiguous")).unwrap();

        // One more replacement than the list can hold, which is where a cap that discards
        // rather than merges starts leaving something load-bearing out.
        let count = MAX_CONSTITUENTS + 1;
        for step in 0..count {
            edges
                .record_hop(
                    "s1",
                    &Hop {
                        prior_key: format!("k{step}"),
                        prior_epoch: step as u64,
                        new_key: format!("k{}", step + 1),
                        new_epoch: step as u64 + 1,
                        compaction_observed: true,
                    },
                    1_000 + step as i64,
                )
                .unwrap();
        }

        let edge = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();

        assert!(
            edge.constituents.len() <= MAX_CONSTITUENTS,
            "the list outgrew its bound: {} entries",
            edge.constituents.len()
        );
        assert_eq!(
            edge.constituents[0].0, edge.root_key,
            "the first entry must start at the declared origin, or the consumer cannot \
             reach it"
        );
        assert_eq!(
            edge.constituents[edge.constituents.len() - 1].1,
            edge.current_key,
            "the last entry must end at the conversation in use"
        );
        for pair in edge.constituents.windows(2) {
            assert_eq!(
                pair[0].1, pair[1].0,
                "a gap between {:?} and {:?}: the consumer follows this list and refuses \
                 anything it cannot walk",
                pair[0], pair[1]
            );
            assert!(
                pair[1].2 > pair[0].2,
                "entries must advance: {:?} then {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn the_interior_key_list_stays_bounded() {
        let edges = DescentEdgeStore::from_shared(store("cap")).unwrap();
        for n in 0..12 {
            record(
                &edges,
                "s1",
                &hop(&format!("k-{n}"), &format!("k-{}", n + 1), true),
            );
        }

        let composed = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        assert!(composed.constituents.len() <= MAX_CONSTITUENTS);
        assert_eq!(composed.root_key, "k-0", "the fallback is never dropped");
        assert_eq!(composed.current_key, "k-12");
        assert_eq!(
            composed.constituents.last(),
            Some(&WireHop("k-11".into(), "k-12".into(), 2)),
            "the NEWEST hops are kept: they are the ones that can save the consumer work"
        );
    }

    /// Two conversations replaced at the same time must not compose into each other.
    ///
    /// Their link names are counted per conversation and so routinely COINCIDE — both
    /// start at one. That is safe only because an answer is matched within the
    /// conversation it belongs to, which is what this asserts: the names being equal
    /// must not let one conversation's answer retire another's work.
    #[test]
    fn separate_conversations_compose_separately() {
        let edges = DescentEdgeStore::from_shared(store("scoped")).unwrap();
        record(&edges, "s1", &hop("a-1", "a-2", true));
        record(&edges, "s2", &hop("b-1", "b-2", true));

        let one = edges.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        let two = edges.compose_for_delivery("s2", 2_000).unwrap().unwrap();
        assert_eq!(one.root_key, "a-1");
        assert_eq!(two.root_key, "b-1");
        assert_eq!(
            one.edge_id, two.edge_id,
            "names are counted per conversation, so they coincide across conversations"
        );

        assert!(edges.acknowledge("s1", one.edge_id).unwrap());
        assert_eq!(edges.outstanding("s1").unwrap(), 0);
        assert_eq!(
            edges.outstanding("s2").unwrap(),
            1,
            "the other conversation keeps its work despite sharing the name"
        );
    }

    /// The record has to survive a restart: the link is the one thing that cannot be
    /// recovered afterwards, since the epoch it names is overwritten when it is minted.
    #[test]
    fn outstanding_replacements_survive_reopening() {
        let shared = store("restart");
        {
            let edges = DescentEdgeStore::from_shared(shared.clone()).unwrap();
            record(&edges, "s1", &hop("k-a", "k-b", true));
        }
        let reopened = DescentEdgeStore::from_shared(shared).unwrap();
        let composed = reopened.compose_for_delivery("s1", 2_000).unwrap().unwrap();
        assert_eq!(composed.root_key, "k-a");
        assert_eq!(composed.current_key, "k-b");
    }
}
