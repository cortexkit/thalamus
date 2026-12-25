//! Obsolete rows from two legacy tables, deleted at module startup.
//!
//! Earlier builds wrote one row per stored message to `harness_runner_entry_fact` (what
//! a since-removed compaction engine read instead of the transcript) and to
//! `harness_runner_model_digest` (what OpenCode 1's plugin compared with its host's
//! copies at a host start). Current compaction and host checks don't use the rows.
//! Cleanup still accesses the tables, and their shipped migrations stay in the chain.
use super::*;
#[cfg(any(test, feature = "test-seams"))]
use crate::sqlite_integer::{read_u64, sql_i64};

/// Each table whose rows are reclaimed, with its primary key columns.
const TABLES: &[(&str, &str)] = &[
    ("harness_runner_entry_fact", "session_ref, lineage, ordinal"),
    ("harness_runner_model_digest", "session_ref, mid"),
];

/// Rows deleted per transaction. Each batch is its own short write transaction, so a
/// session writing while a large store is reclaimed waits for one batch at most.
pub(crate) const BATCH: usize = 5_000;

/// What one reclaim deleted.
#[derive(Debug, Default)]
pub(crate) struct Reclaimed {
    pub rows: u64,
    pub batches: u64,
    /// The longest any one batch held the store's write lock.
    pub longest_batch: std::time::Duration,
}

impl Store {
    /// Delete every obsolete row, up to `batch` rows per transaction. A
    /// table with no rows costs one read, so this runs at every start; a store copied
    /// back from before this build is cleaned the same way.
    pub(crate) fn reclaim_unread_rows(&self, batch: usize) -> Result<Reclaimed, Error> {
        let mut reclaimed = Reclaimed::default();
        let limit = i64::try_from(batch.max(1)).unwrap_or(i64::MAX);
        for (table, key) in TABLES {
            let any: bool = self.db.with_read(|c| {
                c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM {table})"), [], |r| {
                    r.get(0)
                })
            })?;
            if !any {
                continue;
            }
            let delete = format!(
                "DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM {table} LIMIT ?1)"
            );
            loop {
                let started = std::time::Instant::now();
                let deleted = self
                    .db
                    .with_conn_fenced(|tx| tx.execute(&delete, [limit]))?;
                if deleted == 0 {
                    break;
                }
                reclaimed.longest_batch = reclaimed.longest_batch.max(started.elapsed());
                reclaimed.rows += deleted as u64;
                reclaimed.batches += 1;
            }
        }
        Ok(reclaimed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;

    fn store(name: &str) -> (Arc<SqliteStore>, Store) {
        let (db, _) = crate::tests::open(&crate::tests::scratch::scratch(name).join("store.db"));
        let store = Store::open(db.clone()).unwrap();
        (db, store)
    }

    /// Write `facts` fact rows and `digests` digest rows the way earlier builds did, one
    /// per stored message over 50 sessions, each fact row carrying `facts_bytes` of facts.
    fn fill(db: &SqliteStore, facts: u64, digests: u64, facts_bytes: usize) {
        let own = format!(
            "{{\"chars\":120,\"prompt\":true,\"pad\":\"{}\"}}",
            "x".repeat(facts_bytes)
        );
        db.with_conn_fenced(|tx| {
            let mut fact = tx.prepare("INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,facts) VALUES (?1,'lin_g1_0123456789abcdef',?2,?3,'[[false,120]]',?4,?5)")?;
            for n in 0..facts {
                fact.execute(params![format!("s{}", n % 50), sql_i64(n)?, format!("msg_{n:026}"), sql_i64(n * 120)?, own])?;
            }
            let mut digest = tx.prepare(
                "INSERT INTO harness_runner_model_digest(session_ref,mid,digest) VALUES (?1,?2,?3)",
            )?;
            for n in 0..digests {
                digest.execute(params![format!("s{}", n % 50), format!("msg_{n:026}"), "a".repeat(64)])?;
            }
            Ok(())
        })
        .unwrap();
    }

    fn rows(db: &SqliteStore, table: &str) -> u64 {
        db.with_read(|c| {
            c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| {
                read_u64(r, 0)
            })
        })
        .unwrap()
    }

    /// Every row of both tables goes, `batch` rows per transaction, and nothing else
    /// does: a reply's empty reference set that an earlier build stored is still served.
    #[test]
    fn unread_rows_are_deleted_in_batches_and_nothing_else_is() {
        let (db, store) = store("unread-rows");
        fill(&db, 250, 120, 40);
        let set = cortexkit_role_llm_runner::output_refs::Descriptor::new(
            "stored-earlier",
            "msg_old",
            "rich-ui/1",
            &[],
        );
        store
            .write("s0", |tx| {
                tx.put_output_ref_set(
                    &set,
                    &cortexkit_role_llm_runner::output_refs::Resolution::new(),
                )
            })
            .unwrap();
        let reclaimed = store.reclaim_unread_rows(100).unwrap();
        assert_eq!((reclaimed.rows, reclaimed.batches), (370, 3 + 2));
        for (table, _) in TABLES {
            assert_eq!(rows(&db, table), 0, "{table}");
        }
        assert_eq!(rows(&db, "harness_runner_output_ref_set"), 1);
        // A store with nothing left to reclaim is only read.
        let again = store.reclaim_unread_rows(100).unwrap();
        assert_eq!((again.rows, again.batches), (0, 0));
    }

    /// The cost of reclaiming a store the size of a long-used one: a million fact rows
    /// of about 300 bytes and 120,000 digests. Prints the total time, the number of
    /// batches and the longest any batch held the write lock.
    #[test]
    #[ignore = "a capacity measurement; run on Linux with --ignored --nocapture"]
    fn reclaims_a_million_unread_rows_in_short_batches() {
        let (db, store) = store("unread-rows-capacity");
        let filled = std::time::Instant::now();
        fill(&db, 1_000_000, 120_000, 200);
        eprintln!("filled in {:?}", filled.elapsed());
        let started = std::time::Instant::now();
        let reclaimed = store.reclaim_unread_rows(BATCH).unwrap();
        eprintln!(
            "RECLAIM rows={} batches={} total={:?} longest_batch={:?}",
            reclaimed.rows,
            reclaimed.batches,
            started.elapsed(),
            reclaimed.longest_batch
        );
        assert_eq!(reclaimed.rows, 1_120_000);
        for (table, _) in TABLES {
            assert_eq!(rows(&db, table), 0, "{table}");
        }
    }
}
