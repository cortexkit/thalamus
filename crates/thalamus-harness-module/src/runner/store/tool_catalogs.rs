//! Reconcile discovery state is separate from the owner-visible plan baseline.

use super::*;
use crate::sqlite_integer::{optional_sql_i64, sql_i64};
use cortexkit_role_tool_provider::catalog::CatalogRequest;

use crate::runner::tool_discovery::{Candidate, Catalog, Evaluation, PROBE_INTERVAL_MS};

pub(crate) const NAMESPACE: &str = "runner_tool_catalogs";
pub(crate) const VERSION: u32 = 1;
const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: include_str!("tool_catalogs.sql"),
}];

pub(super) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner tool catalogs schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    #[cfg(test)]
    pub(crate) fn tool_catalogs(&self, generation: u64) -> rusqlite::Result<Vec<Catalog>> {
        self.read_tool_catalogs(generation, None)
    }

    /// Move every recorded probe of this session `by_ms` into the past, as if that much
    /// time had gone by since the catalogs were last read.
    #[cfg(test)]
    pub(crate) fn age_catalog_probes(&self, by_ms: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_tool_catalog_probe SET attempted_at_ms=attempted_at_ms-?2 \
             WHERE session_ref=?1",
            params![self.session_ref, sql_i64(by_ms)?],
        )?;
        Ok(())
    }

    pub(in crate::runner) fn due_tool_catalogs(
        &self,
        generation: u64,
        now: u64,
    ) -> rusqlite::Result<Vec<Catalog>> {
        self.read_tool_catalogs(generation, Some(now))
    }

    fn read_tool_catalogs(
        &self,
        generation: u64,
        now: Option<u64>,
    ) -> rusqlite::Result<Vec<Catalog>> {
        let mut rows = self.tx.prepare(
            "SELECT c.provider,c.request,c.digest FROM harness_runner_tool_catalog AS c \
             LEFT JOIN harness_runner_tool_catalog_probe AS p USING(session_ref,provider) \
             WHERE c.session_ref=?1 AND c.generation=?2 \
             AND (?3 IS NULL OR p.attempted_at_ms IS NULL OR p.attempted_at_ms+?4<=?3) \
             ORDER BY c.provider",
        )?;
        let mapped = rows.query_map(
            params![
                self.session_ref,
                sql_i64(generation)?,
                optional_sql_i64(now)?,
                sql_i64(PROBE_INTERVAL_MS)?
            ],
            |row| {
                Ok(Catalog {
                    provider: row.get(0)?,
                    request: decode::<CatalogRequest>(&row.get::<_, String>(1)?)?,
                    digest: row.get(2)?,
                })
            },
        )?;
        mapped.collect()
    }

    /// Reserve before contacting a provider, including on attempts that will fail.
    pub(in crate::runner) fn reserve_catalog_probe(
        &self,
        provider: &str,
        now: u64,
    ) -> rusqlite::Result<bool> {
        Ok(self.tx.execute(
            "INSERT INTO harness_runner_tool_catalog_probe(session_ref,provider,attempted_at_ms) \
             VALUES (?1,?2,?3) ON CONFLICT(session_ref,provider) DO UPDATE SET attempted_at_ms=?3 \
             WHERE attempted_at_ms+?4<=?3",
            params![
                self.session_ref,
                provider,
                sql_i64(now)?,
                sql_i64(PROBE_INTERVAL_MS)?
            ],
        )? != 0)
    }

    pub(in crate::runner) fn ready_catalog_evaluation(
        &self,
    ) -> rusqlite::Result<Option<Evaluation>> {
        self.tx
            .query_row(
                "SELECT evaluation FROM harness_runner_tool_catalog_ready WHERE session_ref=?1",
                [self.session_ref],
                |row| decode(&row.get::<_, String>(0)?),
            )
            .optional()
    }

    pub(in crate::runner) fn put_catalog_evaluation(
        &self,
        evaluation: &Evaluation,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_tool_catalog_ready(session_ref,evaluation) VALUES (?1,?2)",
            params![self.session_ref, encode(evaluation)?],
        )?;
        Ok(())
    }

    pub(in crate::runner) fn clear_catalog_evaluation(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_tool_catalog_ready WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }

    pub(crate) fn copy_tool_catalogs(
        &self,
        from: u64,
        to: u64,
        applied: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_tool_catalog(session_ref,generation,provider,request,digest) \
             SELECT session_ref,?3,provider,request,digest FROM harness_runner_tool_catalog \
             WHERE session_ref=?1 AND generation=?2",
            params![self.session_ref, sql_i64(from)?, sql_i64(to)?],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_tool_catalog WHERE session_ref=?1 AND generation NOT IN (?2,?3)",
            params![self.session_ref, sql_i64(applied)?, sql_i64(to)?],
        )?;
        Ok(())
    }

    /// Keep the catalog requests a plan's admission made, for background discovery to
    /// repeat. `keeps` is whether discovery runs for the session's host
    /// (`Runner::discovers_tools_on`); otherwise nothing is written. The admission has just
    /// read each catalog at `fetched_at_ms`, which counts as that provider's last probe:
    /// discovery reads it again a probe interval later, not at the session's first run end.
    /// A one-shot session (a worker's or a sidekick's) usually ends within that interval,
    /// and its owner removes its scope as it ends. Treating it as never probed made its
    /// first run end queue a probe at about that moment, which the owner then refused.
    pub(crate) fn save_tool_catalogs(
        &self,
        keeps: bool,
        applied: u64,
        generation: u64,
        catalogs: &[Catalog],
        fetched_at_ms: u64,
    ) -> rusqlite::Result<()> {
        if !keeps {
            return Ok(());
        }
        self.tx.execute(
            "DELETE FROM harness_runner_tool_catalog WHERE session_ref=?1 \
             AND (generation<>?2 OR generation=?3)",
            params![self.session_ref, sql_i64(applied)?, sql_i64(generation)?],
        )?;
        for catalog in catalogs {
            self.tx.execute(
                "INSERT INTO harness_runner_tool_catalog(session_ref,generation,provider,request,digest) \
                 VALUES (?1,?2,?3,?4,?5)",
                params![self.session_ref, sql_i64(generation)?, catalog.provider, encode(&catalog.request)?, catalog.digest],
            )?;
            self.tx.execute(
                "INSERT INTO harness_runner_tool_catalog_probe(session_ref,provider,attempted_at_ms) \
                 VALUES (?1,?2,?3) ON CONFLICT(session_ref,provider) \
                 DO UPDATE SET attempted_at_ms=max(attempted_at_ms,excluded.attempted_at_ms)",
                params![self.session_ref, catalog.provider, sql_i64(fetched_at_ms)?],
            )?;
        }
        Ok(())
    }

    pub(crate) fn put_tool_catalog_digest(
        &self,
        generation: u64,
        provider: &str,
        digest: &str,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_tool_catalog SET digest=?4 \
             WHERE session_ref=?1 AND generation=?2 AND provider=?3",
            params![self.session_ref, sql_i64(generation)?, provider, digest],
        )?;
        Ok(())
    }

    pub(crate) fn tool_catalog_candidate(&self) -> rusqlite::Result<Option<Candidate>> {
        self.tx
            .query_row(
                "SELECT candidate FROM harness_runner_tool_catalog_install WHERE session_ref=?1",
                [self.session_ref],
                |row| decode(&row.get::<_, String>(0)?),
            )
            .optional()
    }

    pub(crate) fn has_tool_catalog_candidate(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_tool_catalog_install WHERE session_ref=?1)",
            [self.session_ref],
            |row| row.get(0),
        )
    }

    pub(crate) fn stage_tool_catalog_candidate(
        &self,
        candidate: &Candidate,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_tool_catalog_install(session_ref,candidate) VALUES (?1,?2)",
            params![self.session_ref, encode(candidate)?],
        )?;
        Ok(())
    }

    pub(crate) fn clear_tool_catalog_candidate(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_tool_catalog_install WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }
}
