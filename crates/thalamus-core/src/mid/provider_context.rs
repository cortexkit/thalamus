//! Durable provider conversation identity for each immutable step-ledger lineage.

use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Descent {
    pub lineage_id: String,
    pub through_ordinal: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderContext {
    pub session: String,
    pub descends_from: Option<Descent>,
}

impl ProviderContext {
    /// An unrelated source history must not reuse the provider's old compaction.
    /// Derive its session from the new ledger lineage, not the conversation key:
    /// identity-only edits can replace source history without changing that key.
    pub fn fresh(lineage_id: &str) -> Self {
        Self {
            session: lineage_id.to_string(),
            descends_from: None,
        }
    }
}

/// The provider-context chain, named so `--migration-chains` reports it.
pub(crate) const NAMESPACE: &str = "cc_step_provider_context";
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE cc_step_provider_context (
                    lineage_id TEXT PRIMARY KEY,
                    context_json TEXT NOT NULL
                );",
}];

pub struct ProviderContexts {
    store: Arc<SqliteStore>,
}

impl ProviderContexts {
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        let migration = store.migrate(NAMESPACE, MIGRATIONS)?;
        if migration.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(
                "provider context schema is ahead of this binary",
            )));
        }
        Ok(Self { store })
    }

    /// First assignment wins. Persist the provider session and the boundary of
    /// unchanged source messages inherited from its parent while both histories
    /// are available; retries and restarts must not recompute that relationship.
    pub fn get_or_insert(
        &self,
        lineage_id: &str,
        proposed: ProviderContext,
    ) -> Result<ProviderContext, StoreError> {
        self.store
            .with_conn(|conn| Self::get_or_insert_on(conn, lineage_id, &proposed))
    }

    /// Use the caller's transaction so a child cannot inherit served bytes without
    /// also inheriting the provider session that assigned their tags.
    pub(crate) fn get_or_insert_on(
        conn: &rusqlite::Connection,
        lineage_id: &str,
        proposed: &ProviderContext,
    ) -> rusqlite::Result<ProviderContext> {
        let encoded = serde_json::to_string(proposed)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        conn.execute(
            "INSERT OR IGNORE INTO cc_step_provider_context (lineage_id, context_json)
             VALUES (?1, ?2)",
            params![lineage_id, encoded],
        )?;
        let stored: String = conn.query_row(
            "SELECT context_json FROM cc_step_provider_context WHERE lineage_id = ?1",
            [lineage_id],
            |row| row.get(0),
        )?;
        serde_json::from_str(&stored).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    }

    pub fn load(&self, lineage_id: &str) -> Result<Option<ProviderContext>, StoreError> {
        self.store.with_conn(|conn| Self::load_on(conn, lineage_id))
    }

    pub(crate) fn load_on(
        conn: &rusqlite::Connection,
        lineage_id: &str,
    ) -> rusqlite::Result<Option<ProviderContext>> {
        let stored: Option<String> = conn
            .query_row(
                "SELECT context_json FROM cc_step_provider_context WHERE lineage_id = ?1",
                [lineage_id],
                |row| row.get(0),
            )
            .optional()?;
        stored
            .map(|stored| {
                serde_json::from_str(&stored).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reopening_keeps_provider_session_and_retained_prefix() {
        let dir = crate::test_scratch_dir("provider-context");
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = cortexkit_store::StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let parent = ProviderContext::fresh("old-lineage");
        let retained = ProviderContext {
            session: parent.session.clone(),
            descends_from: Some(Descent {
                lineage_id: "old-lineage".into(),
                through_ordinal: 0,
            }),
        };
        {
            let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
            let contexts = ProviderContexts::from_shared(store).unwrap();
            assert_eq!(
                contexts
                    .get_or_insert("retained", retained.clone())
                    .unwrap(),
                retained
            );
            assert_eq!(
                contexts
                    .get_or_insert("fresh", ProviderContext::fresh("fresh"))
                    .unwrap()
                    .session,
                "fresh"
            );
        }
        {
            let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
            let contexts = ProviderContexts::from_shared(store).unwrap();
            assert_eq!(
                contexts
                    .get_or_insert("retained", ProviderContext::fresh("retained"))
                    .unwrap(),
                retained
            );
            assert_eq!(
                contexts.load("fresh").unwrap(),
                Some(ProviderContext::fresh("fresh"))
            );
            assert_ne!(
                contexts.load("fresh").unwrap().unwrap().session,
                parent.session
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
