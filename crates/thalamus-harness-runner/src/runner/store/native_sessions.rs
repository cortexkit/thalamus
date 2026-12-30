//! Plugin requests resolve a host session without reading every stored session.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Association {
    harness: String,
    native: String,
    project_root: String,
}

impl Association {
    pub(super) fn of(record: &Value) -> Option<Self> {
        if !record["ended_reason"].is_null() || !record["expired_at"].is_null() {
            return None;
        }
        Some(Self {
            harness: record["harness"].as_str()?.to_owned(),
            native: record["host"]["id"].as_str()?.to_owned(),
            project_root: record["project_root"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        })
    }
}

#[derive(Default)]
pub(super) struct Index {
    by_native: BTreeMap<(String, String), BTreeSet<String>>,
    by_session: BTreeMap<String, Association>,
}

impl Index {
    pub(super) fn load(db: &SqliteStore) -> Result<Self, Error> {
        Ok(db.with_read(|conn| {
            let mut index = Self::default();
            let mut query = conn.prepare("SELECT session_ref,record FROM harness_runner_session s WHERE json_valid(record) AND EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(s.record,'$.lineage'))")?;
            let rows = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row in rows {
                let (reference, raw) = row?;
                // Skip unreadable records so they do not prevent lookups of other sessions.
                if let Ok(record) = serde_json::from_str::<Value>(&raw) {
                    index.update(&reference, Association::of(&record));
                }
            }
            Ok(index)
        })?)
    }

    pub(super) fn update(&mut self, reference: &str, next: Option<Association>) {
        if let Some(old) = self.by_session.remove(reference) {
            let key = (old.harness, old.native);
            if let Some(references) = self.by_native.get_mut(&key) {
                references.remove(reference);
                if references.is_empty() {
                    self.by_native.remove(&key);
                }
            }
        }
        if let Some(next) = next {
            self.by_native
                .entry((next.harness.clone(), next.native.clone()))
                .or_default()
                .insert(reference.to_owned());
            self.by_session.insert(reference.to_owned(), next);
        }
    }

    pub(super) fn find(&self, harness: &str, native: &str) -> Option<String> {
        self.by_native
            .get(&(harness.to_owned(), native.to_owned()))?
            .first()
            .cloned()
    }

    /// The live sessions of `harness`, in the folder `project_root` when one is named,
    /// from the index alone.
    pub(super) fn in_folder(&self, harness: &str, project_root: Option<&str>) -> Vec<String> {
        self.by_session
            .iter()
            .filter(|(_, at)| {
                at.harness == harness && project_root.is_none_or(|root| at.project_root == root)
            })
            .map(|(reference, _)| reference.clone())
            .collect()
    }
}

impl Store {
    /// Personal admission must also refuse a retained or archived managed chat:
    /// the live index alone stops naming a chat when its host is detached.
    pub fn holds_native_session(&self, harness: &str, native: &str) -> Result<bool, Error> {
        if self.live_native_session(harness, native).is_some() {
            return Ok(true);
        }
        Ok(self.db.with_read(|db| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_session
                  WHERE json_extract(record,'$.harness')=?1 AND ?2 IN (
                    json_extract(record,'$.host.id'), json_extract(record,'$.host.native_id'),
                    json_extract(record,'$.launch.native_id'), json_extract(record,'$.content.session'),
                    json_extract(record,'$.session')
                  )) OR EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=?2)",
                rusqlite::params![harness, native],
                |row| row.get::<_, bool>(0),
            )
        })?)
    }

    pub(in crate::runner) fn returned(&self, reference: &str, rebuilt: bool) {
        if rebuilt {
            self.native_sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .update(reference, None);
        }
        self.forget_session_facts(reference);
    }

    pub(crate) fn live_native_session(&self, harness: &str, native: &str) -> Option<String> {
        self.native_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .find(harness, native)
    }

    /// The sessions of `harness` that have a live host session, in the folder
    /// `project_root` when one is named, without reading any stored record. A host plugin
    /// that starts in a folder asks for these, and the store holds every session it ever
    /// served.
    pub(crate) fn live_sessions_in_folder(
        &self,
        harness: &str,
        project_root: Option<&str>,
    ) -> Vec<String> {
        let visible = self
            .native_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .in_folder(harness, project_root);
        if self.cuts.gate.has_closed() {
            return visible
                .into_iter()
                .filter(|reference| !self.cuts.gate.closed(reference))
                .collect();
        }
        visible
    }
}

#[cfg(test)]
mod tests {
    use crate::runner::stand_in::{fixture, owner};
    use serde_json::json;

    #[tokio::test]
    async fn personal_native_check_includes_a_managed_chat_after_release_and_archival() {
        let f = fixture();
        let reference = owner().session_ref().unwrap();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"managed-native"}),
        )
        .await
        .unwrap();
        let mut record = f.runner.session(&reference).unwrap().unwrap();
        record.host = None;
        record.harness = "opencode2".into();
        record.launch.native_id = Some(thalamus_harness::contract::NativeSessionId(
            "managed-native".into(),
        ));
        record.ended_reason = Some("released".into());
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 1))
            .unwrap();
        assert_eq!(
            f.runner
                .store
                .live_native_session("opencode2", "managed-native"),
            None
        );
        assert!(f
            .runner
            .store
            .holds_native_session("opencode2", "managed-native")
            .unwrap());
        assert!(!f
            .runner
            .store
            .holds_native_session("opencode2", "different-native")
            .unwrap());
        f.runner
            .store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_session WHERE session_ref=?1",
                    [&reference],
                )?;
                tx.execute(
                    "INSERT INTO harness_runner_retired_native VALUES ('managed-native')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(f
            .runner
            .store
            .holds_native_session("opencode2", "managed-native")
            .unwrap());
    }

    #[tokio::test]
    async fn native_session_index_follows_committed_host_moves_and_retirement() {
        let mut f = fixture();
        let reference = owner().session_ref().unwrap();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"index"}),
        )
        .await
        .unwrap();
        let mut record = f.runner.session(&reference).unwrap().unwrap();
        let harness = record.harness.clone();
        let old = record.host.as_ref().unwrap().id.0.clone();
        assert_eq!(
            f.runner.store.live_native_session(&harness, &old),
            Some(reference.clone())
        );

        record.host.as_mut().unwrap().id.0 = "moved-native".into();
        // The endpoint names SessionHandle.id, not the harness's separate native_id.
        record.host.as_mut().unwrap().native_id.0 = "different-native-id".into();
        let rolled_back = f.runner.store.write(&reference, |tx| {
            tx.put_session(&record, 1)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(rolled_back.is_err());
        assert_eq!(
            f.runner.store.live_native_session(&harness, &old),
            Some(reference.clone())
        );
        assert_eq!(
            f.runner.store.live_native_session(&harness, "moved-native"),
            None
        );

        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 2))
            .unwrap();
        assert_eq!(f.runner.store.live_native_session(&harness, &old), None);
        assert_eq!(
            f.runner
                .store
                .live_native_session(&harness, "different-native-id"),
            None
        );
        assert_eq!(
            f.runner.store.live_native_session(&harness, "moved-native"),
            Some(reference.clone())
        );
        f.restart();
        assert_eq!(
            f.runner.store.live_native_session(&harness, "moved-native"),
            Some(reference.clone())
        );

        let host = record.host.take().unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 3))
            .unwrap();
        assert_eq!(
            f.runner.store.live_native_session(&harness, "moved-native"),
            None
        );
        record.host = Some(host);
        record.harness = "pi".into();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 4))
            .unwrap();
        assert_eq!(
            f.runner.store.live_native_session(&harness, "moved-native"),
            None
        );
        assert_eq!(
            f.runner.store.live_native_session("pi", "moved-native"),
            Some(reference.clone())
        );
        record.ended_reason = Some("expired".into());
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 5))
            .unwrap();
        assert_eq!(
            f.runner.store.live_native_session("pi", "moved-native"),
            None
        );
        record.ended_reason = None;
        record.expired_at = Some(5);
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 6))
            .unwrap();
        assert_eq!(
            f.runner.store.live_native_session("pi", "moved-native"),
            None
        );
        f.restart();
        assert_eq!(
            f.runner.store.live_native_session("pi", "moved-native"),
            None
        );
    }

    /// A move replaces a chat's records without this module's own writes. What the module kept
    /// in memory of the earlier copy must not answer for the arrived one.
    #[tokio::test]
    async fn a_chat_whose_records_were_replaced_is_read_anew() {
        let f = fixture();
        let reference = owner().session_ref().unwrap();
        let hello = json!({"prompt":"hello","send_id":"index"});
        f.call(&owner(), "session.send", hello).await.unwrap();
        let store = &f.runner.store;
        let record = f.runner.session(&reference).unwrap().unwrap();
        let (harness, old) = (record.harness, record.host.unwrap().id.0);
        let activity = || {
            store
                .sweep_facts(&reference, |_, facts| {
                    Ok(facts.map(|facts| facts.last_activity))
                })
                .unwrap()
        };
        assert!(activity().is_some_and(|at| at != 7));
        store
            .db
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE harness_runner_session
                     SET record=json_set(record,'$.host.id','arrived-native','$.last_activity',7)
                     WHERE session_ref=?1",
                    [&reference],
                )
            })
            .unwrap();
        // Without this the next read panics: in tests, the cache compares itself with the store.
        f.runner.forget_chat(&reference, true);
        assert_eq!(activity(), Some(7));
        assert_eq!(store.live_native_session(&harness, &old), None);
    }
}
