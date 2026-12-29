//! Take over billing rows left beside the payer store by a restore or undo.

use super::{
    keep_declaration, set_restored_at, write_rows, Connection, HighWater, Row, SqliteStore,
    WriteRow,
};
use rusqlite::{params, OpenFlags};
use std::{collections::HashSet, fs, path::Path};
use thalamus_high_water::restore_install::{
    pending_payer_carries, sync_dir, PayerCarry, PAYER_CARRIED, PAYER_FILE,
};

pub(super) fn take_over(
    payer: &Path,
    store: &SqliteStore,
    high_water: &HighWater,
    paid_credits: bool,
) {
    let carried = payer.join(PAYER_CARRIED);
    let warn = |path: &Path, error: &dyn std::fmt::Display| {
        tracing::warn!(target: "payer", path = %path.display(), %error,
            "could not take over carried billing rows; inspect payer.db and from.json in this folder");
    };
    let pending = match pending_payer_carries(&carried) {
        Ok(pending) => pending,
        Err(error) => return warn(&carried, &error),
    };
    for (number, path) in pending {
        let result = (|| -> Result<(), crate::Error> {
            let (source, mut after_seq) = Source::open(&path, paid_credits)?;
            if source.all_sessions {
                source.take_declarations(store)?;
            }
            while let Some(last) =
                source.take_batch(store, high_water, after_seq, super::super::BATCH)?
            {
                after_seq = last;
            }
            drop(source);
            // An interruption during deletion must not leave a half-deleted snapshot
            // that the next start mistakes for one it still needs to read.
            let retired = carried.join(format!(".imported-{number}"));
            remove_retired(&retired)?;
            fs::rename(&path, &retired)?;
            sync_dir(&carried)?;
            remove_retired(&retired)?;
            Ok(())
        })();
        if let Err(error) = result {
            warn(&path, &error);
        }
    }
    // Retry removal if power went out after a snapshot was retired.
    if let Ok(entries) = fs::read_dir(&carried) {
        for entry in entries.flatten() {
            if entry.file_name().to_str().is_some_and(|name| {
                name.strip_prefix(".imported-")
                    .is_some_and(|n| n.parse::<u64>().is_ok())
            }) {
                if let Err(error) = remove_retired(&entry.path()) {
                    warn(&entry.path(), &error);
                }
            }
        }
        if fs::remove_dir(&carried).is_ok() {
            let _ = sync_dir(payer);
        }
    }
}

fn remove_retired(path: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(super) struct Declaration {
    pub owner: Option<String>,
    pub at_ms: i64,
}

struct CarriedRow {
    seq: i64,
    recorded_at_ms: i64,
    row: Row,
    declaration: Option<Declaration>,
    provider_paid_credits: Option<bool>,
}

struct Source {
    db: Connection,
    select: String,
    paid_credits: bool,
    all_sessions: bool,
}

impl Source {
    fn open(path: &Path, paid_credits: bool) -> Result<(Self, i64), crate::Error> {
        if !path.symlink_metadata()?.is_dir() {
            return Err("expected a numbered payer snapshot directory".into());
        }
        let marker = path.join("from.json");
        let db = path.join(PAYER_FILE);
        if !marker.symlink_metadata()?.is_file() || !db.symlink_metadata()?.is_file() {
            return Err(
                "expected regular files for the carried payer database and its descriptor".into(),
            );
        }
        let PayerCarry {
            after_seq,
            all_sessions,
        } = serde_json::from_slice(&fs::read(marker)?)?;
        let db = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let columns = db
            .prepare("PRAGMA table_info(payer_record)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<HashSet<_>>>()?;
        let column = |name: &'static str| if columns.contains(name) { name } else { "NULL" };
        let select =
            format!(
            "SELECT r.seq, r.recorded_at_ms, r.attempt_id, r.harness, r.session, r.request_kind,
                r.step_ref, r.provider, r.model, r.charge_basis, r.auth_selection, r.account_ref,
                r.outcome, r.provider_request_id, r.provider_response_id, r.usage_json,
                 {}, {}, {}, {}, {}, s.owner_principal, s.declared_at_ms, {}, {}
             FROM payer_record r LEFT JOIN payer_session s USING(harness, session)
             WHERE r.seq > ?1 ORDER BY r.seq LIMIT ?2",
            column("admission_id"), column("run_id"), column("turn_id"),
            if paid_credits { column("paid_credits") } else { "NULL" },
            if paid_credits { column("provider_paid_credits") } else { "NULL" },
            if paid_credits { column("sign_in_provider") } else { "NULL" },
            if paid_credits { column("sign_in_method") } else { "NULL" },
        );
        Ok((
            Self {
                db,
                select,
                paid_credits,
                all_sessions,
            },
            after_seq,
        ))
    }

    fn take_declarations(&self, store: &SqliteStore) -> Result<(), crate::Error> {
        let mut query = self.db.prepare(
            "SELECT harness, session, owner_principal, declared_at_ms FROM payer_session",
        )?;
        let mut rows = query.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;
        loop {
            let batch = rows
                .by_ref()
                .take(super::super::BATCH)
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if batch.is_empty() {
                return Ok(());
            }
            store.with_conn_fenced(|tx| {
                let mut written = 0;
                for (harness, session, owner, at) in &batch {
                    written += keep_declaration(tx, harness, session, owner.as_deref(), *at)?;
                }
                if written > 0 {
                    set_restored_at(tx, crate::now().0 as i64)?;
                }
                Ok(())
            })?;
        }
    }

    fn take_batch(
        &self,
        store: &SqliteStore,
        high_water: &HighWater,
        after_seq: i64,
        limit: usize,
    ) -> Result<Option<i64>, crate::Error> {
        let batch = self
            .db
            .prepare_cached(&self.select)?
            .query_map(params![after_seq, limit as i64], CarriedRow::read)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let Some(last) = batch.last().map(|row| row.seq) else {
            return Ok(None);
        };
        // Keep the original timestamps. The normal pruning grace starts anew only
        // for a batch that actually inserts rows, without changing the incarnation.
        write_rows(
            store,
            high_water,
            batch.iter().map(|row| WriteRow {
                row: &row.row,
                recorded_at_ms: row.recorded_at_ms,
                declaration: row.declaration.as_ref(),
                provider_paid_credits: row.provider_paid_credits,
            }),
            self.paid_credits,
            Some(crate::now().0 as i64),
        )?;
        Ok(Some(last))
    }
}

impl CarriedRow {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: row.get(0)?,
            recorded_at_ms: row.get(1)?,
            row: Row {
                attempt_id: row.get(2)?,
                harness: row.get(3)?,
                session: row.get(4)?,
                request_kind: row.get(5)?,
                step_ref: row.get(6)?,
                provider: row.get(7)?,
                model: row.get(8)?,
                charge_basis: row.get(9)?,
                auth_selection: row.get(10)?,
                sign_in: cortexkit_role_routing::sign_in::AttemptSignIn::known(
                    row.get(23)?,
                    row.get(24)?,
                ),
                account_ref: row.get(11)?,
                outcome: row.get(12)?,
                provider_request_id: row.get(13)?,
                provider_response_id: row.get(14)?,
                usage_json: row.get(15)?,
                admission_id: row.get(16)?,
                run_id: row.get(17)?,
                turn_id: row.get(18)?,
                paid_credits: row.get::<_, Option<bool>>(19)?.unwrap_or(false),
            },
            provider_paid_credits: row.get(20)?,
            declaration: match row.get(22)? {
                Some(at_ms) => Some(Declaration {
                    owner: row.get(21)?,
                    at_ms,
                }),
                None => None,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payer_carry_preserves_each_available_sign_in_fact() {
        for (provider, method) in [(true, true), (true, false), (false, true), (false, false)] {
            let root = tempfile::tempdir().unwrap();
            let path = super::super::path(root.path());
            let (store, clock) = super::super::open_configured(&path, true).unwrap();
            let snapshot = root.path().join("snapshot");
            fs::create_dir(&snapshot).unwrap();
            fs::write(snapshot.join("from.json"), br#"{"after_seq":0}"#).unwrap();
            let db = Connection::open(snapshot.join(PAYER_FILE)).unwrap();
            db.execute_batch(super::super::MIGRATIONS[0].statements)
                .unwrap();
            db.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection) VALUES ('trial','pi','source','main',10,'openai','model','old-name')", []).unwrap();
            if provider {
                db.execute_batch("ALTER TABLE payer_record ADD COLUMN sign_in_provider TEXT; UPDATE payer_record SET sign_in_provider='openai'").unwrap();
            }
            if method {
                db.execute_batch("ALTER TABLE payer_record ADD COLUMN sign_in_method TEXT; UPDATE payer_record SET sign_in_method='chatgpt'").unwrap();
            }
            drop(db);
            let (source, cutoff) = Source::open(&snapshot, true).unwrap();
            assert_eq!(
                source.take_batch(&store, &clock, cutoff, 1).unwrap(),
                Some(1)
            );
            let pair: (Option<String>, Option<String>) = store.with_read(|db| db.query_row(
                "SELECT sign_in_provider, sign_in_method FROM payer_record WHERE attempt_id='trial'", [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )).unwrap();
            assert_eq!(pair.0.as_deref(), provider.then_some("openai"));
            assert_eq!(pair.1.as_deref(), method.then_some("chatgpt"));
        }
    }

    #[test]
    fn payer_carry_restarts_after_a_committed_batch_and_reads_an_older_schema() {
        let root = tempfile::tempdir().unwrap();
        let path = super::super::path(root.path());
        let (store, clock) = super::super::open(&path).unwrap();
        let snapshot = root.path().join("payer/carried/1");
        fs::create_dir_all(&snapshot).unwrap();
        fs::write(snapshot.join("from.json"), br#"{"after_seq":1}"#).unwrap();
        let db = Connection::open(snapshot.join(PAYER_FILE)).unwrap();
        db.execute_batch(super::super::MIGRATIONS[0].statements)
            .unwrap();
        db.execute(
            "INSERT INTO payer_session VALUES ('pi', 'source', 'owner', 8)",
            [],
        )
        .unwrap();
        for id in 1..=5 {
            db.execute(
                "INSERT INTO payer_record(attempt_id, harness, session, request_kind,
                recorded_at_ms, provider, model, auth_selection)
                VALUES (?1, 'pi', 'source', 'main', ?2, 'p', 'm', 'login')",
                params![format!("attempt-{id}"), id * 10],
            )
            .unwrap();
        }
        drop(db);

        let (source, cutoff) = Source::open(&snapshot, false).unwrap();
        assert_eq!(
            source.take_batch(&store, &clock, cutoff, 2).unwrap(),
            Some(3)
        );
        let rows = |store: &SqliteStore| {
            store
                .with_read(|db| {
                    db.prepare(
                        "SELECT attempt_id, recorded_at_ms, admission_id, run_id, turn_id
                FROM payer_record ORDER BY seq",
                    )?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
        };
        let expected = (2..=5)
            .map(|id| (format!("attempt-{id}"), id * 10, None, None, None))
            .collect::<Vec<_>>();
        assert_eq!(rows(&store), expected[..2]);
        drop(source);
        drop(clock);
        drop(store);
        assert!(
            snapshot.exists(),
            "a committed batch is not the whole snapshot"
        );

        let unreadable = snapshot.with_file_name("2");
        fs::create_dir(&unreadable).unwrap();
        fs::write(unreadable.join("from.json"), br#"{"after_seq":0}"#).unwrap();
        fs::write(unreadable.join(PAYER_FILE), b"not SQLite").unwrap();
        let (store, _) = super::super::open(&path).unwrap();
        assert_eq!(
            rows(&store),
            expected,
            "startup resumes without duplicating a committed row"
        );
        assert!(!snapshot.exists());
        assert_eq!(
            fs::read(unreadable.join(PAYER_FILE)).unwrap(),
            b"not SQLite"
        );
    }
}
