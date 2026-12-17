use super::{blocking, clean, internal, prepared, Gate};
use crate::{private_fs, runner::Refusal, runner::Runner, sqlite_integer::sql_i64};
use rusqlite::{params, Connection};
use std::{io, path::Path};

#[cfg(test)]
#[path = "install_cleanup_tests.rs"]
mod tests;

pub(super) fn enqueue(
    conn: &Connection,
    digest: &str,
    harness: &str,
    session: &str,
    now: u64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_import_pending_cleanup (digest, harness, session, retry_at_ms)
         VALUES (?1,?2,?3,?4)",
        params![digest, harness, session, sql_i64(now)?],
    )?;
    Ok(())
}

/// With the source's gate held, check that the pending digest still belongs to a
/// committed direct install before using it as a staging directory name.
pub(super) async fn clean_committed(
    runner: &Runner,
    root: &Path,
    gate: Gate,
    digest: &str,
    harness: &str,
    session: &str,
) -> Result<bool, Refusal> {
    let recognized = digest.len() == 64
        && digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        && runner
            .store
            .read("", |tx| {
                tx.tx.query_row(
                    "SELECT EXISTS (
                        SELECT 1 FROM thalamus_import_pending_cleanup p
                        JOIN thalamus_import_claim c USING (harness, session)
                        WHERE p.digest=?1 AND p.harness=?2 AND p.session=?3
                        AND c.request_digest=p.digest AND c.phase='installed'
                        AND NOT EXISTS (SELECT 1 FROM thalamus_import_preparation
                                        WHERE install_key=c.request_key)
                    )",
                    params![digest, harness, session],
                    |row| row.get::<_, bool>(0),
                )
            })
            .map_err(internal)?;

    let (_gate, removed) = if recognized {
        let path = root.join("imports").join("staging").join(digest);
        blocking(gate, move || -> io::Result<()> {
            // Staging is private; never follow a redirected directory out of it.
            if private_fs::directory_chain(&path)? {
                clean(&path)?;
            }
            Ok(())
        })
        .await?
    } else {
        // Forget stale or invalid records without looking at the filesystem.
        (gate, Ok(()))
    };

    match removed {
        Ok(()) => runner
            .store
            .write("", |tx| {
                tx.tx.execute(
                    "DELETE FROM thalamus_import_pending_cleanup
                     WHERE digest=?1 AND harness=?2 AND session=?3",
                    params![digest, harness, session],
                )
            })
            .map(|count| recognized && count == 1)
            .map_err(internal),
        Err(error) => {
            tracing::warn!(%error, %digest,
                "the installed import's staging was not removed; a later cleanup pass retries");
            let retry_at = runner
                .now()
                .saturating_add(prepared::CLEANUP_EVERY.as_millis() as u64);
            runner
                .store
                .write("", |tx| {
                    tx.tx.execute(
                        "UPDATE thalamus_import_pending_cleanup SET retry_at_ms=?4
                         WHERE digest=?1 AND harness=?2 AND session=?3",
                        params![digest, harness, session, sql_i64(retry_at)?],
                    )
                })
                .map_err(internal)?;
            Ok(false)
        }
    }
}

pub(super) async fn sweep(runner: &Runner, root: &Path, now: u64) -> usize {
    let due = runner.store.read("", |tx| {
        let mut query = tx.tx.prepare(
            "SELECT digest, harness, session FROM thalamus_import_pending_cleanup
             WHERE retry_at_ms <= ?1 ORDER BY retry_at_ms, digest LIMIT ?2",
        )?;
        let rows = query.query_map(params![sql_i64(now)?, prepared::CLEANUP_BATCH], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    });
    let due = match due {
        Ok(due) => due,
        Err(error) => {
            tracing::warn!(%error, "the installed imports with staging to clean were not listed");
            return 0;
        }
    };
    let mut cleaned = 0;
    for (digest, harness, session) in due {
        let Ok(gate) = Gate::take(runner, &harness, &session) else {
            continue;
        };
        if matches!(
            clean_committed(runner, root, gate, &digest, &harness, &session).await,
            Ok(true)
        ) {
            cleaned += 1;
        }
    }
    cleaned
}
