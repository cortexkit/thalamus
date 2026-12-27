//! End a computer move that still needed the old coordinator after a backup restore.

use super::{cuts, export, fences, parts, receive};
use crate::runner::{closed::files, harness_move};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection};
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Component, Path},
};

pub(crate) fn end(
    db: &SqliteStore,
    data: &Path,
    now: u64,
    kept: &BTreeSet<String>,
) -> Result<(), crate::Error> {
    end_each(db, data, now, kept, || Ok(()))
}

fn end_each(
    db: &SqliteStore,
    data: &Path,
    now: u64,
    kept: &BTreeSet<String>,
    after_cut: impl Fn() -> Result<(), crate::Error>,
) -> Result<(), crate::Error> {
    let staging = receive::staging_root(data);
    let sealed = files::arriving_root(data);
    let cuts = db.with_read(|conn| {
        conn.prepare("SELECT cut_id FROM runner_move_cut WHERE step IN ('none','prepared','exported','imported') ORDER BY cut_id")?
            .query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    for cut in cuts {
        let keys = db.with_read(|conn| {
            if harness_move::owns_cut(conn, &cut)? {
                return Ok(None);
            }
            sessions(conn, &cut).map(Some)
        })?;
        let Some(keys) = keys else { continue };
        let finish = keys.is_disjoint(kept);
        let detached: Vec<_> = keys.difference(kept).collect();
        if !finish && detached.is_empty() {
            continue;
        }
        // Remove the files before the rows that identify them. If startup stops in between,
        // the next start has everything it needs to try the same cleanup again.
        let mut detached_parts = Vec::new();
        if finish {
            remove_directory(&staging, &cut)?;
            remove_directory(&sealed, &cut)?;
        } else {
            let stage = child(&staging, &cut)?;
            let parts_root = child(&sealed, &cut)?;
            for key in &detached {
                remove_file(&stage, key)?;
                for part in db.with_read(|conn| parts::arriving_for(conn, &cut, key))? {
                    remove_directory(&parts_root, &part)?;
                    remove_file(&parts_root, &format!("{part}.stream"))?;
                    detached_parts.push(part);
                }
            }
        }
        db.with_conn_fenced(|tx| {
            fences::remove(tx, &cut)?;
            if finish {
                receive::unstage(tx, &cut)?;
                parts::discard_sent(tx, &cut, now)?;
                // The cut owns its remaining replies (including arrival marks) and freezes.
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
            } else {
                for key in detached {
                    receive::unstage_only(tx, &cut, Some(key))?;
                    cuts::forget_restored_export(tx, &cut, key)?;
                    export::forget_restored(tx, &cut, key)?;
                    tx.execute(
                        "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                        params![cut, format!("{}{key}", cuts::ARRIVING)],
                    )?;
                    tx.execute(
                        "DELETE FROM runner_move_freeze WHERE cut_id=?1 AND session_ref=?2",
                        params![cut, key],
                    )?;
                }
                for part in detached_parts {
                    parts::forget_arrived(tx, Some(&part), Some(&cut))?;
                }
                fences::install(tx, &cut)?;
            }
            Ok(())
        })?;
        after_cut()?;
    }
    // A stopped import can leave private files before it has any record in the store.
    for root in [&staging, &sealed] {
        if !crate::private_fs::directory_chain(root)? {
            continue;
        }
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let known = db.with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runner_move_cut WHERE cut_id=?1)",
                    [name],
                    |row| row.get::<_, bool>(0),
                )
            })?;
            if !known {
                remove_directory(root, name)?;
            }
        }
    }
    Ok(())
}

fn sessions(conn: &Connection, cut: &str) -> rusqlite::Result<BTreeSet<String>> {
    conn.prepare(
        "SELECT session_ref FROM runner_move_freeze WHERE cut_id=?1
         UNION SELECT session_ref FROM runner_move_receive WHERE cut_id=?1
         UNION SELECT substr(op,length(?2)+1) FROM runner_move_reply
                WHERE cut_id=?1 AND substr(op,1,length(?2))=?2",
    )?
    .query_map(params![cut, cuts::ARRIVING], |row| row.get(0))?
    .collect()
}

fn child(root: &Path, name: &str) -> io::Result<std::path::PathBuf> {
    let mut components = Path::new(name).components();
    if matches!(components.next(), Some(Component::Normal(part)) if part == name)
        && components.next().is_none()
    {
        Ok(root.join(name))
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid move staging name",
        ))
    }
}

fn remove_directory(root: &Path, name: &str) -> io::Result<()> {
    let path = child(root, name)?;
    if crate::private_fs::directory_chain(&path)? {
        fs::remove_dir_all(path)?;
        thalamus_high_water::restore_install::sync_dir(root)?;
    }
    Ok(())
}

fn remove_file(root: &Path, name: &str) -> io::Result<()> {
    let path = child(root, name)?;
    if crate::private_fs::directory_chain(root)? {
        match fs::remove_file(path) {
            Ok(()) => thalamus_high_water::restore_install::sync_dir(root)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{route_session_ref, stand_in::fixture};
    use cortexkit_role_agent_data::request::Request;
    use serde_json::json;

    const FIRST: &str = "00000000000000000000000000000011";
    const SECOND: &str = "00000000000000000000000000000012";

    fn begin(db: &SqliteStore, cut: &str, step: &str, keys: &[String]) {
        let refs = json!(keys
            .iter()
            .map(|key| json!({"ref_kind":"opencode2-session","ref":key}))
            .collect::<Vec<_>>());
        let request =
            Request::decode("agent_data.prepare", &json!({"cutId":cut, "refs":refs})).unwrap();
        db.with_conn_fenced(|tx| {
            cuts::begin(
                tx,
                cut,
                request.refs().unwrap(),
                keys.iter().map(|key| (key.as_str(), "", "")),
            )?;
            tx.execute(
                "UPDATE runner_move_cut SET step=?2 WHERE cut_id=?1",
                params![cut, step],
            )?;
            Ok(())
        })
        .unwrap();
    }

    #[tokio::test]
    async fn backup_restore_ends_the_remaining_moves_on_the_next_start() {
        let f = fixture();
        for (cut, key) in [(FIRST, "first"), (SECOND, "second")] {
            begin(
                &f.store,
                cut,
                "none",
                &[route_session_ref("opencode2", key)],
            );
        }
        let stopped = end_each(&f.store, f._dir.path(), 100, &BTreeSet::new(), || {
            Err("stopped after one cut".into())
        });
        assert_eq!(stopped.unwrap_err().to_string(), "stopped after one cut");
        assert_eq!(
            cuts::active_freezes(&f.store)
                .unwrap()
                .values()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [SECOND]
        );
        end(&f.store, f._dir.path(), 100, &BTreeSet::new()).unwrap();
        assert!(cuts::active_freezes(&f.store).unwrap().is_empty());
        let count = f
            .store
            .with_read(|conn| {
                conn.query_row("SELECT count(*) FROM runner_move_cut", [], |row| {
                    row.get::<_, i64>(0)
                })
            })
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn backup_restore_preserves_released_and_kept_chats_and_late_abort_ignores_the_rest() {
        let mut f = fixture();
        let left = route_session_ref("opencode2", "left");
        let kept = route_session_ref("opencode2", "kept");
        let thawed = route_session_ref("opencode2", "thawed");
        begin(&f.store, FIRST, "released", std::slice::from_ref(&left));
        begin(
            &f.store,
            SECOND,
            "prepared",
            &[kept.clone(), thawed.clone()],
        );
        f.store.with_conn_fenced(|tx| {
            let release = json!({"cutId":FIRST,"refs":[{"ref_kind":"opencode2-session","ref":left}], "holder":"other-computer"});
            tx.execute("INSERT INTO runner_move_reply VALUES (?1,'agent_data.release',?2,'{}')",
                params![FIRST, release.to_string()])?;
            tx.execute("INSERT INTO runner_move_reply VALUES (?1,?2,'null','null')",
                params![SECOND, format!("internal.runner_state:{thawed}")])?;
            Ok(())
        }).unwrap();

        end(
            &f.store,
            f._dir.path(),
            100,
            &BTreeSet::from([kept.clone()]),
        )
        .unwrap();
        f.restart();
        assert_eq!(
            f.runner.check_move_write(&left).unwrap_err().code,
            "session_held_elsewhere"
        );
        assert!(f.runner.check_move_write(&kept).is_err());
        assert!(f.runner.check_move_write(&thawed).is_ok());
        let abort = Request::decode("agent_data.abort", &json!({"cutId":SECOND,"refs":[
            {"ref_kind":"opencode2-session","ref":kept}, {"ref_kind":"opencode2-session","ref":thawed}
        ]})).unwrap();
        assert_eq!(f.runner.agent_data(abort).await.unwrap(), json!({}));
        assert!(f.runner.check_move_write(&kept).is_ok());
        assert!(f.runner.check_move_write(&thawed).is_ok());
        assert!(f.runner.check_move_write(&left).is_err());
    }
}
