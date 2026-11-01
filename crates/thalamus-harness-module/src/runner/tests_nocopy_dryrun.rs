//! A dry run of the change that stops the runner holding message bodies, on a copy of a
//! real store. It is run by hand on the computer that holds that store, and ignored
//! otherwise. For each named session it records every body the store still holds,
//! releases the ones the harness's own database holds the same way (as the first sweep
//! after the change does), then reads each of those messages back through the harness
//! and checks it serves what the store held.
//!
//! - `THALAMUS_DRYRUN_STORE`: a directory holding a copy of the module's `store.db`.
//! - `THALAMUS_DRYRUN_HEADS`: comma-separated `session_ref=opencode_db=native_session`,
//!   each database a read-only copy of that session's OpenCode database.
use super::*;

#[test]
#[ignore = "needs a copy of a real store and its harness databases; run by hand"]
fn dry_run_no_copy_on_a_store_copy() {
    let dir = std::path::PathBuf::from(std::env::var("THALAMUS_DRYRUN_STORE").unwrap());
    let heads = std::env::var("THALAMUS_DRYRUN_HEADS").unwrap();
    let descriptor = cortexkit_store_types::StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "default".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: cortexkit_store_types::StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let db = Arc::new(crate::removals::open(&descriptor).expect("open the store copy"));
    let store = store::Store::open(db).expect("open the runner store and apply its migrations");
    let mut problems = 0;
    for head in heads.split(',') {
        let fields: Vec<&str> = head.split('=').collect();
        let [session_ref, database, native] = fields[..] else {
            panic!("expected session_ref=opencode_db=native_session, got {head}");
        };
        let session: SessionRecord = store
            .snapshot(session_ref, |tx| tx.session())
            .unwrap()
            .expect("the session is in the store");
        // Every body the store holds on the session's current line, before release.
        let catalog = store
            .snapshot(session_ref, |tx| tx.entry_catalog(&session.lineage))
            .unwrap();
        let mut held = Vec::new();
        for ordinal in catalog.first_ordinal..catalog.entry_count {
            let entry = store
                .snapshot(session_ref, |tx| tx.entry_at(&session.lineage, ordinal))
                .unwrap()
                .expect("an entry at every ordinal of the line");
            if !entry.raw.is_empty() {
                held.push((ordinal, entry.mid, entry.raw));
            }
        }
        store
            .write(session_ref, |tx| {
                tx.put_content_locator(&store::harness_content::ContentLocator::Opencode {
                    database: database.into(),
                    session: native.into(),
                })
            })
            .unwrap();
        let codec = store::entry_codec::for_session(&session).unwrap();
        let (mut released, mut kept, mut after) = (0, 0, None);
        loop {
            let batch = store
                .write(session_ref, |tx| tx.release_held(codec, after.take(), 256))
                .unwrap();
            released += batch.released;
            kept += batch.kept;
            match batch.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        // Read every message the store held back, as a read now does.
        let (mut same_bytes, mut same_value, mut differ, mut refused) = (0, 0, 0, 0);
        for (ordinal, mid, raw) in &held {
            let read = store.snapshot(session_ref, |tx| {
                tx.hydrate_one(tx.entry_at(&session.lineage, *ordinal)?)
            });
            match read {
                Ok(Some(entry)) if entry.raw == *raw => same_bytes += 1,
                Ok(Some(entry))
                    if serde_json::from_str::<Value>(&entry.raw).ok()
                        == serde_json::from_str::<Value>(raw).ok() =>
                {
                    same_value += 1;
                    if same_value <= 3 {
                        println!("DRYRUN {session_ref} {mid}: same value, other bytes");
                    }
                }
                Ok(Some(_)) => {
                    differ += 1;
                    println!("DRYRUN {session_ref} {mid}: served a different message");
                }
                Ok(None) => {
                    refused += 1;
                    println!("DRYRUN {session_ref} {mid}: no entry");
                }
                Err(error) => {
                    refused += 1;
                    println!("DRYRUN {session_ref} {mid}: refused: {error:?}");
                }
            }
        }
        println!(
            "DRYRUN {session_ref}: line {} held {} on it; released {released} kept {kept} across all lines; read back: same bytes {same_bytes}, same value other bytes {same_value}, different {differ}, refused {refused}",
            session.lineage,
            held.len()
        );
        problems += differ + refused;
    }
    assert_eq!(
        problems, 0,
        "some messages did not read back as the store held them"
    );
}
