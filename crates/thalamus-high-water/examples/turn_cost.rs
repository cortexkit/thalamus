//! Compare an existing turn transaction with the same transaction counting allocations.
//! Count each rename at the writer boundary, including two writes in one transaction.

use std::{sync::Arc, time::Instant};

use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use thalamus_high_water::{check, Config, Family, Unbounded};

fn main() {
    const TURNS: u64 = 8_192;
    let all_families = [
        Family {
            name: "runner_tags",
            block: 1_024,
            unbounded: Unbounded::Jump(1_000_000),
        },
        Family {
            name: "compaction_notice",
            block: 4_096,
            unbounded: Unbounded::WallClock,
        },
        Family {
            name: "runner_event_log",
            block: 4_096,
            unbounded: Unbounded::WallClock,
        },
    ];
    for (module, counted, expected_writes, crossing_writes) in [
        ("baseline", false, 0, 0),
        ("gateway", true, 8, 2),
        ("harness", true, 9, 3),
    ] {
        let families = &all_families[..if module == "harness" { 3 } else { 2 }];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let store = Arc::new(
            cortexkit_store::open_sqlite(&StorageDescriptor {
                module_id: "cost".into(),
                storage_namespace: "cost".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.to_string_lossy().into_owned(),
                },
            })
            .unwrap(),
        );
        let handle = check(&store, &Config::new("cost", &path, families))
            .unwrap()
            .finish(store.clone(), |_, _| Ok(()))
            .unwrap();
        store
            .with_conn_fenced(|tx| tx.execute_batch("CREATE TABLE turns(id INTEGER PRIMARY KEY)"))
            .unwrap();
        let startup_writes = handle.sidecar_replacements();
        let mut previous = startup_writes;
        let mut write_turns = 0;
        let mut elapsed = std::time::Duration::ZERO;
        for n in 0..TURNS {
            let started = Instant::now();
            store
                .with_conn_fenced(|tx| {
                    let id = i64::try_from(n)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                    tx.execute("INSERT INTO turns VALUES (?1)", [id])?;
                    if counted {
                        for family in families {
                            handle.admit(tx, family.name, 1).map_err(|e| {
                                rusqlite::Error::ToSqlConversionFailure(Box::new(e))
                            })?;
                        }
                    }
                    Ok(())
                })
                .unwrap();
            elapsed += started.elapsed();
            let current = handle.sidecar_replacements();
            write_turns += u64::from(current > previous);
            if counted && n == 4_096 {
                assert_eq!(current - previous, crossing_writes);
            }
            previous = current;
        }
        let reservation_writes = previous - startup_writes;
        assert_eq!(reservation_writes, expected_writes);
        handle.close().unwrap();
        let close_writes = handle.sidecar_replacements() - previous;
        println!(
            "module={module} counted={counted} turns={TURNS} reservation_writes={reservation_writes} turns_with_writes={write_turns} startup_writes={startup_writes} close_writes={close_writes} total_replacements={} mean_us={:.3}",
            handle.sidecar_replacements(), elapsed.as_secs_f64() * 1e6 / TURNS as f64
        );
    }
}
