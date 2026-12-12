//! `session_class` (llm-runner 0.8.38) on a runner that doesn't declare the group: a
//! malformed label is refused by request decoding, naming `session_class`, before
//! anything is written; a well-formed one is accepted and ignored, stored nowhere.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// Every row of every table in the fixture's store, so a refused send can be shown to
/// have written nothing.
fn every_row(f: &Fixture) -> Vec<String> {
    f.store
        .with_read(|conn| {
            let tables: Vec<String> = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut rows = Vec::new();
            for table in tables {
                let mut query = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let width = query.column_count();
                let found = query
                    .query_map([], |row| {
                        (0..width)
                            .map(|at| row.get::<_, rusqlite::types::Value>(at).map(|v| format!("{v:?}")))
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let mut found: Vec<String> = found
                    .into_iter()
                    .map(|values| format!("{table}: {}", values.join(" | ")))
                    .collect();
                found.sort();
                rows.extend(found);
            }
            Ok(rows)
        })
        .unwrap()
}

/// The owner's binding on `harness`.
fn owner_on(harness: &str) -> Binding {
    let mut binding = owner();
    binding.identity.harness = harness.into();
    binding
}

#[tokio::test]
async fn a_malformed_session_class_is_refused_naming_it_and_writes_nothing_on_every_host() {
    for harness in [
        crate::runner::host::OPENCODE2,
        crate::runner::host::PI,
        crate::runner::host::CLAUDE_CODE,
    ] {
        assert!(
            !declares_group(
                harness,
                cortexkit_role_llm_runner::capabilities::SESSION_CLASS
            ),
            "{harness} declares session_class"
        );
        let f = fixture();
        // A session already there, so a send that wrote would have something to write to.
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "first", "send_id": "first"}),
        )
        .await
        .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.observe(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "first answer");
        f.observe(&owner().session_ref().unwrap()).await;
        for label in [
            json!(null),
            json!(7),
            json!(""),
            json!("Upper"),
            json!("has space"),
            json!("a".repeat(33)),
        ] {
            let before = every_row(&f);
            let refused = f
                .call(
                    &owner_on(harness),
                    "session.send",
                    json!({"prompt": "second", "send_id": "second", "session_class": label}),
                )
                .await
                .expect_err(&format!("{harness} accepted session_class {label}"));
            assert_eq!(
                refused.code,
                errors::INVALID_PARAMS,
                "{harness} {label}: {refused:?}"
            );
            assert_eq!(
                refused.detail,
                Some(json!({"field": "session_class"})),
                "{harness} {label}: {refused:?}"
            );
            let after = every_row(&f);
            let changed: Vec<&String> = after
                .iter()
                .filter(|row| !before.contains(row))
                .chain(before.iter().filter(|row| !after.contains(row)))
                .collect();
            assert!(
                changed.is_empty(),
                "{harness}: the refused send wrote {changed:#?}"
            );
        }
    }
}

/// A well-formed label is accepted and ignored: it isn't stored anywhere, and a retry
/// of the same send with another label is the same send, not a reused `send_id`.
#[tokio::test]
async fn a_well_formed_session_class_is_accepted_and_stored_nowhere() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "labelled", "session_class": "nightly-backup_1"}),
    )
    .await
    .unwrap();
    assert!(
        !every_row(&f)
            .iter()
            .any(|row| row.contains("nightly-backup_1")),
        "the label was stored"
    );
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "labelled", "session_class": "other"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("a retry with another label was refused: {refusal:?}"));
}
