use super::rig::{mid, Rig, Shape};
use cortexkit_role_compaction::{part::Seal, read::Entry};
use serde_json::{json, Value};

fn pi_reply(n: usize, api: &str) -> Value {
    let mut row = Shape::Pi.step(n, 1000 + n as u64).remove(0);
    row["message"]["api"] = json!(api);
    row["message"]["stopReason"] = json!("stop");
    row["message"]["content"] = json!([
        {"type":"thinking", "thinking":"summary", "thinkingSignature":"opaque"},
        {"type":"text", "text":"answer"}
    ]);
    row
}

fn boundary(rig: &Rig) -> Option<u64> {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.pi_seal_boundary())
        .unwrap()
}

async fn history(rig: &Rig) -> Vec<Entry> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap()
        .0
}

#[tokio::test]
async fn old_pi_keeps_earlier_seal_digests_and_indexes_a_new_boundary_once() {
    let mut rig = Rig::new(Shape::Pi, vec![pi_reply(0, "openai-responses")]).await;
    rig.index_with(&[(0, "runner")]);
    // The pre-upgrade record carried the existing index, but no seal boundary.
    rig.runner.store.write(&rig.key, |tx| {
        tx.tx.execute("UPDATE harness_runner_session SET record=json_remove(record,'$.pi_seal_boundary') WHERE session_ref=?1", [&rig.key])?;
        Ok(())
    }).unwrap();
    assert_eq!(boundary(&rig), None);
    let old = history(&rig).await.remove(0);
    assert_eq!(old.parts[0].seal, Seal::Signed);

    rig.push(pi_reply(1, "openai-responses"));
    rig.index();
    let (indexed, record) = rig
        .runner
        .store
        .read(&rig.key, |tx| {
            let record = tx.session::<Value>()?.unwrap();
            let indexed = tx
                .entry_ordinal(record["lineage"].as_str().unwrap(), &mid(1))?
                .unwrap();
            Ok((indexed, record))
        })
        .unwrap();
    assert_eq!(boundary(&rig), Some(indexed));
    assert_eq!(record["pi_seal_boundary"], indexed);
    // SessionRecord has no pi_seal_boundary member, so the existing decoder must
    // ignore it just as an older build would.
    let old_reader = serde_json::from_value::<crate::runner::SessionRecord>(record).unwrap();
    assert_eq!(old_reader.harness, "pi");

    let entries = history(&rig).await;
    assert!(
        indexed > entries[1].ordinal,
        "a runner-only row shifts the indexed ordinal"
    );
    assert_eq!(
        serde_json::to_vec(&entries[0]).unwrap(),
        serde_json::to_vec(&old).unwrap()
    );
    assert_eq!(entries[1].parts[0].seal, Seal::Encrypted);

    rig.restart();
    assert_eq!(boundary(&rig), Some(indexed));
    assert_eq!(history(&rig).await, entries);

    // Rebuild the active entry line from the journal, retaining its message assignments.
    rig.runner
        .store
        .write(&rig.key, |tx| {
            for table in [
                "harness_runner_entry",
                "harness_runner_window",
                "harness_runner_lineage",
            ] {
                tx.tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1 AND lineage=?2"),
                    rusqlite::params![rig.key, old_reader.lineage],
                )?;
            }
            Ok(())
        })
        .unwrap();
    rig.index_with(&[(0, "runner")]);
    assert_eq!(boundary(&rig), Some(indexed));
    assert_eq!(history(&rig).await, entries);
}

#[tokio::test]
async fn new_pi_uses_api_seals_from_zero() {
    let rig = Rig::new(
        Shape::Pi,
        vec![
            pi_reply(0, "openai-responses"),
            pi_reply(1, "openai-codex-responses"),
            pi_reply(2, "anthropic-messages"),
            pi_reply(3, "google-generative-ai"),
            pi_reply(4, "unrecognized-api"),
        ],
    )
    .await;
    assert_eq!(
        boundary(&rig),
        Some(0),
        "new Pi session before its first index write"
    );
    rig.index();
    let entries = history(&rig).await;
    let seals: Vec<_> = entries
        .iter()
        .map(|entry| entry.parts[0].seal.clone())
        .collect();
    assert_eq!(
        seals,
        [
            Seal::Encrypted,
            Seal::Encrypted,
            Seal::Signed,
            Seal::Signed,
            Seal::Signed
        ]
    );
}

#[tokio::test]
async fn pi_bound_api_reasoning_drops_after_view_or_floor_rebuild() {
    use crate::runner::{
        effort_catalog::{tests::Fusiform, Catalog},
        signed_floor::{offered_tools, Floor},
    };
    use cortexkit_role_compaction::{
        rules::SignedParts,
        view::{Edit, EditOp, View},
    };
    use std::sync::Arc;

    for apply_view in [true, false] {
        let rows = [
            Shape::Pi.prompt(0, 1000),
            vec![pi_reply(1, "openai-responses")],
        ]
        .concat();
        let mut rig = Rig::new(Shape::Pi, rows).await;
        rig.rewrite(|session| {
            session.host_model = Some(crate::management::OpenModel {
                provider: "openai".into(),
                id: "gpt-6.2-sol".into(),
            });
        });
        let fusiform = Arc::new(Fusiform::default());
        *fusiform.preserved_reasoning.lock().unwrap() = Some(true);
        rig.runner.set_effort_catalog(Catalog::new(fusiform));
        #[cfg(feature = "test-support")]
        rig.runner
            .run_start_reconcile(
                &rig.key,
                None,
                None,
                crate::runner::plan_notes::RunStart::Host,
            )
            .await
            .unwrap();
        rig.index();
        let (system, tools) = super::rig::surface();
        let step = rig.step(&system, &tools).await;
        assert!(!step.plan.drop.contains_key(&mid(1)));
        if apply_view {
            let view = View::seal_with_policy(
                1,
                vec![Edit::new(
                    1,
                    EditOp::Drop {
                        mid: mid(0),
                        part: None,
                    },
                )],
                Some(mid(0)),
                Some("strip".into()),
            );
            let answer = rig
                .runner
                .compaction_serve(&rig.provider, "session.apply_view", json!({"view":view}))
                .await
                .unwrap();
            assert_eq!(answer["answer"], "accepted", "{answer}");
        } else {
            let session = rig.runner.session(&rig.key).unwrap().unwrap();
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    tx.put_signed_floor(&Floor {
                        through_mid: mid(1),
                        through_ordinal: tx.entry_ordinal(&session.lineage, &mid(1))?.unwrap(),
                        tools_digest: offered_tools(&session).digest(),
                        signed_parts: Some(SignedParts::Bound),
                    })
                })
                .unwrap();
        }
        let step = rig.step(&system, &tools).await;
        assert_eq!(step.plan.drop[&mid(1)], ["0"]);
    }
}
