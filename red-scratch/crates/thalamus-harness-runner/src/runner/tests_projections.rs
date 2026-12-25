//! What `session.head` decodes to name the session's last run: the newest stored runs
//! alone, found through the run-order index.
use super::*;

fn key() -> String {
    owner().session_ref().unwrap()
}

/// `session.head` reads its last run from the newest stored runs alone: with twenty
/// times the finished runs and the same messages it decodes no more run records, and
/// at most a few. A head that read every run the session ever had would grow with the
/// session's run history.
#[tokio::test]
async fn session_head_decodes_only_the_newest_runs() {
    async fn head_with(earlier: usize) -> u64 {
        let f = fixture();
        let first = f
            .call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        let first = first["run_id"].as_str().unwrap().to_owned();
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&key()).await;
        // Finished runs stored without a message of their own: the session's run
        // history grows while its messages stay the same. The newest is the last run.
        let newest = f
            .runner
            .store
            .write(&key(), |tx| {
                let mut run: RunRecord = tx.run(&first)?.unwrap();
                assert_eq!(run.state, "completed");
                for index in 0..earlier {
                    run.run_id = format!("finished-{index}");
                    tx.put_run(&run.run_id, &run)?;
                }
                Ok(run.run_id)
            })
            .unwrap();
        store::records::take_cost();
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        let decoded = store::records::take_cost().decoded[1];
        assert_eq!(head["last_run_state"]["run_id"], newest, "{head}");
        assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
        decoded
    }
    let few = head_with(2).await;
    let many = head_with(40).await;
    assert_eq!(
        few, many,
        "session.head decoded the session's earlier runs: {few} run records with 2 of them, {many} with 40"
    );
    assert!(many <= 2, "session.head decoded {many} run records");
}

/// The newest run is found by walking the session's runs in `seq` order from the newest,
/// never by reading all of them and sorting.
#[test]
fn the_newest_run_is_read_in_run_order() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                store::records::NEWEST_RUN_SUMMARY
            ))?;
            let rows = statement.query_map(rusqlite::params!["s", "l", 9], |row| {
                row.get::<_, String>(3)
            })?;
            rows.collect()
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(
        plan.contains("USING INDEX harness_runner_run_order (session_ref=? AND seq<?)"),
        "{plan}"
    );
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}
