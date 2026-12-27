use super::Notice;
use crate::Error;
use cortexkit_role_llm_runner::step_events::StepFinished;
use cortexkit_store::SqliteStore;
use std::{fs::OpenOptions, io::Write, path::Path};

pub(super) fn record(store: &SqliteStore, path: &Path, notice: &Notice) -> Result<(), Error> {
    let step: StepFinished = serde_json::from_str(&notice.body)?;
    // On the file-backed module store, with_read uses a separate read-only SQLite
    // connection. Read both rows in one snapshot, not from the writer's transaction.
    let durable = store.with_read(|reader| {
        reader.query_row(
            "SELECT EXISTS (SELECT 1 FROM harness_runner_usage_step WHERE session_ref=?1 AND mid=?2)
                 AND EXISTS (SELECT 1 FROM harness_event_body WHERE event_key=?3 AND body=?4)",
            rusqlite::params![step.session_ref, step.step_id, notice.event_key, notice.body],
            |row| row.get::<_, bool>(0),
        )
    })?;
    let line = serde_json::json!({"event_key": notice.event_key, "durable": durable});
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(format!("{line}\n").as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_events::{self, Bus};
    use cortexkit_role_llm_runner::step_events::StepRef;
    use std::{num::NonZeroU64, path::PathBuf, sync::Arc};

    struct ObservingBus {
        log: PathBuf,
        expected: bool,
    }

    #[async_trait::async_trait]
    impl Bus for ObservingBus {
        async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
            let log = std::fs::read_to_string(&self.log).expect("durability recorded before send");
            let sample: serde_json::Value =
                serde_json::from_str(log.lines().last().unwrap()).unwrap();
            assert_eq!(sample["event_key"], notice.event_key);
            assert_eq!(sample["durable"], self.expected, "at the bus handoff");
            Ok(())
        }
    }

    #[tokio::test]
    async fn step_publish_witness_distinguishes_uncommitted_rows_from_committed_rows() {
        let (root, _, mut publisher) = session_events::tests::fixture();
        let log = root.path().join("witness.log");
        Arc::get_mut(&mut publisher).unwrap().step_durability_log = Some(log.clone());
        let step = StepFinished::new(
            StepRef::new("thalamus-harness", "session-ref", "lineage", 1),
            "run-id",
            "step-id",
            NonZeroU64::MIN,
            "completed",
            "opencode2",
            "session",
            "provider",
            "model",
            1,
            2,
        )
        .with_harness_step_ref("step-id");
        let notice = Notice::step_finished(&step, step.session_ref.clone(), None, None).unwrap();
        let mut writer = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
        let tx = writer.transaction().unwrap();
        tx.execute(
            "INSERT INTO harness_runner_usage_step VALUES (?1,?2)",
            [&step.session_ref, &step.step_id],
        )
        .unwrap();
        let staged = publisher.stage(&tx, vec![notice.clone()]);
        publisher
            .publish_on_bus(
                &ObservingBus {
                    log: log.clone(),
                    expected: false,
                },
                &notice,
            )
            .await
            .unwrap();

        tx.commit().unwrap();
        publisher
            .publish_on_bus(
                &ObservingBus {
                    log: log.clone(),
                    expected: true,
                },
                &notice,
            )
            .await
            .unwrap();
        staged.queue();
        std::fs::remove_file(&log).unwrap();
        publisher
            .flush_one(&ObservingBus {
                log,
                expected: true,
            })
            .await;
    }
}
