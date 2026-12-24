use super::*;
use crate::runner::move_hosts::AntigravityStep;
use crate::runner::store::harness_content::HarnessContent;

const FILLED: i64 = 3300;
const FILLED_BYTES: usize = 8192;

/// Append so many long steps to the stopped agent's journal that its next request makes a
/// checkpoint and empties the oldest ones. Answers the first step added.
pub(super) fn fill(file: &Path, decoder: &descriptor::Decoder) -> i64 {
    fill_with(file, decoder, FILLED, FILLED_BYTES)
}

/// Append `steps` steps of `bytes` bytes each to the stopped agent's journal.
pub(super) fn fill_with(
    file: &Path,
    decoder: &descriptor::Decoder,
    steps: i64,
    bytes: usize,
) -> i64 {
    let mut agent = rusqlite::Connection::open(file).unwrap();
    let tx = agent.transaction().unwrap();
    let first: i64 = tx
        .query_row("SELECT max(idx)+1 FROM steps", [], |row| row.get(0))
        .unwrap();
    for n in 0..steps {
        let mut text = format!("{n:08} {}", "sample words ".repeat(bytes / 13));
        text.truncate(bytes);
        let at_ms = 1_700_000_000_000 + n as u64 * 1000;
        let step = if n % 2 == 0 {
            AntigravityStep::Prompt {
                text,
                media: Vec::new(),
                at_ms,
            }
        } else {
            AntigravityStep::Model {
                text,
                calls: Vec::new(),
                at_ms,
            }
        };
        let row = crate::antigravity::steps::encode(decoder, &step).unwrap();
        tx.execute(
            "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, step_payload)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            rusqlite::params![
                first + n,
                row.kind as i64,
                row.status as i64,
                row.metadata,
                row.payload
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    drop(agent);
    first
}

/// The agent answers a long chat's first new prompt by writing a checkpoint and emptying
/// its oldest steps. Every step must still read as it was stored, in the same process and
/// after a restart, and the copy must reach the step the checkpoint covers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_keeps_the_steps_it_empties_readable() {
    let rig = Rig::new();
    let binding = rig.binding();
    let module = rig.start().await;
    let seed = module.start_run(&binding, "seed", "List two labels.").await;
    let ended = settle(&module.runner, &binding, &seed, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let reference = binding.session_ref().unwrap();
    let session = module.host.open_session(&reference).unwrap();
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop(session);
    module.stop().await;

    let first = fill(&file, &decoder);
    let stored = |journal: &history::Journal| {
        let rows = journal.transcript_after(None).unwrap().unwrap();
        rows.iter().map(|row| (**row).clone()).collect::<Vec<_>>()
    };
    let before = stored(&history::Journal::new(
        file.clone(),
        decoder.clone(),
        StepNames::plain(),
    ));

    // No recovery runs first: the send itself starts the agent again. When the runner's own
    // pass starts it at the same moment, the send is refused as transient, and its sender
    // sends it again.
    let module = rig.start().await;
    let send = json!({
        "send_id":"measured","prompt":"Please list the labels.",
        "model":{"provider":"google","model":"antigravity-gemini-4-neon"},"plan":plan(),
    });
    let request = json!({"method":"session.send","params":send}).to_string();
    for _ in 0..100 {
        match Box::pin(module.runner.dispatch(&binding, request.as_bytes())).await {
            Ok(_) => break,
            Err(refusal) => assert_eq!(refusal.code, "transient", "{refusal:?}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let run = module.start_run_with(&binding, send).await;
    let ended = settle(&module.runner, &binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let agent =
        rusqlite::Connection::open_with_flags(&file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (emptied, checkpoint): (i64, i64) = agent
        .query_row(
            "SELECT sum(status=5), max(CASE WHEN step_type=23 THEN idx END) FROM steps",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(emptied > 50, "the agent emptied only {emptied} steps");
    let session = module.host.open_session(&reference).unwrap();
    let after = stored(&session.journal);
    assert!(
        after.starts_with(&before),
        "a step changed after the agent emptied older ones"
    );
    // The steps after the ones saved at the start were saved by the checkpoint request.
    let copy = rusqlite::Connection::open_with_flags(
        session
            .folder
            .join(format!("kept-steps-{}.db", session.native)),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let saved: i64 = copy
        .query_row("SELECT max(idx) FROM steps", [], |row| row.get(0))
        .unwrap();
    assert!(checkpoint > first + FILLED);
    assert_eq!(saved, checkpoint - 1);
    let read = module
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":4}),
        )
        .await;
    let read = read["messages"].as_array().unwrap();
    assert_eq!(read.len(), 4, "the emptied messages were not served");
    drop((agent, copy, session));
    module.stop().await;

    let module = rig.start().await;
    module.runner.background_recovery().await;
    let again = module
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":4}),
        )
        .await;
    assert_eq!(again["messages"].as_array().unwrap(), read);
    assert_eq!(
        stored(&history::Journal::new(file, decoder, StepNames::plain()))[..before.len()],
        before
    );
    module.stop().await;
}
