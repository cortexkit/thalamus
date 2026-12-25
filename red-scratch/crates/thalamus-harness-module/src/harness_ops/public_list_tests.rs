//! A new computer's installs, from the list and the publishers that every computer uses.

use std::time::Duration;

use serde_json::json;

use super::{State, StatusReader};

/// Installs both programs into an empty data folder and asks each for its version. It downloads
/// some 300 MB. A program that the person has counts as installed, so on such a computer run the
/// test binary with an empty `HOME` and only the system's folders on `PATH`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the network: models.cortexkit.io, registry.npmjs.org and github.com"]
async fn a_new_computer_installs_from_the_public_list() {
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().join("thalamus-harness");
    std::fs::create_dir(&root).unwrap();
    // As the module starts it. The first install comes before the first list is there.
    let reader = StatusReader::refreshing(root);
    for harness in ["claude-code", "antigravity"] {
        let params = json!({ "harness": harness }).to_string();
        let begun = std::time::Instant::now();
        let started = reader.install(params.as_bytes()).await;
        let started =
            started.unwrap_or_else(|why| panic!("{harness}: {}: {}", why.code, why.message));
        assert_eq!(started.result.state, State::Installing, "{harness}");
        let row = loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let rows = reader.read().await.unwrap().harnesses;
            let row = rows.into_iter().find(|row| row.harness == harness).unwrap();
            if row.state != State::Installing {
                break row;
            }
            assert!(
                begun.elapsed() < Duration::from_secs(1200),
                "{harness}: {row:?}"
            );
        };
        println!("{harness} after {:?}: {}", begun.elapsed(), json!(row));
        assert_eq!(row.state, State::Ready, "{harness}: {row:?}");
        assert_eq!(row.source, Some("thalamus"));
        assert_eq!(row.label, Some("verified"));
        let program = row.path.expect("an installed program has a path");
        // Windows resolves a path to another form of it.
        let program = std::fs::canonicalize(program).unwrap();
        assert!(program.starts_with(folder.path().canonicalize().unwrap()));
    }
}
