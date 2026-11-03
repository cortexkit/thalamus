//! Export one session's head and descriptors-mode read pages from a stopped copy of
//! the module's store, as its compaction provider would read them, so the provider can
//! rehearse against exact bytes. It is run by hand on the computer that holds the
//! store, and ignored otherwise.
//!
//! - `THALAMUS_EXPORT_STORE`: a directory holding a copy of `store.db`, with the
//!   `removals/` journal and `store.high-water` file that sit beside it.
//! - `THALAMUS_EXPORT_SESSION`: the harness's native session id (`ses_…`).
//! - `THALAMUS_EXPORT_LINEAGE`: the lineage the export must find; it refuses otherwise,
//!   so a copy whose high-water file was out of step (and so moved the session to a
//!   new lineage on open) is never exported by mistake.
//! - `THALAMUS_EXPORT_OUT`: the directory that receives `session.head.json` and
//!   `session.read.jsonl`.
use super::*;

#[tokio::test]
#[ignore = "needs a copy of a real store; run by hand"]
async fn export_reads_from_a_store_copy() {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let dir = std::path::PathBuf::from(var("THALAMUS_EXPORT_STORE"));
    let session = var("THALAMUS_EXPORT_SESSION");
    let expected = var("THALAMUS_EXPORT_LINEAGE");
    let out = std::path::PathBuf::from(var("THALAMUS_EXPORT_OUT"));
    let (store, ledger) = crate::tests::open_as(&dir.join("store.db"), "default");
    let provider = FakeProvider::with_modules(&["magic-context"]);
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let runner = runner_on(&store, &ledger, &host, &provider, &clock);
    let mut binding = binding_as("magic-context");
    binding.identity = BindIdentity::new("opencode", &session);
    binding.set_folder("/tmp/project");
    binding.stamp = None;
    binding.role_versions = Some(BTreeMap::from([("llm-runner".into(), "v1".into())]));
    let call = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = runner.clone();
        let binding = binding.clone();
        async move { runner.dispatch(&binding, body.as_bytes()).await }
    };
    let head = call("session.head", json!({})).await.expect("session.head");
    let reference = binding.session_ref().unwrap();
    let lineage = runner
        .session(&reference)
        .unwrap()
        .expect("the copy holds the session")
        .lineage;
    assert_eq!(lineage, expected, "the copy is on another lineage: {head}");
    let catalog = runner
        .store
        .snapshot(&reference, |tx| tx.entry_catalog(&expected))
        .unwrap();
    let mut pages = String::new();
    let mut from = catalog.first_ordinal;
    loop {
        let page = call(
            "session.read",
            json!({"from_ordinal": from, "max_bytes": 1_048_576, "media": "descriptors",
                   "lineage_id": expected}),
        )
        .await
        .expect("session.read");
        let next = serde_json::from_str::<Value>(&page).unwrap()["next_from_ordinal"].as_u64();
        pages.push_str(&page);
        pages.push('\n');
        match next {
            Some(next) if next > from => from = next,
            Some(_) => panic!("session.read did not advance from {from}"),
            None => break,
        }
    }
    std::fs::write(out.join("session.head.json"), &head).unwrap();
    std::fs::write(out.join("session.read.jsonl"), &pages).unwrap();
    println!(
        "EXPORT lineage {expected}: first ordinal {}, entries through {}, {} pages",
        catalog.first_ordinal,
        catalog.end.saturating_sub(1),
        pages.lines().count()
    );
}
