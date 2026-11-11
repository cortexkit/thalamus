use super::*;
use crate::logging::tests::Lines;
use std::collections::HashMap;
use std::time::Duration;

struct MemoryReader(Vec<Value>);

impl store::harness_content::HarnessContent for MemoryReader {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        Ok(self
            .0
            .iter()
            .filter(|row| mids.contains(&row["id"].as_str().unwrap()))
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect())
    }
    fn transcript(&self) -> Result<Vec<Value>, String> {
        Ok(self.0.clone())
    }
}

#[test]
fn long_writer_calls_report_the_call_site_but_fast_writes_do_not() {
    let rig = stand_in::fixture();
    let (lines, _guard) = Lines::of(&["long writer call"]);
    rig.runner
        .store
        .write("slow", |_| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        })
        .unwrap();
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "store");
    assert_eq!(logged[0].fields["session"], "slow");
    assert!(logged[0].fields["caller"].starts_with(&format!("{}:", file!())));
    assert!(logged[0].fields["held_ms"].parse::<u64>().unwrap() >= 300);
    rig.runner
        .store
        .write("fast", |_| {
            std::thread::sleep(Duration::from_millis(1));
            Ok(())
        })
        .unwrap();
    assert!(lines.taken().is_empty());
}

#[tokio::test]
async fn whole_transcript_reads_report_each_explicit_reason() {
    use super::compaction::WholeTranscriptReason::*;
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    rig.runner.store.install_test_reader(
        &reference,
        Arc::new(MemoryReader(
            rig.host.session(|session| session.rows.clone()),
        )),
    );
    let (lines, _guard) = Lines::of(&["whole transcript read"]);
    for (reason, expected) in [
        (NoWindow, "no window base and no cut"),
        (CutNotOnPath, "the cut is not on the host's path"),
        (
            ViewOutsideWindow,
            "a view names a message outside the window",
        ),
        (StaleWindow, "a stale window plan"),
        (ProviderRead, "a provider read the window can't answer"),
        (MovedFirstView, "a moved session's first view"),
    ] {
        let (rows, _, _) = rig
            .runner
            .whole_transcript_for(&reference, &session, reason)
            .await
            .unwrap();
        assert!(!rows.is_empty());
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        let fields = &logged[0].fields;
        assert_eq!(logged[0].target, "compaction");
        assert_eq!(fields["reason"], expected);
        assert_eq!(fields["session"], reference);
        assert_eq!(fields["messages"], rows.len().to_string());
        assert!(fields["elapsed_ms"].parse::<u64>().is_ok());
    }
}
