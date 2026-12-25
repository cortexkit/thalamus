//! Real turns leave host control rows between the messages the model's transcript
//! contains. A fill must skip those rows while checking that each used message body
//! matches the digest the index recorded when it took that message in.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_number_fill_skips_idle_rows_from_real_tool_turns() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-number-fill-idle-rows", Some(mc)).await;
    rig.runner.number_fills().gate.allow(Some(0));
    let binding = rig.binding("ses_fill_realturns");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider":"magic-context", "preset":"head"});
    for n in 0..4 {
        let mut send =
            json!({"prompt":"EACH_TOOL, then answer briefly.", "send_id":format!("fill-turn-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    rig.runner
        .until_numbers_are_the_whole_reads(&reference)
        .await;
    let total = rig
        .runner
        .store
        .read(&reference, |tx| tx.message_number_rows())
        .unwrap()
        .last()
        .unwrap()
        .0 as usize;
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut head = CostHead {
        binding,
        provider,
        total,
        version: 0,
        turns: 0,
    };
    head.hand_over_keeping(&rig, 2).await;
    let cut = (total - 2) as u64;
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    let indexed = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.number_fill_entries(&lineage, 1, cut))
        .unwrap();
    assert!(
        indexed
            .iter()
            .all(|entry| entry.origin == "host" && entry.raw.is_empty()),
        "the fill must read these real host bodies, not count held copies"
    );
    let reach =
        crate::opencode2::server_endpoint(&rig.root.join("opencode2-server").to_string_lossy())
            .unwrap();
    let api = reach.client().unwrap();
    let (host, _) = api.messages(&native, "asc", None, 72).await.unwrap();
    assert!(
        host.len() < 72,
        "the entire small real-turn session must fit in one page"
    );
    let tools = host
        .iter()
        .flat_map(|row| row["content"].as_array().into_iter().flatten())
        .filter(|part| part["type"] == "tool")
        .count();
    assert!(
        tools >= 4,
        "{tools} tool calls in four real turns: {host:?}"
    );
    let first = host
        .iter()
        .position(|row| row["id"] == indexed.first().unwrap().mid)
        .unwrap();
    let last = host
        .iter()
        .position(|row| row["id"] == indexed.last().unwrap().mid)
        .unwrap();
    let idle = host[first + 1..last]
        .iter()
        .find(|row| row["type"] == "idle")
        .expect("real host idle rows must lie inside the filled span");
    assert!(
        !indexed.iter().any(|entry| idle["id"] == entry.mid),
        "the idle row is outside the indexed transcript"
    );
    let deleted = rig
        .runner
        .store
        .write(&reference, |tx| tx.refill_numbers_through(cut))
        .unwrap();
    assert_eq!(deleted, indexed.len());
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&reference).await;
    let state = rig
        .runner
        .store
        .read(&reference, |tx| tx.number_fill_state())
        .unwrap()
        .unwrap();
    assert!(state.filled && state.unfillable.is_none(), "{state:?}");
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    assert_eq!(
        rig.runner.number_fills().gate.read.lock().unwrap().len(),
        indexed.len()
    );
    let compared = rig
        .runner
        .numbers_against_the_whole_read(&reference)
        .await
        .unwrap();
    println!("{compared} real-turn messages match the whole read; idle {} lies inside {cut} filled entries; number_fill_page_fallbacks=0", idle["id"]);
    rig.running.shutdown().await;
}
