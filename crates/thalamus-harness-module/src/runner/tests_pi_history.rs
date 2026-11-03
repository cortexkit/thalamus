//! `session.history` on a Pi session: the window from the runner's store, the history
//! before it from Pi's journal along the active path, under Pi's own cursors.
use super::*;
use std::io::Write;

struct Rig {
    _dir: tempfile::TempDir,
    _f: tests::Fixture,
    runner: Arc<Runner>,
    binding: Binding,
}

fn entry(id: &str, parent: Option<&str>, role: &str, text: &str, at: u32) -> Value {
    let mut message = json!({"role": role, "content": [{"type": "text", "text": text}]});
    if role == "assistant" {
        message["stopReason"] = json!("stop");
    }
    json!({"type": "message", "id": id, "parentId": parent,
        "timestamp": format!("2026-10-31T10:00:{at:02}.000Z"), "message": message})
}

impl Rig {
    /// A Pi head whose journal holds e0..e9 on its active path plus one abandoned
    /// branch; the runner's window holds e5..e9 as ordinals 0..4.
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let mut rows = Vec::new();
        for index in 0..10u32 {
            let parent = (index > 0).then(|| format!("e{}", index - 1));
            let role = if index % 2 == 0 { "user" } else { "assistant" };
            rows.push(entry(
                &format!("e{index}"),
                parent.as_deref(),
                role,
                &format!("text {index}"),
                index,
            ));
        }
        let abandoned = entry("abandoned", Some("e2"), "user", "old branch", 30);
        let mut out = std::fs::File::create(&file).unwrap();
        writeln!(
            out,
            "{}",
            json!({"type":"session","version":3,"id":"pi-history","cwd":"/p"})
        )
        .unwrap();
        for row in rows.iter().take(4) {
            writeln!(out, "{row}").unwrap();
        }
        writeln!(out, "{abandoned}").unwrap();
        for row in rows.iter().skip(4) {
            writeln!(out, "{row}").unwrap();
        }
        drop(out);

        let f = tests::fixture();
        let owner = tests::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"template","send_id":"template",
            "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = "pi".into();
        let reference = binding.session_ref().unwrap();
        session.harness = "pi".into();
        session.head = true;
        session.key = "pi-history-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
        session.launch.session_ref = reference.clone();
        let locator = store::harness_content::ContentLocator::Pi {
            file: file.clone(),
            session: "pi-history".into(),
        };
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.put_content_locator(&locator)?;
                for (at, row) in rows.iter().enumerate().skip(5) {
                    tx.append_transcript(
                        &session,
                        &[store::transcript::NewEntry {
                            raw: &row.to_string(),
                            written_at: 1_793_440_800_000 + at as u64 * 1000,
                            run_id: None,
                            delivered_as: None,
                            tag_rendered: false,
                        }],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let pi = Arc::new(crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap());
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([("pi".into(), pi.clone() as Arc<dyn host::Host>)]),
            None,
            Arc::new(move || tick.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        let session = runner.session(&reference).unwrap().unwrap();
        pi.attach(
            &session.key,
            &reference,
            session.host.as_ref().unwrap().id.clone(),
            crate::pi_head::Model {
                model: session.host_model.clone().unwrap(),
                context_window: 200_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            _f: f,
            runner,
            binding,
        }
    }

    async fn history(&self, params: Value) -> Result<Value, Refusal> {
        let body =
            serde_json::to_vec(&json!({"method": "session.history", "params": params})).unwrap();
        let reply = self.runner.dispatch(&self.binding, &body).await?;
        Ok(serde_json::from_str(&reply).unwrap())
    }
}

fn ids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_owned())
        .collect()
}

fn ordinals(page: &Value) -> Vec<Option<u64>> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["ordinal"].as_u64())
        .collect()
}

/// Paging back from the newest page crosses from the window into the journal along the
/// active path, and paging forward again comes back the same way.
#[tokio::test]
async fn history_pages_back_through_the_journal_and_forward_again() {
    let rig = Rig::new().await;
    let newest = rig.history(json!({"limit": 3})).await.unwrap();
    assert_eq!(ids(&newest), ["e7", "e8", "e9"]);
    assert_eq!(ordinals(&newest), [Some(2), Some(3), Some(4)]);
    assert!(newest["newer"].is_null());
    let window_start = rig
        .history(json!({"cursor": newest["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&window_start), ["e5", "e6"]);
    let native = rig
        .history(json!({"cursor": window_start["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(
        ids(&native),
        ["e2", "e3", "e4"],
        "the abandoned branch is not on the path"
    );
    assert_eq!(
        ordinals(&native),
        [None, None, None],
        "history before the window is never numbered on demand"
    );
    let oldest = rig
        .history(json!({"cursor": native["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&oldest), ["e0", "e1"]);
    assert!(oldest["older"].is_null());
    // Forward again: the rest of the journal before the window, then the window.
    let forward = rig
        .history(json!({"cursor": oldest["newer"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&forward), ["e2", "e3", "e4"]);
    let into_window = rig
        .history(json!({"cursor": forward["newer"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&into_window), ["e5", "e6", "e7"]);
    assert_eq!(ordinals(&into_window), [Some(0), Some(1), Some(2)]);
}

/// Anchors by message id resolve in the window by ordinal and before it on the path; an
/// entry off the active path is unknown.
#[tokio::test]
async fn history_anchors_resolve_in_the_window_and_before_it() {
    let rig = Rig::new().await;
    let from = rig
        .history(json!({"from_mid": "e1", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&from), ["e1", "e2", "e3"]);
    let before = rig
        .history(json!({"before_mid": "e6", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&before), ["e5"]);
    let before_native = rig
        .history(json!({"before_mid": "e3", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&before_native), ["e0", "e1", "e2"]);
    let from_ordinal = rig
        .history(json!({"from_ordinal": 3, "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&from_ordinal), ["e8", "e9"]);
    let refused = rig
        .history(json!({"from_mid": "abandoned"}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::UNKNOWN_MID);
}

/// The display form maps Pi's entries with the contract's Pi projection.
#[tokio::test]
async fn history_display_rows_use_the_pi_projection() {
    let rig = Rig::new().await;
    let page = rig
        .history(json!({"before_mid": "e3", "limit": 3, "form": "display"}))
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["row"]["role"], "user");
    assert_eq!(rows[1]["row"]["role"], "assistant");
    assert_eq!(rows[1]["row"]["text"], "text 1");
    assert!(page.to_string().contains("text 1"), "{page}");
}
