//! Pictures sent without words (llm-runner `media_only_send`), against the real agent: one that
//! starts a turn and one that joins it.
use super::*;

const README: &str =
    include_str!("../../../../../test-vectors/antigravity-photo-alone-v1/README.md");

/// A picture without words starts a turn and joins a running one. The model gets it after the
/// agent's own wrapper alone, every reader gets a message that holds the picture and nothing
/// else, and a later request repeats both messages byte for byte, also after a restart. The same
/// in a chat whose history a compaction provider renders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_a_photo_without_words() {
    for managed in [false, true] {
        let rig = Rig::new();
        let tools = hold_tools(&rig);
        let mc = Arc::new(crate::runner::test_providers::Mc::default());
        let start = async || {
            let module = rig.start().await;
            if managed {
                crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
            }
            module
        };
        let module = start().await;
        let owner = rig.binding();
        let reader = as_module(&owner, READER);
        let mut route = Route::bind(module.runner.clone(), &reader).await;
        let describe_request = request("role.describe", json!({}));
        let describe = route
            .answer(2, &describe_request, FrameType::Response)
            .await;
        let subscribe_request = request("session.subscribe", json!({}));
        route.request(3, &subscribe_request).await;
        plain_feed::listening(&module, &reader.session_ref().unwrap()).await;
        let mut planned = plan();
        planned["readers"] = json!([READER]);
        if managed {
            planned["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        }
        let run = module
            .start_run_planned(&owner, "hello", "Hello.", planned.clone())
            .await;
        let ended = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(ended["state"], "completed", "{ended}");

        // The stand-in model goes by the newest prompt's words. A photo has none.
        std::fs::write(rig.out.join("photo-alone"), "").unwrap();
        let first = upload(&module, &owner, RED).await;
        let send = json!({"send_id": "look", "content": uploaded(&first),
            "model": {"provider": "google", "model": AGENT_MODEL}, "plan": planned});
        let sent = module.call(&owner, "session.send", send.clone()).await;
        called(&rig, 1).await;
        let second = upload(&module, &owner, GREEN).await;
        let steer = json!({"send_id": "also", "prompt": "", "content": uploaded(&second),
            "delivery": "steer"});
        let steered = module.call(&owner, "session.send", steer.clone()).await;
        let session = session_of(&module, &owner);
        let keeps = || {
            let turn = session.turn.lock().unwrap().clone();
            turn.is_some_and(|turn| turn.steers.keeps(""))
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while !keeps() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the host never got the second picture");
        drop(session);
        tools.add_permits(10);
        let run = module.start_run_with(&owner, send.clone()).await;
        let ended = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(ended["state"], "completed", "{ended}");
        let facts = json!({"include_display_facts": true, "from_ordinal": 1, "limit": 100});
        let read = module.call(&owner, "session.read", facts).await;
        for id in ["look", "also"] {
            let rows = read["messages"].as_array().unwrap();
            let row = rows.iter().find(|row| row["send_id"] == id);
            let row = row.unwrap_or_else(|| panic!("{id} landed on no message: {read}"));
            assert_eq!(row["run"]["run_id"], run, "{row}");
        }

        let planners = planners_from(&rig, 0);
        let contents = planners.last().unwrap()["contents"]
            .as_array()
            .unwrap()
            .clone();
        let photos: Vec<&Value> = contents
            .iter()
            .filter(|item| {
                let parts = item["parts"].as_array().unwrap();
                parts.iter().any(|part| part.get("inlineData").is_some())
            })
            .collect();
        assert_eq!(photos.len(), 2, "{contents:#?}");
        for (photo, picture) in photos.iter().zip([RED, GREEN]) {
            let [wrapper, shown] = photo["parts"].as_array().unwrap().as_slice() else {
                panic!("not the agent's wrapper and one picture: {photo}");
            };
            assert_eq!(*shown, inline(&bytes(picture)));
            let wrapper = wrapper["text"].as_str().unwrap();
            let words = wrapper
                .split_once("<USER_REQUEST>")
                .and_then(|(_, rest)| rest.split_once("</USER_REQUEST>"))
                .unwrap_or_else(|| panic!("no wrapper: {wrapper}"))
                .0;
            println!("the agent's wrapper of a photo without words: {wrapper:?}");
            assert!(!words.contains('§'), "a number without words: {wrapper}");
        }

        let mut frames = Vec::new();
        while let Ok(frame) =
            tokio::time::timeout(Duration::from_millis(500), route.receive()).await
        {
            frames.push(body(frame, 3, FrameType::StreamData));
        }
        let before = reads(&module, &reader).await;
        without_paths(&rig, &before);
        without_paths(&rig, &[("live events", Value::Null, json!(frames))]);
        let prompts = |name: &str| -> Vec<Value> {
            messages(&before, name)
                .iter()
                .filter(|row| row["message"]["kind"] == "prompt")
                .skip(1)
                .map(|row| row["message"]["parts"].clone())
                .collect()
        };
        let whole = [RED, GREEN].map(|picture| json!([inline(&bytes(picture))]));
        assert_eq!(prompts("session-read-blocks"), whole);
        for (parts, picture) in prompts("session-read-media-refs").iter().zip([RED, GREEN]) {
            assert_eq!(parts.as_array().unwrap().len(), 1, "{parts}");
            assert_eq!(
                parts[0]["inlineData"]["sha256"],
                sha256_hex(&bytes(picture))
            );
        }
        let rows: Vec<&Value> = messages(&before, "session-history-display")
            .iter()
            .map(|row| &row["row"])
            .filter(|row| row["role"] == "user" && row["parts"][0]["type"] == "file")
            .collect();
        assert_eq!(rows.len(), 2, "{rows:?}");
        for row in rows {
            assert_eq!(row["parts"].as_array().unwrap().len(), 1, "{row}");
            assert_eq!(row["text"].as_str().unwrap_or_default(), "", "{row}");
        }

        if managed {
            let params = json!({"select": {"by": "after"}, "detail": "full"});
            let entries = module
                .call(&provider(&owner), "session.entries", params.clone())
                .await;
            let alone = entries["entries"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| {
                    let parts = entry["parts"].as_array().unwrap();
                    parts.len() == 1 && parts[0]["kind"] == "file"
                });
            assert_eq!(alone.count(), 2, "{entries}");
            if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PHOTO_ALONE") {
                let send = request("session.send", send);
                let steer = request("session.send", steer);
                let entries_request = request("session.entries", params);
                let mut samples = vec![
                    ("role-describe", &describe_request, describe),
                    ("session-send", &send, sent),
                    ("session-send-steer", &steer, steered),
                    ("session-subscribe", &subscribe_request, json!(frames)),
                    ("session-entries", &entries_request, entries),
                ];
                samples.extend(
                    before
                        .iter()
                        .filter(|(name, ..)| {
                            [
                                "session-read",
                                "session-read-media-refs",
                                "session-history-display",
                            ]
                            .contains(name)
                        })
                        .map(|(name, request, answer)| (*name, request, answer.clone())),
                );
                write_samples(Path::new(&dir), README, &samples);
            }
        }

        drop(route);
        module.stop().await;
        let module = start().await;
        module.runner.background_recovery().await;
        let again = reads(&module, &reader).await;
        for ((name, _, old), (_, _, new)) in before.iter().zip(&again) {
            assert_eq!(new["messages"], old["messages"], "{name}");
        }
        let run = module
            .start_run_planned(&owner, "after", "After a restart.", planned)
            .await;
        let ended = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(ended["state"], "completed", "{ended}");
        let next = planners_from(&rig, 0);
        let next = next.last().unwrap()["contents"].as_array().unwrap();
        assert_eq!(next[..contents.len()], contents, "an old message changed");
        module.stop().await;
    }
}
