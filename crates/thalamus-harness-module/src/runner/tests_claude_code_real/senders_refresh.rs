use super::{as_module, model, named_reply, plan, settle, signed_reply, Rig, Routed};
use crate::runner::test_senders_refresh as probe;
use serde_json::{json, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_senders_refresh_keeps_request_bytes() {
    let mut control: Option<(Vec<u8>, Vec<u8>)> = None;
    for refresh in [false, true] {
        let rig = Rig::start("real-claude-code-senders-refresh").await;
        let routed = rig.route_through_gateway().await;
        routed.answer([
            signed_reply("SENDERS"),
            named_reply("msg_senders_second", "second answer"),
            named_reply("msg_senders_third", "third answer"),
            named_reply("msg_senders_template", "template answer"),
        ]);
        let native = "cc-senders-refresh";
        let owner = rig.binding(native);
        let sender = as_module(&owner, probe::SENDER);
        let reference = owner.session_ref().unwrap();
        let id = crate::claude_code::host::session_uuid(native).to_string();
        let original = probe::with_sender(plan(), false);
        let started = rig
            .call(
                &owner,
                "harness.host_start",
                json!({
                    "send_id": "start", "plan": original, "model": model()
                }),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");

        // Both isolated homes use the same synthetic device id so the raw requests
        // can be compared without changing any bytes after capture.
        let config = rig
            .root
            .join("claude-code/sessions")
            .join(&id)
            .join("config");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::write(
            config.join(".claude.json"),
            json!({"userID": "a".repeat(64)}).to_string(),
        )
        .unwrap();
        let adopted = rig
            .call(
                &owner,
                "session.adopt",
                json!({"send_id": "adopt", "plan": original}),
            )
            .await;
        assert_eq!(adopted["owner_bound"], true, "{adopted}");

        for (send_id, prompt) in [
            ("first", "Sender refresh first turn."),
            ("second", probe::SECOND),
        ] {
            let status = rig
                .turn(&owner, json!({"prompt": prompt, "send_id": send_id}))
                .await;
            assert_eq!(status["state"], "completed", "{status}");
        }
        let second = request(&routed, 2);
        probe::assert_signed_request(&second, probe::SECOND);
        let starts = rig.host.process_starts(&reference);
        let lists = rig
            .mcp
            .tool_lists(&id)
            .expect("Claude Code's MCP admission");
        assert_eq!(starts, 1);
        assert!(lists > 0, "Claude Code did not list its tools");

        if refresh {
            let reply = rig.call(&owner, "session.refresh", json!({
                "plan": probe::with_sender(original, true), "policy": "immediately", "generation": 1
            })).await;
            assert_eq!(reply["accepted_generation"], 1, "{reply}");
        }
        let status = rig
            .turn(&owner, json!({"prompt": probe::THIRD, "send_id": "third"}))
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let third = request(&routed, 3);
        if let Some((before, after)) = &control {
            probe::assert_same_request(before, &second, probe::SECOND);
            probe::assert_same_request(after, &third, probe::THIRD);
        } else {
            control = Some((second, third.clone()));
        }
        probe::assert_signed_request(&third, probe::THIRD);
        probe::assert_no_note_or_floor(&rig.runner, &rig.store, &owner, u64::from(refresh));
        assert_eq!(
            rig.host.process_starts(&reference),
            starts,
            "Claude Code relaunched"
        );
        assert_eq!(
            rig.mcp.tool_lists(&id),
            Some(lists),
            "Claude Code relisted its tools"
        );

        if refresh {
            let run = rig.start_run(&sender, probe::template_send(true)).await;
            let status = settle(&rig.runner, &owner, &run, 120).await;
            assert_eq!(status["state"], "completed", "{status}");
            assert!(String::from_utf8_lossy(&request(&routed, 4)).contains(probe::RENDERED));
            probe::assert_old_template_refused(&rig.runner, &sender).await;
        }
        rig.host.shutdown().await;
        rig.watcher.abort();
    }
}

fn request(routed: &Routed, count: usize) -> Vec<u8> {
    let received = routed.upstream.received.lock().unwrap();
    let main: Vec<_> = received
        .iter()
        .filter(|request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            body["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        })
        .collect();
    assert_eq!(main.len(), count, "one main model request per turn");
    main.last().unwrap().body.clone()
}
