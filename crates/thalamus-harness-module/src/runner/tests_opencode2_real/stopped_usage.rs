use super::*;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_stopped_usage_distinguishes_the_first_token_boundary() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("opencode2-stopped-usage").await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let payer = crate::payer::Payer::open_declaring(&rig.root, None, ["opencode"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    for (reply_began, session, prompt) in [
        (true, "ses_stopafter", "SLOW_STREAM"),
        (false, "ses_stopbefore", "STALL_TURN"),
    ] {
        let binding = rig.binding(session);
        let ready = rig
            .turn(
                &binding,
                json!({"prompt":"Get ready.", "send_id":"ready",
            "model":model(), "plan":plan(&["prefrontal-core"])}),
            )
            .await;
        assert_eq!(ready["state"], "completed", "{ready}");
        let native = native_of(&rig, &binding);
        let from = rig.captures().len();
        let observed_from = recording.rows(&native).len();
        let run = started(&rig, &binding, json!({"prompt":prompt,"send_id":"stop"})).await;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if reply_began {
                    if recording
                        .rows(&native)
                        .iter()
                        .skip(observed_from)
                        .any(|row| row["event"]["type"] == "session.text.delta")
                    {
                        break;
                    }
                } else if rig
                    .captures()
                    .iter()
                    .skip(from)
                    .any(|request| request.to_string().contains(prompt))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the provider did not reach the stop boundary");

        if reply_began {
            // The loopback server speaks OpenAI-compatible SSE rather than running a
            // sign-in plugin. Give the payer matcher its empty cut report explicitly.
            assert!(rig.runner.take_billing_report(&binding.session_ref().unwrap(), &json!({
                "kind":"billing","attempt_id":"oc-cut","request_kind":"primary","provider":"probe",
                "model":"probe","credential_id":"example","outcome":"cut","status":200
            })));
        }
        assert_eq!(
            rig.call(&binding, "run.cancel", json!({"run_id": run}))
                .await,
            "ack"
        );
        let status = settle(&rig.runner, &binding, &run, 30).await;
        assert_eq!(status["state"], "cancelled", "{status}");
        let hint: Value = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(hint) = publisher
                    .pending_for_test(0)
                    .await
                    .into_iter()
                    .filter(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
                    .map(|notice| serde_json::from_str::<Value>(&notice.body).unwrap())
                    .find(|hint| hint["run_id"] == run)
                {
                    break hint;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the stopped reply was not stored: {status}"));
        assert_eq!(hint["terminal_status"], "cancelled", "{hint}");
        assert_eq!(status["usage"]["steps"], 0);
        assert_eq!(
            status["usage"]["stopped_steps"].as_u64(),
            reply_began.then_some(1),
            "{status}"
        );
        assert_eq!(hint.get("estimated").is_some(), reply_began, "{hint}");
        if reply_began {
            let row =
                crate::runner::stopped_usage_samples::payer_row(&payer, "oc-cut", "main").await;
            let payer_usage: Value =
                serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
            assert_eq!(payer_usage["estimated"], hint["estimated"]);
            println!(
                "STOPPED_USAGE_SAMPLE opencode2 {}",
                json!({"step_finished":hint,
                "payer_row":row,"run_usage":status["usage"]})
            );
        } else {
            println!(
                "STOPPED_USAGE_SAMPLE before-reply {}",
                json!({"step_finished":hint,"run_usage":status["usage"]})
            );
        }
    }
}
