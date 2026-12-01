use super::{plan, settle, Rig};
use crate::runner::test_senders_refresh as probe;
use serde_json::{json, Value};

pub(super) const LABEL: &str = "real-opencode2-senders-refresh";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_senders_refresh_keeps_request_bytes() {
    let mut control: Option<(Vec<u8>, Vec<u8>)> = None;
    for refresh in [false, true] {
        let rig = Rig::start_claude(LABEL).await;
        let owner = rig.binding("ses_senders_refresh");
        let mut sender = owner.clone();
        sender.principal = Some(subc_protocol::Principal::Reserved {
            module_id: probe::SENDER.into(),
        });
        let original = probe::with_sender(plan(&["aft", "prefrontal-core"]), false);
        let first = rig
            .turn(
                &owner,
                json!({
                    "prompt": "THINK_SIGNED:SENDERS Sender refresh first turn.", "send_id": "first",
                    "model": {"provider": "claude", "model": "claude-opus-5-5"}, "plan": original
                }),
            )
            .await;
        assert_eq!(first["state"], "completed", "{first}");
        let status = rig
            .turn(
                &owner,
                json!({"prompt": probe::SECOND, "send_id": "second"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let second = request(&rig, 2);
        probe::assert_signed_request(second.as_bytes(), probe::SECOND);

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
        let third = request(&rig, 3);
        if let Some((before, after)) = &control {
            probe::assert_same_request(before, second.as_bytes(), probe::SECOND);
            probe::assert_same_request(after, third.as_bytes(), probe::THIRD);
        } else {
            control = Some((second.into_bytes(), third.as_bytes().to_vec()));
        }
        probe::assert_signed_request(third.as_bytes(), probe::THIRD);
        probe::assert_no_note_or_floor(&rig.runner, &rig.store, &owner, u64::from(refresh));

        if refresh {
            let run = rig
                .start_run_within(&sender, probe::template_send(true), 120)
                .await;
            let status = settle(&rig.runner, &owner, &run, 120).await;
            assert_eq!(status["state"], "completed", "{status}");
            assert!(request(&rig, 4).contains(probe::RENDERED));
            probe::assert_old_template_refused(&rig.runner, &sender).await;
        }
        rig.running.shutdown().await;
    }
}

fn request(rig: &Rig, count: usize) -> String {
    let requests: Vec<Value> = rig
        .captures()
        .into_iter()
        .filter(|capture| {
            capture["path"]
                .as_str()
                .unwrap()
                .split('?')
                .next()
                .unwrap()
                .ends_with("/messages")
        })
        .collect();
    assert_eq!(requests.len(), count, "one model request per turn");
    requests.last().unwrap()["raw_body"]
        .as_str()
        .unwrap()
        .to_owned()
}
