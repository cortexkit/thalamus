use super::{
    call_as, captures, core_turn, fixture, head_binding, head_plan, run_end, sqlite,
    start_real_pi_capturing, went_out,
};
use crate::runner::test_senders_refresh as probe;
use serde_json::{json, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_senders_refresh_keeps_request_bytes() {
    let mut control: Option<(Vec<u8>, Vec<u8>)> = None;
    for refresh in [false, true] {
        let f = fixture();
        let original = probe::with_sender(head_plan(false, false, false), false);
        f.source.plan_override.set(original.clone()).unwrap();
        let mut pi =
            start_real_pi_capturing(&f, &[], None, ("claude", "claude-opus-5-5"), true).await;
        let owner = head_binding(&pi.session, "prefrontal-core");
        let sender = head_binding(&pi.session, probe::SENDER);
        let runner = &f.endpoint.runner;
        call_as(
            runner,
            &owner,
            "session.adopt",
            json!({"send_id": "adopt", "plan": original}),
        )
        .await
        .unwrap();

        core_turn(
            runner,
            &owner,
            &mut pi,
            "first",
            "THINK_SIGNED:SENDERS Sender refresh first turn.",
        )
        .await;
        core_turn(runner, &owner, &mut pi, "second", probe::SECOND).await;
        let second = request(pi.port, 2);
        probe::assert_signed_request(second.as_bytes(), probe::SECOND);

        if refresh {
            let reply = call_as(runner, &owner, "session.refresh", json!({
                "plan": probe::with_sender(original, true), "policy": "immediately", "generation": 1
            })).await.unwrap();
            assert_eq!(reply["accepted_generation"], 1, "{reply}");
        }
        core_turn(runner, &owner, &mut pi, "third", probe::THIRD).await;
        let third = request(pi.port, 3);
        if let Some((before, after)) = &control {
            probe::assert_same_request(before, second.as_bytes(), probe::SECOND);
            probe::assert_same_request(after, third.as_bytes(), probe::THIRD);
        } else {
            control = Some((second.into_bytes(), third.as_bytes().to_vec()));
        }
        probe::assert_signed_request(third.as_bytes(), probe::THIRD);
        probe::assert_no_note_or_floor(runner, &sqlite(&f), &owner, u64::from(refresh));

        if refresh {
            let send = went_out(runner, &sender, &probe::template_send(true)).await;
            let status = run_end(runner, &owner, &send["run_id"]).await;
            assert_eq!(status["state"], "completed", "{status}");
            assert!(request(pi.port, 4).contains(probe::RENDERED));
            probe::assert_old_template_refused(runner, &sender).await;
        }
    }
}

fn request(port: u16, count: usize) -> String {
    let requests: Vec<Value> = captures(port)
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
