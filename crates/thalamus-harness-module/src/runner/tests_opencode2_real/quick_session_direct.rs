use super::*;
use crate::runner::{ops, Binding, Refusal, Subscription};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use std::{path::PathBuf, time::Duration};
use subc_protocol::{scope::ScopeKind, Principal};

const SECOND: &str = "quick-second";
const PICTURE: &str = "Describe this synthetic picture.";

struct Samples(Option<PathBuf>);

impl Samples {
    fn write(&self, name: &str, body: &[u8]) {
        let text = std::str::from_utf8(body).unwrap();
        let private = crate::runner::tests::private(text).or_else(|| {
            ["/tmp/", "/run/", "/private/", "/root/"]
                .into_iter()
                .find(|path| text.contains(path))
                .map(str::to_owned)
        });
        assert!(
            private.is_none(),
            "possible personal data in {name}: {private:?}"
        );
        if let Some(dir) = &self.0 {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join(name), body).unwrap();
        }
    }

    fn frames(&self, name: &str, frames: &[Value]) {
        self.write(name, &serde_json::to_vec(frames).unwrap());
    }

    async fn call(
        &self,
        rig: &Rig,
        route: &Binding,
        name: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let request = json!({"method": method, "params": params}).to_string();
        match Box::pin(rig.runner.dispatch(route, request.as_bytes())).await {
            Ok(answer) => {
                self.write(name, &crate::wire::runner_reply_body(&answer).unwrap());
                Ok(serde_json::from_str(&answer).unwrap())
            }
            Err(error) => {
                let body = serde_json::to_value(&error).unwrap();
                self.write(name, &serde_json::to_vec(&body).unwrap());
                Err(error)
            }
        }
    }

    async fn reply(
        &self,
        rig: &Rig,
        route: &Binding,
        name: &str,
        method: &str,
        params: Value,
    ) -> Value {
        self.call(rig, route, name, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    }
}

fn quick_owner(rig: &Rig, session: &str) -> Binding {
    let mut route = rig.binding(session);
    let stamp = route.stamp.as_mut().unwrap();
    stamp.scope_ref = format!("quick-scope-{session}");
    stamp.kind = ScopeKind::Head;
    assert!(stamp.attributes.agent_id.is_none());
    route
}

fn chat_views(owner_route: &Binding, module_id: &str) -> Binding {
    Binding {
        identity: owner_route.identity.clone(),
        principal: Some(Principal::Reserved {
            module_id: module_id.into(),
        }),
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    }
}

async fn open_chat(rig: &Rig, owner_route: &Binding, listed: bool) {
    let mut plan = plan(&[]);
    plan["model"] = model();
    if listed {
        plan["readers"] = json!(["occipital"]);
        plan["senders"] = json!([PlanSender::new("occipital")
            .with_idle_start()
            .with_interrupt()]);
    } else {
        plan["readers"] = json!([]);
    }
    let status = rig
        .turn(
            owner_route,
            json!({"prompt": "Start the sample chat.", "send_id": "quick-first",
            "client_message_id": "quick-message-1", "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
}

async fn watch(rig: &Rig, route: &Binding, from: Value) -> Subscription {
    rig.runner
        .subscribe(route, &json!({"from": from}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"))
}

async fn frames_through(
    rig: &Rig,
    watch: &mut Subscription,
    end: impl Fn(&Value) -> bool,
) -> Vec<Value> {
    let mut frames = Vec::new();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            frames.extend(rig.runner.next_events(watch).await.unwrap());
            if frames.iter().any(&end) {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("watch did not reach its expected event: {frames:?}"));
    frames
}

fn finished(frame: &Value, run: &Value) -> bool {
    frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == *run
}

fn read_params() -> Value {
    json!({"limit": 20, "include_display_facts": true, "media": "media_refs", "tool_media": "refs"})
}

fn chat_send(id: &str, prompt: &str) -> Value {
    json!({"send_id": id, "client_message_id": format!("message-{id}"), "prompt": prompt,
        "delivery": ["steer", "idle_start"]})
}

async fn run_for(rig: &Rig, route: &Binding, id: &str, reply: &Value) -> Value {
    if !reply["run_id"].is_null() {
        return reply["run_id"].clone();
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status = rig
                .call(route, ops::SESSION_SEND_STATUS, json!({"send_id": id}))
                .await;
            if !status["run_id"].is_null() {
                break status["run_id"].clone();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("send {id} never named a run: {reply}"))
}

async fn upload_picture(samples: &Samples, rig: &Rig, route: &Binding) {
    let png = STANDARD.decode(PNG).unwrap();
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    let begin = samples
        .reply(
            rig,
            route,
            "15-upload-begin.json",
            ops::SESSION_UPLOAD_BEGIN,
            json!({"mime": "image/png", "bytes": png.len(), "sha256": digest}),
        )
        .await;
    let id = begin["upload_id"].as_str().expect("upload id");
    let split = png.len() / 2;
    samples
        .reply(
            rig,
            route,
            "16-upload-append-first.json",
            ops::SESSION_UPLOAD_APPEND,
            json!({"upload_id": id, "offset": 0, "data": STANDARD.encode(&png[..split])}),
        )
        .await;
    let status = samples
        .reply(
            rig,
            route,
            "17-upload-status.json",
            ops::SESSION_UPLOAD_STATUS,
            json!({"upload_id": id}),
        )
        .await;
    assert_eq!(status["state"], "open", "{status}");
    assert_eq!(status["received"], split, "{status}");
    samples
        .reply(
            rig,
            route,
            "18-upload-append-second.json",
            ops::SESSION_UPLOAD_APPEND,
            json!({"upload_id": id, "offset": split, "data": STANDARD.encode(&png[split..])}),
        )
        .await;
    let commit = samples
        .reply(
            rig,
            route,
            "19-upload-commit.json",
            ops::SESSION_UPLOAD_COMMIT,
            json!({"upload_id": id}),
        )
        .await;
    assert_eq!(commit["sha256"], digest, "{commit}");

    let mut send = chat_send("quick-picture", PICTURE);
    send["content"] = json!([{"type": "upload", "upload_id": id}]);
    let reply = samples
        .reply(rig, route, "20-send-picture.json", ops::SESSION_SEND, send)
        .await;
    let run = run_for(rig, route, "quick-picture", &reply).await;
    let status = settle(&rig.runner, route, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let page = samples
        .reply(
            rig,
            route,
            "21-read-picture.json",
            ops::SESSION_READ,
            read_params(),
        )
        .await;
    let attached = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["message"]["text"] == PICTURE)
        .unwrap_or_else(|| panic!("picture send not read back: {page}"));
    let media = &attached["message"]["files"][0]["data"];
    assert_eq!(media["type"], "media_ref", "{media}");
    assert_eq!(media["sha256"], digest, "{media}");
    let bytes = samples
        .reply(
            rig,
            route,
            "22-media-read.json",
            ops::SESSION_MEDIA_READ,
            json!({"sha256": media["sha256"], "offset": 0, "length": media["byte_size"]}),
        )
        .await;
    assert_eq!(
        bytes,
        json!({"size": png.len(), "mime": "image/png", "data": PNG})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_records_quick_session_direct() {
    let samples = Samples(std::env::var_os("THALAMUS_QUICK_SESSION_SAMPLES").map(PathBuf::from));
    let rig = Rig::start("quick-session-direct").await;
    let owner_route = quick_owner(&rig, "ses_quickchatdirect1");
    let route = chat_views(&owner_route, "occipital");
    open_chat(&rig, &owner_route, true).await;

    let describe = samples
        .reply(
            &rig,
            &route,
            "01-role-describe.json",
            ops::ROLE_DESCRIBE,
            json!({}),
        )
        .await;
    let head = samples
        .reply(
            &rig,
            &route,
            "02-session-head.json",
            ops::SESSION_HEAD,
            json!({}),
        )
        .await;
    assert_eq!(
        head["sender"],
        json!({"modes": describe["delivery_order_modes"], "interrupt": true}),
        "{head}"
    );
    let modes = head["sender"]["modes"].as_array().unwrap();
    assert!(
        modes.contains(&json!("steer")) && modes.contains(&json!("idle_start")),
        "{head}"
    );
    assert_eq!(head["input"]["attachments"], "yes", "{head}");

    let page = samples
        .reply(
            &rig,
            &route,
            "03-session-read.json",
            ops::SESSION_READ,
            read_params(),
        )
        .await;
    let first = &page["messages"][0];
    assert_eq!(first["client_message_id"], "quick-message-1", "{page}");
    let history = samples
        .reply(
            &rig,
            &route,
            "04-session-history.json",
            ops::SESSION_HISTORY,
            json!({"from_mid": first["mid"], "limit": 1}),
        )
        .await;
    assert_eq!(history["messages"][0]["mid"], first["mid"], "{history}");

    let mut transcript = watch(&rig, &route, json!("start")).await;
    let first_frames = frames_through(&rig, &mut transcript, |f| {
        f["event"]["type"] == "run_finished"
    })
    .await;
    samples.frames("05-transcript-watch.json", &first_frames);
    let claim = &first_frames[0]["cursor"];
    assert!(claim.is_object(), "{first_frames:?}");
    let mut reconnect = watch(&rig, &route, claim.clone()).await;
    let resumed = frames_through(&rig, &mut reconnect, |f| {
        f["event"]["type"] == "run_finished"
    })
    .await;
    assert_eq!(
        resumed[0]["cursor"], first_frames[1]["cursor"],
        "{resumed:?}"
    );
    samples.frames("06-transcript-reconnect.json", &resumed);

    let mut display = watch(&rig, &route, json!("live")).await;
    let reply = samples
        .reply(
            &rig,
            &route,
            "07-session-send.json",
            ops::SESSION_SEND,
            chat_send(SECOND, "LIVE_EVENTS Say hello to Chat Views."),
        )
        .await;
    let run = run_for(&rig, &route, SECOND, &reply).await;
    let events = frames_through(&rig, &mut reconnect, |f| finished(f, &run)).await;
    samples.frames("08-second-run-events.json", &events);
    if describe["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|g| g == "live_events")
    {
        let frames = frames_through(&rig, &mut display, |f| finished(f, &run)).await;
        assert!(
            frames
                .iter()
                .any(|f| f["type"] == "text_delta" || f["event"]["type"] == "text_delta"),
            "{frames:?}"
        );
        samples.frames("09-display-watch.json", &frames);
    }
    let status = samples
        .reply(
            &rig,
            &route,
            "10-send-status.json",
            ops::SESSION_SEND_STATUS,
            json!({"send_id": SECOND}),
        )
        .await;
    assert_eq!(status["run_id"], run, "{status}");

    let mut stopping = watch(&rig, &route, json!("live")).await;
    rig.model_hold(true);
    let reply = samples
        .reply(
            &rig,
            &route,
            "11-send-before-stop.json",
            ops::SESSION_SEND,
            chat_send("quick-stop", "Wait for the Stop button."),
        )
        .await;
    let run = run_for(&rig, &route, "quick-stop", &reply).await;
    wait_until("the stand-in received the Stop turn's prompt", || {
        rig.captures()
            .iter()
            .any(|request| request.to_string().contains("Wait for the Stop button."))
    })
    .await;
    let cancel = samples
        .reply(
            &rig,
            &route,
            "12-run-cancel.json",
            ops::RUN_CANCEL,
            json!({"run_id": run}),
        )
        .await;
    assert_eq!(cancel, "ack", "{cancel}");
    let ending = frames_through(&rig, &mut stopping, |f| finished(f, &run)).await;
    samples.frames("13-stopped-run-events.json", &ending);
    let status = samples
        .reply(
            &rig,
            &route,
            "14-run-status-after-stop.json",
            ops::RUN_STATUS,
            json!({"run_id": run}),
        )
        .await;
    assert_eq!(status["state"], "cancelled", "{status}");
    rig.model_hold(false);

    upload_picture(&samples, &rig, &route).await;

    let stranger = chat_views(&owner_route, "unlisted-sample");
    let refusal = samples
        .call(
            &rig,
            &stranger,
            "23-send-unlisted-caller.json",
            ops::SESSION_SEND,
            chat_send("unlisted", "This must not land."),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");
    let other = quick_owner(&rig, "ses_quickchatunlisted1");
    open_chat(&rig, &other, false).await;
    let not_listed = chat_views(&other, "occipital");
    let refusal = samples
        .call(
            &rig,
            &not_listed,
            "24-send-unlisted-chat.json",
            ops::SESSION_SEND,
            chat_send("unlisted", "This must not land."),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");

    let unknown = chat_views(&quick_owner(&rig, "ses_quickchatmissing1"), "occipital");
    for (name, method, params) in [
        ("25-head-never-held.json", ops::SESSION_HEAD, json!({})),
        ("26-read-never-held.json", ops::SESSION_READ, read_params()),
    ] {
        let answer = samples.call(&rig, &unknown, name, method, params).await;
        eprintln!("{name}: {answer:?}");
    }

    let release = samples
        .reply(
            &rig,
            &owner_route,
            "27-owner-release.json",
            ops::SESSION_RELEASE,
            json!({}),
        )
        .await;
    assert!(
        matches!(release["state"].as_str(), Some("pending" | "deleted")),
        "{release}"
    );
    for (name, method, params) in [
        ("28-head-after-release.json", ops::SESSION_HEAD, json!({})),
        (
            "29-read-after-release.json",
            ops::SESSION_READ,
            read_params(),
        ),
    ] {
        let answer = samples.call(&rig, &route, name, method, params).await;
        eprintln!("{name}: {answer:?}");
    }
    rig.running.shutdown().await;
}
