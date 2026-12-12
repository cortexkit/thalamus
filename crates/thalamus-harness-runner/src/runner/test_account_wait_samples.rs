//! Opt-in recording of runner replies and subscription frames from the real-host account routing tests.

use std::{fs, path::Path, path::PathBuf, time::Duration};

use cortexkit_role_llm_runner::{
    run::{RunResult, RunStatus},
    send::SendReply,
    subscribe::SubscribeEvent,
};
use serde_json::{json, Value};

use super::{export::scrub_sample, subscribe::Subscription, Binding, Runner};

pub const RECORD_DIR: &str = "THALAMUS_RECORD_ACCOUNT_WAIT_SAMPLES_DIR";

pub enum State {
    WaitingForAccount,
    SignInNeeded,
}

pub fn assert_sign_in_awaits(status: &Value) {
    let wait = &status["awaits"];
    assert_eq!(wait["party"], "person", "{status}");
    assert_eq!(wait["person"], json!({"action":"sign_in"}), "{status}");
    assert!(wait["since_ms"].is_u64(), "{status}");
    assert!(wait.get("next_ms").is_none(), "{status}");
}

pub struct Recorder<'a> {
    runner: &'a Runner,
    binding: &'a Binding,
    scratch: &'a Path,
    directory: PathBuf,
    subscription: Subscription,
}

impl<'a> Recorder<'a> {
    /// Attach before sending the prompt: the account wait is a live event and cannot
    /// be recovered by subscribing after the run is already waiting.
    pub async fn subscribe(
        runner: &'a Runner,
        binding: &'a Binding,
        scratch: &'a Path,
    ) -> Option<Self> {
        let directory = std::env::var_os(RECORD_DIR)?;
        Some(Self {
            runner,
            binding,
            scratch,
            directory: Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../thalamus-harness-module"
            ))
            .join("../..")
            .join(directory),
            subscription: runner.subscribe(binding, &json!({})).await.unwrap(),
        })
    }

    pub async fn record(mut self, state: State, send_id: &str) {
        // The send reply names the run; run.status is queried by that ID and omits it.
        let send_body = self
            .dispatch("session.send_status", json!({"send_id": send_id}))
            .await;
        let _: SendReply = serde_json::from_str(&send_body).unwrap();
        let send: Value = serde_json::from_str(&send_body).unwrap();
        let run = &send["run_id"];
        assert!(run.is_string(), "expected a run id: {run}");
        let run_params = json!({"run_id": run});
        let status_body = self.dispatch("run.status", run_params.clone()).await;
        let _: RunStatus = serde_json::from_str(&status_body).unwrap();
        let status: Value = serde_json::from_str(&status_body).unwrap();

        let (name, expected_event) = match state {
            State::WaitingForAccount => {
                assert_eq!(status["state"], "active", "{status}");
                let awaits = &status["awaits"];
                assert_eq!(awaits["party"], "runner", "{status}");
                assert_eq!(
                    awaits["reason"], "account_selection_unavailable",
                    "{status}"
                );
                assert!(awaits["next_ms"].is_u64(), "{status}");
                (
                    "waiting-for-account",
                    json!({"type": "run_status", "awaits": awaits}),
                )
            }
            State::SignInNeeded => {
                assert_eq!(status["state"], "error", "{status}");
                assert_eq!(
                    status["error"]["provider_code"], "auth_required",
                    "{status}"
                );
                assert_sign_in_awaits(&status);
                let body = self.dispatch("run.result", run_params).await;
                let _: RunResult = serde_json::from_str(&body).unwrap();
                let result: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(&result["run_id"], run, "{result}");
                assert_eq!(result["state"], "error", "{result}");
                assert_eq!(result["error"], status["error"], "{result}");
                assert_eq!(result["awaits"], status["awaits"], "{result}");
                self.write("sign-in-needed", "run-result", body);
                (
                    "sign-in-needed",
                    json!({"type": "run_finished", "run_id": run, "reason": "error", "awaits": status["awaits"]}),
                )
            }
        };
        self.write(name, "run-status", status_body);

        let frame = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let frames = self
                    .runner
                    .next_events(&mut self.subscription)
                    .await
                    .unwrap();
                if let Some(frame) = frames
                    .into_iter()
                    .find(|frame| frame["event"] == expected_event)
                {
                    break frame;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the session did not publish {expected_event}"));
        let body = serde_json::to_string(&frame).unwrap();
        let _: SubscribeEvent = serde_json::from_str(&body).unwrap();
        self.write(name, "session-subscribe", body);

        if send != status {
            self.write(name, "session-send-status", send_body);
        }
    }

    async fn dispatch(&self, method: &str, params: Value) -> String {
        let request = json!({"method": method, "params": params}).to_string();
        Box::pin(self.runner.dispatch(self.binding, request.as_bytes()))
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    }

    fn write(&self, state: &str, op: &str, body: String) {
        let repo = fs::canonicalize(
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../thalamus-harness-module"
            ))
            .join("../.."),
        )
        .unwrap();
        let bytes = scrub_sample(body.into_bytes(), &repo, &[self.scratch]);
        fs::create_dir_all(&self.directory).unwrap();
        let name = format!("{}-{state}-{op}.json", self.binding.harness());
        fs::write(self.directory.join(name), bytes).unwrap();
    }
}
