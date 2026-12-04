//! Opt-in reader samples from the real-host move tests. No daemon or production binary
//! reads the recording switch; the tests use the same body encoders as the daemon routes.
use super::{agent_data, refusal_frame, Frame, FrameType, Serving};
use crate::{agent_streams::frame, runner::Runner};
use cortexkit_role_agent_data::{
    errors::{ErrorBody, RefusalCode},
    request::Request,
};
use serde_json::{json, Value};
use std::{io::Write, path::PathBuf, sync::Arc, time::Duration};
use subc_protocol::{Flags, Priority};

const SAMPLE_DIR: &str = "THALAMUS_TEST_AGENT_DATA_MOVE_SAMPLES_DIR";
const NAMED_SAMPLE_DIR: &str = "THALAMUS_TEST_AGENT_DATA_NAMED_MOVE_SAMPLES_DIR";

pub(crate) struct Samples {
    directory: Option<PathBuf>,
    named: bool,
}

impl Samples {
    pub(crate) fn new(ref_kind: &str, record: bool) -> Self {
        Self::move_refs(ref_kind, record, false)
    }

    pub(crate) fn move_refs(ref_kind: &str, record: bool, named: bool) -> Self {
        let variable = if named { NAMED_SAMPLE_DIR } else { SAMPLE_DIR };
        Self {
            directory: record
                .then(|| std::env::var_os(variable))
                .flatten()
                .map(|directory| {
                    let harness = ref_kind.strip_suffix("-session").unwrap();
                    assert!(matches!(harness, "opencode2" | "pi" | "claude-code"));
                    PathBuf::from(directory).join(harness)
                }),
            named,
        }
    }

    pub(crate) async fn call(
        &self,
        runner: &Arc<Runner>,
        request: Request,
        name: &str,
    ) -> Result<Value, ErrorBody> {
        // Keep archive requests to show their sourceCutId, and named requests to show
        // their original ref separately from the stream identifier in the reply.
        let restore = request.params().get("sourceCutId").is_some();
        self.record(runner, request, name, restore || self.named)
            .await
    }

    /// [`Self::call`], keeping the request body beside the reply whatever it carries, for
    /// a refusal a reader needs to see with the request that caused it.
    pub(crate) async fn call_with_request(
        &self,
        runner: &Arc<Runner>,
        request: Request,
        name: &str,
    ) -> Result<Value, ErrorBody> {
        self.record(runner, request, name, true).await
    }

    async fn record(
        &self,
        runner: &Arc<Runner>,
        request: Request,
        name: &str,
        with_request: bool,
    ) -> Result<Value, ErrorBody> {
        if with_request {
            self.write_request(name, &request);
        }
        let (reply, wire) = self.answer(runner, request).await;
        if let Some(wire) = wire {
            self.write(name, &wire.body);
        }
        reply
    }

    fn write_request(&self, name: &str, request: &Request) {
        if self.directory.is_some() {
            let body = json!({"method": request.op().method(), "params": request.params()});
            self.write(
                &format!("{name}-request"),
                &serde_json::to_vec(&body).unwrap(),
            );
        }
    }

    /// Host activity can outlast the terminal run notification. Record the successful
    /// prepare, not transient refusals while the host settles.
    pub(crate) async fn prepare(
        &self,
        runner: &Arc<Runner>,
        request: Request,
        name: &str,
    ) -> Value {
        if self.named {
            self.write_request(name, &request);
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let (reply, wire) = self.answer(runner, request.clone()).await;
            match reply {
                Ok(reply) => {
                    if let Some(wire) = wire {
                        self.write(name, &wire.body);
                    }
                    return reply;
                }
                Err(error)
                    if error.code == RefusalCode::Busy && tokio::time::Instant::now() < until =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("source prepare refused: {error:?}"),
            }
        }
    }

    pub(crate) async fn busy_idle(&self, runner: &Arc<Runner>, request: Request) {
        if self.named {
            self.write_request("busy-idle", &request);
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let (reply, wire) = self.answer(runner, request.clone()).await;
            let reply = reply.unwrap();
            if reply["refs"][0]["state"] == "idle" {
                if let Some(wire) = wire {
                    self.write("busy-idle", &wire.body);
                }
                return;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "source did not become idle: {reply}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn answer(
        &self,
        runner: &Arc<Runner>,
        request: Request,
    ) -> (Result<Value, ErrorBody>, Option<Frame>) {
        if self.directory.is_none() {
            return (runner.agent_data(request).await, None);
        }
        let (_ready, serving) = tokio::sync::watch::channel(Serving::Ready {
            runner: runner.clone(),
            events: None,
            restorer: None,
            #[cfg(feature = "test-support")]
            opencode2: None,
        });
        let wire = agent_data::answer(serving, &request_frame(), request)
            .await
            .unwrap();
        let reply = match wire.header.ty {
            FrameType::Response => {
                Ok(serde_json::from_slice::<Value>(&wire.body).unwrap()["result"].take())
            }
            FrameType::Error => Err(serde_json::from_slice(&wire.body).unwrap()),
            other => panic!("unexpected agent-data frame type: {other:?}"),
        };
        (reply, Some(wire))
    }

    pub(crate) fn held_write(&self, target: &str, refusal: &crate::runner::Refusal) {
        if self.directory.is_some() {
            let wire = refusal_frame(&request_frame(), refusal).unwrap();
            self.write(&format!("held-write-{target}"), &wire.body);
        }
    }

    /// Decode the runner-state frame that ends the sealed cut. Keep the header and a
    /// short view of the payload; never write opaque row strings or blobs (they can hold
    /// conversation or credentials).
    pub(crate) fn runner_state(&self, cut: &(u64, Vec<u8>), end: u64) {
        if self.directory.is_none() {
            return;
        }
        // The cut's starting offset is always a frame boundary, so decoding starts there.
        let mut decoder = frame::Decoder::new(cut.0);
        let frames = decoder.feed(&cut.1).unwrap();
        decoder.finish().unwrap();
        let state = frames.last().expect("the cut holds frames");
        assert_eq!(state.kind, frame::Kind::RunnerState);
        assert_eq!(state.end(), end);
        let index = usize::try_from(state.start - cut.0).unwrap();
        let bytes = &cut.1[index..];
        let payload: Value = serde_json::from_slice(&state.payload).unwrap();
        let session = [
            "harness",
            "session",
            "lineage",
            "lineage_no",
            "history_version",
            "render_seq",
        ]
        .into_iter()
        .filter_map(|field| Some((field.to_owned(), payload["session"].get(field)?.clone())))
        .collect::<serde_json::Map<_, _>>();
        let tables = payload["tables"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, table)| {
                let rows = table["rows"].as_array().unwrap();
                let row = rows
                    .first()
                    .unwrap()
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|cell| match cell {
                        Value::String(text) => json!(format!("<text: {} bytes>", text.len())),
                        Value::Object(_) => json!(format!(
                            "<blob: {} base64 bytes>",
                            cell["base64"].as_str().unwrap().len()
                        )),
                        _ => cell.clone(),
                    })
                    .collect::<Vec<_>>();
                (
                    name.clone(),
                    json!({"columns": table["columns"], "rows": [row], "row_count": rows.len()}),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let excerpt = json!({
            "startOffset": state.start, "endOffset": state.end(),
            "headerHex": bytes[..frame::HEADER_LEN].iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
            "kind": state.kind.name(), "payloadBytes": state.payload.len(),
            "payloadExcerpt": {"version": payload["version"], "session_ref": payload["session_ref"],
                "source": payload["source"], "session": session, "tables": tables}
        });
        self.write(
            "runner-state-frame",
            &serde_json::to_vec_pretty(&excerpt).unwrap(),
        );
    }

    fn write(&self, name: &str, body: &[u8]) {
        let directory = self.directory.as_ref().unwrap();
        let value: Value = serde_json::from_slice(body).unwrap();
        assert!(
            is_public(&value),
            "private data in {name}; nothing was written"
        );
        std::fs::create_dir_all(directory).unwrap();
        // A duplicate name means two test cases tried to supply the same sample.
        std::fs::File::create_new(directory.join(format!("{name}.json")))
            .and_then(|mut file| file.write_all(body))
            .unwrap_or_else(|error| panic!("write move sample {name}: {error}"));
    }
}

fn request_frame() -> Frame {
    Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        1,
        1,
        1,
        Vec::new(),
    )
    .unwrap()
}

fn is_public(value: &Value) -> bool {
    fn public_text(text: &str) -> bool {
        let text = text.to_ascii_lowercase();
        ![
            "@",
            "/home/",
            "/users/",
            "/root/",
            "/tmp/",
            "/private/",
            "account_id",
            "accountid",
            "account-id",
            "user_id",
            "userid",
        ]
        .iter()
        .any(|needle| text.contains(needle))
    }
    match value {
        Value::String(text) => public_text(text),
        Value::Array(values) => values.iter().all(is_public),
        Value::Object(fields) => fields
            .iter()
            .all(|(key, value)| public_text(key) && is_public(value)),
        _ => true,
    }
}
