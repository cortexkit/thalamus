//! Compare a privately launched OpenCode's default HTTP projection with its database rows.

use http_body_util::{BodyExt, Full};
use hyper::{body::Bytes, Method, Request};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use thalamus_harness_runner::runner::person_store::{OpenCodeChat, OpenCodeStore, RawMessage};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
const TOOL_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

struct Rig {
    _model: Child,
    host: Child,
    root: tempfile::TempDir,
    url: String,
    authorization: String,
    http: Client<HttpConnector, Full<Bytes>>,
}

#[derive(Deserialize)]
struct Reply<T> {
    data: T,
}

impl Rig {
    async fn start() -> Self {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let exe = PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE2_BIN").expect("run probes/zz-person-store.sh"),
        );
        let root = tempfile::tempdir().unwrap();
        let probe = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../probes/opencode");
        let fixture =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("src/runner/person_store_model.py");
        // Use the managed OpenCode tests' model, adding its required structured checkpoint.
        let mut model = Command::new("python3")
            .arg(fixture)
            .arg(&probe)
            .current_dir(&probe)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut model_lines = BufReader::new(model.stdout.take().unwrap()).lines();
        let model_port: u16 = model_lines
            .next_line()
            .await
            .unwrap()
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let model_url = format!("http://127.0.0.1:{model_port}");
        let config = root.path().join("opencode.json");
        let provider = |npm: &str, model: &str| {
            json!({
                "npm":npm, "name": "Loopback", "options":{"baseURL": format!("{model_url}/v1"), "apiKey":"fake"},
                "models":{(model): {"name":"Stand-in", "limit":{"context":32768,"output":1024},
                    "modalities":{"input":["text","image"],"output":["text"]}}},
            })
        };
        std::fs::write(
            &config,
            json!({
                "model":"claude/claude-sonnet-4-5", "enabled_providers":["claude","probe"],
                "provider": {"claude":provider("@ai-sdk/anthropic", "claude-sonnet-4-5"),
                    "probe":provider("@ai-sdk/openai-compatible", "probe")},
                "agents":{"compaction":{"model":"claude/claude-sonnet-4-5"}},
                "compaction":{"auto":false},
                "experimental":{"media_blob":true,"part_rows":true},
                "permission":"allow",
            })
            .to_string(),
        )
        .unwrap();
        let work = root.path().join("project");
        std::fs::create_dir_all(work.join("src")).unwrap();
        std::fs::write(work.join("fixture.png"), STANDARD.decode(TOOL_PNG).unwrap()).unwrap();
        let source: String = (0..180)
            .map(|i| format!("// synthetic test line {i}\n"))
            .collect();
        std::fs::write(work.join("src/search.rs"), source).unwrap();

        let mut cmd = Command::new(exe);
        cmd.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("SHELL", "/bin/sh")
            .env("OPENCODE_CONFIG", config)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
            .env("OPENCODE_FLAGS", "media_blob")
            .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
            .current_dir(&work)
            .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        for key in [
            "HOME",
            "TMPDIR",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "XDG_CACHE_HOME",
        ] {
            let dir = root.path().join(key);
            std::fs::create_dir(&dir).unwrap();
            cmd.env(key, dir);
        }
        let mut host = cmd.spawn().unwrap();
        let mut lines = BufReader::new(host.stdout.take().unwrap()).lines();
        let (url, password) = tokio::time::timeout(Duration::from_secs(30), async {
            let (mut url, mut password) = (None, None);
            loop {
                let line = lines
                    .next_line()
                    .await
                    .unwrap()
                    .expect("OpenCode exited before reporting its address");
                if let Some(value) = line.strip_prefix("server listening on http://127.0.0.1:") {
                    let port: u16 = value.trim().parse().unwrap();
                    url = Some(format!("http://127.0.0.1:{port}"));
                } else if let Some(value) = line.strip_prefix("server password ") {
                    password = Some(value.to_owned());
                }
                if let (Some(url), Some(password)) = (&url, &password) {
                    break (url.clone(), password.clone());
                }
            }
        })
        .await
        .expect("OpenCode did not publish its address and password");
        Self {
            _model: model,
            host,
            root,
            url,
            authorization: format!("Basic {}", STANDARD.encode(format!("opencode:{password}"))),
            http: Client::builder(TokioExecutor::new()).build_http(),
        }
    }

    async fn request(&self, method: Method, url: &str, body: Option<Value>) -> Bytes {
        let request = Request::builder()
            .method(method.clone())
            .uri(url)
            .header("authorization", &self.authorization)
            .header("content-type", "application/json")
            .body(Full::new(
                body.map(|value| value.to_string().into())
                    .unwrap_or_default(),
            ))
            .unwrap();
        let response = self
            .http
            .request(request)
            .await
            .unwrap_or_else(|e| panic!("{method} {url}: {e}"));
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert!(
            status.is_success(),
            "{method} {url}: {status}, {}",
            String::from_utf8_lossy(&bytes)
        );
        bytes
    }

    async fn post(&self, path: &str, body: Value) -> Bytes {
        self.request(Method::POST, &format!("{}{path}", self.url), Some(body))
            .await
    }

    async fn get(&self, path: &str) -> Bytes {
        self.request(Method::GET, &format!("{}{path}", self.url), None)
            .await
    }

    async fn wait(&self, session: &str) {
        self.post(
            &format!("/api/experimental/session/{session}/wait"),
            json!({}),
        )
        .await;
    }

    fn database(&self) -> PathBuf {
        self.root.path().join("XDG_DATA_HOME/opencode/opencode.db")
    }

    async fn stop(&mut self) {
        let pid = self.host.id().expect("server process");
        let status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await
            .unwrap();
        assert!(status.success());
        tokio::time::timeout(Duration::from_secs(15), self.host.wait())
            .await
            .unwrap()
            .unwrap();
    }
}

fn read_pages(chat: &OpenCodeChat) -> Vec<RawMessage> {
    let mut result = Vec::<RawMessage>::new();
    loop {
        let after = result.last().map(|message| message.id.as_str());
        let page = chat.raw_after(after, 3).unwrap().unwrap();
        assert!(page.rows.len() <= 3);
        result.extend(page.rows);
        if !page.has_more {
            return result;
        }
    }
}

async fn compare(
    rig: &Rig,
    address: &str,
    chat: &OpenCodeChat,
) -> (HashMap<String, String>, usize) {
    let response = rig
        .get(&format!("{address}/message?order=asc&limit=200"))
        .await;
    let http: Reply<Vec<&RawValue>> = serde_json::from_slice(&response).unwrap();
    let rows = read_pages(chat);
    assert_eq!(rows.len(), http.data.len());
    let mut settled = HashMap::new();
    let mut unfinished = 0;
    for (row, http) in rows.iter().zip(http.data) {
        let value: Value = serde_json::from_str(http.get()).unwrap();
        assert_eq!(value["id"], row.id);
        assert_eq!(value["type"], row.kind);
        if !row.finished {
            unfinished += 1;
            println!("not comparing unfinished {} ({})", row.id, row.kind);
            continue;
        }
        assert_eq!(
            row.json.as_deref().unwrap(),
            http.get(),
            "HTTP list row {} ({})",
            row.id,
            row.kind
        );
        let response = rig.get(&format!("{address}/message/{}", row.id)).await;
        let http: Reply<&RawValue> = serde_json::from_slice(&response).unwrap();
        let by_id = chat.raw_messages(&[&row.id]).unwrap().pop().unwrap();
        assert_eq!(&by_id, row);
        assert_eq!(
            by_id.json.as_deref().unwrap(),
            http.data.get(),
            "HTTP single row {} ({})",
            row.id,
            row.kind
        );
        settled.insert(row.id.clone(), row.json.clone().unwrap());
    }
    (settled, unfinished)
}

async fn compare_streaming_reply(rig: &Rig, store: &OpenCodeStore, version: &str) {
    let response = rig
        .post(
            "/api/session",
            json!({"title":"Streaming parity test",
        "model":{"id":"probe","providerID":"probe"}}),
        )
        .await;
    let info: Reply<Value> = serde_json::from_slice(&response).unwrap();
    let session = info.data["id"].as_str().unwrap();
    let address = format!("/api/session/{session}");
    let chat = store.chat(session);
    // The stand-in sends the first text immediately and the remaining words in
    // separate chunks, so the assistant exists in SQLite before it is settled.
    rig.post(&format!("{address}/prompt"), json!({"text":"SLOW_STREAM"}))
        .await;
    let unfinished = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(message) = chat.newest().unwrap() {
                if message.kind == "assistant" && !message.finished {
                    break message;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("assistant not stored while the provider was streaming");
    let (_, skipped) = compare(rig, &address, &chat).await;
    assert_eq!(skipped, 1);
    rig.wait(session).await;
    let settled = chat.raw_messages(&[&unfinished.id]).unwrap().pop().unwrap();
    assert!(
        settled.finished,
        "the streaming reply must finish under its original id"
    );
    let answer = rig
        .get(&format!("{address}/message/{}", unfinished.id))
        .await;
    let single: Reply<&RawValue> = serde_json::from_slice(&answer).unwrap();
    assert_eq!(settled.json.as_deref().unwrap(), single.data.get());
    if version == "2.7.0" {
        let response = rig.post(&format!("{address}/fork"), json!({})).await;
        let fork: Reply<Value> = serde_json::from_slice(&response).unwrap();
        let fork = store.chat(fork.data["id"].as_str().unwrap());
        assert_eq!(
            fork.info().unwrap().unwrap().fork.unwrap().session_id,
            session
        );
        let numbered = |chat: &OpenCodeChat| {
            let rows = read_pages(chat)
                .into_iter()
                .map(|row| serde_json::from_str::<Value>(&row.json.unwrap()).unwrap())
                .collect::<Vec<_>>();
            crate::runner::compaction::map_numbered_rows(
                "opencode2",
                &rows,
                &Default::default(),
                1,
                0,
            )
            .unwrap()
            .0
        };
        let original = numbered(&chat);
        let copied = numbered(&fork);
        assert!(!original.is_empty());
        assert_eq!(copied.len(), original.len());
        for (original, copied) in original.iter().zip(copied.iter()) {
            assert_ne!(
                copied.mid, original.mid,
                "OpenCode gives copied rows new message IDs"
            );
            assert_eq!(
                copied.digest, original.digest,
                "their compaction content is unchanged"
            );
        }
        println!("OpenCode {version}: {} native fork entries have different message IDs and matching compaction digests", copied.len());
    }
}

#[tokio::test]
#[ignore = "needs a checksummed Linux OpenCode binary; run probes/zz-person-store.sh"]
async fn real_person_store_matches_http_before_and_after_shutdown() {
    let version = std::env::var("THALAMUS_PERSON_STORE_VERSION").expect("set the staged version");
    let mut rig = Rig::start().await;
    let answer = rig
        .post("/api/session", json!({"title":"Store parity test", "model":{"providerID":"claude","id":"claude-sonnet-4-5"}}))
        .await;
    let info: Reply<Value> = serde_json::from_slice(&answer).unwrap();
    let session = info.data["id"].as_str().unwrap();
    let address = format!("/api/session/{session}");
    let prompt = format!("{address}/prompt");
    let store = OpenCodeStore::open(&rig.database())
        .unwrap_or_else(|e| panic!("{}: {e}", rig.database().display()));
    let chat = store.chat(session);
    compare_streaming_reply(&rig, &store, &version).await;

    rig.post(
        &prompt,
        json!({"text":"THINK_SIGNED:PERSON_STORE", "files":[
            {"uri":format!("data:image/png;base64,{PNG}"),"name":"person.png"},
            {"uri":"data:text/plain;base64,YXR0YWNoZWQgdGV4dAo=","name":"note.txt"},
        ]}),
    )
    .await;
    rig.wait(session).await;

    rig.post(&prompt, json!({"text":"CALL_TOOL:bash"})).await;
    rig.wait(session).await;
    rig.post(
        &format!("{address}/model"),
        json!({"model":{"id":"probe","providerID":"probe"}}),
    )
    .await;
    rig.post(&prompt, json!({"text":"TOOL_MEDIA_SAMPLE"})).await;
    rig.wait(session).await;
    rig.post(
        &format!("{address}/model"),
        json!({"model":{"id":"claude-sonnet-4-5","providerID":"claude"}}),
    )
    .await;
    rig.post(&prompt, json!({"text":"PERSON_STORE_MISSING_TOOL"}))
        .await;
    rig.wait(session).await;
    rig.post(
        &prompt,
        json!({"text":"Please prepare to summarize the conversation."}),
    )
    .await;
    rig.wait(session).await;
    rig.post(&format!("{address}/compact"), json!({})).await;
    rig.wait(session).await;
    let compact = read_pages(&chat)
        .into_iter()
        .filter(|row| row.kind == "compaction")
        .collect::<Vec<_>>();
    let completed = chat
        .latest_compaction()
        .unwrap()
        .unwrap_or_else(|| panic!("expected a completed compaction, got {compact:?}"));
    assert!(
        completed.keep_id.is_some(),
        "expected a compaction with a kept tail"
    );
    rig.post(
        &prompt,
        json!({"text":"This prompt will be staged for undo."}),
    )
    .await;
    rig.wait(session).await;
    let all = read_pages(&chat);
    let undo = all
        .iter()
        .rev()
        .find(|row| row.kind == "user")
        .unwrap()
        .id
        .clone();
    let before = chat.change_mark().unwrap();
    rig.post(
        &format!("{address}/revert/stage"),
        json!({"messageID":undo,"files":false}),
    )
    .await;
    assert_eq!(
        chat.info().unwrap().unwrap().staged_undo.as_deref(),
        Some(undo.as_str())
    );
    assert_ne!(before, chat.change_mark().unwrap());
    assert_eq!(
        all,
        read_pages(&chat),
        "staging undo must not change the message projection"
    );

    let (settled, skipped) = compare(&rig, &address, &chat).await;
    assert_eq!(skipped, 0);
    assert!(all.iter().any(|row| row.kind == "model-switched"));
    assert!(all
        .iter()
        .any(|row| row.kind == "assistant"
            && row.json.as_deref().unwrap().contains("SIG_PERSON_STORE")));
    assert!(all.iter().any(|row| row.kind == "user"
        && row.json.as_deref().unwrap().contains("person.png")
        && row.json.as_deref().unwrap().contains("note.txt")));
    let parts: Vec<Value> = all
        .iter()
        .filter(|row| row.kind == "assistant")
        .flat_map(|row| {
            serde_json::from_str::<Value>(row.json.as_deref().unwrap()).unwrap()["content"]
                .as_array()
                .unwrap()
                .clone()
        })
        .collect();
    assert!(parts
        .iter()
        .any(|part| part["type"] == "tool" && part["state"]["status"] == "completed"));
    assert!(
        parts
            .iter()
            .any(|part| part["id"] == "call_person_store_missing"
                && part["type"] == "tool"
                && part["state"]["status"] == "error"),
        "expected the missing-file read to fail: {parts:?}"
    );
    assert!(
        parts.iter().any(
            |part| part["state"]["content"].as_array().is_some_and(|items| {
                items.iter().any(|item| {
                    item["uri"]
                        .as_str()
                        .is_some_and(|uri| uri.starts_with("data:image/png;base64,"))
                })
            })
        ),
        "the read tool must return picture bytes"
    );

    let context = rig.get(&format!("{address}/context")).await;
    let context: Reply<Vec<Value>> = serde_json::from_slice(&context).unwrap();
    let mut context_checked = 0;
    let mut context_exceptions = 0;
    assert!(context.data.iter().any(|value| value["id"] == undo));
    for row in context.data {
        if row["type"] == "compaction" && row["metadata"]["keepID"].is_string() {
            context_exceptions += 1;
            continue;
        }
        assert_eq!(
            row,
            serde_json::from_str::<Value>(&settled[row["id"].as_str().unwrap()]).unwrap()
        );
        context_checked += 1;
    }

    rig.stop().await;
    drop(chat);
    drop(store);
    let offline = OpenCodeStore::open(&rig.database()).unwrap().chat(session);
    let offline_rows = read_pages(&offline);
    assert_eq!(offline_rows, all);
    for row in &offline_rows {
        assert_eq!(row.json.as_deref().unwrap(), settled[&row.id]);
        assert_eq!(
            offline.raw_messages(&[&row.id]).unwrap().as_slice(),
            std::slice::from_ref(row)
        );
    }
    println!("OpenCode {version}: {} byte-identical rows by list and id live and offline; {context_checked} context rows, {context_exceptions} rebuilt compactions, one unfinished reply skipped then compared once settled", settled.len());
}
