//! NDJSON ACP over the owned agent's stdio. Only cancellation writes while a request
//! is in flight: a second prompt would let the agent end the first RPC early.

use super::prompt_text;
use crate::claude_code::process::{ChildStdin, ChildStdout};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

const STARTUP: Duration = Duration::from_secs(30);
const MAX_FRAME: usize = 16 * 1024 * 1024;
/// The agent is gone: its connection closed, or the process that serves the session ended
/// under it.
pub(super) const STDOUT_CLOSED: &str = "Antigravity ACP stdout closed";
/// What the agent's front process answers a prompt with when the process that serves the
/// session ended (measured on 1.5.29 and 1.6.1).
const SESSION_PROCESS_EXITED: &str =
    "The Antigravity process serving this session exited unexpectedly";

pub(super) enum Auth<'a> {
    Gateway {
        url: &'a str,
        header: &'a str,
        secret: &'a str,
    },
    OauthPersonal,
}

struct Read<R = ChildStdout> {
    stdout: BufReader<R>,
    id: u64,
    /// The start of a frame whose end hasn't come yet.
    partial: Vec<u8>,
    /// Frames read while no request ran, for the next one to take.
    early: VecDeque<Vec<u8>>,
}

impl<R: AsyncRead + Unpin> Read<R> {
    fn new(stdout: R) -> Self {
        Self {
            stdout: BufReader::new(stdout),
            id: 0,
            partial: Vec::new(),
            early: VecDeque::new(),
        }
    }

    async fn frame(&mut self) -> Result<Vec<u8>, String> {
        if let Some(early) = self.early.pop_front() {
            return Ok(early);
        }
        self.new_frame().await
    }

    /// Nothing is lost when this is given up half way.
    async fn new_frame(&mut self) -> Result<Vec<u8>, String> {
        frame(&mut self.stdout, &mut self.partial).await?;
        Ok(std::mem::take(&mut self.partial))
    }

    /// Wait until the agent has closed its output. What it still writes before that is kept.
    async fn closed(&mut self) {
        loop {
            match self.new_frame().await {
                Ok(frame) => self.early.push_back(frame),
                Err(error) if error == STDOUT_CLOSED => return,
                // The connection is no good any more, but that doesn't say the agent is gone.
                Err(_) => std::future::pending().await,
            }
        }
    }
}

pub(super) struct Connection {
    read: Mutex<Read>,
    stdin: Mutex<Option<ChildStdin>>,
}

impl Connection {
    pub fn new(stdin: ChildStdin, stdout: ChildStdout) -> Self {
        Self {
            read: Mutex::new(Read::new(stdout)),
            stdin: Mutex::new(Some(stdin)),
        }
    }

    pub async fn close(&self) {
        self.stdin.lock().await.take();
    }

    /// Wait until the agent is gone, while no request runs.
    pub async fn closed(&self) {
        self.read.lock().await.closed().await;
    }

    async fn send(&self, message: Value) -> Result<(), String> {
        let mut bytes = serde_json::to_vec(&message).map_err(|error| error.to_string())?;
        bytes.push(b'\n');
        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or("Antigravity ACP input is closed")?;
        // An agent that went away reads nothing any more.
        let failed = |error: std::io::Error| match error.kind() {
            std::io::ErrorKind::BrokenPipe => STDOUT_CLOSED.to_owned(),
            _ => error.to_string(),
        };
        stdin.write_all(&bytes).await.map_err(failed)?;
        stdin.flush().await.map_err(failed)
    }

    pub async fn open(
        &self,
        cwd: &Path,
        version: &str,
        auth: Auth<'_>,
        native: Option<uuid::Uuid>,
    ) -> Result<uuid::Uuid, String> {
        tokio::time::timeout(STARTUP, self.open_inner(cwd, version, auth, native))
            .await
            .map_err(|_| "Antigravity ACP startup timed out".to_owned())?
    }

    async fn open_inner(
        &self,
        cwd: &Path,
        version: &str,
        auth: Auth<'_>,
        native: Option<uuid::Uuid>,
    ) -> Result<uuid::Uuid, String> {
        let capabilities = match auth {
            Auth::Gateway { .. } => json!({"auth":{"_meta":{"gateway":true}}}),
            Auth::OauthPersonal => json!({}),
        };
        let hello = self
            .call(
                "initialize",
                json!({
                    "protocolVersion":1,
                    "clientCapabilities":capabilities,
                    "clientInfo":{"name":"ck-thalamus-harness","version":env!("CARGO_PKG_VERSION")},
                }),
                None,
                |_| {},
            )
            .await?;
        if hello["protocolVersion"] != 1 || hello["agentInfo"]["version"] != version {
            return Err("Antigravity ACP version is not supported".into());
        }
        let credentials = match auth {
            Auth::Gateway {
                url,
                header,
                secret,
            } => json!({
                "methodId":"gateway", "_meta":{"gateway":{"baseUrl":url,"headers":{(header):secret}}},
            }),
            Auth::OauthPersonal => json!({"methodId":"oauth-personal"}),
        };
        if !hello["authMethods"].as_array().is_some_and(|methods| {
            methods
                .iter()
                .any(|method| method["id"] == credentials["methodId"])
        }) {
            return Err("Antigravity ACP did not advertise the required sign-in method".into());
        }
        self.call("authenticate", credentials, None, |_| {}).await?;
        let mut params = json!({
            "cwd": cwd.to_str().ok_or("Antigravity ACP needs a UTF-8 working directory")?,
            // ACP requires the array, but an inline server would override the
            // private file's timeout and eager-tool settings.
            "mcpServers":[],
        });
        let method = if let Some(native) = native {
            params["sessionId"] = json!(native);
            "session/resume"
        } else {
            "session/new"
        };
        let opened = self.call(method, params, None, |_| {}).await?;
        let id = opened["sessionId"]
            .as_str()
            .and_then(|id| id.parse().ok())
            .ok_or("Antigravity ACP returned an invalid session id")?;
        if native.is_some_and(|native| native != id) {
            return Err("Antigravity ACP resumed a different session".into());
        }
        Ok(id)
    }

    /// Give the agent the user message made of `content`, with none of its words left for a
    /// command of the agent's own ([`prompt_text`]).
    pub async fn prompt(
        &self,
        native: uuid::Uuid,
        mut content: Vec<Value>,
        sent: &tokio::sync::Notify,
        updates: impl FnMut(Value) + Send,
    ) -> Result<Value, String> {
        for part in &mut content {
            if let Some(text) = part["text"].as_str() {
                part["text"] = json!(prompt_text::to_agent(text));
            }
        }
        self.exchange(
            "session/prompt",
            json!({"sessionId":native,"prompt":content}),
            Some(native),
            Some(sent),
            updates,
        )
        .await
    }

    pub async fn cancel(&self, native: uuid::Uuid) -> Result<(), String> {
        self.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":native}}))
            .await
    }

    async fn call(
        &self,
        method: &str,
        params: Value,
        session: Option<uuid::Uuid>,
        update: impl FnMut(Value) + Send,
    ) -> Result<Value, String> {
        self.exchange(method, params, session, None, update).await
    }

    async fn exchange(
        &self,
        method: &str,
        params: Value,
        session: Option<uuid::Uuid>,
        sent: Option<&tokio::sync::Notify>,
        mut update: impl FnMut(Value) + Send,
    ) -> Result<Value, String> {
        let mut read = self.read.lock().await;
        read.id += 1;
        let id = read.id;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await?;
        if let Some(sent) = sent {
            sent.notify_one();
        }
        loop {
            let bytes = read.frame().await?;
            let mut message: Value = serde_json::from_slice(&bytes)
                .map_err(|_| "Antigravity ACP returned a malformed JSON frame")?;
            if message["jsonrpc"] != "2.0" {
                return Err("Antigravity ACP returned a non-JSON-RPC frame".into());
            }
            let matches_session = session.is_some_and(|id| {
                message["params"]["sessionId"]
                    .as_str()
                    .and_then(|s| s.parse::<uuid::Uuid>().ok())
                    == Some(id)
            });
            if let Some(callback) = message["method"].as_str() {
                if let Some(callback_id) = message.get("id") {
                    let reply = match callback {
                        "session/request_permission" => json!({"jsonrpc":"2.0","id":callback_id,
                            "result":permission(&message["params"], matches_session)}),
                        _ => json!({"jsonrpc":"2.0","id":callback_id,
                            "error":{"code":-32601,"message":"ACP client method is not supported"}}),
                    };
                    self.send(reply).await?;
                } else if callback == "session/update" && matches_session {
                    update(message["params"]["update"].take());
                }
                continue;
            }
            if message["id"].as_u64() != Some(id) {
                return Err("Antigravity ACP response did not match its request".into());
            }
            if let Some(result) = message.get_mut("result") {
                return Ok(result.take());
            }
            if message["error"]["message"] == SESSION_PROCESS_EXITED {
                return Err(STDOUT_CLOSED.into());
            }
            // Do not surface remote error text: some sign-in failures can include headers.
            let code = message["error"]["code"].as_i64().unwrap_or(-32603);
            return Err(format!("Antigravity ACP {method} failed (code {code})"));
        }
    }
}

fn permission(params: &Value, matches_session: bool) -> Value {
    let name = params["toolCall"]["name"].as_str().unwrap_or_default();
    // The pinned release names eager MCP tools mcp_<server>_<tool>. This is the
    // private server; its token and the runner's selected tool list gate dispatch.
    let approved = matches_session
        && (name.starts_with("mcp_thalamus_")
            || matches!(name, "list_resources" | "read_resource"));
    let kind = if approved {
        "allow_once"
    } else {
        "reject_once"
    };
    if let Some(id) = params["options"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|option| option["kind"] == kind)
        .and_then(|option| option["optionId"].as_str())
    {
        json!({"outcome":{"outcome":"selected","optionId":id}})
    } else {
        json!({"outcome":{"outcome":"cancelled"}})
    }
}

/// Read on until `bytes` is a whole frame.
async fn frame(
    reader: &mut (impl AsyncBufRead + Unpin),
    bytes: &mut Vec<u8>,
) -> Result<(), String> {
    loop {
        let available = reader.fill_buf().await.map_err(|error| error.to_string())?;
        if available.is_empty() {
            return Err(STDOUT_CLOSED.into());
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |at| at + 1);
        if bytes.len() + take > MAX_FRAME {
            return Err("Antigravity ACP frame exceeds the size limit".into());
        }
        bytes.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod reading_tests {
    use super::*;

    /// Waiting for the agent to go away takes nothing from the next request, whether a frame
    /// came whole or in two pieces with the wait given up in between.
    #[tokio::test]
    async fn waiting_for_the_agents_end_keeps_what_it_still_writes() {
        let (mut agent, ours) = tokio::io::duplex(64);
        let mut read = Read::new(ours);
        for piece in ["{\"n\":1}\n{\"n\"", ":2}\n"] {
            agent.write_all(piece.as_bytes()).await.unwrap();
            let waited = tokio::time::timeout(Duration::from_millis(50), read.closed()).await;
            assert!(waited.is_err(), "the agent still runs");
        }
        assert_eq!(read.frame().await.unwrap(), b"{\"n\":1}\n");
        drop(agent);
        let waited = tokio::time::timeout(Duration::from_secs(5), read.closed()).await;
        assert!(waited.is_ok(), "the agent's end wasn't noticed");
        assert_eq!(read.frame().await.unwrap(), b"{\"n\":2}\n");
        assert_eq!(read.frame().await.unwrap_err(), STDOUT_CLOSED);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn antigravity_acp_rejects_a_release_other_than_the_configured_one() {
        let mut fake = tokio::process::Command::new("python3");
        fake.args(["-c", r#"
import json, sys
request = json.loads(sys.stdin.readline())
assert request['method'] == 'initialize'
print(json.dumps({'jsonrpc':'2.0', 'id':request['id'], 'result':{'protocolVersion':1, 'agentInfo':{'version':'1.5.29'}, 'authMethods':[{'id':'oauth-personal'}]}}), flush=True)
assert not sys.stdin.readline(), 'must not authenticate a mismatched release'
"#])
            .stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).kill_on_drop(true);
        let mut child = fake.spawn().unwrap();
        let client = Connection::new(child.stdin.take().unwrap(), child.stdout.take().unwrap());
        let error = client
            .open(
                Path::new("/private/workspace"),
                "1.6.1",
                Auth::OauthPersonal,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error, "Antigravity ACP version is not supported");
        client.close().await;
        assert!(child.wait().await.unwrap().success());
    }

    #[tokio::test]
    async fn antigravity_fallback_authenticates_to_a_native_stand_in_without_gateway_metadata() {
        // The stand-in asserts what reaches the native auth method. It has no network
        // or credential code and deliberately does not advertise gateway auth.
        let mut fake = tokio::process::Command::new("python3");
        fake.args(["-c", r#"
import json, sys
def exchange(method, result):
    request = json.loads(sys.stdin.readline())
    assert request['method'] == method, request
    print(json.dumps({'jsonrpc':'2.0', 'id':request['id'], 'result':result}), flush=True)
    return request['params']
assert exchange('initialize', {'protocolVersion':1, 'agentInfo':{'version':'1.5.29'}, 'authMethods':[{'id':'oauth-personal'}]})['clientCapabilities'] == {}
assert exchange('authenticate', {}) == {'methodId':'oauth-personal'}
session = exchange('session/new', {'sessionId':'11111111-1111-4111-8111-111111111111'})
assert session == {'cwd':'/private/workspace', 'mcpServers':[]}
"#])
            .stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).kill_on_drop(true);
        let mut child = fake.spawn().unwrap();
        let client = Connection::new(child.stdin.take().unwrap(), child.stdout.take().unwrap());
        let opened = client
            .open(
                Path::new("/private/workspace"),
                "1.5.29",
                Auth::OauthPersonal,
                None,
            )
            .await
            .unwrap();
        assert_eq!(opened.to_string(), "11111111-1111-4111-8111-111111111111");
        assert!(child.wait().await.unwrap().success());
    }
}
