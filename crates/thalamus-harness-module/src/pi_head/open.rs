//! Pi-only attachment endpoint and session-scoped transport credentials.
use super::*;
use crate::bridge::shim_v4::{self, Transport};
use crate::runner::{plan::HeadPlanSource, Runner};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, Request, Response, StatusCode};
use rand::RngCore;
use std::path::{Path, PathBuf};

pub trait Liveness: Send + Sync {
    fn attached(&self, session: &str);
    fn detached(&self, session: &str);
}

pub struct HealthLiveness(pub Arc<crate::health::Health>);
impl Liveness for HealthLiveness {
    fn attached(&self, session: &str) {
        self.0
            .session_for(session, json!({"runner":"thalamus-pi", "session":session}));
    }
    fn detached(&self, session: &str) {
        self.0.session_closed(session);
    }
}

/// 32 bytes from the operating system's generator, as 64 lowercase hex characters,
/// the same source as the bridge's launch tokens.
fn secret() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// Lengths are public. Black-box each accumulated difference so the compiler cannot
// replace this fixed-length comparison with a short-circuiting string comparison.
fn secret_eq(expected: &str, supplied: &str) -> bool {
    if expected.len() != supplied.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in expected.bytes().zip(supplied.bytes()) {
        difference = std::hint::black_box(difference | (a ^ b));
    }
    difference == 0
}

pub struct Endpoint {
    runner: Arc<Runner>,
    host: Arc<PiHeadHost>,
    source: Arc<dyn HeadPlanSource>,
    transport: Arc<Transport>,
    boot: String,
    sessions: Mutex<BTreeMap<String, String>>,
    /// Each attached session's plan tools, frozen from the plan's selections at its
    /// first open. Pi calls them through `/pi/tools/execute`.
    lanes: Mutex<BTreeMap<String, Arc<crate::native_tools::Lane>>>,
    liveness: Arc<dyn Liveness>,
}
impl Endpoint {
    pub fn new(
        runner: Arc<Runner>,
        host: Arc<PiHeadHost>,
        source: Arc<dyn HeadPlanSource>,
        liveness: Arc<dyn Liveness>,
    ) -> Arc<Self> {
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        host.set_liveness(liveness.clone());
        Arc::new(Self {
            runner,
            host,
            source,
            transport,
            boot: secret(),
            sessions: Mutex::new(BTreeMap::new()),
            lanes: Mutex::new(BTreeMap::new()),
            liveness,
        })
    }

    /// The session's tool lane, frozen on first use from the plan its attach applied.
    async fn lane(
        &self,
        reference: &str,
        session: &str,
    ) -> Result<Arc<crate::native_tools::Lane>, &'static str> {
        if let Some(lane) = self.lanes.lock().unwrap().get(session) {
            return Ok(lane.clone());
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        let provider = self.runner.plan_provider().ok_or("lane_disabled")?;
        let scope = record.launch.scope.clone().ok_or("lane_disabled")?;
        let lane = crate::native_tools::Lane::freeze(
            provider,
            self.host.ledger(),
            scope,
            &record.launch.selections,
        )
        .await
        .map_err(|_| "tool_catalog_unavailable")?;
        Ok(self
            .lanes
            .lock()
            .unwrap()
            .entry(session.into())
            .or_insert(lane)
            .clone())
    }

    /// The extension's report on installing an offered plan change. A verified install
    /// puts the change in effect, and the session's tool lane is frozen again from it on
    /// its next call, so new tools run and dropped ones don't.
    async fn confirm_surface(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let generation = value["generation"].as_u64().ok_or("invalid_request")?;
        let verified = value["verified"].as_bool().ok_or("invalid_request")?;
        let reason = value["reason"]
            .as_str()
            .filter(|reason| reason.len() <= 256 && !reason.chars().any(char::is_control))
            .unwrap_or("install_not_verified");
        let answer = self
            .runner
            .confirm_surface(reference, generation, verified, reason)
            .await
            .map_err(|_| "shim_unavailable")?;
        if verified {
            self.lanes.lock().unwrap().remove(session);
        }
        Ok(answer)
    }

    /// One plan tool call from Pi, run through the provider that serves it. The
    /// runner's committed lifetime is read first, so an ended session never reaches
    /// its provider, and a tool the owner's pending plan drops is refused.
    async fn tool(
        &self,
        reference: &str,
        session: &str,
        path: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let call = value["call_id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
            .ok_or("invalid_request")?;
        let lane = self.lane(reference, session).await?;
        if path == shim_v4::PI_TOOLS_CANCEL {
            lane.cancel(call).await;
            return Ok(json!({"accepted": true}));
        }
        let tool = value["tool"]
            .as_str()
            .filter(|tool| !tool.is_empty() && tool.len() <= 256)
            .ok_or("invalid_request")?;
        if !value["args"].is_object() {
            return Err("invalid_request");
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        if record.ended_reason.is_some() || record.expired_at.is_some() {
            return Err("session_not_served");
        }
        let withheld = self
            .transport
            .lifetime(reference)
            .map_err(|_| "shim_unavailable")?
            .map(|lifetime| lifetime.withheld)
            .unwrap_or_default();
        if withheld.iter().any(|withheld| withheld == tool) {
            return Ok(
                json!({"result": crate::native_tools::Outcome::ProviderError {
                    code: "tool_not_selected".into(),
                    message: "the session's pending plan no longer offers this tool".into(),
                    detail: Value::Null,
                }}),
            );
        }
        let handle = record.host.clone().ok_or("session_missing")?;
        let dispatch = |module: &str, pin: &str| {
            self.transport
                .record_call_dispatch(reference, call, module, pin)
                .map_err(|_| ())
        };
        let outcome = lane
            .execute_identified(
                crate::native_tools::NoticeTarget::Pi(self.host.clone(), record.key.clone()),
                handle,
                tool,
                crate::native_tools::CallIdentity {
                    tool_call_id: call,
                    call_key: call,
                    record: Some(&dispatch),
                },
                value["args"].clone(),
            )
            .await;
        Ok(json!({"result": outcome}))
    }

    pub async fn exchange(&self, token: &str, path: &str, value: Value) -> (StatusCode, Value) {
        if !shim_v4::pi_route(path) {
            return (StatusCode::NOT_FOUND, json!({"error":"unknown_route"}));
        }
        let session = value["session_id"].as_str().unwrap_or_default();
        let authorized = if path == shim_v4::PI_OPEN {
            secret_eq(&self.boot, token)
        } else {
            self.sessions
                .lock()
                .unwrap()
                .get(session)
                .is_some_and(|expected| secret_eq(expected, token))
        };
        if !authorized {
            return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        if value["protocol_version"] != 4
            || value["request_id"]
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .is_none()
            || session.is_empty()
            || session.len() > 1024
            || session.chars().any(char::is_control)
        {
            return (StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
        }
        let result = if path == shim_v4::PI_OPEN {
            self.open(value.clone()).await
        } else {
            let reference = cortexkit_role_llm_runner::session_ref(
                &cortexkit_role_llm_runner::SessionIdentity {
                    runner: "thalamus-pi",
                    harness: "pi",
                    session,
                },
            );
            self.request(&reference, session, path, value.clone()).await
        };
        if let Err(reason) = &result {
            // The extension retries some refusals silently, so the module names each one.
            tracing::warn!(target: "pi_head", %session, %path, %reason, "Pi head request refused");
        }
        let mut reply = result.unwrap_or_else(|reason| json!({"accepted":false,"reason":reason}));
        reply["protocol_version"] = json!(4);
        reply["request_id"] = value["request_id"].clone();
        (StatusCode::OK, reply)
    }

    async fn request(
        &self,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        match path {
            shim_v4::PI_PUSH_CLAIM => return self.push(reference, session, path, &value),
            // Pi has no event stream the runner follows, so the reports that can start or
            // end a run make it look again, as a state report does: a landed delivery,
            // and each batch of stored entries (a prompt's entry starts its run, a final
            // answer's entry ends it).
            shim_v4::PI_PUSH_LANDED => {
                let landed = self.push(reference, session, path, &value)?;
                self.runner.host_reported(reference).await;
                // The delivery is now bound to its message, so a start held for its
                // sender can go out, after the run it started.
                self.runner.settle_held_starts(reference);
                return Ok(landed);
            }
            shim_v4::PI_STATE => return self.state(reference, session, &value).await,
            // The same relay the OpenCode bridge serves: the account routing chose for
            // the session's active run, or null for the plugin's own choice.
            shim_v4::PI_ROUTING => {
                let choice = self.runner.route_account(reference, &value).await;
                return Ok(json!({"choice": choice}));
            }
            shim_v4::PI_MODEL => return self.model(reference, &value).await,
            shim_v4::PI_SURFACE => {
                return self
                    .runner
                    .run_start_surface(reference)
                    .await
                    .map_err(|_| "shim_unavailable")
            }
            shim_v4::PI_SURFACE_CONFIRM => {
                return self.confirm_surface(reference, session, &value).await
            }
            shim_v4::PI_SURFACE_DIVERGED => {
                self.runner
                    .surface_diverged(reference)
                    .await
                    .map_err(|_| "shim_unavailable")?;
                return Ok(json!({"accepted": true}));
            }
            shim_v4::PI_TOOLS_EXECUTE | shim_v4::PI_TOOLS_CANCEL => {
                return self.tool(reference, session, path, &value).await
            }
            shim_v4::PI_CUT_ACTIVATE | shim_v4::PI_CUT_CONFIRM => {
                // The cut requests are decoded strictly, so the transport's own fields
                // come off first.
                let mut value = value;
                if let Some(object) = value.as_object_mut() {
                    for field in ["protocol_version", "request_id", "session_id"] {
                        object.remove(field);
                    }
                }
                return self.runner.pi_cut_dispatch(reference, path, value).await;
            }
            shim_v4::WATCH => {}
            shim_v4::BATCH => {
                let stored = self.transport.request(reference, path, value).await?;
                self.runner.host_reported(reference).await;
                return Ok(stored);
            }
            _ => return self.transport.request(reference, path, value).await,
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        // Subscribe before reading the shared durable row. Host controls and runner
        // views use one sequence, but notify separate channels after committing.
        // Either notification makes the watch read the durable row again.
        let mut changes = self
            .host
            .watch_changes(&record.key, &SessionId(session.into()))
            .map_err(|_| "not_admitted")?;
        loop {
            tokio::select! {
                result = self.transport.request(reference, path, value.clone()) => return result,
                changed = changes.changed() => { changed.map_err(|_| "not_admitted")?; }
            }
        }
    }

    /// Pi's agent loop started or settled. The runner reads this as the host's state
    /// when it ends runs and offers queued deliveries.
    async fn state(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let state = match value["state"].as_str() {
            Some("busy") => HostState::Busy,
            Some("idle") => HostState::Idle,
            _ => return Err("invalid_request"),
        };
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        self.host
            .report_state(&record.key, &SessionId(session.into()), state, None, None)
            .map_err(|_| "not_admitted")?;
        self.runner.host_reported(reference).await;
        Ok(json!({}))
    }

    async fn model(&self, reference: &str, value: &Value) -> Result<Value, &'static str> {
        known_limits(&value["model"])?;
        let model: crate::pi_head::Model =
            serde_json::from_value(value["model"].clone()).map_err(|_| "invalid_request")?;
        self.runner
            .pi_model_selected(reference, &model)
            .await
            .map_err(|_| "shim_unavailable")?;
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        self.host
            .set_model(&record.key, model)
            .map_err(|_| "not_admitted")?;
        Ok(json!({}))
    }

    /// The extension's claim on a pushed delivery or interrupt, and its report of the
    /// entry Pi stored a claimed delivery as.
    fn push(
        &self,
        reference: &str,
        session: &str,
        path: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let id = value["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 1024)
            .ok_or("invalid_request")?;
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        let session = SessionId(session.into());
        if path == shim_v4::PI_PUSH_CLAIM {
            let claim = self
                .host
                .confirm_push(&record.key, &session, id)
                .map_err(|_| "not_admitted")?;
            return Ok(json!({"claim": claim.as_str()}));
        }
        let entry = value["entry_id"]
            .as_str()
            .filter(|entry| !entry.is_empty() && entry.len() <= 1024)
            .ok_or("invalid_request")?;
        self.host
            .land_push(&record.key, &session, id, entry)
            .map_err(|_| "pi_push_refused")?;
        Ok(json!({}))
    }

    async fn open(&self, value: Value) -> Result<Value, &'static str> {
        known_limits(&value["model"])?;
        let request: OpenRequest = serde_json::from_value(value).map_err(|_| "invalid_request")?;
        if !matches!(request.pi_version.as_str(), "1.3.0" | "1.4.0")
            || request.cwd.is_empty()
            || !Path::new(&request.cwd).is_absolute()
            || request.model.context_window == 0
            || request.model.model.provider.is_empty()
            || request.model.model.id.is_empty()
        {
            return Err("invalid_request");
        }
        let (reference, surface) = match self
            .runner
            .open_pi_head(&self.host, self.source.as_ref(), &request)
            .await
        {
            Ok(admitted) => admitted,
            Err(error) => {
                return Ok(json!({"accepted":false,"reason":error.code,"detail":error.detail}))
            }
        };
        if let Err(reason) = self
            .runner
            .pi_cut_on_open(
                &reference,
                crate::runner::pi_cut::CutOpen {
                    newest_compaction: request.newest_compaction.clone(),
                },
            )
            .await
        {
            return Ok(json!({"accepted":false,"reason":reason}));
        }
        let mut reply = self
            .transport
            .request(&reference, shim_v4::OPEN, json!({}))
            .await?;
        reply["system_text"] = surface["system_text"].clone();
        reply["tools"] = surface["tools"].clone();
        reply["surface_generation"] = surface["generation"].clone();
        let credential = self
            .sessions
            .lock()
            .unwrap()
            .entry(request.session_id.clone())
            .or_insert_with(secret)
            .clone();
        reply["session_token"] = json!(credential);
        self.liveness.attached(&request.session_id);
        Ok(reply)
    }

    async fn http(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
        let path = request.uri().path().to_owned();
        let token = request
            .headers()
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .unwrap_or_default()
            .to_owned();
        let result = if request.method() == hyper::Method::GET && path == shim_v4::WATCH {
            self.exchange(
                &token,
                &path,
                shim_v4::watch_query(request.uri().query().unwrap_or_default()),
            )
            .await
        } else if request.method() != hyper::Method::POST {
            (
                StatusCode::METHOD_NOT_ALLOWED,
                json!({"error":"method_not_allowed"}),
            )
        } else {
            match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                Limited::new(request.into_body(), 4 * 1024 * 1024).collect(),
            )
            .await
            {
                Ok(Ok(body)) => match serde_json::from_slice(&body.to_bytes()) {
                    Ok(value) => self.exchange(&token, &path, value).await,
                    Err(_) => (StatusCode::BAD_REQUEST, json!({"error":"invalid_request"})),
                },
                _ => (StatusCode::BAD_REQUEST, json!({"error":"invalid_request"})),
            }
        };
        Ok(Response::builder()
            .status(result.0)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(result.1.to_string())))
            .unwrap())
    }
}

/// Owns discovery and all accepted connections; dropping it invalidates the boot
/// endpoint and cancels pending long polls before the store closes.
pub struct Listener {
    task: tokio::task::JoinHandle<()>,
    discovery: PathBuf,
    published: Vec<u8>,
}
impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
        if std::fs::read(&self.discovery).ok().as_deref() == Some(self.published.as_slice()) {
            let _ = std::fs::remove_file(&self.discovery);
        }
    }
}

pub fn discovery_path() -> Result<PathBuf, crate::Error> {
    if let Some(path) = std::env::var_os("THALAMUS_HEAD_DISCOVERY_FILE") {
        return Ok(path.into());
    }
    let root = match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(root) => PathBuf::from(root),
        None => PathBuf::from(std::env::var_os("HOME").ok_or("HOME is missing")?)
            .join(".local/share/cortexkit"),
    };
    Ok(root.join("thalamus-pi-heads.json"))
}

fn publish(path: &Path, bytes: &[u8]) -> Result<(), crate::Error> {
    use std::io::Write;
    std::fs::create_dir_all(path.parent().ok_or("discovery path has no parent")?)?;
    let temporary = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let result = (|| -> Result<(), crate::Error> {
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        #[cfg(windows)]
        {
            // Set a protected owner-only ACL before putting any credential in the file.
            let status = std::process::Command::new("powershell.exe")
                .args(["-NoProfile", "-NonInteractive", "-Command", "$ErrorActionPreference='Stop'; $sid=[System.Security.Principal.WindowsIdentity]::GetCurrent().User; $acl=New-Object System.Security.AccessControl.FileSecurity; $acl.SetOwner($sid); $acl.SetAccessRuleProtection($true,$false); $rule=New-Object System.Security.AccessControl.FileSystemAccessRule($sid,'FullControl','Allow'); $acl.AddAccessRule($rule); Set-Acl -LiteralPath $env:THALAMUS_HEAD_ACL_PATH -AclObject $acl"])
                .env("THALAMUS_HEAD_ACL_PATH", &temporary).status()?;
            if !status.success() {
                return Err("discovery ACL failed".into());
            }
        }
        #[cfg(not(any(unix, windows)))]
        return Err("owner-only discovery unsupported".into());
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

pub async fn listen(endpoint: Arc<Endpoint>, discovery: PathBuf) -> Result<Listener, crate::Error> {
    let socket = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let origin = format!("http://{}", socket.local_addr()?);
    let published =
        serde_json::to_vec(&json!({"version":1,"origin":origin,"token":endpoint.boot}))?;
    publish(&discovery, &published)?;
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                result = socket.accept() => {
                    let Ok((stream, _)) = result else { break; };
                    let endpoint = endpoint.clone();
                    connections.spawn(async move {
                        let service = hyper::service::service_fn(move |request| endpoint.clone().http(request));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
                    });
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
    });
    Ok(Listener {
        task,
        discovery,
        published,
    })
}

/// A model is taken only with both of Pi's limits, so the runner never guesses a
/// window or an output cap.
fn known_limits(model: &Value) -> Result<(), &'static str> {
    if ["context_window", "max_output_tokens"]
        .iter()
        .all(|field| model[*field].as_u64().is_some_and(|limit| limit > 0))
    {
        Ok(())
    } else {
        Err("model_limits_unknown")
    }
}

#[cfg(test)]
mod tests;
