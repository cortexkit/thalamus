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
            liveness,
        })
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
        if path != shim_v4::WATCH {
            return self.transport.request(reference, path, value).await;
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

    async fn open(&self, value: Value) -> Result<Value, &'static str> {
        if !["context_window", "max_output_tokens"].iter().all(|field| {
            value["model"][*field]
                .as_u64()
                .is_some_and(|limit| limit > 0)
        }) {
            return Err("model_limits_unknown");
        }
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
        let mut reply = self
            .transport
            .request(&reference, shim_v4::OPEN, json!({}))
            .await?;
        reply["system_text"] = surface["system_text"].clone();
        reply["tools"] = surface["tools"].clone();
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

#[cfg(test)]
mod tests;
