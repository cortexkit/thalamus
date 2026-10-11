use crate::{
    cli,
    core_client::{spawn_drainer, SubcCoreClient},
    health::Health,
    management::{self, Request, SharedLedger},
    Error, MODULE_ID,
};
use cortexkit_store::SqliteStore;
use cortexkit_store_types::StorageDescriptor;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::{
    manifest::*,
    session::{HealthStatus, ModuleControlRequest, ModuleControlResponse},
    ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    PROTOCOL_VERSION,
};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness::ledger::{HoldLimit, Ledger};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
};

const HELLO_TIMEOUT: Duration = Duration::from_secs(30);
const QUEUE_CAPACITY: usize = 64;
const MAX_REQUEST_BYTES: usize = 64 * 1024;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn manifest(nonce: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: "harness.describe".into(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                ManagementOperation {
                    name: "harness.deliver".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
            ],
            config_schema: serde_json::json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }])
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: true,
            },
            vault_grants: vec![],
            identity: IdentityBinding {
                requires: vec![],
                optional: vec![],
            },
        }))
        .provenance(Some(cli::provenance(nonce)))
        .build()
}
fn flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

pub async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    nonce: Option<&subc_os::LaunchNonce>,
) -> Result<ModuleHelloAckBody, Error> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest(nonce.map(|n| n.source())),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: Some(vec![
            subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK.into()
        ]),
        launch_nonce: nonce.map(|n| n.value().to_owned()),
    })?;
    let hello = Frame::build(FrameType::Hello, flags(), 0, 0, 1, body)?;
    tokio::time::timeout(HELLO_TIMEOUT, async {
        write_frame(stream, &hello).await?;
        let frame = read_frame(stream)
            .await?
            .ok_or("daemon closed before HELLO_ACK")?;
        match frame.header.ty {
            FrameType::HelloAck => Ok(serde_json::from_slice(&frame.body)?),
            FrameType::Error => {
                let error: ErrorBody = serde_json::from_slice(&frame.body)?;
                Err(format!("HELLO refused: {} — {}", error.code, error.message).into())
            }
            other => Err(format!("expected HELLO_ACK, got {other:?}").into()),
        }
    })
    .await
    .map_err(|_| "HELLO_ACK timed out")?
}

pub fn open_ledger(
    ack: &ModuleHelloAckBody,
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    let descriptor: StorageDescriptor = serde_json::from_value(
        ack.storage
            .clone()
            .ok_or("HELLO_ACK has no storage descriptor")?,
    )?;
    if descriptor.module_id != MODULE_ID {
        return Err("storage descriptor belongs to another module".into());
    }
    let root = match &descriptor.backend {
        cortexkit_store_types::StorageBackend::Sqlite { path } => PathBuf::from(path)
            .parent()
            .ok_or("store path has no parent")?
            .to_path_buf(),
        _ => return Err("harness ledger requires sqlite storage".into()),
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor)?);
    let mut ledger = Ledger::open(store.clone(), HoldLimit(60_000))?;
    ledger.restart_sweep(crate::now())?;
    Ok((store, Arc::new(Mutex::new(ledger)), root))
}

pub async fn run(connection_file_path: PathBuf) -> Result<(), Error> {
    // Both module HELLO and SDK consumer authentication use subc_os::launch_nonce().
    // It caches the daemon's secret because the inherited pipe is readable only once.
    let nonce = subc_os::launch_nonce()?;
    let connection = connection_file::read(&connection_file_path)?;
    let endpoint = connection
        .endpoints
        .first()
        .ok_or("connection file has no endpoints")?;
    let mut stream = tokio::time::timeout(
        HELLO_TIMEOUT,
        TcpStream::connect(format!("{}:{}", endpoint.host, endpoint.port)),
    )
    .await??;
    authenticate_client(&mut stream, &connection, Duration::from_secs(2)).await?;
    let ack = handshake(&mut stream, nonce.as_ref()).await?;
    let health = Arc::new(Health::default());
    health.connected(true);
    let boot = tokio::task::spawn_blocking(move || open_ledger(&ack)).await?;
    let (ledger, drainer) = match boot {
        Ok((store, ledger, root)) => {
            health.storage(None);
            let client = Arc::new(SubcCoreClient::new(connection_file_path, root));
            let drainer = spawn_drainer(ledger.clone(), store, client, health.clone());
            (Some(ledger), Some(drainer))
        }
        Err(e) => {
            health.storage(Some(e.to_string()));
            (None, None)
        }
    };
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Frame>(QUEUE_CAPACITY);
    let mut writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            tokio::time::timeout(WRITE_TIMEOUT, write_frame(&mut writer, &frame)).await??;
        }
        Ok::<_, Error>(())
    });
    let result = tokio::select! {
        result = serve(&mut reader, &tx, ledger.clone(), health.clone()) => result,
        result = &mut writer_task => match result { Ok(Ok(())) => Ok(()), Ok(Err(e)) => Err(e), Err(e) => Err(e.into()) },
    };
    health.connected(false);
    if let Some(task) = drainer {
        task.abort();
    }
    writer_task.abort();
    if let Some(ledger) = ledger {
        tokio::task::spawn_blocking(move || -> Result<(), Error> {
            ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .restart_sweep(crate::now())?;
            Ok(())
        })
        .await??;
    }
    result
}

fn reply(request: &Frame, ty: FrameType, value: serde_json::Value) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        ty,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&value)?,
    )?)
}
fn error(request: &Frame, code: &str, message: &str) -> Result<Frame, Error> {
    reply(
        request,
        FrameType::Error,
        serde_json::json!({"code":code,"message":message}),
    )
}
async fn send(tx: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), Error> {
    tokio::time::timeout(WRITE_TIMEOUT, tx.send(frame))
        .await
        .map_err(|_| "control egress congested")?
        .map_err(|_| "control writer closed")?;
    Ok(())
}

struct Job {
    frame: Frame,
    request: Request,
}
struct Worker(tokio::task::JoinHandle<()>);
impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn serve<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
) -> Result<(), Error> {
    let (work_tx, mut work_rx) = mpsc::channel::<Job>(QUEUE_CAPACITY);
    let egress = tx.clone();
    let worker_health = health.clone();
    let _worker = Worker(tokio::spawn(async move {
        while let Some(job) = work_rx.recv().await {
            let frame = job.frame;
            let shared = ledger.clone();
            let worker_health = worker_health.clone();
            let result = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, Error> {
                match job.request {
                    Request::Describe {} => {
                        let mut description = management::describe();
                        let (status, reason, metrics) = worker_health.report();
                        description["health"] = serde_json::json!({"status":status,"reason":reason,"metrics":metrics});
                        Ok(description)
                    },
                    request => management::dispatch(request, &shared.ok_or("ledger unavailable")?),
                }
            }).await;
            let response = match result {
                Ok(Ok(value)) => reply(
                    &frame,
                    FrameType::Response,
                    serde_json::json!({"result":value}),
                ),
                Ok(Err(e)) => error(&frame, "delivery_refused", &e.to_string()),
                Err(e) => error(&frame, "worker_failed", &e.to_string()),
            };
            if let Ok(frame) = response {
                if send(&egress, frame).await.is_err() {
                    break;
                }
            }
        }
    }));
    loop {
        let frame = match read_frame(reader).await? {
            Some(frame) => frame,
            None => return Ok(()),
        };
        match frame.header.ty {
            FrameType::Goodbye if frame.header.channel == 0 => return Ok(()),
            FrameType::Ping if frame.header.channel == 0 => {
                let pong = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Pong,
                    frame.header.flags,
                    0,
                    frame.header.epoch,
                    frame.header.corr,
                    vec![],
                )?;
                send(tx, pong).await?;
            }
            FrameType::Request if frame.header.channel == 0 => {
                let response = control(&frame, &health)
                    .or_else(|e| error(&frame, "invalid_request", &e.to_string()));
                send(tx, response?).await?;
            }
            FrameType::Request => {
                let parsed = if frame.body.len() <= MAX_REQUEST_BYTES {
                    serde_json::from_slice::<Request>(&frame.body).map_err(|e| e.to_string())
                } else {
                    Err("request exceeds 64 KiB".into())
                };
                match parsed {
                    Ok(request) => {
                        if let Err(job) = work_tx.try_send(Job { frame, request }) {
                            send(
                                tx,
                                error(
                                    &job.into_inner().frame,
                                    "busy",
                                    "bounded dispatch queue full",
                                )?,
                            )
                            .await?;
                        }
                    }
                    Err(e) => send(tx, error(&frame, "invalid_request", &e)?).await?,
                }
            }
            _ => {}
        }
    }
}

fn control(frame: &Frame, health: &Health) -> Result<Frame, Error> {
    let mut body: serde_json::Value = serde_json::from_slice(&frame.body)?;
    if body.get("op").and_then(|op| op.as_str()) == Some("route.bind") {
        // route.bind's scope field is an extensible daemon metadata stamp. This
        // adapter-free surface grants no permission from it; discard it before
        // parsing so new scope attributes cannot reject an otherwise valid bind.
        if let Some(object) = body.as_object_mut() {
            object.remove("scope");
        }
    }
    let request: ModuleControlRequest = serde_json::from_value(body)?;
    let response = match request {
        ModuleControlRequest::RouteBind { .. } => ModuleControlResponse::RouteBindAck {},
        ModuleControlRequest::HealthCheck {} => {
            let (status, detail, metrics) = health.report();
            debug_assert!(status != HealthStatus::Failing);
            ModuleControlResponse::HealthCheck {
                status,
                detail,
                metrics: Some(metrics),
            }
        }
    };
    reply(frame, FrameType::Response, serde_json::to_value(response)?)
}
