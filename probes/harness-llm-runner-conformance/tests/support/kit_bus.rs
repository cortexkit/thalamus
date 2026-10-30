//! Private bus carrying advance notices and announcements of compaction views.
//! View contents stay in provider-owned files and are fetched through its route.
use cortexkit_bus_testkit::{trust, BusOptions, BusServer};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{ScriptedRange, ScriptedView};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness_module::compaction::contract::{
    lineage::MessageRef,
    notice::ViewReady,
    view::{CompactionView, ViewCut, ViewRange},
};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

pub fn reference(session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: thalamus_harness_module::MODULE_ID,
        harness: "opencode",
        session,
    })
}

struct Observer {
    client: async_nats::Client,
    account: String,
    notices: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    task: tokio::task::JoinHandle<()>,
}

pub struct Bus {
    server: BusServer,
    observers: Mutex<BTreeMap<PathBuf, Observer>>,
    signers: Mutex<BTreeMap<PathBuf, tokio::task::JoinHandle<()>>>,
}

/// Each daemon needs its own bus and signing chain. The fixture's account
/// signing key must not be reused by independent ck-bus credential stores.
#[derive(Default)]
pub struct Buses {
    roots: Mutex<BTreeMap<PathBuf, BusCell>>,
}

type BusCell = Arc<tokio::sync::OnceCell<Arc<Bus>>>;

impl Buses {
    pub async fn for_root(&self, root: &Path) -> Result<Arc<Bus>, HarnessError> {
        let cell = {
            self.roots
                .lock()
                .unwrap()
                .entry(root.into())
                .or_default()
                .clone()
        };
        cell.get_or_try_init(|| async { Bus::start().await.map(Arc::new) })
            .await
            .cloned()
    }

    pub fn known(&self, root: &Path) -> Result<Arc<Bus>, HarnessError> {
        self.roots
            .lock()
            .unwrap()
            .get(root)
            .and_then(|cell| cell.get())
            .cloned()
            .ok_or_else(|| error("bus not started for this instance"))
    }
}

impl Bus {
    pub async fn start() -> Result<Self, HarnessError> {
        Ok(Self {
            server: BusServer::start(BusOptions::default())
                .await
                .map_err(error)?,
            observers: Default::default(),
            signers: Default::default(),
        })
    }

    pub fn configure(&self, root: &Path) -> Result<(), HarnessError> {
        let machine = root.join("data/cortexkit/machine-id");
        if !machine.exists() {
            cortexkit_bus_testkit::write_machine_id(
                &root.join("data"),
                &cortexkit_bus_testkit::new_machine_id(),
            )
            .map_err(error)?;
        }
        let path = root.join("config/cortexkit/subc.jsonc");
        let mut config: Value =
            serde_json::from_slice(&std::fs::read(&path).map_err(error)?).map_err(error)?;
        let binary = std::env::var_os("CK_BUS_BIN")
            .ok_or_else(|| error("set CK_BUS_BIN to the pinned ck-bus build artifact"))?;
        let bus: Value = serde_json::from_str(
            &cortexkit_bus_testkit::subc_config(Path::new(&binary), &self.server.ckbus_env(), &[])
                .map_err(error)?,
        )
        .map_err(error)?;
        config["modules"]["ckbus"] = bus["modules"]["ckbus"].clone();
        std::fs::write(path, serde_json::to_vec(&config).map_err(error)?).map_err(error)
    }

    pub async fn attach(&self, root: &Path) -> Result<(), HarnessError> {
        let signer = self.server.trust.signer.clone();
        let connection = root.join("runtime/subc-connection.json");
        let path = connection.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = subc_client_rs::serve_with(&path, signer.manifest(), signer).await {
                eprintln!("KIT_SIGNER_FAILED: {error}");
            }
        });
        if let Some(previous) = self.signers.lock().unwrap().insert(root.into(), task) {
            previous.abort();
        }
        super::wait_file(&root.join("conformance-owner.json")).await?;
        let identity: Value = serde_json::from_slice(
            &std::fs::read(root.join("conformance-owner.json")).map_err(error)?,
        )
        .map_err(error)?;
        let consumer = subc_client_rs::SubcConsumer::connect(&connection, Default::default())
            .await
            .map_err(error)?;
        let options = subc_client_rs::CallOptions {
            consumer_identity: Some(subc_client_rs::ConsumerIdentity {
                module_id: "conformance-owner".into(),
                launch_nonce: identity["launch_nonce"]
                    .as_str()
                    .ok_or_else(|| error("owner nonce missing"))?
                    .into(),
            }),
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let credential = loop {
            let reply = consumer
                .call(
                    subc_protocol::RouteTarget::ManagementSurface {
                        module_id: "ckbus".into(),
                    },
                    subc_protocol::BindIdentity::new(root.to_path_buf(), "kit", "observer"),
                    json!({"method":"ckbus.credential","params":{}})
                        .to_string()
                        .into_bytes(),
                    options.clone(),
                )
                .await;
            let problem = match reply {
                Ok(bytes) => {
                    let value: Value = serde_json::from_slice(&bytes).map_err(error)?;
                    if value["result"]["jwt"].is_string() {
                        break value["result"].clone();
                    }
                    format!(
                        "credential response has keys {:?}",
                        value
                            .as_object()
                            .map(|object| object.keys().collect::<Vec<_>>())
                    )
                }
                Err(cause) => cause.to_string(),
            };
            if tokio::time::Instant::now() >= deadline {
                return Err(error(format!("kit bus credential never issued: {problem}")));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        consumer.close().await;
        // A same-root restart keeps its subscription, but its new ck-bus process
        // must finish credential bootstrap before the next session can send.
        if let Some(observer) = self.observers.lock().unwrap().get(root) {
            if credential["acct"].as_str() != Some(observer.account.as_str()) {
                return Err(error(
                    "private bus account changed across a same-root restart",
                ));
            }
            return Ok(());
        }
        let key = nkeys::KeyPair::new_user();
        let jwt = self.server.trust.user_jwt(
            &trust::box_root_id(),
            credential["account_public"]
                .as_str()
                .ok_or_else(|| error("bus account missing"))?,
            &key,
            trust::unix_now() - 60,
        );
        let client = async_nats::ConnectOptions::with_jwt(jwt, move |nonce| {
            let signature = key.sign(&nonce);
            async move { signature.map_err(async_nats::AuthError::new) }
        })
        .connect(&self.server.url)
        .await
        .map_err(error)?;
        let account = credential["acct"]
            .as_str()
            .ok_or_else(|| error("bus account missing"))?
            .to_owned();
        let mut subscription = client
            .subscribe(format!(
                "ck.{account}.event.thalamus-harness.compaction.advanced.v1"
            ))
            .await
            .map_err(error)?;
        client.flush().await.map_err(error)?;
        let notices = Arc::new(Mutex::new(Vec::new()));
        let captured = notices.clone();
        let observed_root = root.to_path_buf();
        let task = tokio::spawn(async move {
            while let Some(message) = subscription.next().await {
                let headers: BTreeMap<String, String> = message
                    .headers
                    .as_ref()
                    .map(|headers| {
                        headers
                            .iter()
                            .map(|(name, values)| {
                                (
                                    name.to_string(),
                                    values.first().map(|v| v.to_string()).unwrap_or_default(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let diagnostic = std::env::var_os("THALAMUS_CONFORMANCE_PROGRESS")
                    .map(|_| json!({"root":&observed_root,"headers":&headers}).to_string());
                captured.lock().unwrap().push(headers);
                if let Some(diagnostic) = diagnostic {
                    eprintln!("KIT_ADVANCE_CAPTURE {diagnostic}");
                }
            }
        });
        self.observers.lock().unwrap().insert(
            root.into(),
            Observer {
                client,
                account,
                notices,
                task,
            },
        );
        Ok(())
    }

    pub fn notices(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<Vec<BTreeMap<String, String>>, HarnessError> {
        let observers = self.observers.lock().unwrap();
        let observer = observers
            .get(root)
            .ok_or_else(|| error("no bus observer for this instance"))?;
        let reference = reference(session);
        let notices = observer
            .notices
            .lock()
            .unwrap()
            .iter()
            .filter(|headers| headers.get("session_ref") == Some(&reference))
            .cloned()
            .collect();
        Ok(notices)
    }

    pub async fn announce(&self, root: &Path, path: &Path) -> Result<u64, HarnessError> {
        let view: CompactionView =
            serde_json::from_slice(&std::fs::read(path).map_err(error)?).map_err(error)?;
        let ready = ViewReady::for_view(&view);
        let (client, account) = {
            let observers = self.observers.lock().unwrap();
            let observer = observers
                .get(root)
                .ok_or_else(|| error("no bus observer for this instance"))?;
            (observer.client.clone(), observer.account.clone())
        };
        let mut headers = async_nats::HeaderMap::new();
        for (key, value) in ready.to_headers() {
            headers.insert(key.as_str(), value.as_str());
        }
        headers.insert("Nats-Msg-Id", ready.message_id().as_str());
        headers.insert(
            thalamus_harness_module::session_events::DIGEST_HEADER,
            ready.digest.as_str(),
        );
        let subject = thalamus_harness_module::compaction::contract::notice::event_subject(
            &account,
            super::COMPACTION_PROVIDER,
            thalamus_harness_module::compaction::contract::notice::VIEW_READY_EVENT,
        );
        async_nats::jetstream::new(client)
            .publish_with_headers(subject, headers, Vec::new().into())
            .await
            .map_err(error)?
            .await
            .map_err(error)?;
        Ok(view.view_version)
    }
}

impl Drop for Bus {
    fn drop(&mut self) {
        for observer in self.observers.get_mut().unwrap().values() {
            observer.task.abort();
        }
        for signer in self.signers.get_mut().unwrap().values() {
            signer.abort();
        }
    }
}

pub fn publish_view(
    root: &Path,
    session: &str,
    view: ScriptedView,
) -> Result<PathBuf, HarnessError> {
    let directory = root.join("provider-views").join(reference(session));
    super::private_dir(&directory)?;
    let version = std::fs::read_dir(&directory)
        .map_err(error)?
        .map(|entry| {
            let entry = entry.map_err(error)?;
            entry
                .path()
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.parse::<u64>().ok())
                .ok_or_else(|| error("invalid published view filename"))
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .max()
        .unwrap_or(0)
        + 1;
    let ranges = view
        .ranges
        .into_iter()
        .map(|range| match range {
            ScriptedRange::Keep { from, to } => Ok(ViewRange::keep(from, to)),
            ScriptedRange::Replace {
                from,
                to,
                replacement,
            } => Ok(ViewRange::replace(
                from,
                to,
                json!(replacement
                    .into_iter()
                    .map(
                        |text| json!({"info":{"role":"user"},"parts":[{"type":"text","text":text}]})
                    )
                    .collect::<Vec<_>>())
                .to_string(),
            )),
            _ => Err(error("unsupported scripted view range")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut translated = CompactionView::new(
        reference(session),
        version,
        view.lineage_id,
        MessageRef {
            ordinal: view.covers_through,
            mid: view.covers_through_mid,
        },
        ranges,
    );
    if let Some(through) = view.cut {
        translated = translated.with_cut(ViewCut::new(format!("kit-{version}"), through));
    }
    let path = directory.join(format!("{version}.json"));
    let file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .map_err(error)?;
    serde_json::to_writer(&file, &translated).map_err(error)?;
    file.sync_all().map_err(error)?;
    std::fs::File::open(directory)
        .map_err(error)?
        .sync_all()
        .map_err(error)?;
    Ok(path)
}

/// Publish a real provider cut that removes the referenced source but keeps its reply.
pub fn publish_output_ref_cut(
    root: &Path,
    session: &str,
    page: &Value,
) -> Result<PathBuf, HarnessError> {
    let messages = page["messages"]
        .as_array()
        .ok_or_else(|| error("no history for output reference cut"))?;
    let source = messages
        .iter()
        .find(|entry| {
            entry["message"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part["type"] == "tool")
        })
        .ok_or_else(|| error("no tool output for output reference cut"))?;
    let newest = messages
        .last()
        .ok_or_else(|| error("empty output reference history"))?;
    let from = messages
        .first()
        .and_then(|entry| entry["ordinal"].as_u64())
        .ok_or_else(|| error("missing first ordinal"))?;
    let through = source["ordinal"]
        .as_u64()
        .ok_or_else(|| error("missing source ordinal"))?;
    let last = newest["ordinal"]
        .as_u64()
        .ok_or_else(|| error("missing last ordinal"))?;
    let view = CompactionView::new(reference(session), 1,
        page["lineage_id"].as_str().ok_or_else(|| error("missing lineage"))?,
        MessageRef { ordinal: last, mid: newest["mid"].as_str().ok_or_else(|| error("missing newest mid"))?.into() },
        vec![ViewRange::replace(from, through + 1, json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"earlier output was compacted"}]}]).to_string()), ViewRange::keep(through + 1, last + 1)])
        .with_cut(ViewCut::new("output-reference-cut", through));
    let directory = root.join("provider-views").join(reference(session));
    super::private_dir(&directory)?;
    let path = directory.join("1.json");
    let file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .map_err(error)?;
    serde_json::to_writer(&file, &view).map_err(error)?;
    file.sync_all().map_err(error)?;
    Ok(path)
}
