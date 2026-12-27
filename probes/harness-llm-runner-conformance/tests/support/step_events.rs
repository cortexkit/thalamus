//! Live bus capture and an independent read of the runner's durable step index.
use super::*;
use cortexkit_bus_testkit::{signer::HarnessSigner, trust, BusOptions, BusServer};
use cortexkit_role_llm_runner::step_events::{StepFinished, StepRef};
use cortexkit_role_llm_runner_conformance::step_events::{
    PublishedStep, RecordedStep, StepEventObservation,
};
use futures_util::StreamExt;
use rusqlite::{Connection, OpenFlags};
use std::collections::BTreeMap;
use subc_client_rs::{BindDecision, HandlerOutcome, ModuleHandler, RequestCtx, RouteBindRequest};
use subc_protocol::manifest::{
    CapabilityDeclarations, ManagementOperation, ManagementOperationKind, ModuleManifest,
    ProviderRole,
};

#[path = "../../../../crates/thalamus-harness-module/tests/support/module_secrets_fixture.rs"]
mod module_secrets_fixture;

pub(super) const DURABILITY_LOG: &str = "step-publish-durability.log";

// ckbus asks Claustrum to sign, and the runner asks Claustrum for module
// secrets. One registration serves both because those routes name the same module.
struct StepVault {
    signer: HarnessSigner,
    secrets: Mutex<module_secrets_fixture::Vault>,
    state: PathBuf,
    evidence: PathBuf,
}

impl StepVault {
    fn manifest(&self) -> ModuleManifest {
        use ManagementOperationKind::{Mutate, Query};
        let mut manifest = self.signer.manifest();
        let [ProviderRole::ManagementSurface { operations, .. }] = manifest.provides.as_mut_slice()
        else {
            panic!("the bus test signer must declare one management surface");
        };
        operations.extend(
            [
                ("module_secret.list", Query),
                ("module_secret.get", Query),
                ("module_secret.put", Mutate),
                ("module_secret.delete", Mutate),
            ]
            .map(|(name, kind)| ManagementOperation {
                name: name.into(),
                kind,
                description: None,
            }),
        );
        manifest.capabilities = Some(CapabilityDeclarations {
            provides: vec![subc_protocol::peer::CALLER_ATTESTATION_CAPABILITY.into()],
            requires: vec![],
            must_never_reach: vec![],
        });
        manifest
    }

    fn secret_reply(&self, ctx: &RequestCtx, body: &Value) -> std::io::Result<Vec<u8>> {
        let route = ctx.route_handle();
        let mut vault = self.secrets.lock().unwrap();
        let reply = vault.answer_with_state(route.channel, route.epoch, body, Some(&self.state))?;
        std::fs::write(&self.evidence, vault.metadata().to_string())?;
        Ok(reply.to_string().into_bytes())
    }
}

#[async_trait::async_trait]
impl ModuleHandler for StepVault {
    async fn on_bind(&self, bind: &RouteBindRequest) -> BindDecision {
        self.secrets.lock().unwrap().bind(
            bind.handle.channel,
            bind.handle.epoch,
            &bind.target,
            bind.principal.as_ref(),
            &bind.peer,
        );
        BindDecision::accept()
    }

    async fn handle(&self, ctx: RequestCtx, bytes: Vec<u8>) -> HandlerOutcome {
        if let Ok(body) = serde_json::from_slice::<Value>(&bytes) {
            if body["method"]
                .as_str()
                .is_some_and(|method| method.starts_with("module_secret."))
            {
                return match self.secret_reply(&ctx, &body) {
                    Ok(bytes) => HandlerOutcome::Response(bytes),
                    Err(error) => HandlerOutcome::Error {
                        code: "store_error".into(),
                        message: format!("test vault state write failed: {error}"),
                    },
                };
            }
        }
        self.signer.answer(&bytes)
    }
}

pub struct Bus {
    server: BusServer,
    _directory: tempfile::TempDir,
    signer: Option<tokio::task::JoinHandle<()>>,
    client: Option<async_nats::Client>,
    subscription: tokio::sync::Mutex<Option<async_nats::Subscriber>>,
}

impl Drop for Bus {
    fn drop(&mut self) {
        if let Some(signer) = self.signer.take() {
            signer.abort();
        }
        if let Some(root) = self._directory.path().parent() {
            let _ = std::fs::write(root.join("step-bus.log"), self.server.log_text());
        }
    }
}

impl Bus {
    pub async fn start(root: &Path) -> Result<Self, HarnessError> {
        // Each daemon generation has its own operator keys. Reusing JetStream state
        // from a preceding generation makes NATS load accounts signed by the old keys.
        let directory = tempfile::Builder::new()
            .prefix("step-bus-")
            .tempdir_in(root)
            .map_err(error)?;
        let server = BusServer::start(BusOptions {
            directory: Some(directory.path().to_owned()),
            ..Default::default()
        })
        .await
        .map_err(error)?;
        Ok(Self {
            server,
            _directory: directory,
            signer: None,
            client: None,
            subscription: tokio::sync::Mutex::new(None),
        })
    }

    pub fn configure(&self, root: &Path) -> Result<(), HarnessError> {
        let file = root.join("config/cortexkit/subc.jsonc");
        let mut config: Value =
            serde_json::from_slice(&std::fs::read(&file).map_err(error)?).map_err(error)?;
        config["modules"]
            .as_object_mut()
            .unwrap()
            .remove("claustrum");
        config["modules"]["ckbus"] = json!({"program":cortexkit_bus_testkit::ck_bus_binary().map_err(error)?,"reserved":true,"args":[],"env":self.server.ckbus_env().into_iter().collect::<std::collections::BTreeMap<_,_>>()});
        json_file(&file, &config)
    }

    pub async fn subscribe(&mut self, root: &Path) -> Result<(), HarnessError> {
        let state = root.join("state/vault.json");
        let vault = StepVault {
            signer: self.server.trust.signer.clone(),
            secrets: Mutex::new(module_secrets_fixture::Vault::load(&state).map_err(error)?),
            state,
            evidence: root.join("vault-metadata.json"),
        };
        let connection = root.join("runtime/subc-connection.json");
        let path = connection.clone();
        self.signer = Some(tokio::spawn(async move {
            if let Err(error) = subc_client_rs::serve_with(&path, vault.manifest(), vault).await {
                eprintln!("KIT_STEP_SIGNER_FAILED {error}");
            }
        }));
        let identity: Value = serde_json::from_slice(
            &std::fs::read(root.join("conformance-owner.json")).map_err(error)?,
        )
        .map_err(error)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let credential = loop {
            let opened = route::Route::open(&connection, json!({"op":"route.open","target":{"kind":"management_surface","module_id":"ckbus"},"identity":{"harness":"conformance","session":"step-observer"},"consumer_identity":identity})).await;
            if let Ok(route) = opened {
                let result = route.request("ckbus.credential", json!({})).await;
                drop(route);
                if let Ok(cortexkit_role_llm_runner_conformance::Reply::Response(value)) = result {
                    if value["jwt"].is_string() {
                        break value;
                    }
                }
            }
            if tokio::time::Instant::now() > deadline {
                return Err(error(
                    "step-event observer could not obtain private bus credentials",
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let key = nkeys::KeyPair::new_user();
        let jwt = self.server.trust.user_jwt(
            &trust::box_root_id(),
            credential["account_public"]
                .as_str()
                .ok_or_else(|| error("bus credential omitted account_public"))?,
            &key,
            trust::unix_now() - 60,
        );
        let observer = async_nats::ConnectOptions::with_jwt(jwt, move |nonce| {
            let signature = key.sign(&nonce);
            async move { signature.map_err(async_nats::AuthError::new) }
        })
        .connect(&self.server.url)
        .await
        .map_err(error)?;
        let acct = credential["acct"]
            .as_str()
            .ok_or_else(|| error("bus credential omitted acct"))?;
        let subscription = observer
            .subscribe(format!("ck.{acct}.live.thalamus-harness.step.finished.v1"))
            .await
            .map_err(error)?;
        observer.flush().await.map_err(error)?;
        *self.subscription.lock().await = Some(subscription);
        self.client = Some(observer);
        Ok(())
    }

    /// Exact bodies sent on this session's live step subject, in publication order.
    pub async fn observe_raw(&self, session: &str) -> Result<Vec<String>, HarnessError> {
        let mut slot = self.subscription.lock().await;
        let subscription = slot
            .as_mut()
            .ok_or_else(|| error("no pre-send bus subscription"))?;
        let bound = native::bound_name(session);
        let mut published = Vec::new();
        loop {
            let wait = if published.is_empty() {
                Duration::from_secs(10)
            } else {
                Duration::from_secs(1)
            };
            match tokio::time::timeout(wait, subscription.next()).await {
                Ok(Some(message)) => {
                    let body: Value = serde_json::from_slice(&message.payload).map_err(error)?;
                    if body["session"] == bound {
                        published.push(
                            String::from_utf8(message.payload.to_vec())
                                .map_err(|_| error("step hint is not UTF-8"))?,
                        );
                    }
                }
                Ok(None) => return Err(error("step-event subscription closed before settling")),
                Err(_) => break,
            }
        }
        Ok(published)
    }

    pub async fn observe(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<StepEventObservation, HarnessError> {
        let mut slot = self.subscription.lock().await;
        let subscription = slot
            .as_mut()
            .ok_or_else(|| error("no pre-send bus subscription"))?;
        let mut published = Vec::new();
        loop {
            let wait = if published.is_empty() {
                Duration::from_secs(10)
            } else {
                Duration::from_secs(1)
            };
            match tokio::time::timeout(wait, subscription.next()).await {
                Ok(Some(message)) => {
                    let body: Value = serde_json::from_slice(&message.payload).map_err(error)?;
                    if body["session"] == native::bound_name(session) {
                        published.push((message.subject.to_string(), body));
                    }
                }
                Ok(None) => return Err(error("step-event subscription closed before settling")),
                Err(_) => break,
            }
        }
        let published = if published.is_empty() {
            Vec::new()
        } else {
            let log = std::fs::read_to_string(root.join(DURABILITY_LOG)).map_err(error)?;
            let durability = durability_by_event(&log)?;
            published
                .into_iter()
                .map(|(subject, body)| {
                    let durable = durability_at_publish(&durability, &body)?;
                    Ok(PublishedStep::new(subject, body, durable))
                })
                .collect::<Result<Vec<_>, HarnessError>>()?
        };
        let recorded = recorded(root, session, Host::selected())?;
        use std::io::Write;
        let mut log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("step-event-observation.log"))
            .map_err(error)?;
        writeln!(
            log,
            "session={session}\nrecorded={recorded:#?}\npublished={published:#?}"
        )
        .map_err(error)?;
        Ok(StepEventObservation::new(recorded, published))
    }
}

fn durability_by_event(log: &str) -> Result<BTreeMap<String, bool>, HarnessError> {
    let mut by_event = BTreeMap::new();
    for line in log.lines() {
        let row: Value = serde_json::from_str(line).map_err(error)?;
        let key = row["event_key"]
            .as_str()
            .ok_or_else(|| error("step durability sample has no event key"))?;
        let durable = row["durable"]
            .as_bool()
            .ok_or_else(|| error("step durability sample has no verdict"))?;
        // A retry can reuse a key. The live body does not distinguish attempts, so
        // a later successful check cannot erase an earlier missing commit.
        by_event
            .entry(key.to_owned())
            .and_modify(|previous| *previous &= durable)
            .or_insert(durable);
    }
    Ok(by_event)
}

fn durability_at_publish(
    by_event: &BTreeMap<String, bool>,
    body: &Value,
) -> Result<bool, HarnessError> {
    let step: StepFinished = serde_json::from_value(body.clone()).map_err(error)?;
    let key = format!(
        "{}:step.finished:{}:{}",
        step.session_ref, step.log_incarnation, step.seq
    );
    by_event
        .get(&key)
        .copied()
        .ok_or_else(|| error(format!("no durability sample at publish for {key}")))
}

fn recorded(root: &Path, session: &str, host: Host) -> Result<Vec<RecordedStep>, HarnessError> {
    let reference = native::session_reference(session)?;
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    // The counted-step index records the finished model steps the module decoded
    // from host messages, independently of event construction. Its message ids join
    // the immutable transcript's own positions.
    let mut statement = conn.prepare("SELECT e.lineage,e.ordinal,e.mid,e.run_id FROM harness_runner_entry e JOIN harness_runner_usage_step u USING(session_ref,mid) WHERE e.session_ref=?1 ORDER BY e.lineage,e.ordinal").map_err(error)?;
    let rows = statement
        .query_map([&reference], |r| {
            let ordinal: i64 = r.get(1)?;
            let ordinal = u64::try_from(ordinal)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(1, ordinal))?;
            Ok((
                r.get::<_, String>(0)?,
                ordinal,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })
        .map_err(error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    let journal = if host == Host::Pi && !rows.is_empty() {
        Some(crate::pi::journal(root, &native::session(root, session)?)?)
    } else {
        None
    };
    let mut recorded = Vec::new();
    for (lineage, ordinal, mid, run) in rows {
        let run = run.ok_or_else(|| error("durable step has no attributed run"))?;
        let native_key = match &journal {
            Some(journal) => crate::pi::step_ref(journal, &mid)?,
            None => mid.clone(),
        };
        recorded.push(
            RecordedStep::new(
                StepRef::new("thalamus-harness", &reference, lineage, ordinal),
                run,
                &mid,
                std::num::NonZeroU64::MIN,
                true,
            )
            .with_harness_step_ref(native_key),
        );
    }
    Ok(recorded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_events_require_a_witness_for_the_published_position() {
        let body = serde_json::to_value(
            StepFinished::new(
                StepRef::new("thalamus-harness", "session-ref", "lineage", 2),
                "run-id",
                "step-id",
                std::num::NonZeroU64::MIN,
                "completed",
                "opencode2",
                "session",
                "provider",
                "model",
                1,
                2,
            )
            .with_harness_step_ref("step-id"),
        )
        .unwrap();
        let other = r#"{"event_key":"session-ref:step.finished:lineage:1","durable":true}"#;
        let wrong_position = durability_by_event(other).unwrap();
        assert!(durability_at_publish(&wrong_position, &body).is_err());

        let log = concat!(
            r#"{"event_key":"session-ref:step.finished:lineage:2","durable":false}"#,
            "\n",
            r#"{"event_key":"session-ref:step.finished:lineage:2","durable":true}"#,
        );
        assert!(!durability_at_publish(&durability_by_event(log).unwrap(), &body).unwrap());
    }

    #[test]
    fn step_events_positions_come_from_counted_native_entries_not_events_or_read_ordinals() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data/cortexkit/thalamus-harness");
        std::fs::create_dir_all(&dir).unwrap();
        let conn = Connection::open(dir.join("store.db")).unwrap();
        conn.execute_batch("CREATE TABLE harness_runner_entry(session_ref TEXT,lineage TEXT,ordinal INTEGER,mid TEXT,run_id TEXT); CREATE TABLE harness_runner_usage_step(session_ref TEXT,mid TEXT);").unwrap();
        let reference = native::session_reference("positions").unwrap();
        for (ordinal, mid) in [(17, "native-step"), (23, "ordinary-message")] {
            conn.execute(
                "INSERT INTO harness_runner_entry VALUES (?1,'native-line',?2,?3,'native-run')",
                rusqlite::params![reference, ordinal, mid],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO harness_runner_usage_step VALUES (?1,'native-step')",
            [&reference],
        )
        .unwrap();
        let records = recorded(root.path(), "positions", Host::OpenCode2).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].position,
            StepRef::new("thalamus-harness", &reference, "native-line", 17)
        );
        assert_eq!(records[0].step_id, "native-step");
        assert_eq!(records[0].run_id, "native-run");
        assert_eq!(records[0].harness_step_ref.as_deref(), Some("native-step"));
        assert_eq!(records[0].attempt_id, None);
    }
}
