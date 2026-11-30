#[path = "../src/sample.rs"]
mod sample;

mod session_events {
    mod live {
        mod tests {
            use crate::sample;
            use cortexkit_bus_testkit::{
                trust, BusOptions, BusServer, DaemonOptions, Module, PrivateDaemon,
            };
            use futures_util::StreamExt;
            use serde_json::{json, Value};
            use sha2::{Digest, Sha256};
            use std::{path::Path, time::Duration};
            use subc_client_rs::{
                CallError, CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer,
            };
            use subc_protocol::{scope::ScopeSelector, BindIdentity, Principal, RouteTarget};
            use tokio::time::{sleep, timeout, Instant};

            const LIMIT: Duration = Duration::from_secs(60);

            async fn wait_json(path: &Path, ready: impl Fn(&Value) -> bool) -> Value {
                timeout(LIMIT, async {
                    loop {
                        if let Ok(bytes) = std::fs::read(path) {
                            if let Ok(value) = serde_json::from_slice(&bytes) {
                                if ready(&value) {
                                    return value;
                                }
                            }
                        }
                        sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()))
            }

            fn write_deployment(path: &Path) {
                // The module needs storage and a publisher, but no harness host.
                std::fs::write(path, json!({"format": 2}).to_string()).unwrap();
            }

            #[test]
            fn hostless_fixture_config_passes_offline_preflight() {
                let root = tempfile::tempdir().unwrap();
                let data = root.path();
                let config = data.join("config.json");
                assert!(std::env::var_os("THALAMUS_HARNESS_CONFIG").is_none());
                write_deployment(&config);
                let holders = data.join("holders");
                std::fs::create_dir(&holders).unwrap();
                let exit = thalamus_harness_module::staging::run(
                    vec![
                        "--holders".into(),
                        holders.into_os_string(),
                        "--data".into(),
                        data.as_os_str().to_owned(),
                    ],
                    &data.join("settings.jsonc"),
                );
                assert_eq!(exit, 0, "the fixture deployment must parse successfully");
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            #[ignore = "requires CK_SUBC_BIN, CK_BUS_BIN and NATS >=2.10; see this probe's README"]
            async fn private_daemon_publication_smoke() {
                let bus = BusServer::start(BusOptions::default())
                    .await
                    .unwrap_or_else(|error| panic!("private bus prerequisites failed: {error}"));
                let root = tempfile::tempdir().unwrap();
                let trigger = root.path().join("observe");
                let evidence = root.path().join("scopes.json");
                let config = root.path().join("harness.json");
                let fixture = env!("CARGO_BIN_EXE_session-events-fixture");
                // No host is opened: the supervised test build injects a Pi AdapterEvent
                // at Publisher::observe, after the normal configured module startup.
                write_deployment(&config);
                let mut harness = Module::new("thalamus-harness", fixture);
                harness.reserved = true;
                harness.env.insert(
                    "THALAMUS_HARNESS_CONFIG".into(),
                    config.display().to_string(),
                );
                harness.env.insert(
                    "SESSION_EVENTS_TRIGGER".into(),
                    trigger.display().to_string(),
                );
                let mut core =
                    Module::new("prefrontal-core", env!("CARGO_BIN_EXE_scope-owner-fixture"));
                core.reserved = true;
                core.env
                    .insert("FIXTURE_EVIDENCE".into(), evidence.display().to_string());
                let daemon = PrivateDaemon::start(
                    &bus,
                    DaemonOptions {
                        modules: vec![harness, core],
                        ..Default::default()
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("private daemon prerequisites failed: {error}"));
                let outcome = timeout(LIMIT, check(&bus, &daemon, &trigger, &evidence)).await;
                assert!(
                    outcome.is_ok(),
                    "private-bus smoke timed out: {}",
                    daemon.log_text()
                );
            }

            async fn check(
                bus: &BusServer,
                daemon: &PrivateDaemon,
                trigger: &Path,
                evidence: &Path,
            ) {
                // The snapshot is written only by the configured real publisher's
                // observation seam. A missing daemon storage descriptor must fail here,
                // not silently turn this into a transport-only smoke.
                assert!(
                    timeout(
                        Duration::from_secs(40),
                        wait_json(&trigger.with_extension("snapshot"), |v| v["configured"]
                            == true),
                    )
                    .await
                    .is_ok(),
                    "configured publisher did not start (check HELLO_ACK.storage): {}",
                    daemon.log_text()
                );
                let core = wait_json(evidence, |v| v["consumer_identity"].is_object()).await;
                let consumer =
                    SubcConsumer::connect(&daemon.connection_file, ConsumerOptions::default())
                        .await
                        .unwrap();
                let options = CallOptions {
                    consumer_identity: Some(ConsumerIdentity {
                        module_id: "prefrontal-core".into(),
                        launch_nonce: core["consumer_identity"]["launch_nonce"]
                            .as_str()
                            .unwrap()
                            .into(),
                    }),
                    timeout: Duration::from_secs(5),
                    ..Default::default()
                };
                let identity = BindIdentity::new("private-bus-smoke", "observer");
                let deadline = Instant::now() + LIMIT;
                let credential = loop {
                    let reply = consumer
                        .call(
                            RouteTarget::ManagementSurface {
                                module_id: "ckbus".into(),
                            },
                            identity.clone(),
                            json!({"method":"ckbus.credential","params":{}})
                                .to_string()
                                .into_bytes(),
                            options.clone(),
                        )
                        .await;
                    if let Ok(bytes) = reply {
                        let value: Value = serde_json::from_slice(&bytes).unwrap();
                        if value["result"]["jwt"].is_string() {
                            break value["result"].clone();
                        }
                    }
                    assert!(
                        Instant::now() < deadline,
                        "credential bootstrap failed: {}",
                        daemon.log_text()
                    );
                    sleep(Duration::from_millis(50)).await;
                };
                let key = nkeys::KeyPair::new_user();
                let jwt = bus.trust.user_jwt(
                    &trust::box_root_id(),
                    credential["account_public"].as_str().unwrap(),
                    &key,
                    trust::unix_now() - 60,
                );
                let observer = async_nats::ConnectOptions::with_jwt(jwt, move |nonce| {
                    let signature = key.sign(&nonce);
                    async move { signature.map_err(async_nats::AuthError::new) }
                })
                .connect(&bus.url)
                .await
                .unwrap();
                let acct = credential["acct"].as_str().unwrap();
                let mut subscription = observer
                    .subscribe(format!("ck.{acct}.event.thalamus-harness.>"))
                    .await
                    .unwrap();
                observer.flush().await.unwrap();
                std::fs::write(trigger, "1").unwrap();
                let message = timeout(LIMIT, subscription.next()).await.unwrap().unwrap();

                let (binding, event, observed) = sample::sample();
                let canonical = thalamus_harness::session_events::from_adapter_event(
                    &binding, &event, &observed,
                )
                .unwrap()
                .to_bytes();
                assert_eq!(message.payload.as_ref(), canonical);
                assert_eq!(
                    message.subject.as_str(),
                    format!("ck.{acct}.event.thalamus-harness.idle.v1")
                );
                let body: Value = serde_json::from_slice(&canonical).unwrap();
                let session_ref = body["session_ref"].as_str().unwrap();
                let event_key = format!("{session_ref}:idle:1");
                let digest = format!("{:x}", Sha256::digest(&canonical));
                let headers = message.headers.as_ref().expect("event headers");
                for (name, expected) in [
                    ("Nats-Msg-Id", event_key.as_str()),
                    ("Ck-Content-Digest", &digest),
                    ("session_ref", session_ref),
                    ("agent", "agent-a"),
                ] {
                    assert_eq!(
                        headers.get(name).map(|v| v.as_str()),
                        Some(expected),
                        "{name}"
                    );
                }
                wait_json(&trigger.with_extension("snapshot"), |v| {
                    v["published"] == 1 && v["queued"] == 0
                })
                .await;
                let context = async_nats::jetstream::new(observer.clone());
                let stream_name = context
                    .stream_by_subject(message.subject.to_string())
                    .await
                    .unwrap();
                let mut stream = context.get_stream(stream_name).await.unwrap();
                assert_eq!(stream.info().await.unwrap().state.messages, 1);
                std::fs::write(trigger, "2").unwrap();
                wait_json(&trigger.with_extension("snapshot"), |v| {
                    v["published"] == 2 && v["queued"] == 0
                })
                .await;
                // A Core NATS subscriber can see duplicate publishes. JetStream retention,
                // checked only after the second publisher ACK, is the deduplication oracle.
                assert_eq!(
                    stream.info().await.unwrap().state.messages,
                    1,
                    "same event key was retained twice"
                );

                let target = RouteTarget::ManagementSurface {
                    module_id: "thalamus-harness".into(),
                };
                let route = consumer
                    .open_route_scoped(
                        target.clone(),
                        identity.clone(),
                        ScopeSelector::new(
                            Principal::Reserved {
                                module_id: "prefrontal-core".into(),
                            },
                            "carrier",
                            Some(1),
                        ),
                        options.clone(),
                    )
                    .await
                    .unwrap();
                let request = json!({"method":"events_get","params":{"event_key":event_key,"event_name":"idle","version":1}}).to_string().into_bytes();
                let bytes = consumer
                    .request(&route, request.clone(), options.clone())
                    .await
                    .unwrap();
                let reply: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    reply["result"]["body"].as_str().unwrap().as_bytes(),
                    canonical
                );
                assert_eq!(reply["result"]["digest"], digest);
                assert!(reply["result"]["published_at"].is_u64());
                let unauthorized = consumer
                    .open_route(target, identity, options.clone())
                    .await
                    .unwrap();
                let CallError::Module(refusal) = consumer
                    .request(&unauthorized, request, options)
                    .await
                    .unwrap_err()
                else {
                    panic!("expected events_get module refusal");
                };
                assert_eq!(refusal.code, "event_not_visible");
                consumer.close().await;
            }
        }
    }
}
