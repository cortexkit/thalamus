//! A supervised fake compaction provider reads admitted gateway rows over real routes.
#![cfg(unix)]

mod common;
#[path = "support/pinned_daemon.rs"]
mod pinned_daemon;

use async_trait::async_trait;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, process::Stdio, time::Duration};
use subc_client_rs::{
    consumer::{CallOptions, ConsumerOptions, SubcConsumer},
    serve_with, HandlerOutcome, ModuleHandler, RequestCtx,
};
use subc_protocol::{
    manifest::{
        Concurrency, IdentityScope, ManagementOperation, ManagementOperationKind, ModuleManifest,
        ProviderRole,
    },
    BindIdentity, RouteTarget,
};
use thalamus_core::mid::{
    cc_step_state::{SourceMessage, StepLedger},
    MidStore,
};
use thalamus_runner_core::{part_digest, TagStore};

const TEST: &str = "gateway_provider_reads_session_over_real_daemon";

struct FakeProvider;

async fn call_when_ready(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    method: &str,
    params: Value,
    options: CallOptions,
) -> Vec<u8> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    loop {
        match consumer
            .call(
                target.clone(),
                identity.clone(),
                body.clone(),
                options.clone(),
            )
            .await
        {
            Ok(answer) => return answer,
            Err(error) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{method} never became ready: {error:?}"
                );
                eprintln!("waiting for {method}: {error:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
#[async_trait]
impl ModuleHandler for FakeProvider {
    async fn handle(&self, _: RequestCtx, _: Vec<u8>) -> HandlerOutcome {
        HandlerOutcome::Response(br#"{}"#.to_vec())
    }
}

async fn run_provider() {
    let connection = PathBuf::from(std::env::var_os("RUNNER_READ_CONNECTION").unwrap());
    let root = PathBuf::from(std::env::var_os("RUNNER_READ_PROJECT").unwrap());
    let manifest = ModuleManifest::builder("magic-context", "0.0.0")
        .capabilities(Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: vec!["compaction-provider/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![ManagementOperation {
                name: "role.describe".into(),
                kind: ManagementOperationKind::Query,
                description: None,
            }],
            config_schema: json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build();
    let serve_connection = connection.clone();
    let service =
        tokio::spawn(async move { serve_with(&serve_connection, manifest, FakeProvider).await });
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap();
    let target = RouteTarget::ManagementSurface {
        module_id: "thalamus".into(),
    };
    let identity = BindIdentity::new(root, "runner", "daemon-session");
    let options = CallOptions {
        timeout: Duration::from_secs(5),
        route_retry_deadline: Duration::from_secs(4),
        role_versions: Some(BTreeMap::from([("llm-runner".into(), "v1".into())])),
        ..CallOptions::default()
    };
    let mut answers = serde_json::Map::new();
    for (method, params) in [
        ("role.describe", json!({})),
        ("session.read", json!({"from_ordinal":0})),
        ("session.resolve", json!({"tag":"§1§"})),
    ] {
        let answer = call_when_ready(
            &consumer,
            target.clone(),
            identity.clone(),
            method,
            params,
            options.clone(),
        )
        .await;
        answers.insert(method.into(), serde_json::from_slice(&answer).unwrap());
    }
    std::fs::write(
        std::env::var_os("RUNNER_READ_ANSWERS").unwrap(),
        serde_json::to_vec(&answers).unwrap(),
    )
    .unwrap();
    // Remain a supervised module until the test shuts down the daemon; exiting
    // early would make the daemon restart the provider and hide a route failure.
    service.await.unwrap().unwrap();
}

struct Daemon(tokio::process::Child, PathBuf);
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = thalamus_harness_module::process_identity::signal_tokio_child(
            &mut self.0,
            libc::SIGTERM,
        );
        eprintln!(
            "runner-read daemon evidence retained at {}",
            self.1.display()
        );
    }
}

#[tokio::test]
#[ignore = "builds the pinned daemon through ckdev and binds loopback ports"]
async fn gateway_provider_reads_session_over_real_daemon() {
    if std::env::var_os("RUNNER_READ_PROVIDER").is_some() {
        run_provider().await;
        return;
    }
    let rig = common::unique_temp_dir("runner-read-daemon");
    let project = rig.join("project");
    let data = rig.join("data");
    let config = rig.join("config/cortexkit");
    let runtime = rig.join("runtime");
    for dir in [&project, &data, &config, &runtime] {
        common::create_private_dir_all(dir).unwrap();
    }
    let path = data.join("cortexkit/thalamus/store.db");
    // Magic Context binds with a spelling the daemon must canonicalize: a symlink back to
    // the rig on every platform, on top of macOS's own `/var` -> `/private/var` link.
    let linked_rig = rig.join("alias");
    std::os::unix::fs::symlink(&rig, &linked_rig).unwrap();
    let bind_project = linked_rig.join("project");
    // Seed under the root the gateway's admission derives from Claude Code's directive,
    // through the same extraction and canonicalization its request path runs.
    let directive =
        json!({"system": format!("- Primary working directory: {}", project.display())});
    let seed_root = thalamus_core::identity::extract_identity(
        [("x-claude-code-session-id", "daemon-session")],
        &directive,
    )
    .unwrap()
    .canonicalize_project_root(thalamus_core::identity::ProjectRootCanonicalizer::shared())
    .await
    .project_root
    .root()
    .unwrap()
    .to_owned();
    assert_ne!(
        bind_project.to_str().unwrap(),
        seed_root,
        "the bind spelling must differ from the stored root for this test to mean anything"
    );
    tokio::task::spawn_blocking(move || {
        // Seed through the same durable admission and tag APIs the gateway uses,
        // then release the lease before its supervised process opens the store.
        let descriptor = StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "default".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_str().unwrap().into(),
            },
        };
        let mids = MidStore::open(&descriptor).unwrap();
        let ledger = StepLedger::from_shared(mids.shared_store()).unwrap();
        let scope = ledger.current_scope(&seed_root, "daemon-session").unwrap();
        let bytes = br#"{ "role": "user", "content": "durably admitted" }"#.to_vec();
        let source = SourceMessage::native(0, bytes.clone(), bytes);
        ledger
            .with_actor(&scope, |actor| actor.admit(source.clone()).map(|_| ()))
            .unwrap();
        let shared = mids.shared_store();
        let high_water = thalamus_high_water::check(
            &shared,
            &thalamus_high_water::Config::new(
                "thalamus",
                &path,
                &[
                    thalamus_runner_core::high_water::TAGS,
                    thalamus_runner_core::high_water::NOTICES,
                    thalamus_high_water::LINEAGES,
                ],
            ),
        )
        .unwrap()
        .finish(shared.clone(), thalamus_runner_core::high_water::repair)
        .unwrap();
        let tags = TagStore::from_shared(shared, high_water).unwrap();
        let session =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: common::MODULE_ID,
                harness: "claude-code",
                session: "daemon-session",
            });
        // Seed what the gateway's admission writes: the exposed bound, then the
        // message frozen with its computed number under the computed rules.
        tags.expose(&session, 1).unwrap();
        use thalamus_core::mid::cc_step_state::{
            FrozenAnswer, MessageOutcome, StepFence, SubjectOutcome, ViewGeneration,
        };
        let fence = StepFence {
            request_id: format!("{}-tags-0", scope.lineage_id()),
            source_mid: source.mid.clone(),
            input_digest: part_digest(std::str::from_utf8(&source.ingest).unwrap()),
            declaration_generation: cortexkit_role_llm_runner::tags::RULES_FEATURE.into(),
            view: ViewGeneration {
                compaction_id: "initial".into(),
                version: 0,
            },
            parts: vec!["0".into()],
        };
        ledger
            .with_actor(&scope, |actor| {
                actor.begin_step(fence.clone())?;
                actor.freeze_step_with_served(
                    &fence,
                    FrozenAnswer {
                        wire: Vec::new(),
                        outcome: MessageOutcome::Applied(vec![SubjectOutcome {
                            part: "0".into(),
                            operations: b"[]".to_vec(),
                            tags: vec!["§1§".into()],
                        }]),
                    },
                    Some(
                        r#"{ "role": "user", "content": "§1§ durably admitted" }"#
                            .as_bytes()
                            .to_vec(),
                    ),
                )
            })
            .unwrap();
    })
    .await
    .unwrap();
    let gateway = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let provider = ckdev_binary(std::env::current_exe().unwrap());
    let wrapper = rig.join("provider.sh");
    std::fs::write(&wrapper, format!("#!/bin/sh\nexport RUNNER_READ_CONNECTION=\"$2\"\nexec '{}' --exact {TEST} --ignored --nocapture\n", provider.display())).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let answers = rig.join("answers.json");
    let configuration = json!({"version":1,"storage":{"backend":"sqlite","data_home":data},"modules":{
        "thalamus":{"program":gateway,"reserved":true,"args":[],"env":{"AIPROXY_LISTEN":"127.0.0.1:0","AIPROXY_TRANSFORM_TARGET":"","AIPROXY_STATE_DIR":rig.join("state")}},
        "magic-context":{"program":wrapper,"reserved":true,"args":[],"env":{"RUNNER_READ_PROVIDER":"yes","RUNNER_READ_PROJECT":bind_project,"RUNNER_READ_ANSWERS":answers}}
    }});
    std::fs::write(
        config.join("subc.jsonc"),
        serde_json::to_vec_pretty(&configuration).unwrap(),
    )
    .unwrap();
    let mut command = tokio::process::Command::new(daemon);
    command
        .process_group(0)
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_DATA_HOME", &data)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::from(
            std::fs::File::create(rig.join("daemon.log")).unwrap(),
        ))
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    common::isolate_child_homes(command.as_std_mut(), &rig);
    common::set_test_child_umask(command.as_std_mut());
    let mut daemon = Daemon(command.spawn().unwrap(), rig.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let connection = runtime.join("subc-connection.json");
    while !connection.exists() {
        assert!(daemon.0.try_wait().unwrap().is_none(), "daemon exited");
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon published no connection file"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap();
    let status = call_when_ready(
        &consumer,
        RouteTarget::ManagementSurface {
            module_id: "thalamus".into(),
        },
        BindIdentity::new(&project, "runner-read-test", "status"),
        "proxy.status",
        json!({}),
        CallOptions {
            timeout: Duration::from_secs(5),
            route_retry_deadline: Duration::from_secs(4),
            ..CallOptions::default()
        },
    )
    .await;
    let status: Value = serde_json::from_slice(&status).unwrap();
    assert_eq!(
        status["result"]["storage"]["ok"], true,
        "gateway store did not boot: {status}"
    );
    call_when_ready(
        &consumer,
        RouteTarget::ManagementSurface {
            module_id: "magic-context".into(),
        },
        BindIdentity::new(&project, "runner", "wake-provider"),
        "role.describe",
        json!({}),
        CallOptions {
            timeout: Duration::from_secs(5),
            route_retry_deadline: Duration::from_secs(4),
            ..CallOptions::default()
        },
    )
    .await;
    while !answers.exists() {
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "daemon exited; evidence {}",
            rig.display()
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "provider never read gateway; evidence {}",
            rig.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let wrapped: Value = serde_json::from_slice(&std::fs::read(&answers).unwrap()).unwrap();
    // Every role reply body is exactly `{"result": <answer>}`; the contract's reader
    // refuses any other shape before the answers inside are read.
    let mut answers = serde_json::Map::new();
    for (method, body) in wrapped.as_object().unwrap() {
        let answer: Value =
            cortexkit_role_llm_runner::wire::read_reply(&serde_json::to_vec(body).unwrap())
                .unwrap_or_else(|e| panic!("{method} is not wrapped once: {e}: {body}"));
        answers.insert(method.clone(), answer);
    }
    cortexkit_role_llm_runner::describe::check_describe(&answers["role.describe"]).unwrap();
    let page = &answers["session.read"];
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert_eq!(
        page["messages"][0]["message"]["content"],
        "durably admitted"
    );
    assert_eq!(
        page["messages"][0]["tags"],
        json!([{"part":"0","tag":"§1§"}])
    );
    assert_eq!(answers["session.resolve"]["content"], "durably admitted");
    assert_eq!(
        answers["session.resolve"]["mid"],
        page["messages"][0]["mid"]
    );
}
