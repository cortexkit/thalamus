//! Private replay fixture. Setup and view files are test controls, never corpus stores.
use async_trait::async_trait;
use cortexkit_role_compaction_provider::{self as contract, view::CompactionView};
use cortexkit_role_tool_provider::catalog::{composition_digest, system_text_digest};
use serde_json::{json, Value};
use std::path::PathBuf;
use subc_client_rs::{serve_with, HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{ModuleManifest, ProviderRole, Tool};

struct Provider(PathBuf);
#[async_trait]
impl ModuleHandler for Provider {
    async fn handle(&self, _: RequestCtx, bytes: Vec<u8>) -> HandlerOutcome {
        let op: Value = serde_json::from_slice(&bytes).unwrap();
        // Each role keeps its envelope, as a provider following both contracts
        // routes them: tool-provider ops are named requests `{name, arguments}`,
        // compaction-provider ops are `{method, params}`. A `tool.catalog` sent as
        // a method is refused here the way Magic Context refuses it.
        let (name, p) = match (op.get("name"), op.get("method")) {
            // The tool-provider describe advertises the compacting preflight the
            // gateway requires at attach.
            (Some(name), None) if name == "role.describe" => {
                return HandlerOutcome::Response(
                    serde_json::to_vec(&json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"fake-0.3.1","capabilities":["compacting-preflight/v1"]}))
                        .unwrap(),
                )
            }
            (Some(name), None) if name == "tool.catalog" => ("tool.catalog", &op["arguments"]),
            (None, Some(method)) if method != "tool.catalog" => {
                (method.as_str().unwrap_or(""), &op["params"])
            }
            _ => {
                return HandlerOutcome::Error {
                    code: "unrecognized_request_shape".into(),
                    message: format!("no op in this role's envelope: {op}"),
                }
            }
        };
        let answer = match name {
            "role.describe" => {
                if self.0.join("reminder-mode").exists() {
                    serde_json::from_str(include_str!("../../../../crates/thalamus-module/testdata/role-describe-compaction-provider.json")).unwrap()
                } else {
                    json!({"majors":[{"version":"compaction-provider/v1","ops":contract::REQUIRED_OPS}],"implementation_version":"fake-0.3.1","capabilities":[],"serializer_profiles":["anthropic-messages"]})
                }
            }
            "tool.catalog" => {
                let mut answer = json!({"generation":"1","catalog_digest":"fixture","tools":[]});
                // Only the composed request carries a composition; the preflight's
                // text item is not needed by the gateway.
                if p.get("system_text").is_some() && p.get("composition").is_some() {
                    let digest = composition_digest(&p["composition"]).unwrap();
                    answer["composition_digest"] = digest.clone().into();
                    answer["system_text"] = json!({"text":"Private async compaction fixture.","item_digest":system_text_digest("Private async compaction fixture."),"preflight_digest":"fixture","composition_digest":digest,"tool_names":[]});
                }
                answer
            }
            "compaction.setup" => {
                let setup: contract::setup::SetupRequest =
                    serde_json::from_value(p.clone()).unwrap();
                assert_eq!(setup.params["serializer_profile"], "anthropic-messages");
                std::fs::write(self.0.join("setup.json"), p.to_string()).unwrap();
                json!({"answer":"ready","request_id":setup.request_id,"serializer_profile":"anthropic-messages","initial":{"compaction_id":"fixture","version":1,"range":{"from":0,"to":0},"replacement":[]}})
            }
            "view.get" => {
                let view: CompactionView =
                    serde_json::from_slice(&std::fs::read(self.0.join("view.json")).unwrap())
                        .unwrap();
                view.check().unwrap();
                assert_eq!(p["session_ref"], view.session_ref);
                assert_eq!(p["view_version"], view.view_version);
                std::fs::write(self.0.join("fetched"), "1").unwrap();
                json!({"answer":"view","view":view})
            }
            "compaction.ride" => json!({"answer":"nothing"}),
            method => {
                return HandlerOutcome::Error {
                    code: "unknown_method".into(),
                    message: method.into(),
                }
            }
        };
        HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
    }
}
#[tokio::main]
async fn main() {
    let connection = std::env::args_os()
        .skip_while(|a| a != "--subc")
        .nth(1)
        .expect("--subc connection");
    let root = PathBuf::from(std::env::var_os("ASYNC_FIXTURE_ROOT").expect("fixture root"));
    if root.join("reminder-mode").exists() {
        tokio::spawn(send_reminder(PathBuf::from(&connection), root.clone()));
    }
    let manifest = ModuleManifest::builder("magic-context", "0.0.0")
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![Tool {
                name: "role.describe".into(),
                description: None,
                execution_mode: subc_protocol::manifest::ExecutionMode::Pure,
                schema: json!({"type":"object"}),
            }],
            identity_scope: vec![],
            concurrency: subc_protocol::manifest::Concurrency::StatelessParallel,
            emits_push: false,
            sub_supervises: false,
        }])
        .build();
    serve_with(&PathBuf::from(connection), manifest, Provider(root))
        .await
        .unwrap();
}

/// The private tool writes the trigger only after Claude Code has started executing it.
/// The runner call uses the fake Magic Context module's daemon-issued launch nonce.
async fn send_reminder(connection: PathBuf, root: PathBuf) {
    while !root.join("reminder-trigger").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let request: Value =
        serde_json::from_slice(&std::fs::read(root.join("reminder-request.json")).unwrap())
            .unwrap();
    let answer = runner_call(&connection, &root, "session.send", request).await;
    std::fs::write(root.join("reminder-accepted.json"), answer.to_string()).unwrap();
    while !root.join("reminder-read-trigger").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let page = runner_call(
        &connection,
        &root,
        "session.read",
        json!({"from_ordinal":0,"limit":1000}),
    )
    .await;
    std::fs::write(root.join("reminder-read.json"), page.to_string()).unwrap();
}

async fn runner_call(
    connection: &std::path::Path,
    root: &std::path::Path,
    method: &str,
    params: Value,
) -> Value {
    let setup: Value =
        serde_json::from_slice(&std::fs::read(root.join("setup.json")).unwrap()).unwrap();
    let project = std::fs::read_to_string(root.join("reminder-project")).unwrap();
    let consumer = match subc_client_rs::SubcConsumer::connect(
        connection,
        subc_client_rs::ConsumerOptions::default(),
    )
    .await
    {
        Ok(consumer) => consumer,
        Err(error) => return json!({"error":error.to_string()}),
    };
    match consumer
        .call(
            subc_protocol::RouteTarget::ManagementSurface {
                module_id: "thalamus".into(),
            },
            subc_protocol::BindIdentity::new(project, "runner", setup["session"].as_str().unwrap()),
            serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            subc_client_rs::CallOptions {
                consumer_identity: Some(subc_client_rs::ConsumerIdentity {
                    module_id: "magic-context".into(),
                    launch_nonce: subc_os::launch_nonce().unwrap().unwrap().value().to_owned(),
                }),
                role_versions: Some([("llm-runner".into(), "v1".into())].into_iter().collect()),
                ..Default::default()
            },
        )
        .await
    {
        // An llm-runner role reply body is exactly `{"result": <answer>}`. Hand back
        // the answer, and report any other shape as an error rather than a reply.
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes).unwrap() {
            Value::Object(mut body) if body.len() == 1 && body.contains_key("result") => {
                body.remove("result").unwrap()
            }
            other => {
                json!({"error":format!("{method} reply is not exactly {{\"result\": <answer>}}: {other}")})
            }
        },
        Err(error) => json!({"error":error.to_string()}),
    }
}
