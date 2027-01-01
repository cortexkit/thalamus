//! Controlled Approvals and a zero-traffic spender for the private Tracker trial.
use serde_json::{json, Value};
use std::{io::Write, path::PathBuf, sync::Mutex, time::Duration};
use subc_client_rs::{async_trait, HandlerOutcome, ModuleHandler, RequestCtx, SubcConsumer};
use subc_protocol::{manifest::*, RouteTarget};

const VERSION: &str = "0.0.0";

pub(super) async fn wait_for_held_step(root: PathBuf, request: &Value) {
    let path = request["arguments"]["filePath"].as_str().unwrap();
    let first_step_tool = root.join("first-step-trial").is_file()
        && path.split_once('-').is_some_and(|(prefix, rest)| {
            prefix == "synthetic"
                && rest.strip_prefix("case-").is_some_and(|number| {
                    number
                        .strip_suffix(".txt")
                        .is_some_and(|n| n.parse::<u32>().is_ok_and(|n| n < 10))
                })
        });
    assert!(
        first_step_tool
            || matches!(
                path,
                "synthetic-case-0.txt"
                    | "synthetic-case-1.txt"
                    | "synthetic-next-0.txt"
                    | "synthetic-next-1.txt"
            ),
        "{request}"
    );
    let permit = root.join(path);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !permit.is_file() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the trial never released {path}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

struct Fixture {
    root: PathBuf,
    cards: Mutex<Vec<Value>>,
}

impl Fixture {
    fn answer(&self, request: &Value) -> Value {
        let payload = &request["params"];
        let mut cards = self.cards.lock().unwrap();
        match request["method"].as_str().unwrap() {
            "consent.request" => {
                let reference = &payload["requester_ref"];
                assert!(reference.is_string(), "{payload}");
                let index = cards
                    .iter()
                    .position(|card| &card["requester_ref"] == reference)
                    .unwrap_or_else(|| {
                        cards.push(payload.clone());
                        cards.len() - 1
                    });
                json!({"elicitation_id": Self::id(index)})
            }
            "consent.get" => {
                let id = payload["elicitation_id"].as_str().unwrap();
                let (index, card) = cards
                    .iter()
                    .enumerate()
                    .find(|(i, _)| Self::id(*i) == id)
                    .unwrap_or_else(|| panic!("unknown trial card {id}"));
                self.record(index, card)
            }
            "consent.answers" => {
                let records: Vec<_> = cards
                    .iter()
                    .enumerate()
                    .map(|(i, card)| self.record(i, card))
                    .filter(|card| card["state"] == "answered")
                    .collect();
                json!({"records":records})
            }
            "consent.withdraw" => json!({"withdrawn":true}),
            method => panic!("unexpected Approvals method {method}"),
        }
    }

    fn id(index: usize) -> String {
        format!("el_trial_{index}")
    }

    fn record(&self, index: usize, card: &Value) -> Value {
        let id = Self::id(index);
        let mut record = json!({"elicitation_id":id,"requester_ref":card["requester_ref"],
            "kind":"consent","state":"pending"});
        if let Ok(choice) = std::fs::read_to_string(self.root.join(&id)) {
            assert!(
                card["options"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|option| option["id"] == choice),
                "{choice:?} is not a choice on {card}"
            );
            record["state"] = json!("answered");
            record["answered_choice_id"] = json!(choice);
            record["presence"] = json!("verified");
        }
        record
    }

    fn trace(&self, file: &str, request: &Value, response: &Value) {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join(file))
            .unwrap()
            .write_all(format!("{}\n", json!({"request":request,"response":response})).as_bytes())
            .unwrap();
    }

    async fn reserve_prior(&self) {
        let consumer = SubcConsumer::connect(
            &self.root.join("runtime/subc-connection.json"),
            Default::default(),
        )
        .await
        .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let status = self.call(&consumer, "spend.limits.status", json!({})).await;
            if status["result"]["overall"]["day"]["limit_nanos"] == 1_000_000_000 {
                assert_eq!(status["result"]["at_limit"], "card", "{status}");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "Tracker didn't load trial config: {status}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let prior_nanos = std::env::var("FIXTURE_APPROVAL_PRIOR_NANOS")
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let prior = self
            .call(
                &consumer,
                "budget.verdict",
                json!({"kind":"model", "request_id":"prior",
            "credential_id":"unrelated-synthetic-job", "est_cost_nanos":prior_nanos}),
            )
            .await;
        assert_eq!(prior["result"]["decision"], "allow", "{prior}");
        assert!(prior["result"]["hold_id"].is_string(), "{prior}");
        std::fs::write(self.root.join("prior-ready"), b"").unwrap();
    }

    async fn call(&self, consumer: &SubcConsumer, method: &str, params: Value) -> Value {
        let request = json!({"method":method,"params":params});
        let answer = match consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: "astrocyte".into(),
                },
                serde_json::from_value(json!({"harness":"isolated-trial","session":"prior-job"}))
                    .unwrap(),
                request.to_string().into_bytes(),
                Default::default(),
            )
            .await
        {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
            Err(error) => json!({"error":error.to_string()}),
        };
        self.trace("prior.jsonl", &request, &answer);
        answer
    }

    async fn day_change_calls(&self, mailbox: PathBuf) {
        let consumer = SubcConsumer::connect(
            &self.root.join("runtime/subc-connection.json"),
            Default::default(),
        )
        .await
        .unwrap();
        let request = mailbox.join("request.json");
        loop {
            if !request.is_file() {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            let ask: Value = serde_json::from_slice(&std::fs::read(&request).unwrap()).unwrap();
            std::fs::remove_file(&request).unwrap();
            let method = ask["method"].as_str().unwrap();
            assert!(
                matches!(method, "budget.verdict" | "spend.limits.status")
                    || (method == "spend.limits.events"
                        && self.root.join("first-step-trial").is_file())
            );
            let reply = self.call(&consumer, method, ask["params"].clone()).await;
            let pending = mailbox.join("reply.pending");
            std::fs::write(&pending, reply.to_string()).unwrap();
            std::fs::rename(pending, mailbox.join("reply.json")).unwrap();
        }
    }
}

#[async_trait]
impl ModuleHandler for Fixture {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request = serde_json::from_slice(&body).unwrap();
        let response = json!({"result":self.answer(&request)});
        self.trace("approvals.jsonl", &request, &response);
        HandlerOutcome::Response(response.to_string().into_bytes())
    }
}

pub(super) async fn run(
    id: &str,
    root: PathBuf,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    assert!(root.is_absolute() && root.join("isolated-test").is_file());
    let mut manifest = ModuleManifest::builder(id, VERSION)
        .registration_channel(true)
        .build();
    match id {
        "cingulate" => {
            manifest.capabilities = Some(CapabilityDeclarations {
                provides: vec![
                    "card-requester-astrocyte/v1".into(),
                    "consent-card-picks/v1".into(),
                    "card-no-answer/v1".into(),
                ],
                requires: vec![],
                must_never_reach: vec![],
            });
            manifest.provides = vec![ProviderRole::ManagementSurface {
                operations: [
                    "consent.answers",
                    "consent.request",
                    "consent.get",
                    "consent.withdraw",
                ]
                .map(|name| ManagementOperation {
                    name: name.into(),
                    kind: if matches!(name, "consent.answers" | "consent.get") {
                        ManagementOperationKind::Query
                    } else {
                        ManagementOperationKind::Mutate
                    },
                    description: None,
                })
                .into(),
                concurrency: Concurrency::Serial,
                config_schema: json!({}),
                observability: vec![],
                identity_scope: vec![],
            }];
        }
        "broca" => {
            manifest.consumes = vec![ConsumerRole::ServiceClient {
                of: vec!["astrocyte".into()],
            }]
        }
        _ => panic!("unexpected trial module {id}"),
    }
    let setup = Fixture {
        root: root.clone(),
        cards: Mutex::default(),
    };
    let (handle, serving) = subc_client_rs::serve_from_env_with_handle(
        manifest,
        Fixture {
            root: root.clone(),
            cards: Mutex::default(),
        },
    )
    .await?;
    let serving = tokio::spawn(serving);
    handle.set_ready(true).await?;
    std::fs::write(root.join(format!("{id}-ready")), VERSION)?;
    if id == "broca" {
        setup.reserve_prior().await;
        let mailbox = root.join("day-change-budget");
        if mailbox.is_dir() {
            // The public Tracker accepts budget calls only from a reserved module.
            // Take the trial's seed and status requests through the same fixture as the prior hold.
            tokio::select! {
                () = setup.day_change_calls(mailbox) => {},
                result = serving => result??,
            }
            return Ok(());
        }
    }
    serving.await??;
    Ok(())
}
