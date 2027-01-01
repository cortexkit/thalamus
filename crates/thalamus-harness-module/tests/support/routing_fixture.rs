//! Synthetic metadata and scriptable budget answers for the real routing rig.
use serde_json::{json, Value};
use std::{collections::HashMap, io::Write, path::PathBuf};
use subc_protocol::{Frame, FrameType};

const MODEL: &str = "anthropic/claude-haiku-5-5";

pub(super) struct Fixture {
    id: String,
    root: PathBuf,
    caller: HashMap<(u16, u32), Value>,
    direct_checks: usize,
}

impl Fixture {
    pub(super) fn for_module(id: &str, manifest: &mut Value) -> Option<Self> {
        let root = PathBuf::from(std::env::var_os("FIXTURE_REAL_ROUTING")?);
        let ops: &[&str] = match id {
            "claustrum" => &[
                "credential.list_scoped",
                "credential.get_scoped",
                "credential.report_auth_failure",
            ],
            "astrocyte" => &["budget.verdict", "budget.release", "budget.withdraw"],
            "fusiform" => &[
                "catalog.get",
                "catalog.status",
                "plan.prices",
                "quality.grades",
            ],
            _ => panic!("unsupported routing fixture module: {id}"),
        };
        if id == "fusiform" {
            manifest["provides"][0]["tools"] = json!(ops
                .iter()
                .map(|name| json!({
                    "name": name, "execution_mode": "pure", "schema": {"type":"object"}
                }))
                .collect::<Vec<_>>());
        } else {
            if id == "astrocyte" {
                manifest["capabilities"] = json!({"provides":["budget/v1", "budget-strict-placement/v1",
                    "budget-run-estimate/v1"], "requires":[], "must_never_reach":[]});
                manifest["provides"] = json!([{"role":"management_surface","operations":[],
                    "config_schema":{"type":"object"},"observability":[],"identity_scope":[],
                    "concurrency":"module_managed"}]);
            }
            let names = manifest["provides"][0]["operations"]
                .as_array_mut()
                .unwrap();
            names.extend(ops.iter().map(|name| {
                json!({"name":name,"kind": if matches!(*name,
                "credential.list_scoped" | "credential.get_scoped") {"query"} else {"mutate"}})
            }));
        }
        Some(Self {
            id: id.into(),
            root,
            caller: HashMap::new(),
            direct_checks: 0,
        })
    }

    fn read(&self, name: &str) -> Value {
        serde_json::from_slice(&std::fs::read(self.root.join(name)).unwrap()).unwrap()
    }

    pub(super) fn answer(&mut self, frame: &Frame, body: &Value) -> Option<(FrameType, Value)> {
        if body["op"] == "route.bind" {
            let channel = body["route_channel"].as_u64().unwrap() as u16;
            let epoch = body["epoch"].as_u64().unwrap() as u32;
            self.caller
                .insert((channel, epoch), body["principal"].clone());
            // Module-secret routes still need the existing fixture's attestation handling.
            return (self.id != "claustrum")
                .then(|| (FrameType::Response, json!({"op":"route.bind"})));
        }
        let caller = self
            .caller
            .get(&(frame.header.channel, frame.header.epoch))
            .cloned()
            .unwrap_or(Value::Null);
        let name = body["method"].as_str().or_else(|| body["name"].as_str())?;
        let (ty, answer) = match name {
            "credential.list_scoped" => (FrameType::Response, self.list()),
            "credential.get_scoped" => (
                FrameType::Response,
                self.get(&body["params"]["credential_id"]),
            ),
            "credential.report_auth_failure" => (FrameType::Response, json!({"reported": false})),
            "catalog.get" | "catalog.status" | "plan.prices" | "quality.grades" => {
                self.catalog(name, &body["arguments"])
            }
            "budget.verdict" => (FrameType::Response, self.verdict(&caller, &body["params"])),
            "budget.release" => (FrameType::Response, json!({"released":true})),
            "budget.withdraw" => (FrameType::Response, json!({"withdrawn":true})),
            _ => return None,
        };
        // The runner's catalog client reads the tool response directly. Routing's
        // existing probe uses the result envelope and does not rely on this shape.
        let bare_catalog = self.id == "fusiform"
            && caller["module_id"] == thalamus_harness_module::MODULE_ID
            && self.root.join("stated-rates").exists();
        let answer = if ty == FrameType::Response && !bare_catalog {
            json!({"result":answer})
        } else {
            answer
        };
        let line = json!({"caller":caller, "request":body, "answer":answer});
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join(format!("{}.jsonl", self.id)))
            .unwrap()
            .write_all(format!("{line}\n").as_bytes())
            .unwrap();
        Some((ty, answer))
    }

    fn list(&self) -> Value {
        let keys = self.read("keys.json");
        let credentials: Vec<_> = keys
            .as_array()
            .unwrap()
            .iter()
            .map(|name| {
                let id = credential(name.as_str().unwrap());
                json!({"id":id,"account_id":id,"type":"apikey","auth_method":"apikey",
                "categories":["llm-provider"],"state":"active","operations":["get"],
                "provider_ids":["anthropic"],"serves":["anthropic"],"record_version":1})
            })
            .collect();
        json!({"view":keys.to_string(),"credentials":credentials})
    }

    fn get(&self, id: &Value) -> Value {
        if let Some(name) = self
            .read("keys.json")
            .as_array()
            .unwrap()
            .iter()
            .find_map(|name| {
                let name = name.as_str().unwrap();
                (id == &credential(name)).then_some(name.to_owned())
            })
        {
            let token = format!("fixture-token-{name}");
            return json!({"account_id":id,"credential_id":id,
                "record_version":1,"payload":token.as_bytes()});
        }
        // The real vault reports a missing credential in the response, not an error frame.
        json!({"error":{"class":"permanent","code":"not_found"}})
    }

    fn catalog(&self, name: &str, args: &Value) -> (FrameType, Value) {
        let price = self.read("price.json").as_i64().unwrap();
        let rate = |units: i64| {
            let mut fact = json!({"state":"priced","currency":"USD","units":units * 1_000_000_000,"exponent":9});
            if self.root.join("stated-rates").exists() {
                fact["unit_provenance"] = json!({"kind":"stated"});
            }
            fact
        };
        let mut page = json!({"catalog_version":price,"resolved_at_ms":1_800_000_000_000_i64 + price,
            "source":"models.dev","models": {MODEL: {"existence":"present",
                "model.family":"claude","limit.context":200_000,"limit.output":32_000,
                "capability.tool_call":true,"rate.input":rate(2),"rate.output":rate(price)}}});
        if self.root.join("first-step-trial").is_file() {
            page["models"][MODEL]["rate.cache_read"] = json!({"state":"priced","currency":"USD",
                "units":200_000_000,"exponent":9,"unit_provenance":{"kind":"stated"}});
        }
        let reply = match name {
            "catalog.get" if args["auth_method"].is_string() => {
                return (
                    FrameType::Error,
                    json!({"code":"no_coverage","message":"Use the ordinary test catalog rates"}),
                )
            }
            "catalog.get" => page,
            "catalog.status" => json!({"catalog_version":price,"source":"models.dev",
                "model_count":1,"era_count":1,"recent_polls":[]}),
            "plan.prices" => json!({"catalog_version":price,"plans":[],"models":{}}),
            "quality.grades" => json!({"grades":[]}),
            _ => unreachable!(),
        };
        (FrameType::Response, reply)
    }

    fn verdict(&mut self, caller: &Value, ask: &Value) -> Value {
        let script = self.read("budget.json");
        let routing = caller["module_id"] == "striatum";
        // A hold lookup must not place money or open a card.
        if ask["card"] == "never" && ask["credential_id"].is_null() {
            return json!({"decision":"allow"});
        }
        let named = ask["credential_id"] == script["card_key"];
        let direct = script["owner"] == "runner";
        if direct && !routing && named {
            self.direct_checks += 1;
        }
        let at_card = named
            && if direct {
                !routing && self.direct_checks >= 2
            } else {
                routing
            };
        if at_card && script["allowed"] == false {
            return json!({"decision":"pending","card_id":"fixture-card","limit":{
                "scope":"overall","period":"month","limit_nanos":80_000,
                "spent_nanos":80_000,"resets_at_ms":script["reset"]}});
        }
        if routing && at_card {
            return json!({"decision":"allow","hold_id":format!("hold-{}",
                ask["request_id"].as_str().unwrap()),"hold_expires_at_ms":script["reset"].as_u64().unwrap()+300_000});
        }
        json!({"decision":"allow"})
    }
}

fn credential(name: &str) -> String {
    format!("apikey:anthropic:thalamus-fixture-{name}")
}
