//! In-memory doubles for the `llm-runner/v1` surface's tests: a tool-provider factory that
//! answers `tool.catalog` from the plan's own composition. The host the runner's tests
//! drive is `runner::stand_in`'s.
//!
//! Included by the crate's unit tests as `use crate as hm;`, so it names the module only
//! through `hm`.
use super::hm::{
    management::SessionScope,
    native_tools::{
        LateResultsDeclaration, OpenedRoute, Outcome, Provider, ProviderReply, Route,
        RouteOpenError, ToolFailure,
    },
};
use async_trait::async_trait;
use cortexkit_role_tool_provider::{
    call::ToolMajorPin,
    catalog::{schema_digest, ToolVersion},
    errors::tool_major_changed,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

/// Tools as `(name, capability tags)`.
type Tools = Vec<(String, Vec<String>)>;
type WithdrawReplies = BTreeMap<String, VecDeque<Result<Value, Outcome>>>;
type ToolErrors = BTreeMap<(String, String), VecDeque<Outcome>>;
type InputReplies = BTreeMap<(String, String), Vec<(Value, Result<Value, Outcome>)>>;

/// A tool provider that answers every `tool.catalog` with the tools the composition
/// lists for it, so a plan's fetch always agrees with the plan unless a test says
/// otherwise.
#[derive(Default)]
pub struct FakeProvider {
    pub modules: Mutex<BTreeSet<String>>,
    /// Modules whose fetch fails as unavailable.
    pub down: Mutex<BTreeSet<String>>,
    /// Extra tools a module answers beyond its composition entry: `(name, capabilities)`.
    pub extra: Mutex<BTreeMap<String, Tools>>,
    /// System text per module; a module without one answers an empty text.
    pub texts: Mutex<BTreeMap<String, String>>,
    /// The last composition seen, used for fetches that carry none (the host's own).
    pub composition: Mutex<Option<Value>>,
    pub requests: Mutex<Vec<(String, Value)>>,
    pub requests_wake: tokio::sync::Notify,
    pub commands: Mutex<BTreeMap<String, Value>>,
    pub command_replies: Mutex<BTreeMap<String, Value>>,
    /// Model-facing replies keyed by the provider module and native tool name.
    pub tool_replies: Mutex<BTreeMap<(String, String), Value>>,
    /// Replies for exact tool inputs, before falling back to `tool_replies`.
    pub tool_replies_by_input: Mutex<InputReplies>,
    /// Scripted dispatch errors, delivered after the tool gate permits the reply.
    pub tool_errors: Mutex<ToolErrors>,
    /// Scripted refusals the provider itself answers a call with (a provider error reply,
    /// not a transport failure), one per call, in order.
    pub tool_refusals: Mutex<ToolErrors>,
    /// Requests dropped by the fake transport before the provider receives them.
    pub undelivered_tools: Mutex<BTreeSet<(String, String)>>,
    pub undelivered_count: std::sync::atomic::AtomicUsize,
    /// Scripted `tool.withdraw` replies, consumed in order per module.
    pub withdraw_replies: Mutex<WithdrawReplies>,
    /// Pause withdrawal replies after recording the provider request.
    pub withdraw_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Per module and tool, a replacement catalog description.
    pub tool_descriptions: Mutex<BTreeMap<(String, String), String>>,
    /// Per module and tool, a replacement catalog input schema.
    pub tool_schemas: Mutex<BTreeMap<(String, String), Value>>,
    /// Per module and tool, the execution mode that its catalog entry declares.
    pub catalog_modes: Mutex<BTreeMap<(String, String), String>>,
    /// Per module and tool, the catalog's declared maximum reply time in milliseconds.
    pub tool_reply_max_ms: Mutex<BTreeMap<(String, String), u64>>,
    /// Per module and tool, the version its catalog and call admission use.
    pub tool_versions: Mutex<BTreeMap<(String, String), ToolVersion>>,
    /// Catalog entries declared read-only for fork dispatch.
    pub read_only_tools: Mutex<BTreeSet<(String, String)>>,
    pub remote_tools: Mutex<BTreeSet<(String, String)>>,
    /// Per module and tool, the result format its catalog entry declares
    /// (`tool-result/v1` lets the tool hold a call).
    pub result_formats: Mutex<BTreeMap<(String, String), String>>,
    /// While set, a tool call answered from `tool_replies` waits for a permit, so a test
    /// can act while the call runs.
    pub tool_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Pause a particular call without holding the other calls in its step.
    pub tool_gates_by_call: Mutex<BTreeMap<String, Arc<tokio::sync::Semaphore>>>,
    pub command_delay_ms: Mutex<u64>,
    pub command_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub command_open_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub invocation_log: Mutex<Option<std::path::PathBuf>>,
    pub pull_gates: Mutex<BTreeMap<String, Arc<tokio::sync::Semaphore>>>,
    pub late: Mutex<Vec<Value>>,
    /// Route opens, with the session recorded for dispatch routes only.
    pub opened: Mutex<Vec<(String, Option<String>, SessionScope)>>,
    /// Every project root a session's tools were asked to be served for.
    /// Per module, a tool its default variant leaves out: a request naming no `preset`
    /// is served without it, as a real provider serves a preset-less request its default
    /// variant (`tool-provider/v1` §3).
    pub default_variant_drops: Mutex<BTreeMap<String, String>>,
    /// Per module, the rich UI stamp its system-text answer declares
    /// (`system_text.rich_ui`, tool-provider §3).
    pub rich_ui: Mutex<BTreeMap<String, Value>>,
    /// Modules whose manifest declares `system-text-default/v1`.
    pub system_text_default: Mutex<BTreeSet<String>>,
    /// Per module, a suffix on its catalog digest: a provider whose digest covers the
    /// composition moves it for a plan change that leaves every tool definition alone.
    pub catalog_salt: Mutex<BTreeMap<String, String>>,
    /// A failed full catalog read, while a digest probe still succeeds.
    pub full_catalog_down: Mutex<BTreeSet<String>>,
    /// While set, requests and route opens are answered but not kept in `requests` and
    /// `opened`, so a long measurement's memory counts the runner, not this log.
    pub unrecorded: std::sync::atomic::AtomicBool,
    /// The execution modes the daemon's catalog declares, as `(module, tool, mode)`.
    pub execution_modes: Mutex<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>>,
    /// How many more catalog reads of the execution modes fail, as an unreachable daemon
    /// would make them.
    pub execution_modes_failing: std::sync::atomic::AtomicUsize,
    /// Modules whose manifest declares `call-yield/v1`: they serve `tool.yield`.
    pub call_yield: Mutex<BTreeSet<String>>,
    /// Per module whose manifest also declares `held-release/v1`, the result it gives a held
    /// call that it lets go.
    pub held_release: Mutex<BTreeMap<String, Value>>,
    /// Modules whose manifest declares `stop-session/v1`: they serve `tool.stop_session`.
    pub stop_session: Mutex<BTreeSet<String>>,
    /// Modules whose catalog declares the `late_results` session capability.
    pub late_results: Mutex<BTreeSet<String>>,
    /// Modules whose catalog declares `reply_custody` with `late_results` and `call_key`
    /// (tool-provider §7.1).
    pub reply_custody: Mutex<BTreeSet<String>>,
    /// Per module and tool, the result a call keeps running to when its route closes
    /// under it. Only a call sent on a route that opted into reply custody keeps running;
    /// its entry waits in `custody_running` until [`FakeProvider::finish_custody_calls`].
    pub custody_results: Mutex<BTreeMap<(String, String), Value>>,
    pub custody_running: Mutex<Vec<Value>>,
    /// The modules of the routes opened with the `reply_custody` opt-in.
    pub custody_opened: Mutex<Vec<String>>,
    /// Scripted `role.describe` replies for tests that exercise role discovery.
    pub role_descriptions: Mutex<BTreeMap<String, Value>>,
    learned_descriptions: Mutex<BTreeMap<String, Arc<LateResultsDeclaration>>>,
    /// Per module and tool, the final frame a call of it waiting on `tool_gate` gets once
    /// a `tool.yield` hands it back, such as a held reply marked `yielded`. A tool without
    /// one keeps waiting on the gate.
    pub yield_replies: Mutex<BTreeMap<(String, String), Value>>,
    /// Per module, how it answers `tool.yield`; `accepted` when absent. An accepted yield
    /// hands the call back.
    pub yield_answers: Mutex<BTreeMap<String, Value>>,
    /// Delay both the answer to `tool.yield` and the original call's yielded reply.
    pub yield_delay: Mutex<Duration>,
    /// The keys of the calls handed back, and what wakes a call waiting to be.
    pub handed_back: Mutex<BTreeSet<String>>,
    pub handed_back_wake: tokio::sync::Notify,
    /// Per module, its answer to `tool.stop_session`; `{"items": []}` when absent.
    pub stop_replies: Mutex<BTreeMap<String, Value>>,
    /// Modules that don't answer `tool.stop_session` for as long as they are in here.
    pub stop_hangs: Mutex<BTreeSet<String>>,
    /// While set, a catalog request (a plan item's tools or system text) waits for a
    /// permit, so a test can act while admission fetches.
    pub catalog_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// How many catalog requests have waited on `catalog_gate`.
    pub catalog_waits: std::sync::atomic::AtomicUsize,
}

impl FakeProvider {
    pub fn no_argument_probes(&self, plan: &mut Value, module: &str) {
        self.probe_tools(
            plan,
            module,
            &["probe_empty_properties", "probe_no_properties"],
        );
        self.tool_schemas.lock().unwrap().insert(
            (module.into(), "probe_empty_properties".into()),
            json!({"type":"object","additionalProperties":false,"properties":{}}),
        );
        self.tool_replies.lock().unwrap().insert(
            (module.into(), "probe_no_properties".into()),
            json!({"content":[{"type":"text","text":"NO_ARGUMENT_TOOL_RAN"}]}),
        );
    }

    /// Add tools without arguments, named `names`, to those `plan` takes from `module`.
    pub fn probe_tools(&self, plan: &mut Value, module: &str, names: &[&str]) {
        let tools = plan["composition"]["providers"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|provider| provider["provider"] == module)
            .unwrap()["tools"]
            .as_array_mut()
            .unwrap();
        for name in names {
            tools.push(json!({"name":name,"capabilities":[]}));
            self.tool_schemas.lock().unwrap().insert(
                (module.into(), (*name).into()),
                json!({"type":"object","additionalProperties":false}),
            );
        }
        tools.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        plan["composition_digest"] = json!(digest(&plan["composition"]));
    }

    pub fn routed_tool(&self, plan: &mut Value, default: &str, tool: &str, caps: &[&str]) {
        self.modules
            .lock()
            .unwrap()
            .insert(ROUTED_TEST_PROVIDER.into());
        self.remote_tools
            .lock()
            .unwrap()
            .insert((default.into(), tool.into()));
        self.extra.lock().unwrap().insert(
            ROUTED_TEST_PROVIDER.into(),
            vec![(
                tool.into(),
                caps.iter().map(|cap| (*cap).to_owned()).collect(),
            )],
        );
        self.tool_replies.lock().unwrap().insert(
            (ROUTED_TEST_PROVIDER.into(), tool.into()),
            json!({"content":[{"type":"text","text":"PERSONAL_WORKSTATION_REPLY"}]}),
        );
        let item = plan["tool_items"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|item| item["provider"] == default)
            .unwrap();
        item["routes"] = json!({"argument":"machine", "description":"Computer to run on",
            "values":[{"value":"workstation","provider":ROUTED_TEST_PROVIDER}]});
    }

    pub fn assert_routed_tool_call(&self, name: &str, arguments: Value) {
        let requests = self.requests.lock().unwrap();
        let sent: Vec<_> = requests
            .iter()
            .filter(|(_, body)| body["name"] == name)
            .collect();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0].0, ROUTED_TEST_PROVIDER);
        assert_eq!(sent[0].1["arguments"], arguments);
    }

    pub fn with_modules(modules: &[&str]) -> Arc<Self> {
        let provider = Self::default();
        *provider.modules.lock().unwrap() = modules.iter().map(|m| (*m).to_owned()).collect();
        Arc::new(provider)
    }
    /// The tools the provider answers for `module`, in catalog order.
    pub fn tools(&self, module: &str, composition: Option<&Value>) -> Tools {
        let remembered = self.composition.lock().unwrap().clone();
        let composition = composition.cloned().or(remembered).unwrap_or(Value::Null);
        let mut tools: Tools = composition["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| p["provider"] == module)
            .flat_map(|p| p["tools"].as_array().cloned().unwrap_or_default())
            .map(|t| {
                (
                    t["name"].as_str().unwrap().to_owned(),
                    t["capabilities"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|c| c.as_str().unwrap().to_owned())
                        .collect(),
                )
            })
            .collect();
        tools.extend(
            self.extra
                .lock()
                .unwrap()
                .get(module)
                .cloned()
                .unwrap_or_default(),
        );
        tools
    }

    /// The calls that kept running past their route's close finish: each one's custody
    /// entry joins the late-results feed.
    pub fn finish_custody_calls(&self) {
        let finished = std::mem::take(&mut *self.custody_running.lock().unwrap());
        self.late.lock().unwrap().extend(finished);
    }

    /// Wait until the call keyed `key` was handed back by an accepted `tool.yield`.
    async fn until_handed_back(&self, key: &str) {
        loop {
            let woken = self.handed_back_wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            if self.handed_back.lock().unwrap().contains(key) {
                return;
            }
            woken.await;
        }
    }
}

pub fn assert_no_argument_chat_tools(body: &Value) {
    let tools = body["tools"].as_array().expect("model request tools");
    let parameters = |name| {
        &tools
            .iter()
            .find(|tool| tool["function"]["name"] == name)
            .unwrap_or_else(|| panic!("model request did not offer {name}: {tools:?}"))["function"]
            ["parameters"]
    };
    let explicit = parameters("probe_empty_properties");
    assert_eq!(explicit["type"], "object", "{explicit}");
    assert_eq!(explicit["properties"], json!({}), "{explicit}");
    assert_eq!(
        parameters("probe_no_properties").to_string(),
        explicit.to_string()
    );
}

pub const ROUTED_TEST_PROVIDER: &str = "fed:0123456789abcdef0123456789abcdef:test-tools";

pub fn record_tool_routes_sample(name: &str, body: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_TOOL_ROUTES_SAMPLES") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(name),
        format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
    )
    .unwrap();
}

pub const PROBE_RESULT_TEXT: &str =
    "Approval needed 🪄\nCall again with {\"resume_id\":\"probe\"}.";

/// One text a provider answers in the size tests, and what the model must read of it.
pub struct SizeCase {
    pub text: String,
    /// The bytes and lines the runner leaves out; `None` for a text within the limits.
    omitted: Option<(usize, usize)>,
}

impl SizeCase {
    /// The text the model reads when its host puts `joiner` between two text blocks.
    pub fn shown(&self, joiner: &str) -> String {
        let Some((bytes, lines)) = self.omitted else {
            return self.text.clone();
        };
        let kept = &self.text[..self.text.len() - bytes];
        let line_end = if kept.ends_with('\n') { "" } else { "\n" };
        let unit = if bytes == 1 { "byte" } else { "bytes" };
        let lines = if lines == 1 {
            format!("1 more line ({bytes} {unit}) was")
        } else {
            format!("{lines} more lines ({bytes} {unit}) were")
        };
        format!("{kept}{joiner}{line_end}[The runner cut this result: {lines} left out.]")
    }
}

/// Texts around the limits of 51,200 bytes and 2,000 lines. A text over either keeps its
/// whole lines that fit, or, when its first line alone is too long, the bytes that fit.
pub fn plan_tool_size_cases() -> Vec<SizeCase> {
    let case = |text: String, omitted| SizeCase { text, omitted };
    let lines = "line has a marker\n".repeat(1_336);
    vec![
        case("x".repeat(40 * 1024), None),
        case("x".repeat(51_200), None),
        case("x".repeat(51_201), Some((1, 0))),
        case(
            format!("{lines}{}END", "x".repeat(32_269)),
            Some((32_272, 1)),
        ),
        case("short\n".repeat(2_000), None),
        case(
            "short\n".repeat(3_000).trim_end().to_owned(),
            Some((5_999, 1_000)),
        ),
        case("x".repeat(65_490), Some((14_290, 0))),
        case("x".repeat(160 * 1024), Some((112_640, 0))),
    ]
}

/// A provider answer over the limits, for the tests which compare the result a host saves
/// with the one its later model requests carry.
pub struct LongAnswer {
    pub name: &'static str,
    pub answer: Result<Value, Outcome>,
    /// How many [`LONG_CHAR`]s the provider sent.
    chars: usize,
}

/// A character no host, note or image data uses, so counting it measures the kept text.
const LONG_CHAR: char = 'ж';
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

/// A success, a failure in an older provider's form, a refusal, and text around an image.
pub fn long_answers() -> [LongAnswer; 4] {
    let long = |chars: usize| LONG_CHAR.to_string().repeat(chars);
    [
        LongAnswer {
            name: "success",
            answer: Ok(json!({"content":[{"type":"text","text":long(30_000)}]})),
            chars: 30_000,
        },
        LongAnswer {
            name: "failure",
            answer: Ok(json!({"output":long(30_000),"isError":true})),
            chars: 30_000,
        },
        LongAnswer {
            name: "refusal",
            answer: Err(Outcome::ProviderError {
                code: "probe_refused".into(),
                message: long(30_000),
                detail: Value::Null,
            }),
            chars: 30_000,
        },
        LongAnswer {
            name: "image",
            answer: Ok(json!({"content":[
                {"type":"text","text":long(25_600)},
                {"type":"image","mimeType":"image/png","data":PNG},
                {"type":"text","text":long(100)},
            ]})),
            chars: 25_700,
        },
    ]
}

impl LongAnswer {
    pub fn script(&self, provider: &FakeProvider, key: (String, String)) {
        match &self.answer {
            Ok(reply) => {
                provider
                    .tool_replies
                    .lock()
                    .unwrap()
                    .insert(key, reply.clone());
            }
            Err(refusal) => {
                provider
                    .tool_refusals
                    .lock()
                    .unwrap()
                    .insert(key, [refusal.clone()].into());
            }
        }
    }

    /// The `saved` display history and the tool result `sent` to the model must hold the
    /// same kept text and the same single note, with the counts the runner recorded.
    pub fn check(&self, saved: &Value, sent: &Value) {
        let name = self.name;
        // A session can hold results of the host's own tools too; only one was cut.
        let cut: Vec<_> = saved["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|message| message["row"]["parts"].as_array().into_iter().flatten())
            .filter(|part| part["type"] == "tool_result" && part["cut"].is_object())
            .collect();
        let [part] = cut.as_slice() else {
            panic!("{name}: {} saved results record a cut", cut.len());
        };
        let bytes = part["cut"]["bytes_omitted"].as_u64().unwrap() as usize;
        let lines = match part["cut"]["lines_omitted"].as_u64() {
            Some(1) => format!("1 more line ({bytes} bytes) was"),
            lines => format!("{} more lines ({bytes} bytes) were", lines.unwrap()),
        };
        let note = format!("[The runner cut this result: {lines} left out.]");
        for (which, text) in [("saved", &part["content"]), ("sent", sent)] {
            let text = text.to_string();
            assert_eq!(text.matches(&note).count(), 1, "{name}: the {which} note");
            assert_eq!(
                text.matches("The runner cut this result").count(),
                1,
                "{name}: notes in the {which} result"
            );
            assert_eq!(
                text.matches(LONG_CHAR).count(),
                self.chars - bytes / LONG_CHAR.len_utf8(),
                "{name}: the {which} text"
            );
        }
    }
}

pub fn answer_plan_result_probe(provider: &FakeProvider, failed: bool, legacy: bool) {
    let key = ("aft".into(), "probe_no_properties".into());
    let mut reply = json!({"content":[{"type":"text","text": PROBE_RESULT_TEXT}]});
    if legacy {
        reply["error"] = json!({"code":"spend_approval_pending","message":PROBE_RESULT_TEXT});
    } else {
        reply["isError"] = json!(failed);
        if failed {
            reply["errorCode"] = json!("spend_approval_pending");
        }
    }
    provider.tool_replies.lock().unwrap().insert(key, reply);
}

pub fn model_tool_results(request: &Value, anthropic: bool) -> Vec<Value> {
    request["body"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|message| {
            if anthropic {
                message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "tool_result")
                    .cloned()
                    .collect::<Vec<_>>()
            } else if message["role"] == "tool" {
                vec![message.clone()]
            } else {
                Vec::new()
            }
        })
        .collect()
}

pub fn model_tool_result_bytes(result: &Value) -> String {
    let mut result = result.clone();
    // Anthropic's cache breakpoint can move as new result blocks are appended.
    // Compare the old result itself, including its text, identity and error flag.
    result.as_object_mut().unwrap().remove("cache_control");
    result.to_string()
}

pub fn record_tool_result_sample(name: &str, body: &Value) {
    let Some(directory) = std::env::var_os("THALAMUS_TOOL_RESULT_ERROR_SAMPLES") else {
        return;
    };
    let path = std::path::PathBuf::from(directory).join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut bytes = serde_json::to_vec_pretty(body).unwrap();
    bytes.push(b'\n');
    std::fs::write(path, bytes).unwrap();
}

/// Record one stage of a cut case into the reader sample sets, under
/// `THALAMUS_TOOL_RESULT_ERROR_SAMPLES` (nothing is written when it is unset):
/// `thalamus-read-cut-v2/<name>.json`, the `session.read` page with display facts (with
/// the cut on only), and `thalamus-display-cut-v2/<on|off>-<name>-<display|limited>.json`,
/// the display history plain and with the display limits apps use. `name` is
/// `<host>-<case>-<stage>`.
pub async fn record_cut_pages(
    runner: &super::hm::runner::Runner,
    owner: &super::hm::runner::Binding,
    name: &str,
    cut: bool,
) {
    if std::env::var_os("THALAMUS_TOOL_RESULT_ERROR_SAMPLES").is_none() {
        return;
    }
    let page = |method: &str, params: Value| {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        async move {
            let text = Box::pin(runner.dispatch(owner, &body))
                .await
                .unwrap_or_else(|refusal| panic!("{name}: refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    if cut {
        let read = page(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await;
        record_tool_result_sample(
            &format!("thalamus-read-cut-v2/{name}.json"),
            &scratch_paths(&read),
        );
    }
    let state = if cut { "on" } else { "off" };
    let display = page("session.history", json!({"form": "display"})).await;
    record_tool_result_sample(
        &format!("thalamus-display-cut-v2/{state}-{name}-display.json"),
        &scratch_paths(&display),
    );
    let limits =
        json!({"arguments_bytes": 2048, "result_bytes": 16384, "error_result_bytes": 65536});
    let limited = page(
        "session.history",
        json!({"form": "display", "limits": limits}),
    )
    .await;
    record_tool_result_sample(
        &format!("thalamus-display-cut-v2/{state}-{name}-limited.json"),
        &scratch_paths(&limited),
    );
}

/// `page` with each test's temporary folder (`<temp dir>/.tmpXXXXXX`, which a page shows
/// in a Pi session's working folder or a host's note naming a file) written as
/// `/scratch`, so a recorded page holds no path of the machine it ran on.
fn scratch_paths(page: &Value) -> Value {
    let temp = std::env::temp_dir();
    let prefix = format!("{}/.tmp", temp.to_string_lossy().trim_end_matches('/'));
    let text = page.to_string();
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(at) = rest.find(&prefix) {
        out.push_str(&rest[..at]);
        let after = &rest[at + prefix.len()..];
        let name = after
            .find(|ch: char| !ch.is_ascii_alphanumeric())
            .unwrap_or(after.len());
        out.push_str("/scratch");
        rest = &after[name..];
    }
    out.push_str(rest);
    serde_json::from_str(&out).unwrap()
}

/// The provider reply of each case in the cut sample sets: `bytes` one byte over the
/// shared byte limit, `lines` one line over the shared line limit (CRLF line ends), and
/// `error` a failed reply over the byte limit.
pub fn cut_case_reply(case: &str) -> Value {
    match case {
        "bytes" => json!({"content": [{"type": "text", "text": "x".repeat(51_201)}]}),
        "lines" => json!({"content": [{"type": "text", "text": "a\r\n".repeat(2_001)}]}),
        "error" => json!({"content": [{"type": "text", "text": "z".repeat(70_000)}],
            "isError": true, "errorCode": "echo_failed"}),
        other => panic!("no cut case {other}"),
    }
}

/// The `system_text` item a catalog request carries, as JSON, or `None` for a tool request.
///
/// A real provider serves a system-text item only to a request that asks for one
/// (`tool-provider/v1` §3), and a preset-less tool item is exactly such a request, so the
/// fake must tell the two apart by the member rather than answer both the same way.
fn system_text_request(arguments: &Value) -> Option<Value> {
    arguments.get("system_text").cloned()
}

struct FakeRoute {
    module: String,
    provider: Arc<FakeProvider>,
    closed: std::sync::atomic::AtomicBool,
    /// Whether the route opted into reply custody at bind.
    custody: bool,
    /// Whether the route opted into letting held calls go.
    release: bool,
    scope: SessionScope,
}

fn digest(value: &Value) -> String {
    cortexkit_role_tool_provider::catalog::composition_digest(value).unwrap()
}

fn default_tool_schema() -> Value {
    json!({"type": "object", "properties": {}})
}

impl FakeRoute {
    /// A route that opted into reply custody closed under the call `body`: the call keeps
    /// running at the provider, which writes its outcome to the feed when it finishes.
    fn keep_running(&self, body: &Value) {
        let Some(result) = body["name"].as_str().and_then(|name| {
            self.provider
                .custody_results
                .lock()
                .unwrap()
                .get(&(self.module.clone(), name.to_owned()))
                .cloned()
        }) else {
            return;
        };
        if !self.custody {
            return;
        }
        let key = body["call_key"].as_str().unwrap();
        let entry = self.late_result(key, &format!("custody-{key}"), result);
        self.provider.custody_running.lock().unwrap().push(entry);
    }

    fn late_result(&self, key: &str, event: &str, result: Value) -> Value {
        let owner = match &self.scope.owner {
            subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
            other => panic!("unexpected owner: {other:?}"),
        };
        let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
            "result",
            owner,
            &self.scope.scope_ref,
            self.scope.epoch,
            format!("reserved:{}", super::hm::MODULE_ID),
            key,
            event,
            1,
        )
        .with_result(result);
        serde_json::to_value(entry).unwrap()
    }

    fn major_refusal(&self, body: &Value) -> Option<Outcome> {
        let key = (self.module.clone(), body["name"].as_str()?.to_owned());
        let version = *self.provider.tool_versions.lock().unwrap().get(&key)?;
        let expected = body["schema_pin"].as_str()?;
        if ToolMajorPin::parse(expected).ok()?.major == version.major {
            return None;
        }
        let schema = self.provider.tool_schemas.lock().unwrap();
        let digest = schema_digest(schema.get(&key).unwrap_or(&default_tool_schema())).unwrap();
        let current = ToolMajorPin::new(&key.1, digest, version.major)
            .encode()
            .unwrap();
        let error = tool_major_changed(&key.1, expected, &current);
        Some(Outcome::ProviderError {
            code: error.code,
            message: error.message,
            detail: error.detail.unwrap_or(Value::Null),
        })
    }
}

#[async_trait]
impl Route for FakeRoute {
    fn declares_tool_result_v1(&self) -> bool {
        true
    }

    fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    async fn request_model_tool(
        &self,
        body: Value,
        timeout: Duration,
    ) -> Result<ProviderReply, ToolFailure> {
        let refusal = body["name"].as_str().and_then(|name| {
            self.provider
                .tool_refusals
                .lock()
                .unwrap()
                .get_mut(&(self.module.clone(), name.to_owned()))
                .and_then(VecDeque::pop_front)
        });
        if let Some(outcome) = refusal {
            self.provider
                .requests
                .lock()
                .unwrap()
                .push((self.module.clone(), body));
            return Err(ToolFailure::refused(outcome));
        }
        self.request_tool(body, timeout)
            .await
            .map(ProviderReply::new)
            .map_err(ToolFailure::from)
    }

    async fn request(&self, body: Value, _timeout: Duration) -> Result<Value, Outcome> {
        if body["name"].as_str().is_some_and(|name| {
            self.provider
                .undelivered_tools
                .lock()
                .unwrap()
                .contains(&(self.module.clone(), name.to_owned()))
        }) {
            self.provider
                .undelivered_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.provider.requests_wake.notify_one();
            return std::future::pending().await;
        }
        if !self
            .provider
            .unrecorded
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            self.provider
                .requests
                .lock()
                .unwrap()
                .push((self.module.clone(), body.clone()));
            self.provider.requests_wake.notify_one();
        }
        if self.provider.down.lock().unwrap().contains(&self.module) {
            return Err(Outcome::ProviderUnavailable {
                provider: self.module.clone(),
                message: "down".into(),
            });
        }
        if body["name"] == "role.describe" {
            return self
                .provider
                .role_descriptions
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned()
                .ok_or(Outcome::Cancelled);
        }
        let arguments = &body["arguments"];
        if body["name"] == "tool.withdraw" {
            let gate = self.provider.withdraw_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            if let Some(reply) = self
                .provider
                .withdraw_replies
                .lock()
                .unwrap()
                .get_mut(&self.module)
                .and_then(VecDeque::pop_front)
            {
                return reply;
            }
        }
        if body["name"] == "user_command.invoke" {
            if let Some(path) = self.provider.invocation_log.lock().unwrap().as_ref() {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .unwrap();
                writeln!(file, "{body}").unwrap();
                file.sync_all().unwrap();
            }
            let gate = self.provider.command_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            let delay = *self.provider.command_delay_ms.lock().unwrap();
            tokio::time::sleep(Duration::from_millis(delay)).await;
            return Ok(self
                .provider
                .command_replies
                .lock()
                .unwrap()
                .get(arguments["command"].as_str().unwrap())
                .cloned()
                .unwrap_or_else(|| json!({"state":"done","text":"private reply"})));
        }
        if body["name"] == "late_results" {
            let gate = self
                .provider
                .pull_gates
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            let entries = self.provider.late.lock().unwrap();
            let since = arguments["since"]["seq"].as_u64().unwrap_or(0) as usize;
            let limit = arguments["limit"].as_u64().unwrap_or(100) as usize;
            let page: Vec<_> = entries.iter().skip(since).take(limit).cloned().collect();
            let next = since + page.len();
            return Ok(json!({"entries":page,
                "cursor":{"provider_incarnation":"fake","seq":next},"more":next<entries.len()}));
        }
        if body["name"] == "tool.yield" {
            let delay = *self.provider.yield_delay.lock().unwrap();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let answer = self
                .provider
                .yield_answers
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned()
                .unwrap_or_else(|| json!({"answer": "accepted"}));
            if self.release {
                let result = (self.provider.held_release.lock().unwrap())
                    .get(&self.module)
                    .cloned();
                let (Some(result), Some(key)) = (result, arguments["call_key"].as_str()) else {
                    return Ok(json!({"answer": "unknown_call"}));
                };
                if answer["answer"] == "accepted" {
                    let entry = self.late_result(key, &format!("released-{key}"), result);
                    self.provider.late.lock().unwrap().push(entry);
                }
                return Ok(answer);
            }
            if answer["answer"] == "accepted" {
                if let Some(key) = arguments["call_key"].as_str() {
                    self.provider
                        .handed_back
                        .lock()
                        .unwrap()
                        .insert(key.to_owned());
                    self.provider.handed_back_wake.notify_waiters();
                }
            }
            return Ok(answer);
        }
        if body["name"] == "tool.stop_session" {
            let hangs = || {
                let hanging = self.provider.stop_hangs.lock().unwrap();
                hanging.contains(&self.module)
            };
            while hangs() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            return Ok(self
                .provider
                .stop_replies
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned()
                .unwrap_or_else(|| json!({"items": []})));
        }
        if let Some(reply) = body["name"].as_str().and_then(|name| {
            let key = (self.module.clone(), name.to_owned());
            let replies = self.provider.tool_replies_by_input.lock().unwrap();
            replies
                .get(&key)
                .and_then(|replies| replies.iter().find(|(input, _)| input == arguments))
                .map(|(_, reply)| reply.clone())
                .or_else(|| {
                    self.provider
                        .tool_replies
                        .lock()
                        .unwrap()
                        .get(&key)
                        .cloned()
                        .map(Ok)
                })
        }) {
            if let Some(refusal) = self.major_refusal(&body) {
                return Err(refusal);
            }
            let handed_back = body["name"].as_str().and_then(|name| {
                self.provider
                    .yield_replies
                    .lock()
                    .unwrap()
                    .get(&(self.module.clone(), name.to_owned()))
                    .cloned()
            });
            let gate = self
                .provider
                .tool_gates_by_call
                .lock()
                .unwrap()
                .get(body["tool_call_id"].as_str().unwrap_or_default())
                .cloned()
                .or_else(|| self.provider.tool_gate.lock().unwrap().clone());
            if let Some(gate) = gate {
                match handed_back {
                    // A call that can be handed back ends on whichever comes first.
                    Some(held) => {
                        let key = body["call_key"].as_str().unwrap_or_default().to_owned();
                        tokio::select! {
                            permit = gate.acquire() => drop(permit),
                            _ = self.provider.until_handed_back(&key) => return Ok(held),
                        }
                    }
                    None => {
                        let _permit = gate.acquire().await.unwrap();
                    }
                }
            }
            let error = body["name"].as_str().and_then(|name| {
                self.provider
                    .tool_errors
                    .lock()
                    .unwrap()
                    .get_mut(&(self.module.clone(), name.to_owned()))
                    .and_then(VecDeque::pop_front)
            });
            if let Some(error) = error {
                if matches!(error, Outcome::OutcomeUnknown { .. }) {
                    self.closed
                        .store(true, std::sync::atomic::Ordering::Release);
                    self.keep_running(&body);
                }
                return Err(error);
            }
            return reply;
        }
        let gate = self.provider.catalog_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.provider
                .catalog_waits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _permit = gate.acquire().await.unwrap();
        }
        if body["tool_call_id"].is_string() {
            // A tool call no test scripted a reply for.
            return Ok(json!({"content": [{"type": "text", "text": "FAKE_TOOL_RAN"}]}));
        }
        let composition = arguments.get("composition").cloned();
        if let Some(composition) = &composition {
            *self.provider.composition.lock().unwrap() = Some(composition.clone());
        }
        let mut tools = self.provider.tools(&self.module, composition.as_ref());
        if arguments.get("preset").is_none() {
            if let Some(dropped) = self
                .provider
                .default_variant_drops
                .lock()
                .unwrap()
                .get(&self.module)
            {
                tools.retain(|(name, _)| name != dropped);
            }
        }
        let salt = (self.provider.catalog_salt.lock().unwrap())
            .get(&self.module)
            .cloned()
            .unwrap_or_default();
        let mut answer = json!({"generation": "fake",
            "catalog_digest": format!("catalog-{}{salt}", self.module)});
        if arguments["digest_only"] == true {
            return Ok(answer);
        }
        if self
            .provider
            .full_catalog_down
            .lock()
            .unwrap()
            .contains(&self.module)
        {
            return Err(Outcome::ProviderUnavailable {
                provider: self.module.clone(),
                message: "full catalog unavailable".into(),
            });
        }
        if self
            .provider
            .late_results
            .lock()
            .unwrap()
            .contains(&self.module)
        {
            answer["capabilities"] = json!({"late_results": true});
        }
        if self
            .provider
            .reply_custody
            .lock()
            .unwrap()
            .contains(&self.module)
        {
            answer["capabilities"] =
                json!({"late_results": true, "call_key": true, "reply_custody": true});
        }
        if let Some(commands) = self.provider.commands.lock().unwrap().get(&self.module) {
            answer["user_commands"] = commands.clone();
        }
        if let Some(composition) = &composition {
            answer["composition_digest"] = json!(digest(composition));
        }
        if let Some(item) = system_text_request(arguments) {
            let text = self
                .provider
                .texts
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned()
                .unwrap_or_default();
            // A real provider serves its tools in the same reply, and the text's
            // `tool_names` are exactly those tools; prefrontal-core builds its answer
            // that way.
            let mut names: Vec<String> = tools.iter().map(|(n, _)| n.clone()).collect();
            names.sort();
            answer["system_text"] = json!({
                "text": text,
                // The answer is a pure function of what the request named, as a real
                // provider's is: a system-text request that named no preset and one that
                // named a different preset get different digests.
                "item_digest": cortexkit_role_tool_provider::catalog::system_text_digest(&format!(
                    "{text}\u{1f}{item}"
                )),
                "preflight_digest": format!("preflight-{}", self.module),
                "composition_digest": answer["composition_digest"],
                "tool_names": names,
            });
            if let Some(stamp) = self.provider.rich_ui.lock().unwrap().get(&self.module) {
                answer["system_text"]["rich_ui"] = stamp.clone();
            }
        }
        {
            let formats = self.provider.result_formats.lock().unwrap().clone();
            let read_only = self.provider.read_only_tools.lock().unwrap().clone();
            let remote = self.provider.remote_tools.lock().unwrap().clone();
            answer["tools"] = tools
                .iter()
                .map(|(name, capabilities)| {
                    let mut tool = json!({
                        "name": name,
                        "schema_digest": "a".repeat(64),
                        "semantics": 1,
                        "capabilities": capabilities,
                        "description": format!("{name} from {}", self.module),
                        "input_schema": default_tool_schema(),
                    });
                    if let Some(description) = self
                        .provider
                        .tool_descriptions
                        .lock()
                        .unwrap()
                        .get(&(self.module.clone(), name.clone()))
                    {
                        tool["description"] = json!(description);
                    }
                    if let Some(schema) = self
                        .provider
                        .tool_schemas
                        .lock()
                        .unwrap()
                        .get(&(self.module.clone(), name.clone()))
                    {
                        tool["input_schema"] = schema.clone();
                    }
                    let key = (self.module.clone(), name.clone());
                    if let Some(mode) = self.provider.catalog_modes.lock().unwrap().get(&key) {
                        tool["execution_mode"] = json!(mode);
                    }
                    if let Some(version) = self
                        .provider
                        .tool_versions
                        .lock()
                        .unwrap()
                        .get(&(self.module.clone(), name.clone()))
                    {
                        tool["version"] = json!(version);
                        tool["schema_digest"] =
                            json!(schema_digest(&tool["input_schema"]).unwrap());
                    }
                    if let Some(format) = formats.get(&(self.module.clone(), name.clone())) {
                        tool["result_format"] = json!(format);
                    }
                    if let Some(max_ms) = self
                        .provider
                        .tool_reply_max_ms
                        .lock()
                        .unwrap()
                        .get(&(self.module.clone(), name.clone()))
                    {
                        tool["reply"] = json!({"max_ms": max_ms});
                    }
                    if read_only.contains(&(self.module.clone(), name.clone())) {
                        tool["read_only"] = json!(true);
                    }
                    if remote.contains(&(self.module.clone(), name.clone())) {
                        tool["remote"] = json!(true);
                    }
                    tool
                })
                .collect();
        }
        Ok(answer)
    }
    async fn close(&self) {}
}

pub struct ProviderHandle(pub Arc<FakeProvider>);

#[async_trait]
impl Provider for ProviderHandle {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.0.modules.lock().unwrap().iter().cloned().collect())
    }
    fn late_results_declaration(&self, module_id: &str) -> Option<Arc<LateResultsDeclaration>> {
        if !self
            .0
            .role_descriptions
            .lock()
            .unwrap()
            .contains_key(module_id)
        {
            return None;
        }
        Some(
            self.0
                .learned_descriptions
                .lock()
                .unwrap()
                .entry(module_id.into())
                .or_default()
                .clone(),
        )
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self
            .0
            .system_text_default
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect())
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        let declared = match capability {
            cortexkit_role_tool_provider::CALL_YIELD_V1 => &self.0.call_yield,
            cortexkit_role_tool_provider::STOP_SESSION_V1 => &self.0.stop_session,
            cortexkit_role_tool_provider::PROVIDES => &self.0.modules,
            cortexkit_role_tool_provider::HELD_RELEASE_V1 => {
                return Ok(self
                    .0
                    .held_release
                    .lock()
                    .unwrap()
                    .keys()
                    .cloned()
                    .collect())
            }
            _ => return Ok(Vec::new()),
        };
        Ok(declared.lock().unwrap().iter().cloned().collect())
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        use std::sync::atomic::Ordering;
        let failing = &self.0.execution_modes_failing;
        let left = failing.load(Ordering::SeqCst);
        if left > 0
            && failing
                .compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Err(Outcome::ProviderError {
                code: "daemon_unreachable".into(),
                message: "the daemon's catalog could not be read".into(),
                detail: serde_json::Value::Null,
            });
        }
        Ok(self.0.execution_modes.lock().unwrap().clone())
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        self.open_route(
            module_id,
            bind.map(|bind| bind.session.as_str()),
            scope,
            false,
            false,
        )
        .await
    }

    async fn open_release(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        let session = bind.map(|bind| bind.session.as_str());
        self.open_route(module_id, session, scope, false, true)
            .await
            .map_err(Into::into)
    }

    async fn open_catalog(
        &self,
        module_id: &str,
        _bind: &subc_protocol::BindIdentity,
        scope: &SessionScope,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_route(module_id, None, scope, false, false)
            .await
            .map_err(Into::into)
    }

    async fn open_custody(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        self.0
            .custody_opened
            .lock()
            .unwrap()
            .push(module_id.to_owned());
        self.open_route(
            module_id,
            bind.map(|bind| bind.session.as_str()),
            scope,
            true,
            false,
        )
        .await
        .map_err(Into::into)
    }
}

impl ProviderHandle {
    async fn open_route(
        &self,
        module_id: &str,
        dispatch_session: Option<&str>,
        scope: &SessionScope,
        custody: bool,
        release: bool,
    ) -> Result<OpenedRoute, Outcome> {
        if !self.0.unrecorded.load(std::sync::atomic::Ordering::Relaxed) {
            self.0.opened.lock().unwrap().push((
                module_id.into(),
                dispatch_session.map(str::to_owned),
                scope.clone(),
            ));
        }
        if dispatch_session.is_some() {
            let gate = self.0.command_open_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
        }
        let (_tx, pushes) = tokio::sync::mpsc::channel(1);
        Ok(OpenedRoute {
            route: Arc::new(FakeRoute {
                module: module_id.to_owned(),
                provider: self.0.clone(),
                closed: Default::default(),
                custody,
                release,
                scope: scope.clone(),
            }),
            pushes,
        })
    }
}
