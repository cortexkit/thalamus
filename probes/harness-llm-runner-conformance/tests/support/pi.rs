//! Pi fixtures for the private-daemon kit. Most cases use an on-demand worker;
//! adoption lists a separate native journal before the runner has any sends.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
};

use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::baseline::Baseline;
use serde_json::{json, Value};

use super::rig::{error, json_file, private_dir};

const AUTH_FIXTURE: &str = "home/auth/@cortexkit/pi-anthropic-auth";
// The stand-in's prompt and command-menu files, kept outside the package: its content
// is part of a hosted Pi's launch revision (see pi-plan-notes-auth.mjs).
const AUTH_STATE: &str = "home/auth/kit-state";
const MESSAGES_PROVIDER: &str = "conformance-messages";

pub(super) fn native_adopt_case(case: &str) -> bool {
    matches!(
        case,
        "adopt_binds_owner_without_a_run"
            | "adopt_during_active_run"
            | "adopt_exact_repeat_replays_reply"
            | "adopt_other_owner_refused"
            | "adopt_plan_drift_refused"
            | "adopt_same_owner_readopts"
            | "adopt_send_id_reuse_names_plan"
            | "adopt_then_owner_sends"
            | "adopt_while_a_change_waits"
            | "session_retention_adopt_policy"
    )
}

pub(super) fn tag_photo_case(case: &str) -> bool {
    matches!(
        case,
        "tag_read_person"
            | "tag_read_before_cut"
            | "tag_read_history_below_cut"
            | "tag_read_before_undo"
            | "tag_read_unknown_tag"
    )
}

pub(super) fn keep_photo_models(root: &Path, model: &str) -> Result<(), HarnessError> {
    let path = root.join("data/cortexkit/thalamus-harness/pi-sessions-agent/models.json");
    let mut catalog: Value =
        serde_json::from_slice(&std::fs::read(&path).map_err(error)?).map_err(error)?;
    let base = model.trim_end_matches("-media");
    let media = format!("{base}-media");
    // Compaction asks Pi for the whole model inventory to find a switched model's
    // limits. Keep just the startup model and the fixture's scripted pair so its
    // RPC reply stays within the host's record-size limit.
    for provider in ["conformance", MESSAGES_PROVIDER] {
        let models = catalog["providers"][provider]["models"]
            .as_array_mut()
            .ok_or_else(|| {
                error(format!(
                    "the Pi fixture has no model catalogue for {provider}"
                ))
            })?;
        models.retain(|entry| {
            ["script-0", base, &media].contains(&entry["id"].as_str().unwrap_or(""))
        });
    }
    if !catalog["providers"]["conformance"]["models"]
        .as_array()
        .is_some_and(|models| models.iter().any(|entry| entry["id"] == media))
    {
        return Err(error(format!("the Pi fixture has no media model {media}")));
    }
    json_file(&path, &catalog)
}

pub(super) fn head_plans(root: &Path) -> PathBuf {
    root.join("pi-head-plans")
}

pub(super) fn list_native_head(
    root: &Path,
    harness: &Path,
    name: &str,
    model: &str,
    plan: &serde_json::Map<String, Value>,
    prompt: Option<&str>,
    moved_journal: Option<&Path>,
) -> Result<PathBuf, HarnessError> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(error("invalid native Pi fixture session id"));
    }
    let data = root.join("data/cortexkit/thalamus-harness");
    let head = format!("adopt-{:016x}", rand::random::<u64>());
    let agent = thalamus_harness_module::pi_hosted::agent_folder(&data, &head);
    private_dir(&agent)?;
    let shared = data.join("pi-sessions-agent");
    for file in ["models.json", "auth.json"] {
        std::fs::copy(shared.join(file), agent.join(file)).map_err(error)?;
    }
    json_file(&agent.join("settings.json"), &loopback_settings(model))?;

    let journals = root.join("pi-native-journals");
    private_dir(&journals)?;
    let journal = journals.join(format!("{name}.jsonl"));
    if let Some(source) = moved_journal {
        // Pi starts in the directory in the journal header. Move that directory
        // with the project, without changing any of the conversation records.
        let contents = std::fs::read_to_string(source).map_err(error)?;
        let (header, rows) = contents
            .split_once('\n')
            .ok_or_else(|| error("the moved Pi journal has no complete header"))?;
        let mut header: Value = serde_json::from_str(header).map_err(error)?;
        header["cwd"] = json!(root.join("project"));
        std::fs::write(&journal, format!("{header}\n{rows}")).map_err(error)?;
    } else {
        let header = json!({"type":"session", "version":3, "id":name,
            "timestamp":"2026-01-01T00:00:00.000Z", "cwd":root.join("project")});
        std::fs::write(&journal, format!("{header}\n")).map_err(error)?;
    }
    json_file(&head_plans(root).join(format!("{name}.json")), &json!(plan))?;
    if let Some(prompt) = prompt {
        // The native extension takes the prompt once Pi has attached. The kit's
        // held provider call, not a timer, keeps the active adoption case in flight.
        std::fs::write(root.join(AUTH_STATE).join(format!("{name}.turn")), prompt)
            .map_err(error)?;
    }
    let output = Command::new(harness)
        .env_clear()
        .args(["pi-head", "add", "--data"])
        .arg(&data)
        .args(["--name", &head, "--session-file"])
        .arg(&journal)
        .output()
        .map_err(error)?;
    if !output.status.success() {
        return Err(error(format!(
            "could not list the native Pi head: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(thalamus_harness_module::pi_hosted::folder(&data).join(format!("{head}.json")))
}

pub fn model_provider(case: &str) -> &'static str {
    // Messages preserves the separate text blocks used to test descriptor ordering
    // and the text before a forbidden fork tool. It also reports cache writes.
    if matches!(
        case,
        "media_descriptors_stable_across_pages"
            | "media_descriptors_frame_budget"
            | "media_descriptors_largest_first"
            | "run_usage_counts_reported_steps"
            | "fork_answer_refuses_tool_call"
            | "block_order_announcements"
            | "block_order_storage"
            | "block_order_reset_and_attach"
            | "output_refs_shared_samples"
    ) {
        MESSAGES_PROVIDER
    } else {
        "conformance"
    }
}

pub fn runner_commands(root: &Path, name: &str) -> Result<Vec<String>, HarnessError> {
    let session = super::native::session(root, name)?;
    let native = session["launch"]["native_id"]
        .as_str()
        .filter(|id| {
            !id.is_empty()
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        .ok_or_else(|| error("recorded Pi session has no native id"))?;
    let file = root
        .join(AUTH_STATE)
        .join(format!("{native}.commands.json"));
    let raw = std::fs::read(&file).map_err(|why| {
        error(format!(
            "reading Pi command inventory {}: {why}",
            file.display()
        ))
    })?;
    let menu = serde_json::from_slice(&raw).map_err(error)?;
    let baseline: Baseline = serde_json::from_value(session["baseline"].clone()).map_err(error)?;
    super::native::runner_command_names(&menu, &baseline.user_commands)
}

pub(super) fn execution_workdir(root: &Path, name: &str) -> Result<String, HarnessError> {
    journal(root, &super::native::session(root, name)?)?
        .first()
        .and_then(|row| row["cwd"].as_str().map(str::to_owned))
        .ok_or_else(|| error("Pi did not record a working directory in its native journal"))
}

pub(super) fn journal(root: &Path, session: &Value) -> Result<Vec<Value>, HarnessError> {
    let file = journal_path(root, session)?;
    let text = std::fs::read_to_string(&file).map_err(error)?;
    text.lines()
        .map(|line| serde_json::from_str(line).map_err(error))
        .collect()
}

/// The entry `mid` of kit session `name`'s Pi journal.
pub(super) fn stored_entry(root: &Path, name: &str, mid: &str) -> Result<Value, HarnessError> {
    journal(root, &super::native::session(root, name)?)?
        .into_iter()
        .find(|row| row["id"] == mid)
        .ok_or_else(|| error(format!("Pi's journal holds no entry {mid}")))
}

pub(super) fn journal_path(root: &Path, session: &Value) -> Result<PathBuf, HarnessError> {
    let file = session["content"]["file"]
        .as_str()
        .filter(|_| session["content"]["harness"] == "pi")
        .ok_or_else(|| error("recorded Pi session has no journal file"))?;
    let file = Path::new(file).canonicalize().map_err(error)?;
    if !file.starts_with(root.canonicalize().map_err(error)?) {
        return Err(error("the Pi journal is outside the private kit root"));
    }
    Ok(file)
}

/// Pi gives a notice submitted through the extension's notice command its delivery
/// id. An ordinary prompt has no such metadata in Pi's journal, but its delivery
/// ledger receipt names the native row that Pi stored. Neither lookup uses text or
/// position to guess which of the session's prompts came from the send.
pub(super) fn delivered_notice_texts(
    root: &Path,
    session: &Value,
    deliveries: &[&str],
) -> Result<BTreeMap<String, String>, HarnessError> {
    if session["content"]["file"].is_null() {
        return Ok(BTreeMap::new());
    }
    let rows = journal(root, session)?;
    let ids = super::native::delivery_message_ids(root, deliveries)?;
    let mut result = BTreeMap::new();
    for &id in deliveries {
        let content = rows
            .iter()
            .find(|row| {
                row["type"] == "custom_message"
                    && row["customType"] == "thalamus-notice"
                    && row["details"]["delivery_id"] == id
            })
            .map(|row| &row["content"])
            .or_else(|| {
                let mid = ids.get(id)?;
                rows.iter()
                    .find(|row| {
                        row["id"] == mid.as_str()
                            && row["type"] == "message"
                            && row["message"]["role"] == "user"
                    })
                    .map(|row| &row["message"]["content"])
            });
        if let Some(content) = content {
            result.insert(id.to_owned(), super::native::content_text(content));
        }
    }
    Ok(result)
}

pub(super) fn tool_result<'a>(row: &'a Value, call: &str) -> Option<(bool, Option<&'a str>)> {
    let message = &row["message"];
    if row["type"] != "message" || message["role"] != "toolResult" || message["toolCallId"] != call
    {
        return None;
    }
    let text = match message["content"].as_array().map(Vec::as_slice) {
        Some([block]) if block["type"] == "text" => block["text"].as_str(),
        _ => None,
    };
    Some((message["isError"].as_bool()?, text))
}

pub(super) fn notices_stored_output(
    root: &Path,
    name: &str,
    arguments: &Value,
) -> Result<(String, u32, String, String), HarnessError> {
    read_tool_output(root, name, arguments, None)?
        .ok_or_else(|| error("Pi's journal has no unique successful result for the notice call"))
}

pub(super) fn imported_source_key(
    root: &Path,
    name: &str,
    call_id: &str,
    arguments: &Value,
) -> Result<Option<String>, HarnessError> {
    // Mark a call as imported only if the assistant entry and its result prove
    // which local key to replace with the previous runner's key. That key starts with Pi's
    // own id for the session, but the session's record names its imported calls by the
    // name that the runner gave the session.
    let output = read_tool_output(root, name, arguments, Some(call_id))?;
    Ok(output.and_then(|(_, _, key, _)| Some(format!("{name}/{}", key.split_once('/')?.1))))
}

type StoredOutput = (String, u32, String, String);

fn read_tool_output(
    root: &Path,
    name: &str,
    arguments: &Value,
    call_id: Option<&str>,
) -> Result<Option<StoredOutput>, HarnessError> {
    let session = super::native::session(root, name)?;
    let journal_id = session["content"]["session"]
        .as_str()
        .ok_or_else(|| error("recorded Pi session has no journal session id"))?;
    let rows = journal(root, &session)?;
    Ok(stored_tool_output(journal_id, &rows, arguments, call_id))
}

pub(super) fn person_photo_evidence(
    root: &Path,
    name: &str,
    marker: &str,
) -> Result<Value, HarnessError> {
    let rows = journal(root, &super::native::session(root, name)?)?;
    let expected = format!("person words {marker}");
    let user = rows.iter().position(|row| {
        row["type"] == "message"
            && row["message"]["role"] == "user"
            && row["message"]["content"].as_array().is_some_and(|parts| {
                parts.first().is_some_and(|text| {
                    text["type"] == "text"
                        && text["text"]
                            .as_str()
                            .is_some_and(|text| text.starts_with(&expected))
                })
            })
    });
    let Some(user) = user else {
        return Ok(json!({"prompt_present":false,"png_present":false}));
    };
    let has_photo = rows[user]["message"]["content"]
        .as_array()
        .is_some_and(|parts| {
            parts.iter().skip(1).any(|photo| {
                photo["type"] == "image"
                    && photo["mimeType"] == "image/png"
                    && photo["data"].as_str().is_some_and(|data| !data.is_empty())
            })
        });
    let reply = rows[user + 1..]
        .iter()
        .find(|row| is_assistant(row))
        .map_or(&Value::Null, |row| &row["message"]);
    Ok(json!({"prompt_present":true,"png_present":has_photo,
        "stop_reason":reply["stopReason"], "error":reply["errorMessage"]}))
}

fn is_assistant(row: &Value) -> bool {
    row["type"] == "message" && row["message"]["role"] == "assistant"
}

pub(super) fn step_ref(rows: &[Value], mid: &str) -> Result<String, HarnessError> {
    // The durable position names a journal entry, not a feed key. The feed keys
    // the entry by its response id or by its timestamp, model and usage counts.
    let row = rows
        .iter()
        .find(|row| row["id"] == mid && is_assistant(row))
        .ok_or_else(|| error(format!("no assistant entry {mid} in Pi's journal")))?;
    let message = &row["message"];
    let provider = message["provider"]
        .as_str()
        .filter(|provider| !provider.is_empty())
        .ok_or_else(|| error(format!("Pi journal entry {mid} has no provider")))?;
    let usage = &message["usage"];
    let mut entry = cortexkit_usage_steps::PiEntry::new(provider);
    entry.is_assistant_message = true;
    entry.id = row["id"].as_str();
    entry.timestamp = row["timestamp"].as_str();
    entry.response_id = message["responseId"].as_str();
    entry.model = message["model"].as_str();
    entry.input = usage["input"].as_u64();
    entry.output = usage["output"].as_u64();
    entry.cache_read = usage["cacheRead"].as_u64();
    entry.cache_write = usage["cacheWrite"].as_u64();
    entry.reasoning = usage["reasoning"].as_u64();
    cortexkit_usage_steps::pi_step_ref(&entry)
        .ok_or_else(|| error(format!("Pi journal entry {mid} has no native step key")))
}

fn stored_tool_output(
    session: &str,
    rows: &[Value],
    arguments: &Value,
    call_id: Option<&str>,
) -> Option<StoredOutput> {
    let mut calls = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| is_assistant(row) && row["message"]["stopReason"] == "toolUse")
        .flat_map(|(index, row)| {
            row["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| {
                    part["type"] == "toolCall"
                        && part["arguments"] == *arguments
                        && call_id.is_none_or(|id| part["id"] == id)
                })
                .map(move |part| (index, row["id"].as_str(), part["id"].as_str()))
        });
    let (index, Some(answer), Some(call)) = calls.next()? else {
        return None;
    };
    if calls.next().is_some() {
        return None;
    }

    // Providers can reuse call ids on later steps. Only the results before the
    // next assistant entry can belong to this particular reply.
    let mut results = rows[index + 1..]
        .iter()
        .take_while(|row| !is_assistant(row))
        .filter_map(|row| Some((row["id"].as_str()?, tool_result(row, call)?)));
    let (mid, (false, Some(text))) = results.next()? else {
        return None;
    };
    if results.next().is_some() {
        return None;
    }
    Some((
        mid.to_owned(),
        0,
        format!("{session}/{answer}/{call}"),
        text.to_owned(),
    ))
}

#[test]
fn pi_notice_result_identifies_the_call_and_exact_stored_output() {
    let answer = |mid, arguments| {
        json!({"type":"message","id":mid,"message":{
        "role":"assistant","stopReason":"toolUse",
        "content":[{"type":"toolCall","id":"reused-id","arguments":arguments}]}})
    };
    let result = |mid, call, text| {
        json!({"type":"message","id":mid,"message":{"role":"toolResult",
        "toolCallId":call,"isError":false,"content":[{"type":"text","text":text}]}})
    };
    let args = json!({"for":"notice"});
    let rows = [
        answer("first", args.clone()),
        result("sibling", "unrelated", "not the carrier"),
        result("carrier", "reused-id", " original output\n"),
        answer("later", json!({"for":"later"})),
        result("later-result", "reused-id", "later output"),
    ];
    assert_eq!(
        stored_tool_output("runner-session", &rows, &args, None).unwrap(),
        (
            "carrier".into(),
            0,
            "runner-session/first/reused-id".into(),
            " original output\n".into()
        ),
    );
    assert!(stored_tool_output("runner-session", &rows, &args, Some("another-id")).is_none());
}

#[test]
fn hosted_pi_observations_key_calls_by_the_journal_session_id() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("data/cortexkit/thalamus-harness");
    std::fs::create_dir_all(&folder).unwrap();
    let file = folder.join("native-session.jsonl");
    let args = json!({"for":"notice"});
    let assistant = json!({"type":"message","id":"assistant-entry","message":{
        "role":"assistant","stopReason":"toolUse",
        "content":[{"type":"toolCall","id":"call","arguments":args}]}});
    let result = json!({"type":"message","id":"result-entry","message":{"role":"toolResult",
        "toolCallId":"call","isError":false,"content":[{"type":"text","text":"stored"}]}});
    std::fs::write(&file, format!("{assistant}\n{result}\n")).unwrap();
    let record = json!({"session":"runner-bound-name",
        "content":{"harness":"pi","file":file,"session":"native-session-id"}});
    let db = rusqlite::Connection::open(folder.join("store.db")).unwrap();
    db.execute_batch("CREATE TABLE harness_runner_session (session_ref TEXT, record TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO harness_runner_session VALUES (?1, ?2)",
        [
            super::native::session_ref("runner-bound-name").unwrap(),
            record.to_string(),
        ],
    )
    .unwrap();
    let expected = "native-session-id/assistant-entry/call";
    assert_eq!(
        notices_stored_output(root.path(), "runner-bound-name", &args)
            .unwrap()
            .2,
        expected
    );
    assert_eq!(
        imported_source_key(root.path(), "runner-bound-name", "call", &args)
            .unwrap()
            .as_deref(),
        Some(expected)
    );
}

#[test]
fn pi_step_key_uses_response_id_or_journal_timestamp_and_raw_usage() {
    let mut row = json!({"type":"message","id":"entry","timestamp":"2026-01-01T00:00:00.001Z",
        "message":{"role":"assistant","provider":"stand-in","model":"script",
            "timestamp":0,"responseId":"reply-42","usage":{"input":0,"output":10,"reasoning":3,"cacheRead":4}}});
    assert_eq!(
        step_ref(std::slice::from_ref(&row), "entry").unwrap(),
        "pi:response:reply-42"
    );
    row["message"].as_object_mut().unwrap().remove("responseId");
    assert_eq!(
        step_ref(&[row], "entry").unwrap(),
        "pi:message:entry:1767225600001:stand-in:script:Some(0):Some(7):Some(4):None"
    );
}

pub fn executable() -> PathBuf {
    let path =
        PathBuf::from(std::env::var_os("PI_BIN").expect("PI_BIN names the pinned Pi binary"));
    let path = path
        .canonicalize()
        .expect("PI_BIN resolves to the Pi binary");
    let version = Command::new(&path).arg("--version").output().unwrap();
    assert!(version.status.success());
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../pi-extension/thalamus/package.json"
    ))
    .unwrap();
    let pinned_pi = manifest["devDependencies"]["@earendil-works/pi-coding-agent"]
        .as_str()
        .unwrap();
    assert_eq!(String::from_utf8(version.stdout).unwrap().trim(), pinned_pi);
    path
}

pub fn config(pi: &Path) -> Value {
    let node = std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .find(|dir| dir.join("node").is_file())
        .expect("node on PATH")
        .canonicalize()
        .unwrap();
    json!({"format": 2, "pi": {"hosted_heads": {
        "pi": pi, "node": node,
        "cache_policy": ["conformance"],
        "env": {"PI_OFFLINE":"1", "PI_SKIP_VERSION_CHECK":"1", "PI_TELEMETRY":"0"}
    }}})
}

/// How many scripts Pi's catalog lists for a run that has assigned `sessions` models so far:
/// more than any one case opens, and the same number again after a restart within a case. Pi
/// answers the module with its whole list on one line, which is read only up to 1 MiB, about
/// 700 scripts with their twins. While a longer list can't be read, a send that names a
/// model is refused `transient`.
fn listed_scripts(sessions: usize) -> usize {
    ((sessions / 128 + 2) * 128).min(1024)
}

pub fn stage(
    root: &Path,
    repo: &Path,
    address: &str,
    sessions: usize,
    case: &str,
) -> Result<(), HarnessError> {
    use super::rig::mid_run_model;
    let identity = thalamus_harness_module::supervisor_build_identity();
    let mut parts = identity.rsplit(':');
    let state = parts.next();
    let revision = parts.next().filter(|sha| sha.len() == 40);
    let Some(revision) = revision.filter(|_| state == Some("clean")) else {
        return Err(error(
            "hosted Pi needs a clean build to select its staged extension",
        ));
    };
    let scripts = listed_scripts(sessions);
    stage_build(root, repo, address, &revision[..9], scripts)?;
    if super::routing_fixture::kit_owns_the_budget(case) {
        let auth = root.join(AUTH_FIXTURE);
        std::fs::write(
            auth.join("index.js"),
            include_str!("pi-withdrawal-auth.mjs"),
        )
        .map_err(error)?;
        let ai = repo.join("pi-extension/thalamus/node_modules/@earendil-works/pi-ai");
        let models = (0..scripts)
            .flat_map(|n| {
                ["", "-text"]
                    .map(move |suffix| loopback_model(format!("script-{n}{suffix}"), &["text"]))
            })
            .collect::<Vec<_>>();
        json_file(
            &auth.join("withdrawal.json"),
            &json!({"baseUrl":format!("http://{address}/v1"), "ai":ai, "models":models}),
        )?;
    }
    if mid_run_model::needs_pi_routing(case) || super::routing_fixture::spending_case(case) {
        mid_run_model::stage_pi_auth(&root.join(AUTH_FIXTURE), repo, address, scripts)?;
    }
    let agent = root.join("data/cortexkit/thalamus-harness/pi-sessions-agent");
    if mid_run_model::needs_pi_retry(case) {
        // Pi's own retry resumes the refused step on the original model.
        let mut settings = loopback_settings("script-0");
        settings.as_object_mut().unwrap().remove("retry");
        json_file(&agent.join("settings.json"), &settings)?;
    }
    if mid_run_model::effort_case(case) {
        mid_run_model::stage_pi_efforts(&agent.join("models.json"))?;
    }
    Ok(())
}

fn stage_build(
    root: &Path,
    repo: &Path,
    address: &str,
    commit: &str,
    scripts: usize,
) -> Result<(), HarnessError> {
    let data = root.join("data/cortexkit/thalamus-harness");
    let agent = data.join("pi-sessions-agent");
    private_dir(&agent)?;
    let installed = data.join(format!("pi-extension-{commit}"));
    if !installed.is_symlink() {
        std::os::unix::fs::symlink(
            repo.join("pi-extension/thalamus")
                .canonicalize()
                .map_err(error)?,
            installed,
        )
        .map_err(error)?;
    }

    // The stand-in places plan notes on the kit's loopback requests without using
    // real credentials. The hosted lookup expects the anthropic-auth package name.
    let auth = root.join(AUTH_FIXTURE);
    let model_count = if super::rig::speed_fixture() {
        16
    } else {
        scripts
    };
    let user_agent = root.join("home/.pi/agent");
    private_dir(&auth)?;
    private_dir(&root.join(AUTH_STATE))?;
    private_dir(&user_agent)?;
    json_file(
        &user_agent.join("settings.json"),
        &json!({"packages":[auth]}),
    )?;
    json_file(
        &auth.join("package.json"),
        &json!({
            "name":"@cortexkit/pi-anthropic-auth", "type":"module", "pi":{"extensions":["./index.js"]}
        }),
    )?;
    std::fs::write(
        auth.join("index.js"),
        if super::rig::speed_fixture() {
            include_str!("pi-speed-auth.mjs")
        } else {
            include_str!("pi-plan-notes-auth.mjs")
        },
    )
    .map_err(error)?;
    if super::rig::speed_fixture() {
        let ai = repo.join("pi-extension/thalamus/node_modules/@earendil-works/pi-ai");
        let models = (0..model_count)
            .map(|n| format!("script-{n}"))
            .collect::<Vec<_>>();
        json_file(
            &auth.join("speed.json"),
            &json!({"baseUrl":format!("http://{address}/backend-api"), "ai":ai, "models":models}),
        )?;
    }
    // The module refuses a shared agent folder whose auth.json holds anything but
    // anthropic-auth's vault placeholder, so stage exactly the one it writes itself.
    json_file(
        &agent.join("auth.json"),
        &json!({
            "anthropic":{"type":"api_key","key":"common-auth-placeholder.anthropic"}
        }),
    )?;
    json_file(&agent.join("settings.json"), &loopback_settings("script-0"))?;
    // The attachment cases switch the scripted request to a media or text-only twin.
    let models: Vec<_> = (0..model_count)
        .flat_map(|n| {
            [
                ("", &["text"][..]),
                ("-media", &["text", "image"][..]),
                ("-text", &["text"][..]),
            ]
            .into_iter()
            .map(move |(suffix, input)| loopback_model(format!("script-{n}{suffix}"), input))
        })
        .collect();
    let messages_models: Vec<_> = (0..model_count)
        .map(|n| loopback_model(format!("script-{n}"), &["text"]))
        .collect();
    json_file(
        &agent.join("models.json"),
        &json!({"providers":{
            "conformance":{"baseUrl":format!("http://{address}/v1"),
                "api":"openai-completions", "apiKey":"local-test-only", "models":models},
            (MESSAGES_PROVIDER):{"baseUrl":format!("http://{address}"),
                "api":"anthropic-messages", "apiKey":"local-test-only", "models":messages_models}
        }}),
    )
}

fn loopback_model(id: String, input: &[&str]) -> Value {
    // Pi's loopback requests carry the session id so the rig can distinguish
    // a fork's request from its head's without looking at either prompt.
    json!({"id":id, "name":id, "input":input, "reasoning":false,
        "contextWindow":1048576, "maxTokens":32768,
        "compat":{"sendSessionAffinityHeaders":true}})
}

/// Pi started on the scripted `model` with no module and no session file of its own. Its
/// only extension offers `tool`, which answers every call with `content`. It takes one
/// prompt, runs it to the end and exits.
pub(super) fn plain_pi(
    pi: &Path,
    dir: &Path,
    address: &str,
    model: &str,
    tool: &str,
    content: &Value,
) -> Result<Command, HarnessError> {
    use cortexkit_role_llm_runner_conformance::call_identity::DISPATCHED_DEFINITION;
    let (home, agent, project) = (dir.join("home"), dir.join("agent"), dir.join("project"));
    for folder in [&home, &agent, &project] {
        private_dir(folder)?;
    }
    json_file(&agent.join("settings.json"), &loopback_settings(model))?;
    json_file(
        &agent.join("models.json"),
        &json!({"providers":{"conformance":{"baseUrl":format!("http://{address}/v1"),
            "api":"openai-completions", "apiKey":"local-test-only",
            "models":[loopback_model(model.to_owned(), &["text"])]}}}),
    )?;
    let extension = dir.join("tool.mjs");
    let definition = json!({"name":tool, "label":tool,
        "description":"Return the scripted conformance result",
        "parameters":DISPATCHED_DEFINITION.input_schema()});
    std::fs::write(
        &extension,
        format!(
            "export default (pi) => pi.registerTool({{...{definition}, \
             execute: async () => ({{content: {content}, details: undefined}})}});\n"
        ),
    )
    .map_err(error)?;
    let mut command = Command::new(pi);
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", home)
        .env("PI_CODING_AGENT_DIR", agent)
        .env("PI_OFFLINE", "1")
        .env("PI_SKIP_VERSION_CHECK", "1")
        .env("PI_TELEMETRY", "0")
        .current_dir(project)
        .args(["--mode", "json", "--no-session", "--no-extensions", "-e"])
        .arg(extension)
        .args([
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--offline",
            "--provider",
            "conformance",
            "--model",
            model,
            "--print",
            "run the scripted call once",
        ]);
    Ok(command)
}

/// The content that the plan's tool answered call `call` of kit session `name` with, as Pi's
/// `tool_result` event carried it (`pi-plan-notes-auth.mjs` records each).
pub(super) fn tool_answer(root: &Path, name: &str, call: &str) -> Result<Value, HarnessError> {
    let session = super::native::session(root, name)?;
    let native = session["launch"]["native_id"]
        .as_str()
        .ok_or_else(|| error("recorded Pi session has no native id"))?;
    let file = root
        .join(AUTH_STATE)
        .join(format!("{native}.tool-results.jsonl"));
    let recorded = std::fs::read_to_string(file).map_err(error)?;
    let mut answers = recorded
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|answer| answer["tool_call_id"] == call);
    match (answers.next(), answers.next()) {
        (Some(mut answer), None) => Ok(answer["content"].take()),
        _ => Err(error("Pi did not take exactly one answer to the call")),
    }
}

fn loopback_settings(model: &str) -> Value {
    json!({"defaultProvider":"conformance", "defaultModel":model,
        "compaction":{"enabled":false}, "cacheWarming":"off", "retry":{"enabled":false}})
}

#[test]
fn pi_largest_first_fixture_uses_messages_to_preserve_text_blocks() {
    assert_eq!(
        model_provider("media_descriptors_largest_first"),
        MESSAGES_PROVIDER
    );
}

#[test]
fn pi_stages_on_demand_settings_and_no_listed_heads() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    stage_build(dir.path(), &repo, "127.0.0.1:8172", "012345678", 256).unwrap();
    let data = dir.path().join("data/cortexkit/thalamus-harness");
    assert!(!data.join("hosted-heads").exists());
    assert!(data.join("pi-extension-012345678/index.ts").is_file());
    let read = |file: &str| -> Value {
        serde_json::from_slice(&std::fs::read(data.join("pi-sessions-agent").join(file)).unwrap())
            .unwrap()
    };
    let settings = read("settings.json");
    let models = read("models.json");
    let provider = &models["providers"][settings["defaultProvider"].as_str().unwrap()];
    assert_eq!(provider["baseUrl"], "http://127.0.0.1:8172/v1");
    assert_eq!(provider["models"][0]["id"], settings["defaultModel"]);
    assert_eq!(
        provider["models"][0]["compat"]["sendSessionAffinityHeaders"],
        true
    );
    assert_eq!(settings["compaction"]["enabled"], false);

    let messages = &models["providers"][model_provider("media_descriptors_stable_across_pages")];
    assert_eq!(messages["api"], "anthropic-messages");
    assert_eq!(messages["baseUrl"], "http://127.0.0.1:8172");
    assert_eq!(messages["models"][38]["id"], "script-38");
    for ordinary_case in [
        "",
        "media_descriptors_part_keys",
        "media_refs_media_are_refs",
    ] {
        assert_eq!(
            Some(model_provider(ordinary_case)),
            settings["defaultProvider"].as_str()
        );
    }
}

#[test]
fn pi_lists_more_scripts_than_a_case_opens_and_few_enough_to_read() {
    assert_eq!(listed_scripts(0), 256);
    assert_eq!(listed_scripts(127), listed_scripts(3));
    for sessions in 0..1024 {
        assert!(listed_scripts(sessions) >= (sessions + 128).min(1024));
    }
}

#[test]
fn pi_stages_both_attachment_model_variants() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    stage_build(dir.path(), &repo, "127.0.0.1:8172", "012345678", 256).unwrap();
    let file = dir
        .path()
        .join("data/cortexkit/thalamus-harness/pi-sessions-agent/models.json");
    let catalog: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    let models = catalog["providers"]["conformance"]["models"]
        .as_array()
        .unwrap();
    for (id, input) in [
        ("script-38-media", json!(["text", "image"])),
        ("script-38-text", json!(["text"])),
    ] {
        let model = models.iter().find(|model| model["id"] == id);
        assert_eq!(model.map(|model| &model["input"]), Some(&input), "{id}");
    }
}

#[test]
fn pi_photo_fixture_lists_only_the_models_its_head_uses() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    stage_build(dir.path(), &repo, "127.0.0.1:8172", "012345678", 1024).unwrap();
    keep_photo_models(dir.path(), "script-997").unwrap();
    let file = dir
        .path()
        .join("data/cortexkit/thalamus-harness/pi-sessions-agent/models.json");
    let catalog: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    let ids = |provider: &str| {
        catalog["providers"][provider]["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["id"].as_str().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids("conformance"),
        ["script-0", "script-997", "script-997-media"]
    );
    assert_eq!(ids(MESSAGES_PROVIDER), ["script-0", "script-997"]);
}
