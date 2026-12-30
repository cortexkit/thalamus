//! A chat moves from OpenCode 2 to Claude Code and back, each time without its closed
//! messages. The messages in use reach the model on the other side as they were: the harness's
//! marker stands where the provider's view cuts, so the first request holds everything after it.
use super::harness_move::{call, gateway};
use super::*;
use crate::claude_code::{
    self,
    host::{ClaudeCodeHost, Tools},
    mcp,
};
use crate::runner::closed::files::{ClosedFiles, ClosedKeys};
use crate::runner::harness_move::{app, calls};
use crate::runner::{tests_claude_code_real::standin, Binding, Refusal};
use crate::RunnerAssembly;
use cortexkit_role_compaction::move_list::MoveList;
use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod beside;
#[cfg(unix)]
mod carried;
#[cfg(unix)]
mod directions;
#[cfg(unix)]
mod packaged;
#[cfg(unix)]
mod returned;

const ID: &str = "ses_harness_move_border";
const SUMMARY: &str = "SYNTHETIC-CARRIED-SUMMARY";

/// The vault's key for sealed files.
struct Key;

#[async_trait::async_trait]
impl ClosedKeys for Key {
    async fn load(
        &self,
        ring: &thalamus_harness_archive::DeploymentKey,
        _every: bool,
    ) -> Result<(), String> {
        thalamus_harness_archive::add_key(ring, 1, &[7; 32], true);
        Ok(())
    }
}

/// Keep `runner`'s closed messages in sealed files under `root`.
pub(super) fn seal_under(runner: &Runner, root: &Path) {
    runner.set_closed_files(ClosedFiles::new(
        &root.join("closed-history"),
        Arc::new(Key),
    ));
}

/// The first view a provider builds for a moved chat: its summary, and the cut.
fn view(version: u64, through: &str) -> View {
    View::seal(
        version,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec![SUMMARY.into()]),
                },
            ),
            Edit::new(
                version,
                EditOp::Cut {
                    through: through.into(),
                },
            ),
        ],
    )
}

fn provider_of(binding: &Binding) -> Binding {
    let mut provider = binding.clone();
    provider.role_versions = Some(BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

async fn apply(runner: &Runner, binding: &Binding, view: View) {
    let answer = call(
        runner,
        &provider_of(binding),
        "session.apply_view",
        json!({"view":view}),
    )
    .await
    .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
}

/// Send `prompt` and wait for its run. A harness that is still starting refuses for a moment.
async fn turn(runner: &Runner, binding: &Binding, prompt: &str) {
    finish(runner, binding, json!({"send_id":prompt,"prompt":prompt})).await;
}

/// [`turn`] of a whole send.
async fn finish(runner: &Runner, binding: &Binding, send: Value) {
    let run = started(runner, binding, &send).await;
    let finished = settle(runner, binding, &run, 90).await;
    assert_eq!(finished["state"], "completed", "{send}: {finished}");
}

/// The run that `send` starts. A program that has to start first gives none at once.
async fn started(runner: &Runner, binding: &Binding, send: &Value) -> Value {
    let prompt = send["prompt"].as_str().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let sent: Result<Value, Refusal> =
            call(runner, binding, "session.send", send.clone()).await;
        match sent {
            Ok(sent) if sent["run_id"].is_string() => return sent["run_id"].clone(),
            Ok(_) => {}
            Err(refusal) if refusal.code == "transient" => {}
            Err(refusal) => panic!("{prompt}: {refusal:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{prompt} started no run"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// The session's own entries, as its provider reads them.
async fn entries(runner: &Runner, binding: &Binding, border: u64) -> Vec<Value> {
    let mut entries = Vec::new();
    let mut after = border;
    loop {
        let page = call(
            runner,
            &provider_of(binding),
            "session.entries",
            json!({"select":{"by":"after","after_ordinal":after},"detail":"full"}),
        )
        .await
        .unwrap();
        entries.extend(page["entries"].as_array().unwrap().iter().cloned());
        match page["next_after"].as_u64() {
            Some(next) => after = next,
            None => return entries,
        }
    }
}

/// The numbered texts of `entries`, as a request shows them.
fn shown(entries: &[Value]) -> Vec<String> {
    entries
        .iter()
        .flat_map(|entry| entry["parts"].as_array().unwrap())
        .filter(|part| part["kind"] == "text" && part["tag"].is_u64())
        .map(|part| {
            let text = serde_json::to_string(part["text"].as_str().unwrap()).unwrap();
            format!("§{}§ {}", part["tag"], text.trim_matches('"'))
        })
        .collect()
}

/// Each message of a request without the cache markers, which move on with every request.
fn messages(body: &Value) -> Vec<String> {
    fn plain(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.remove("cache_control");
                members.values_mut().for_each(plain);
            }
            Value::Array(items) => items.iter_mut().for_each(plain),
            _ => {}
        }
    }
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] != "system")
        .cloned()
        .map(|mut message| {
            plain(&mut message);
            // One text alone can be sent as a string or as a block.
            if let Some(text) = message["content"].as_str().map(str::to_owned) {
                message["content"] = json!([{"type":"text","text":text}]);
            }
            message.to_string()
        })
        .collect()
}

fn claude_requests(capture: &Path) -> Vec<Value> {
    std::fs::read_to_string(capture.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter_map(|request| serde_json::from_str(request["body"].as_str()?).ok())
        .collect()
}

/// The messages of the request that first carried `prompt`.
fn request_with(bodies: &[Value], prompt: &str) -> Vec<String> {
    let body = bodies
        .iter()
        .find(|body| body["messages"].to_string().contains(prompt))
        .unwrap_or_else(|| panic!("no request carries {prompt}"));
    messages(body)
}

/// Where a provider cuts the moved chat: after the last row up to which every row comes only
/// from messages the source's view covers, with no call parted from its result.
fn provider_cut(list: &MoveList, covered: u64) -> String {
    let mut cut = list.sealed_through.mid.clone();
    for (at, row) in list.messages.iter().enumerate() {
        let sources = row.source.as_deref().unwrap_or_default();
        if sources.iter().any(|source| source.ordinal > covered) {
            break;
        }
        // A row without parts holds the results of the calls before it.
        let calls = row
            .entry
            .parts
            .iter()
            .any(|part| matches!(part.body, PartBody::Tool(_)));
        let results_follow = list
            .messages
            .get(at + 1)
            .is_some_and(|next| next.entry.parts.is_empty());
        let answered_later = calls && list.session.harness == claude_code::HARNESS;
        if !(results_follow || answered_later) {
            cut = row.entry.mid.clone();
        }
    }
    cut
}

fn provider_checkpoint(list: &MoveList) -> u64 {
    list.messages
        .iter()
        .flat_map(|row| &row.entry.parts)
        .filter_map(|part| part.tag)
        .chain(list.tag_floor)
        .chain([list.sealed_through.tag_checkpoint])
        .max()
        .unwrap()
}

/// The number of message `mid`.
fn number_of(runner: &Runner, reference: &str, mid: &str) -> u64 {
    let rows = runner
        .store
        .read(reference, |tx| tx.message_number_rows())
        .unwrap();
    rows.iter().find(|row| row.1 == mid).unwrap().0
}

/// The numbers of the messages a person wrote.
fn prompts(entries: &[Value]) -> Vec<u64> {
    entries
        .iter()
        .filter(|entry| entry["role"] == "user" && !entry["parts"].as_array().unwrap().is_empty())
        .map(|entry| entry["ordinal"].as_u64().unwrap())
        .collect()
}

pub(super) struct Moved {
    pub binding: Binding,
    pub list: MoveList,
    pub cut: String,
}

/// This test's folder for the readers of the calls, when `THALAMUS_SWITCH_SAMPLES` names one.
fn samples() -> Option<PathBuf> {
    let test = std::thread::current().name().unwrap_or("test").to_owned();
    let folder = PathBuf::from(std::env::var_os("THALAMUS_SWITCH_SAMPLES")?)
        .join(test.rsplit("::").next().unwrap());
    std::fs::create_dir_all(&folder).unwrap();
    Some(folder)
}

/// What the compaction provider reads of a moved chat: its messages on both sides of the border.
async fn provider_reads(runner: &Arc<Runner>, binding: &Binding, closed: u64) {
    let provider = provider_of(binding);
    let mut read = Vec::new();
    for (after, limit) in [(closed - 3, 3), (closed, 8)] {
        let select = json!({"by": "after", "after_ordinal": after, "limit": limit});
        let params = json!({"select": select, "detail": "full"});
        let page = ask(runner, &provider, "session.entries", params)
            .await
            .unwrap();
        read.extend(page["entries"].as_array().unwrap().iter().cloned());
    }
    let numbers: Vec<_> = read.iter().map(|entry| entry["ordinal"].as_u64()).collect();
    let all: Vec<_> = (closed - 2..).take(read.len()).map(Some).collect();
    assert_eq!(
        numbers, all,
        "the messages follow each other over the border"
    );
    ask(runner, &provider, "session.applied_view", json!({}))
        .await
        .unwrap();
}

/// One call of a switch as its coordinator or a reader makes it, kept for [`samples`].
async fn ask(
    runner: &Arc<Runner>,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    let answer = if let Some(operation) = calls::operation(body.as_bytes()) {
        let caller = binding.principal.as_ref();
        Box::pin(calls::serve(
            runner,
            operation,
            caller,
            Some(binding),
            body.as_bytes(),
        ))
        .await
    } else if method.starts_with("harness_move.") {
        let caller = binding.principal.as_ref();
        match app::admit(method, caller, binding.stamp.is_some(), Some(binding)) {
            Ok(route) => Box::pin(app::serve_route(runner, route, body.as_bytes())).await,
            Err(refused) => Err(refused),
        }
    } else {
        call(runner, binding, method, params.clone()).await
    };
    if let Some(folder) = samples() {
        let count = std::fs::read_dir(&folder).unwrap().count();
        let result = match &answer {
            Ok(result) => json!({"result": result}),
            Err(refused) => json!({"error": {"code": refused.code, "message": refused.message,
                "detail": refused.detail}}),
        };
        let kept = json!({
            "route": {"harness": binding.identity.harness, "session": binding.identity.session},
            "request": {"method": method, "params": params},
            "answer": result,
        });
        std::fs::write(
            folder.join(format!("{count:03}-{method}.json")),
            format!("{kept:#}\n"),
        )
        .unwrap();
    }
    answer
}

/// An app opens a chat with its head, and refuses the whole chat for one that contradicts
/// itself. The chat starts with its closed messages, whichever harness has it now.
async fn opens_in_the_apps(runner: &Arc<Runner>, binding: &Binding) {
    let head = ask(runner, binding, "session.head", json!({}))
        .await
        .unwrap();
    let read: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(head.clone()).unwrap();
    assert!(read.snapshot_consistent(), "{head}");
    assert_eq!(read.first_ordinal, Some(1), "{head}");
    let newest = ask(runner, binding, "session.read", json!({"limit": 1}))
        .await
        .unwrap();
    assert_eq!(
        json!(read.last_ordinal),
        newest["messages"][0]["ordinal"],
        "{head}"
    );
}

/// Every message of the chat up to `last` as an app reads it through `binding`, with the shape
/// of its pages. All of them have the same one.
pub(super) async fn read_through(
    runner: &Arc<Runner>,
    binding: &Binding,
    last: u64,
) -> (Option<String>, Vec<Value>) {
    read_span(runner, binding, 1, last).await
}

/// A range within either the sealed part or the messages still in the host's own format.
async fn read_span(
    runner: &Arc<Runner>,
    binding: &Binding,
    first: u64,
    last: u64,
) -> (Option<String>, Vec<Value>) {
    let (mut shape, mut rows, mut from) = (None, Vec::new(), first);
    while from <= last {
        let page = ask(
            runner,
            binding,
            "session.read",
            json!({"from_ordinal": from, "limit": 20, "include_sealed": true,
                "include_display_facts": true, "media": "media_refs", "tool_media": "refs"}),
        )
        .await
        .unwrap();
        let own = page["row_shape"].as_str().map(str::to_owned);
        assert!(rows.is_empty() || own == shape, "{page}");
        shape = own;
        let read = page["messages"].as_array().unwrap();
        rows.extend(
            read.iter()
                .filter(|row| row["ordinal"].as_u64().unwrap() <= last)
                .cloned(),
        );
        from = page["next_from_ordinal"].as_u64().unwrap_or(last + 1);
    }
    (shape, rows)
}

/// Every photo that `rows` name, read through `binding`.
pub(super) async fn photos(runner: &Arc<Runner>, binding: &Binding, rows: &[Value]) -> Vec<Value> {
    fn named(value: &Value, found: &mut Vec<Value>) {
        match value {
            Value::Object(members) => {
                if let Some(digest) = members.get("sha256").filter(|digest| digest.is_string()) {
                    found.push(digest.clone());
                }
                members.values().for_each(|value| named(value, found));
            }
            Value::Array(items) => items.iter().for_each(|value| named(value, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    rows.iter().for_each(|row| named(row, &mut found));
    found.dedup();
    let mut read = Vec::new();
    for sha256 in found {
        read.push(
            ask(
                runner,
                binding,
                "session.media_read",
                json!({"sha256": sha256, "offset": 0, "length": 2_097_152}),
            )
            .await
            .unwrap(),
        );
    }
    read
}

/// Switch the chat of `source` to `to` as Agent Coordination does it, with the provider's
/// first view installed: seal and freeze, export, import, install, start, leave. `covered` is
/// the last message that the source's view covers, 0 when it covers none: the chat then moves
/// whole, and its first view cuts nothing.
pub(super) async fn switch(
    runner: &Arc<Runner>,
    source: &Binding,
    to: &str,
    model: &Value,
    plan: &Value,
    covered: u64,
) -> Moved {
    // A round trip can visit the same harness twice. The visits are separate moves.
    let id = format!("switch-{covered}-to-{to}");
    let request = json!({"move_id": id, "request_key": format!("{id}/freeze"),
        "sealed": {"to": {"harness": to, "model": model}}});
    let reference = source.session_ref().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let frozen = loop {
        match ask(runner, source, "harness_move.freeze", request.clone()).await {
            Ok(answer) if answer["idle"] == true => break answer,
            Ok(_) => {}
            Err(refused) if refused.code == "transient" => {}
            Err(refused) => panic!("{refused:?}, {:?}", runner.why_unsealed(&reference)),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{id}: never idle, {:?}",
            runner.why_unsealed(&reference)
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let parts = &frozen["sealed"]["parts"];
    if let Some(last) = parts.as_array().unwrap().last() {
        let border = last["through"]["ordinal"].as_u64().unwrap();
        assert!(
            border < covered,
            "{id}: the border {border} lies in the cut turn"
        );
    } else {
        assert_eq!(covered, 0, "{id}: a covered message wasn't closed");
    }

    let package = ask(
        runner,
        source,
        "harness_move.export",
        json!({"move_id": id, "through_mid": frozen["through"]["mid"],
            "reader": "thalamus-harness", "request_key": format!("{id}/export"), "sealed": true}),
    )
    .await
    .unwrap();
    let mut binding = source.clone();
    binding.identity = BindIdentity::new(to, format!("{id}-chat"));
    let imported = ask(
        runner,
        &binding,
        "harness_move.import",
        json!({"package": {"runner_module": "thalamus-harness",
                "package_id": package["package_id"], "bytes": package["bytes"],
                "sha256": package["sha256"]},
            "move_id": id, "to": to, "model": model,
            "session_name": binding.identity.session, "request_key": format!("{id}/import"),
            "sealed": {"parts": parts}}),
    )
    .await
    .unwrap();
    let (mut bytes, mut offset) = (Vec::new(), Some(0));
    while let Some(at) = offset {
        let page = ask(
            runner,
            &provider_of(source),
            "harness_move.list_page",
            json!({"list_id": imported["list"]["id"], "offset": at, "limit": 1_048_576}),
        )
        .await
        .unwrap();
        let data = page["data_base64"].as_str().unwrap();
        bytes.extend(
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, data).unwrap(),
        );
        offset = page["next_offset"].as_u64();
    }
    let list: MoveList = serde_json::from_slice(&bytes).unwrap();
    let (cut, first_view) = match covered {
        0 => (String::new(), View::seal(1, Vec::new())),
        _ => {
            let cut = provider_cut(&list, covered);
            let view = view(1, &cut);
            (cut, view)
        }
    };
    ask(
        runner,
        &binding,
        "session.install_view",
        json!({"view": first_view, "tag_checkpoint": provider_checkpoint(&list)}),
    )
    .await
    .unwrap();
    let started = ask(
        runner,
        &binding,
        "harness.host_start",
        json!({"plan": plan, "send_id": format!("start-{to}"), "model": model}),
    )
    .await
    .unwrap();
    assert_eq!(started["started"], true, "{started}");
    ask(
        runner,
        &binding,
        "session.adopt",
        json!({"plan": plan, "send_id": format!("adopt-{to}")}),
    )
    .await
    .unwrap();
    let leave = json!({"move_id": id, "request_key": format!("{id}/leave")});
    let left = ask(runner, source, "sealed_history.leave", leave)
        .await
        .unwrap();
    assert_eq!(left, json!({}));
    let late = ask(
        runner,
        source,
        "session.send",
        json!({"send_id": format!("late-{to}"), "prompt": "Too late."}),
    )
    .await
    .unwrap_err();
    assert_eq!(late.code, "session_left", "{late:?}");
    let reference = binding.session_ref().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while runner.intake_running(&reference) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the moved chat wasn't taken in");
    opens_in_the_apps(runner, &binding).await;
    Moved { binding, list, cut }
}

/// The moved chat's first two turns, and a third under a view that cuts at the border.
pub(super) async fn goes_on(
    runner: &Arc<Runner>,
    moved: &Moved,
    name: &str,
    requests: &dyn Fn() -> Vec<Value>,
) {
    let Moved { binding, list, cut } = moved;
    let border = &list.sealed_through;
    let moved_entries = entries(runner, binding, border.ordinal).await;
    assert_eq!(moved_entries.len(), list.messages.len(), "{name}");
    // A cut at the border covers none of them, and then the harness holds no marker.
    let uncut = *cut == border.mid;
    let covered = match uncut {
        true => 0,
        false => {
            1 + moved_entries
                .iter()
                .position(|entry| entry["mid"] == cut.as_str())
                .unwrap_or_else(|| panic!("{name}: the cut isn't one of the moved messages"))
        }
    };
    let (hidden, used) = moved_entries.split_at(covered);
    assert!(
        !shown(used).is_empty() && shown(hidden).is_empty() == uncut,
        "{name}"
    );

    let prompt = |n: usize| format!("{name}-TURN-{n}");
    turn(runner, binding, &prompt(1)).await;
    opens_in_the_apps(runner, binding).await;
    let marker = runner
        .compaction()
        .unwrap()
        .sessions
        .awaited_marker(&binding.session_ref().unwrap())
        .unwrap();
    assert!(marker.is_none(), "{name}: a second marker was asked for");
    turn(runner, binding, &prompt(2)).await;
    let bodies = requests();
    let first = request_with(&bodies, &prompt(1));
    let second = request_with(&bodies, &prompt(2));
    let text = first.join("\n");
    assert!(text.contains(SUMMARY), "{name}: {text}");
    let mut from = 0;
    for part in shown(used) {
        let at = text[from..]
            .find(&part)
            .unwrap_or_else(|| panic!("{name}: {part} is missing or out of order: {text}"));
        from += at + part.len();
    }
    for part in shown(hidden) {
        assert!(!text.contains(&part), "{name}: covered {part} was sent");
    }
    assert!(
        text.contains(&format!(
            "§{}§ {}",
            provider_checkpoint(list) + 1,
            prompt(1)
        )),
        "{name}: {text}"
    );
    assert_eq!(
        second[..first.len()],
        first[..],
        "{name}: the history changed"
    );

    // A cut at the border brings the covered messages back, as they are stored here.
    apply(runner, binding, view(2, &border.mid)).await;
    turn(runner, binding, &prompt(3)).await;
    let third = request_with(&requests(), &prompt(3)).join("\n");
    let mut from = 0;
    for part in shown(&moved_entries) {
        let at = third[from..]
            .find(&part)
            .unwrap_or_else(|| panic!("{name}: {part} didn't come back: {third}"));
        from += at + part.len();
    }
    let applied = call(
        runner,
        &provider_of(binding),
        "session.applied_view",
        json!({}),
    )
    .await
    .unwrap();
    assert_eq!(applied["view"], json!(view(2, &border.mid)), "{name}");
    let after = entries(runner, binding, border.ordinal).await;
    assert_eq!(after[..moved_entries.len()], moved_entries[..], "{name}");
}

/// An OpenCode 2 chat that is ready to move, with the module's server released.
pub(super) struct Source {
    pub rig: Rig,
    pub mc: Arc<super::super::test_providers::Mc>,
    pub binding: Binding,
    pub plan: Value,
    /// The number of the message the applied view cuts at.
    pub covered: u64,
}

/// A chat of imported turns and one of its own, with no view yet. The last imported turn starts
/// with two prompts in a row, which Claude Code sends as one message.
async fn open_chat(label: &str, recorded: bool) -> Source {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_SEALED_HISTORY_PROVIDES.into());
    let rig = Rig::start_with(label, Some(mc.clone())).await;
    let (seed, template) = moved_rows::template(&rig).await;
    let mut rows = moved_rows::history(&template, &seed, ID, 3);
    rows.retain(|row| matches!(row["type"].as_str(), Some("user" | "assistant")));
    for (n, row) in rows.iter_mut().enumerate() {
        if row["type"] == "user" {
            row["text"] = json!(format!("SOURCE-PROMPT-{n}"));
        }
        // The history repeats one recorded turn. A chat's calls have ids of their own.
        replace_strings(row, "call_probe", &format!("call_probe_{n}"));
    }
    let at = rows.iter().rposition(|row| row["type"] == "user").unwrap();
    let mut before = rows[at].clone();
    before["id"] = json!(format!("{}a", rows[at - 1]["id"].as_str().unwrap()));
    before["time"] = rows[at - 1]["time"].clone();
    before["time"].as_object_mut().unwrap().remove("completed");
    before["text"] = json!("SOURCE-PROMPT-FIRST-OF-TWO");
    rows.insert(at, before);
    let mut source = rig.binding(ID);
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let cwd = source.project_root().unwrap().canonicalize().unwrap();
    source.set_folder(cwd.to_str().unwrap());
    moved_rows::import(&rig, ID, &cwd, &rows);
    let mut plan = if recorded {
        beside::with_records(&rig, plan(&["aft", "prefrontal-core"]))
    } else {
        plan(&["prefrontal-core"])
    };
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    rig.call(
        &source,
        "harness.host_start",
        json!({"plan":plan,"send_id":"source-start","model":model()}),
    )
    .await;
    rig.call(
        &source,
        "session.adopt",
        json!({"plan":plan,"send_id":"source-adopt"}),
    )
    .await;
    turn(&rig.runner, &source, "SOURCE-TURN-1").await;
    Source {
        rig,
        mc,
        binding: source,
        plan,
        covered: 0,
    }
}

/// [`open_chat`] with a second turn, under a view that keeps the last two turns before the
/// newest one. With `between` the view cuts between the two prompts in a row. With `recorded`
/// the newest turns have everything that can stand beside a message.
pub(super) async fn source_chat(label: &str, between: bool, recorded: bool) -> Source {
    let Source {
        rig,
        mc,
        binding: source,
        plan,
        ..
    } = open_chat(label, recorded).await;
    // The view covers all but the last two turns before this one.
    let own = entries(&rig.runner, &source, 0).await;
    let asked = prompts(&own);
    let through = if between {
        own.iter()
            .find(|entry| entry.to_string().contains("SOURCE-PROMPT-FIRST-OF-TWO"))
            .unwrap()
    } else {
        &own[asked[asked.len() - 3] as usize - 2]
    };
    let through = through["mid"].as_str().unwrap().to_owned();
    apply(&rig.runner, &source, view(1, &through)).await;
    turn(&rig.runner, &source, "SOURCE-TURN-2").await;
    if recorded {
        beside::turns(&rig, &source).await;
    }
    let source_ref = source.session_ref().unwrap();
    let covered = number_of(&rig.runner, &source_ref, &through);

    rig._watcher.abort();
    rig.running.release().await;
    Source {
        rig,
        mc,
        binding: source,
        plan,
        covered,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_after_a_border_there_and_back() {
    there_and_back("move-after-a-border", false).await;
}

/// The view cuts between two prompts that Claude Code would send as one message, so its marker
/// stands between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_after_a_border_between_two_prompts() {
    there_and_back("move-between-prompts", true).await;
}

/// A chat that has no summary yet moves whole. Claude Code makes one message of the two prompts
/// in a row all the same, and the gateway takes it apart again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_of_a_whole_chat_with_two_prompts_in_a_row() {
    let Source {
        mut rig,
        mc,
        binding: source,
        plan,
        covered,
    } = open_chat("move-whole", false).await;
    rig._watcher.abort();
    rig.running.release().await;
    let hosts = hosts(&mut rig, &mc, &json!({})).await;
    let runner = &hosts.runner;
    let moved = switch(
        runner,
        &source,
        claude_code::HARNESS,
        &claude_model(),
        &plan,
        covered,
    )
    .await;
    assert_eq!(moved.list.border(), None, "a message was closed");
    let brought = entries(runner, &moved.binding, 0).await;
    assert_eq!(brought.len(), moved.list.messages.len());
    let parts = shown(&brought);
    let first = parts
        .iter()
        .position(|part| part.contains("SOURCE-PROMPT-FIRST-OF-TWO"))
        .expect("the first of the two prompts came along");
    assert!(parts[first + 1].contains("SOURCE-PROMPT-"), "{parts:?}");

    turn(runner, &moved.binding, "WHOLE-TURN-1").await;
    turn(runner, &moved.binding, "WHOLE-TURN-2").await;
    let bodies = claude_requests(&hosts.capture);
    let first = request_with(&bodies, "WHOLE-TURN-1");
    let second = request_with(&bodies, "WHOLE-TURN-2");
    assert_eq!(second[..first.len()], first[..], "the history changed");
    let text = first.join("\n");
    let mut from = 0;
    for part in &parts {
        let at = text[from..]
            .find(part)
            .unwrap_or_else(|| panic!("{part} is missing or out of order: {text}"));
        from += at + part.len();
    }
    let after = entries(runner, &moved.binding, 0).await;
    assert_eq!(after[..brought.len()], brought[..]);
}

/// The view decides how long a chat is. Claude Code counts the messages in its own file, and
/// they hold more than its model takes here. The view leaves the long ones out, so the first
/// message after the switch is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_of_a_chat_that_only_its_view_makes_short_enough() {
    let Source {
        mut rig,
        mc,
        binding: source,
        plan,
        covered,
    } = open_chat("move-long", false).await;
    for n in 1..4 {
        let send = json!({"send_id": format!("long-{n}"),
            "prompt": format!("LONG-PROMPT-{n} {}", "many words ".repeat(50_000))});
        finish(&rig.runner, &source, send).await;
    }
    rig._watcher.abort();
    rig.running.release().await;
    let hosts = hosts(&mut rig, &mc, &json!({})).await;
    let runner = &hosts.runner;
    let model = claude_model();
    let moved = switch(
        runner,
        &source,
        claude_code::HARNESS,
        &model,
        &plan,
        covered,
    )
    .await;
    let long: Vec<_> = moved
        .list
        .messages
        .iter()
        .filter(|row| json!(row.entry).to_string().contains("LONG-PROMPT-"))
        .map(|row| row.entry.mid.clone())
        .collect();
    assert_eq!(long.len(), 3);
    let left_out = |mid| Edit::new(2, EditOp::Drop { mid, part: None });
    let short = View::seal(2, long.into_iter().map(left_out).collect());
    apply(runner, &moved.binding, short).await;

    turn(runner, &moved.binding, "SHORT-TURN-1").await;
    let sent = request_with(&claude_requests(&hosts.capture), "SHORT-TURN-1").join("\n");
    assert!(sent.contains("SOURCE-PROMPT-") && !sent.contains("LONG-PROMPT-"));
}

fn claude_model() -> Value {
    json!({"provider":"anthropic","model":"claude-haiku-5-5"})
}

/// One runner that serves both harnesses for real, with what keeps them alive.
struct Hosts {
    runner: Arc<Runner>,
    /// Where the stand-in for Anthropic keeps Claude Code's requests.
    capture: PathBuf,
    _alive: Box<dyn std::any::Any + Send>,
}

/// Serve OpenCode 2 and Claude Code from `rig`'s store. The stand-in for Anthropic answers the
/// scripts of `plans`.
async fn hosts(rig: &mut Rig, mc: &Arc<super::super::test_providers::Mc>, plans: &Value) -> Hosts {
    let claude = claude_at(&rig.root, &rig.ledger);
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (
                crate::runner::host::OPENCODE2.into(),
                opencode.clone() as Arc<dyn super::super::host::Host>,
            ),
            (
                claude_code::HARNESS.into(),
                claude.clone() as Arc<dyn super::super::host::Host>,
            ),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    let views = rig.root.join("translated-moved-views");
    super::super::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        mc,
        Some(views.clone()),
    );
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    runner.background_recovery().await;
    let capture = rig.root.join("claude-live");
    let (upstream, port) = standin(&capture, plans);
    let services = serve_claude(&runner, &rig.ledger, &claude, port).await;
    Hosts {
        runner,
        capture,
        _alive: Box::new((upstream, services, claude)),
    }
}

fn claude_at(root: &Path, ledger: &crate::management::SharedLedger) -> Arc<ClaudeCodeHost> {
    let config = claude_code::Config {
        executable: PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap()),
        version: super::super::tests_claude_code_real::real_claude_version().into(),
        plugin: Some(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../claude-code-plugin/thalamus"),
        ),
        fork_tools: false,
    };
    ClaudeCodeHost::new(ledger.clone(), config, root)
}

async fn serve_claude(
    runner: &Arc<Runner>,
    ledger: &crate::management::SharedLedger,
    claude: &Arc<ClaudeCodeHost>,
    port: u16,
) -> (claude_code::gateway::Gateway, mcp::Listener) {
    claude.attach_runner(runner);
    let gateway = gateway(runner, claude, port).await;
    let tools = mcp::Server::new();
    let listener = mcp::listen(tools.clone()).await.unwrap();
    claude.set_tools(Tools {
        server: tools,
        url: listener.url.clone(),
        lane: mcp::ModuleLane::new(runner.clone(), ledger.clone()),
    });
    (gateway, listener)
}

async fn there_and_back(label: &str, between: bool) {
    let Source {
        mut rig,
        mc,
        binding: source,
        plan,
        covered,
    } = source_chat(label, between, !between).await;
    let hosts = hosts(&mut rig, &mc, &json!({})).await;
    let (runner, capture) = (hosts.runner.clone(), hosts.capture.clone());
    let claude_model = claude_model();
    let (shape, mut native) = read_through(&runner, &source, covered).await;
    assert_ne!(shape.as_deref(), Some("broca"), "it hasn't switched yet");
    // The messages after the cut are in use at every border that this chat can get.
    let before = beside::reading(&runner, &source, covered).await;
    if !between {
        beside::assert_recorded(&before);
    }
    let there = switch(
        &runner,
        &source,
        claude_code::HARNESS,
        &claude_model,
        &plan,
        covered,
    )
    .await;
    let texts = |row: &cortexkit_role_compaction::move_list::MoveRow| {
        row.source.as_ref().map_or(0, |sources| sources.len())
    };
    assert!(
        there.list.messages.iter().all(|row| texts(row) <= 1),
        "two of the chat's messages became one"
    );
    let border = there.list.sealed_through.ordinal;
    if !between {
        let now = beside::reading(&runner, &there.binding, border).await;
        beside::assert_same("on Claude Code", &before, &now);
    }
    goes_on(&runner, &there, "CLAUDE", &|| claude_requests(&capture)).await;
    let closed = there.list.sealed_through.ordinal;
    let (shape, old) = read_through(&runner, &there.binding, closed).await;
    native.truncate(closed as usize);
    provider_reads(&runner, &there.binding, closed).await;
    assert_eq!(shape.as_deref(), Some("broca"));
    let named = |rows: &[Value]| -> Vec<(Value, Value)> {
        rows.iter()
            .map(|row| (row["ordinal"].clone(), row["mid"].clone()))
            .collect()
    };
    assert_eq!(named(&old), named(&native), "the same messages");
    let old_photos = photos(&runner, &there.binding, &old).await;
    assert!(!old_photos.is_empty(), "the closed messages have a photo");
    let text = json!(old).to_string();
    for part in ["SOURCE-PROMPT-0", "tool_call", "tool_result"] {
        assert!(text.contains(part), "{part} is missing: {text}");
    }

    // Back again, with the border further on: the view first covers the moved messages.
    let reference = there.binding.session_ref().unwrap();
    let first = there.list.sealed_through.ordinal;
    let own = entries(&runner, &there.binding, first).await;
    let asked = prompts(&own);
    let through = own[(asked[asked.len() - 2] - first) as usize - 2]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    apply(&runner, &there.binding, view(3, &through)).await;
    turn(&runner, &there.binding, "CLAUDE-TURN-4").await;
    let covered = number_of(&runner, &reference, &through);
    let back = switch(
        &runner,
        &there.binding,
        crate::runner::host::OPENCODE2,
        &model(),
        &plan,
        covered,
    )
    .await;
    // Some of them closed on Claude Code, and the others are in use here.
    if !between {
        let now = beside::reading(&runner, &back.binding, border).await;
        beside::assert_same("back on OpenCode 2", &before, &now);
    }
    goes_on(&runner, &back, "OPENCODE", &|| {
        rig.captures()
            .into_iter()
            .map(|request| request["body"].clone())
            .collect()
    })
    .await;
    // The messages that closed before the first switch read as they did there.
    let closed = back.list.sealed_through.ordinal;
    provider_reads(&runner, &back.binding, closed).await;
    let setups: Vec<_> = mc
        .setup_bodies
        .lock()
        .unwrap()
        .iter()
        .map(|body| String::from_utf8_lossy(body).contains("sealed_through"))
        .collect();
    // The first runner's, this runner's before the chat leaves, and one after each switch.
    assert_eq!(
        setups,
        [false, false, true, true],
        "a moved chat's Setup names its border"
    );
    if let Some(folder) = samples() {
        let calls = json!(*mc.calls.lock().unwrap());
        std::fs::write(folder.join("provider-got.json"), format!("{calls:#}\n")).unwrap();
    }
    assert!(closed > first, "the border didn't move on");
    let (shape, all) = read_through(&runner, &back.binding, closed).await;
    assert_eq!(shape.as_deref(), Some("broca"));
    assert_eq!(
        all[..old.len()],
        old[..],
        "a second switch changed old messages"
    );
    assert!(all.len() > old.len());
    assert_eq!(
        photos(&runner, &back.binding, &all[..old.len()]).await,
        old_photos
    );
    rig.running.shutdown().await;
}

/// A chat that began on Claude Code, with a photo, a failed tool call and two prompts in a row,
/// switches to OpenCode 2 and back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_after_a_border_from_claude_code() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_SEALED_HISTORY_PROVIDES.into());
    let mut rig = Rig::start_with("move-from-claude-code", Some(mc.clone())).await;
    rig._watcher.abort();
    rig.running.release().await;
    let echo = |text: &str, id: usize| {
        json!({"text": format!("CALLING-{id}"),
            "tools": [{"name": "mcp__thalamus__echo", "input": {"text": text}}]})
    };
    let plans = json!({
        "works": [echo("hi", 1), {"text": "It worked."}],
        "fails": [echo("no", 2), {"text": "It failed."}],
    });
    let hosts = hosts(&mut rig, &mc, &plans).await;
    let (runner, capture) = (hosts.runner.clone(), hosts.capture.clone());

    let mut source = rig.binding("claude-code-first");
    source.identity = BindIdentity::new(claude_code::HARNESS, "claude-code-first");
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let folder = source.project_root().unwrap().canonicalize().unwrap();
    source.set_folder(folder.to_str().unwrap());
    let mut plan = plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    plan["composition"]["providers"][0]["tools"] = json!([{"name": "echo", "capabilities": []}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    for (method, params) in [
        (
            "harness.host_start",
            json!({"plan":plan,"send_id":"source-start","model":claude_model()}),
        ),
        (
            "session.adopt",
            json!({"plan":plan,"send_id":"source-adopt"}),
        ),
    ] {
        call(&runner, &source, method, params).await.unwrap();
    }

    let photo = upload_small(&runner, &source).await;
    let with_photo = json!({"send_id": "PHOTO", "prompt": "PHOTO-PROMPT",
        "content": [{"type": "upload", "upload_id": photo}]});
    finish(&runner, &source, with_photo).await;
    only_the_harness_has_the_photo(&runner, &source).await;
    turn(&runner, &source, "[[script:works]] TOOL-WORKS").await;
    let tool = ("prefrontal-core".into(), "echo".into());
    let failed = json!({"isError": true, "content": [{"type": "text", "text": "ECHO-FAILED"}]});
    rig.provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(tool, failed);
    turn(&runner, &source, "[[script:fails]] TOOL-FAILS").await;
    for n in 1..=3 {
        turn(&runner, &source, &format!("PLAIN-{n}")).await;
    }

    let own = entries(&runner, &source, 0).await;
    let asked = prompts(&own);
    let through = own[asked[asked.len() - 2] as usize - 2]["mid"].clone();
    let through = through.as_str().unwrap();
    apply(&runner, &source, view(1, through)).await;
    turn(&runner, &source, "AFTER-THE-CUT").await;
    let covered = number_of(&runner, &source.session_ref().unwrap(), through);
    let (_, native) = read_through(&runner, &source, covered).await;

    let there = switch(
        &runner,
        &source,
        crate::runner::host::OPENCODE2,
        &model(),
        &plan,
        covered,
    )
    .await;
    goes_on(&runner, &there, "OPENCODE", &|| {
        rig.captures()
            .into_iter()
            .map(|request| request["body"].clone())
            .collect()
    })
    .await;
    let closed = there.list.sealed_through.ordinal;
    provider_reads(&runner, &there.binding, closed).await;
    let (shape, old) = read_through(&runner, &there.binding, closed).await;
    assert_eq!(shape.as_deref(), Some("broca"));
    let named = |rows: &[Value]| -> Vec<(Value, Value)> {
        rows.iter()
            .map(|row| (row["ordinal"].clone(), row["mid"].clone()))
            .collect()
    };
    assert_eq!(named(&old), named(&native[..closed as usize]));
    let text = json!(old).to_string();
    for part in ["PHOTO-PROMPT", "TOOL-WORKS", "TOOL-FAILS", "ECHO-FAILED"] {
        assert!(text.contains(part), "{part} is missing: {text}");
    }
    let old_photos = photos(&runner, &there.binding, &old).await;
    assert_eq!(old_photos.len(), 1, "the closed messages have a photo");

    let reference = there.binding.session_ref().unwrap();
    let own = entries(&runner, &there.binding, closed).await;
    let asked = prompts(&own);
    let through = own[(asked[asked.len() - 2] - closed) as usize - 2]["mid"].clone();
    let through = through.as_str().unwrap();
    apply(&runner, &there.binding, view(3, through)).await;
    turn(&runner, &there.binding, "OPENCODE-TURN-4").await;
    let covered = number_of(&runner, &reference, through);
    let back = switch(
        &runner,
        &there.binding,
        claude_code::HARNESS,
        &claude_model(),
        &plan,
        covered,
    )
    .await;
    goes_on(&runner, &back, "CLAUDE", &|| claude_requests(&capture)).await;
    let last = back.list.sealed_through.ordinal;
    assert!(last > closed, "the border didn't move on");
    let (_, all) = read_through(&runner, &back.binding, last).await;
    assert_eq!(all[..old.len()], old[..], "old messages changed");
    let again = photos(&runner, &back.binding, &all[..old.len()]).await;
    assert_eq!(again, old_photos);
    rig.running.shutdown().await;
}

/// The move then takes the photo from the harness's store alone.
async fn only_the_harness_has_the_photo(runner: &Runner, binding: &Binding) {
    let reference = binding.session_ref().unwrap();
    runner.uploads_left_for_test(&reference).await;
}

const SMALL_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";

/// Upload a small photo for the chat of `binding`.
async fn upload_small(runner: &Runner, binding: &Binding) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine};
    const PNG: &str = SMALL_PNG;
    let bytes = STANDARD.decode(PNG).unwrap();
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let begin = json!({"mime": "image/png", "bytes": bytes.len(), "sha256": digest});
    let begun = call(runner, binding, "session.upload_begin", begin)
        .await
        .unwrap();
    let id = begun["upload_id"].as_str().unwrap().to_owned();
    let append = json!({"upload_id": id, "offset": 0, "data": PNG});
    for (method, params) in [
        ("session.upload_append", append),
        ("session.upload_commit", json!({"upload_id": id})),
    ] {
        call(runner, binding, method, params).await.unwrap();
    }
    id
}

/// Antigravity's history holds no marker, so the view alone decides what is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_to_antigravity() {
    use super::harness_move_agy::{antigravity_host, start_antigravity, upstream, MODEL};
    let Source {
        mut rig,
        mc,
        binding: source,
        plan,
        covered,
    } = source_chat("move-after-a-border-agy", false, false).await;
    let out = rig.root.join("agy-upstream");
    let (_upstream, addr) = upstream(&out);
    let agy = antigravity_host(
        &rig,
        std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").expect("set THALAMUS_ANTIGRAVITY_BIN"),
    );
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (
                crate::runner::host::OPENCODE2.into(),
                opencode.clone() as Arc<dyn super::super::host::Host>,
            ),
            (
                crate::runner::host::ANTIGRAVITY.into(),
                agy.clone() as Arc<dyn super::super::host::Host>,
            ),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    let views = rig.root.join("translated-moved-views");
    super::super::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        &mc,
        Some(views.clone()),
    );
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    runner.background_recovery().await;
    let _agy = start_antigravity(&runner, &rig, &agy, addr).await;
    let _watcher = runner.spawn_watcher();
    let photo = upload_small(&runner, &source).await;
    finish(
        &runner,
        &source,
        json!({"send_id": "SOURCE-PHOTO", "prompt": "SOURCE-PHOTO",
            "content": [{"type": "upload", "upload_id": photo}]}),
    )
    .await;
    only_the_harness_has_the_photo(&runner, &source).await;

    let mut plan = plan;
    plan.as_object_mut().unwrap().remove("model");
    let moved = switch(
        &runner,
        &source,
        crate::runner::host::ANTIGRAVITY,
        &json!({"provider":"google","model":MODEL}),
        &plan,
        covered,
    )
    .await;
    let border = &moved.list.sealed_through;
    let own = entries(&runner, &moved.binding, border.ordinal).await;
    assert_eq!(own.len(), moved.list.messages.len());
    let cut = own
        .iter()
        .position(|entry| entry["mid"] == moved.cut.as_str())
        .unwrap();
    let asked = |entries: &[Value]| -> Vec<String> {
        shown(entries)
            .into_iter()
            .filter_map(|part| Some(part.split_once(' ')?.1.to_owned()))
            .filter(|text| text.starts_with("SOURCE-"))
            .collect()
    };
    let (hidden, used) = (shown(&own[..=cut]), asked(&own[cut + 1..]));
    assert!(!hidden.is_empty() && !used.is_empty());

    turn(&runner, &moved.binding, "AGY-TURN-1").await;
    let contents_with = |prompt: &str| {
        let requests = std::fs::read_to_string(out.join("requests.jsonl")).unwrap();
        requests
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .map(|row| row["request"].clone())
            .filter(|request| request["tools"].is_array())
            .map(|request| request["contents"].to_string())
            .find(|contents| contents.contains(prompt))
            .expect("no planner request carries the prompt")
    };
    let contents = contents_with("AGY-TURN-1");
    // The agent resumed the chat, and still has the picture that came with it.
    assert_eq!(contents.matches(SMALL_PNG).count(), 1, "{contents}");
    turn(&runner, &moved.binding, "AGY-TURN-2").await;
    let next = contents_with("AGY-TURN-2");
    assert_eq!(next.matches(SMALL_PNG).count(), 1, "{next}");
    let in_use = json!({"from_ordinal": border.ordinal + 1, "limit": 100,
        "media": "media_refs", "tool_media": "refs"});
    let read = ask(&runner, &moved.binding, "session.read", in_use).await;
    let read = read.unwrap().to_string();
    assert!(
        read.contains("\"media_ref\"") && !read.contains("file://"),
        "{read}"
    );
    assert!(contents.contains(SUMMARY), "{contents}");
    let mut from = 0;
    for text in used {
        let at = contents[from..]
            .find(&text)
            .unwrap_or_else(|| panic!("{text} is missing or out of order: {contents}"));
        from += at + text.len();
    }
    for part in hidden {
        assert!(
            !contents.contains(&part),
            "covered {part} was sent: {contents}"
        );
    }
    let above = provider_checkpoint(&moved.list);
    assert!(contents.contains(&format!("§{}§", above + 1)), "{contents}");
    rig.running.shutdown().await;
}
