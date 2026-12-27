//! Record the import wire examples from the handlers using disposable source stores.
//! Set `THALAMUS_IMPORT_OPS_SAMPLES` to an output directory to write the current
//! recording of the v1 examples instead of checking its pinned bytes.
//! Set `THALAMUS_TEST_IMPORT_SAMPLES_V2_3_DIR` to write the listing examples.
//! Set `THALAMUS_TEST_IMPORT_CONVERTED_V4_DIR` to write the converted-chat examples.
//! Set `THALAMUS_TEST_IMPORT_OPENCODE1_V1_DIR` to write the examples of OpenCode 1 chats.

use crate::runner::import::{app, list::pi::TruncateAfterHeader};
use crate::runner::{
    harness_move::LIST_PAGE, stand_in, stand_in::fixture_for, Binding, Refusal, Runner,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, process::Command, sync::atomic::Ordering};
use subc_protocol::{scope::ScopeKind, Principal};

use crate::runner_tests::runner_import_install_tests::prepare_opencode1_tests::{store, Converter};

async fn call(runner: &Runner, request: &Value) -> Result<Value, Refusal> {
    let request = app::decode(&serde_json::to_vec(request).unwrap())?;
    app::serve(runner, request, false).await
}

fn write_json(dir: &Path, name: &str, value: &Value) {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    fs::write(dir.join(name), bytes).unwrap();
}

#[tokio::test]
async fn import_record_samples_v2() {
    let Some(output) = std::env::var_os("THALAMUS_TEST_IMPORT_SAMPLES_DIR") else {
        return;
    };
    let output = Path::new(&output);
    fs::create_dir_all(output).unwrap();
    let source = std::env::var_os("PI_CODING_AGENT_DIR").expect("set a fresh private Pi directory");
    let source = Path::new(&source);
    // Refuse to read or overwrite an existing agent directory.
    fs::create_dir(source).unwrap();
    let project = source.join("sessions/example");
    fs::create_dir_all(&project).unwrap();
    let f = fixture_for("pi");
    f.runner.set_harness_move_root(f._dir.path().to_owned());

    let native = "00000000-0000-4000-8000-000000000022";
    let stamp = "2026-01-01T00:00:00Z";
    let rows = [
        json!({"type":"session","version":3,"id":native,"cwd":"/home/example/work/sample","timestamp":stamp}),
        json!({"type":"message","id":"demo-user","parentId":null,"timestamp":stamp,
               "message":{"role":"user","content":[{"type":"text","text":"Read the example."}]}}),
        json!({"type":"message","id":"demo-assistant","parentId":"demo-user","timestamp":stamp,
        "message":{"role":"assistant","content":[
            {"type":"thinking","thinking":"Example reasoning","thinkingSignature":"example signature"},
            {"type":"text","text":""},
            {"type":"toolCall","id":"demo-call","name":"read","arguments":{"path":"example.txt"}}
        ]}}),
        json!({"type":"message","id":"demo-result","parentId":"demo-assistant","timestamp":stamp,
               "message":{"role":"toolResult","toolCallId":"demo-call","content":[{"type":"text","text":"Example output."}]}}),
    ];
    let journal: String = rows.iter().map(|row| format!("{row}\n")).collect();
    fs::write(project.join("sample.jsonl"), journal).unwrap();

    let request = json!({"method":"import.list_sources","params":{"harness":"pi","limit":50}});
    let mut reply = call(&f.runner, &request).await.unwrap();
    reply["source"]["location"] = json!("/home/example/.pi/agent/sessions");
    write_json(output, "list-sources.request.json", &request);
    write_json(output, "list-sources.reply.json", &json!({"result":reply}));

    let request = json!({"method":"import.install","params":{
        "request_key":"sample-install", "import_id":"sample-import", "tag_floor":100,
        "source":{"harness":"pi","session":native},
    }});
    let installed = call(&f.runner, &request).await.unwrap();
    write_json(output, "install.request.json", &request);
    write_json(output, "install.reply.json", &json!({"result":installed}));
    let id = installed["installed"]["list"]["id"].as_str().unwrap();
    let list = fs::read(f._dir.path().join("imports").join(format!("{id}.json"))).unwrap();
    let checksum = format!("{:x}", Sha256::digest(&list));
    assert_eq!(installed["installed"]["list"]["sha256"], checksum);
    assert_eq!(installed["installed"]["list"]["bytes"], list.len());
    fs::write(output.join("list.json"), &list).unwrap();

    let request =
        json!({"method":"harness_move.list_page","params":{"list_id":id,"offset":0,"limit":10000}});
    let reply = call(&f.runner, &request).await.unwrap();
    write_json(output, "list-page.request.json", &request);
    write_json(output, "list-page.reply.json", &reply);

    let mut request = json!({"method":"import.install_view","params":{
        "request_key":"sample-view", "session_id_new":installed["installed"]["session_id_new"],
        "view":View::seal(1, Vec::new()), "tag_checkpoint":installed["installed"]["tag_highest"],
    }});
    let reply = call(&f.runner, &request).await.unwrap();
    write_json(output, "install-view.request.json", &request);
    write_json(output, "install-view.reply.json", &json!({"result":reply}));

    let mut install_again = json!({"method":"import.install","params":{
        "request_key":"sample-reinstall", "import_id":"sample-import", "tag_floor":100,
        "source":{"harness":"pi","session":native},
    }});
    let already = call(&f.runner, &install_again).await.unwrap_err();
    install_again["params"]["request_key"] = json!("sample-missing");
    install_again["params"]["source"]["session"] = json!("00000000-0000-4000-8000-000000000023");
    let not_found = call(&f.runner, &install_again).await.unwrap_err();
    request["params"]["request_key"] = json!("sample-wrong-checkpoint");
    request["params"]["tag_checkpoint"] = json!(100);
    let checkpoint = call(&f.runner, &request).await.unwrap_err();
    write_json(
        output,
        "refusals.json",
        &json!([
            {"method":"import.install","reply":already},
            {"method":"import.install","reply":not_found},
            {"method":"import.install_view","reply":checkpoint},
        ]),
    );
}

#[tokio::test]
async fn import_record_samples_v2_1() {
    use crate::runner_tests::runner_import_install_tests::{add_oc_row, Rig, OC_ID};

    let rig = Rig::new();
    let conn = rig.recording_source();
    let first_model = json!({"providerID":"sample", "id":"first-model"});
    let next_model = json!({"providerID":"sample", "id":"next-model"});
    let rows = [
        (
            "msg_sample_user",
            "user",
            json!({"time":{"created":100}, "text":"Read the example."}),
        ),
        (
            "msg_sample_error",
            "assistant",
            json!({
                "time":{"created":101,"completed":101}, "finish":"stop", "model":first_model,
                "error":{"type":"fixture-error"}, "content":[
                    {"type":"reasoning","text":"Consider the example."},
                    {"type":"text","text":"The example starts with"},
                ],
            }),
        ),
        (
            "msg_sample_retry",
            "user",
            json!({"time":{"created":102}, "text":"Try again."}),
        ),
        (
            "msg_sample_stored",
            "assistant",
            json!({
                "time":{"created":103,"completed":103}, "finish":"stop", "model":first_model,
                "content":[
                    {"type":"reasoning","text":"","native":{"signature":"example signature"}},
                    {"type":"text","text":"The example starts with a heading."},
                ],
            }),
        ),
        (
            "msg_sample_followup",
            "user",
            json!({"time":{"created":104}, "text":"What follows?"}),
        ),
        (
            "msg_sample_reply",
            "assistant",
            json!({
                "time":{"created":105,"completed":105}, "finish":"stop", "model":next_model,
                "content":[{"type":"text","text":"A paragraph follows."}],
            }),
        ),
    ];
    for (index, (mid, kind, row)) in rows.into_iter().enumerate() {
        add_oc_row(&conn, index as i64 + 1, mid, kind, row, kind == "assistant");
    }
    drop(conn);

    let prepare_request = json!({"method":"import.prepare","params":{
        "request_key":"sample-opencode-prepare", "import_id":"sample-opencode", "tag_floor":100,
        "source":{"harness":"opencode2","session":OC_ID},
    }});
    let prepared = rig
        .serve_prepare(
            serde_json::from_value(prepare_request["params"].clone()).unwrap(),
            || {},
        )
        .await
        .unwrap();
    let install_request = json!({"method":"import.install","params":{
        "request_key":"sample-opencode-install", "import_id":"sample-opencode", "tag_floor":100,
        "source":{"harness":"opencode2","session":OC_ID},
        "prepare_id":prepared["prepared"]["prepare_id"],
    }});
    let installed = rig
        .serve(serde_json::from_value(install_request["params"].clone()).unwrap())
        .await
        .unwrap();
    let id = installed["installed"]["list"]["id"].as_str().unwrap();
    let bytes = fs::read(rig.root().join("imports").join(format!("{id}.json"))).unwrap();
    let checksum = format!("{:x}", Sha256::digest(&bytes));
    assert_eq!(installed["installed"]["list"]["sha256"], checksum);
    assert_eq!(installed["installed"]["list"]["bytes"], bytes.len());

    let list: Value = serde_json::from_slice(&bytes).unwrap();
    let row = |mid| {
        list["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == mid)
            .unwrap()
    };
    let errored = row("msg_sample_error");
    assert_eq!(errored["source_parts"], json!([null, null]));
    assert_eq!(errored["parts"].as_array().unwrap().len(), 2);
    assert_eq!(errored["parts"][0]["part"], "msg_sample_error:stored:0");
    assert_eq!(errored["parts"][1]["part"], "msg_sample_error:stored:1");
    let stored = row("msg_sample_stored");
    assert_eq!(stored["source_parts"], json!([null, 0]));
    assert_eq!(stored["parts"].as_array().unwrap().len(), 2);
    assert_eq!(stored["parts"][0]["part"], "msg_sample_stored:stored:0");
    assert_eq!(stored["parts"][0]["kind"], "reasoning");
    assert_eq!(stored["parts"][0]["signed"], true);
    assert_eq!(stored["parts"][0]["edit_id"], "0");
    assert_eq!(stored["parts"][1]["part"], "msg_sample_stored:0");
    assert_eq!(stored["parts"][1]["edit_id"], "1");
    assert!(row("msg_sample_reply").get("source_parts").is_none());

    let page_request =
        json!({"method":"harness_move.list_page","params":{"list_id":id,"offset":0,"limit":10000}});
    let page = call(rig.runner(), &page_request).await.unwrap();

    if let Some(output) = std::env::var_os("THALAMUS_TEST_IMPORT_SAMPLES_V2_1_DIR") {
        let output = Path::new(&output);
        fs::create_dir_all(output).unwrap();
        write_json(output, "prepare.request.json", &prepare_request);
        write_json(output, "prepare.reply.json", &json!({"result":prepared}));
        write_json(output, "install.request.json", &install_request);
        write_json(output, "install.reply.json", &json!({"result":installed}));
        fs::write(output.join("list.json"), &bytes).unwrap();
        write_json(output, "list-page.request.json", &page_request);
        write_json(output, "list-page.reply.json", &page);
    }
}

#[tokio::test]
async fn import_record_samples_v2_2_pi() {
    use crate::runner_tests::runner_import_install_tests::{pi_ordinal_rows, Rig, PI_ID};

    let Some(output) = std::env::var_os("THALAMUS_TEST_IMPORT_SAMPLES_V2_2_PI_DIR") else {
        return;
    };
    let mut rig = Rig::for_harness("pi");
    let journal = rig.pi_source(&pi_ordinal_rows());

    let install_request = json!({"method":"import.install","params":{
        "request_key":"sample-pi-install", "import_id":"sample-pi", "tag_floor":100,
        "source":{"harness":"pi","session":PI_ID},
    }});
    let installed = rig
        .serve(serde_json::from_value(install_request["params"].clone()).unwrap())
        .await
        .unwrap();
    let list = &installed["installed"]["list"];
    let id = list["id"].as_str().unwrap();
    let bytes = fs::read(rig.root().join("imports").join(format!("{id}.json"))).unwrap();
    assert_eq!(list["sha256"], v1_sha256(&bytes));
    assert_eq!(list["bytes"], bytes.len());

    let page_request =
        json!({"method":"harness_move.list_page","params":{"list_id":id,"offset":0,"limit":10000}});
    let page = call(rig.runner(), &page_request).await.unwrap();
    assert_eq!(page["list_id"], id);
    assert_eq!(
        STANDARD
            .decode(page["data_base64"].as_str().unwrap())
            .unwrap(),
        bytes
    );

    let output = Path::new(&output);
    fs::create_dir_all(output).unwrap();
    write_json(output, "install.request.json", &install_request);
    write_json(output, "install.reply.json", &json!({"result":installed}));
    fs::write(output.join("list.json"), &bytes).unwrap();
    write_json(output, "list-page.request.json", &page_request);
    write_json(output, "list-page.reply.json", &page);
    let source = fs::read_to_string(journal).unwrap();
    let (_, rows) = source.split_once('\n').unwrap();
    fs::write(output.join("pi-source-lines.jsonl"), rows).unwrap();
}

const CHAT: &str = "b41066f2-a457-4af0-b448-84966ac0baeb";
const UNKNOWN: &str = "049fd751-99bd-4aba-8a6c-193f7b0a7e7d";
const OTHER: &str = "00000000-0000-4000-8000-000000000001";
const FOLDER: &str = "/home/example/work/sample";
const SOURCE: &str = "/home/example/.pi/agent/sessions";
const CREATED: &str = "2026-12-08T09:43:20Z";
const UPDATED: &str = "2026-12-08T10:00:00Z";
const FLOOR: u64 = 4821;

type Reply = Result<Value, Refusal>;

fn request(method: &str, params: Value) -> Value {
    json!({"method":method,"params":params})
}

fn install(key: &str, session: &str) -> Value {
    request(
        app::INSTALL,
        json!({"request_key":key,"import_id":"import-example",
        "source":{"harness":"pi","session":session},"tag_floor":FLOOR}),
    )
}

fn install_view(key: &str, route: &Value, view: Value, checkpoint: u64) -> Value {
    request(
        app::INSTALL_VIEW,
        json!({"request_key":key,"session_id_new":route,
        "view":view,"tag_checkpoint":checkpoint}),
    )
}

fn sealed(edits: Vec<Edit>) -> Value {
    json!(View::seal(1, edits))
}

async fn management(f: &stand_in::Fixture, request: &Value) -> Reply {
    let bytes = serde_json::to_vec(request).unwrap();
    let op = app::operation(&bytes).unwrap();
    let principal = match op {
        app::Op::ListSources | app::Op::ListPage => Principal::Reserved {
            module_id: "magic-context".into(),
        },
        _ => stand_in::owner().principal.unwrap(),
    };
    app::admit(op, Some(&principal), false, false)?;
    app::serve(&f.runner, app::decode(&bytes)?, false).await
}

fn bound(route: &Value) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity.harness = "pi".into();
    binding.identity.session = route.as_str().unwrap().into();
    binding.stamp.as_mut().unwrap().kind = ScopeKind::Head;
    binding.set_folder(FOLDER);
    binding
}

fn refusal(request: &Value, reply: Reply) -> Value {
    json!({"method":request["method"], "reply":reply.unwrap_err()})
}

fn header(session: &str, title: &str, time: &str) -> Value {
    json!({"type":"session","version":3,"id":session,"name":title,"cwd":FOLDER,"timestamp":time})
}

fn user(mid: &str) -> Value {
    json!({"type":"message","id":mid,"parentId":null,"timestamp":CREATED,
        "message":{"role":"user","timestamp":1,"content":[{"type":"text","text":"Example question"}]}})
}

fn write_journal(path: &Path, header: &Value, rows: &[Value]) {
    let bytes: String = std::iter::once(header)
        .chain(rows)
        .map(|row| format!("{row}\n"))
        .collect();
    fs::write(path, bytes).unwrap();
}

fn source_journals(project: &Path) {
    fs::create_dir_all(project).unwrap();
    write_journal(
        &project.join("example.jsonl"),
        &header(CHAT, "Imported example", CREATED),
        &[
            user("u1"),
            json!({"type":"message","id":"cc-d","parentId":"u1","timestamp":UPDATED,
            "message":{"role":"assistant","timestamp":2,"stopReason":"stop","content":[
                {"type":"text","text":"First answer part"},
                {"type":"thinking","thinking":"Example reasoning","thinkingSignature":"example"},
                {"type":"text","text":"Last answer part"}
            ]}}),
        ],
    );
    let mut unknown = header(
        UNKNOWN,
        "Unrecognized journal entry",
        "2026-12-08T09:26:40Z",
    );
    unknown["parentSession"] = json!("parent-example.jsonl");
    write_journal(
        &project.join("unknown.jsonl"),
        &unknown,
        &[
            user("u2"),
            json!({"type":"new_kind","id":"e3a9d8b7","parentId":"u2",
            "timestamp":"2026-12-08T09:59:59.999Z"}),
        ],
    );
    write_journal(
        &project.join("other.jsonl"),
        &header(OTHER, "Another example", CREATED),
        &[user("u1")],
    );
    fs::write(project.join("empty.jsonl"), []).unwrap();
    fs::write(project.join("no-header.jsonl"), format!("{}\n", user("u2"))).unwrap();
}

async fn refused_install(f: &stand_in::Fixture, project: &Path, installed: &Value) -> Vec<Value> {
    let other_path = project.join("other.jsonl");
    let other_header = header(OTHER, "Another example", CREATED);
    let mut old = other_header.clone();
    old["version"] = json!(2);
    write_journal(&other_path, &old, &[]);
    let op = install("old-version", OTHER);
    let mut refusals = vec![refusal(&op, management(f, &op).await)];

    let op = install("unknown-entry", UNKNOWN);
    refusals.push(refusal(&op, management(f, &op).await));

    let mut orphan = user("f57b9e2c");
    orphan["parentId"] = json!("missing-parent");
    write_journal(&other_path, &other_header, &[orphan]);
    let op = install("invalid-journal", OTHER);
    refusals.push(refusal(&op, management(f, &op).await));

    write_journal(&other_path, &other_header, &[user("u1")]);
    let duplicate = project.join("duplicate.jsonl");
    fs::copy(&other_path, &duplicate).unwrap();
    let op = install("duplicate-session", OTHER);
    refusals.push(refusal(&op, management(f, &op).await));
    fs::remove_file(duplicate).unwrap();

    let op = install("unreadable", OTHER);
    let params: app::Install = serde_json::from_value(op["params"].clone()).unwrap();
    let digest = app::request_digest(&params).unwrap();
    // Install classifies the staged copy. Truncate it after the header to fail the
    // rest of that read without racing a writer or changing the source journal. A copy that
    // couldn't be read says nothing about the chat: the same question succeeds later.
    let image = f
        ._dir
        .path()
        .join("imports/staging")
        .join(digest)
        .join("image");
    let _truncate = TruncateAfterHeader::arm(image);
    assert_eq!(
        management(f, &op).await.unwrap_err().code,
        "host_unavailable"
    );
    // Readers still meet this answer, for a chat whose stored messages can't be decoded.
    refusals.push(json!({"method": op["method"], "reply": {
        "code": "unsupported",
        "message": "the source chat cannot be imported",
        "detail": {"code": "unreadable", "entry": null},
    }}));

    let op = install("second-key", CHAT);
    let already = refusal(&op, management(f, &op).await);
    assert_eq!(
        already["reply"]["detail"]["session_ref"],
        installed["session_ref_new"]
    );
    refusals.push(already);

    let route = format!("ses_{}", OTHER.replace('-', ""));
    let reference = bound(&json!(route)).session_ref().unwrap();
    let occupied = f
        .runner
        .move_hosts
        .import_pi_path(f._dir.path(), &reference)
        .unwrap();
    fs::create_dir_all(occupied.parent().unwrap()).unwrap();
    fs::write(&occupied, b"already occupied").unwrap();
    let op = install("occupied", OTHER);
    refusals.push(refusal(&op, management(f, &op).await));
    assert_eq!(fs::read(&occupied).unwrap(), b"already occupied");
    fs::remove_file(occupied).unwrap();

    refusals
}

fn host_start(model: &str) -> Value {
    let mut plan = crate::runner::tests::worker_plan();
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    json!({"send_id":"sample-start","plan":plan,"model":{"provider":"anthropic","model":model}})
}

async fn refused_view_at_start(f: &stand_in::Fixture) -> Value {
    let reply = management(f, &install("install-for-rejected-view", OTHER))
        .await
        .unwrap();
    let installed = &reply["installed"];
    let route = &installed["session_id_new"];
    let drop = Edit::new(
        1,
        EditOp::Drop {
            mid: "u1".into(),
            part: None,
        },
    );
    let op = install_view(
        "rejected-at-start",
        route,
        sealed(vec![drop]),
        installed["tag_highest"].as_u64().unwrap(),
    );
    assert_eq!(management(f, &op).await.unwrap(), json!({"installed":true}));
    let start = host_start("claude-opus-5-5");
    refusal(
        &request("harness.host_start", start.clone()),
        f.call(&bound(route), "harness.host_start", start).await,
    )
}

type Recording = BTreeMap<&'static str, Vec<u8>>;

fn record_json(recording: &mut Recording, name: &'static str, value: &Value) {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    assert!(recording.insert(name, bytes).is_none());
}

async fn capture(f: &stand_in::Fixture, project: &Path) -> Recording {
    let mut recording = Recording::new();
    let op = request(app::LIST_SOURCES, json!({"harness":"pi","limit":2}));
    let mut reply = management(f, &op).await.unwrap();
    let location = reply["source"].get_mut("location").unwrap();
    assert_eq!(
        *location,
        json!(project.parent().unwrap().to_string_lossy())
    );
    *location = json!(SOURCE);
    record_json(&mut recording, "list-sources.request.json", &op);
    record_json(
        &mut recording,
        "list-sources.reply.json",
        &json!({"result":reply}),
    );

    let op = install("install-example", CHAT);
    let reply = management(f, &op).await.unwrap();
    record_json(&mut recording, "install.request.json", &op);
    record_json(
        &mut recording,
        "install.reply.json",
        &json!({"result":reply}),
    );
    let installed = &reply["installed"];
    let route = &installed["session_id_new"];
    let checkpoint = installed["tag_highest"].as_u64().unwrap();

    let page = request(
        LIST_PAGE,
        json!({"list_id":installed["list"]["id"],"offset":0,"limit":1048576}),
    );
    let reply = management(f, &page).await.unwrap();
    assert_eq!(reply["list_id"], installed["list"]["id"]);
    let bytes = STANDARD
        .decode(reply["data_base64"].as_str().unwrap())
        .unwrap();
    assert_eq!(json!(bytes.len()), installed["list"]["bytes"]);
    assert_eq!(json!(v1_sha256(&bytes)), installed["list"]["sha256"]);
    record_json(&mut recording, "list-page.request.json", &page);
    // Magic Context gets the bare page; the import operations use a result envelope.
    record_json(&mut recording, "list-page.reply.json", &reply);
    recording.insert("list.json", bytes);

    let mut refusals = refused_install(f, project, installed).await;
    let view = sealed(vec![]);
    let op = install_view("wrong-checkpoint", route, view.clone(), checkpoint - 1);
    refusals.push(refusal(&op, management(f, &op).await));

    let start = host_start("claude-sonnet-5");
    let start_request = request("harness.host_start", start.clone());
    let binding = bound(route);
    refusals.push(refusal(
        &start_request,
        f.call(&binding, "harness.host_start", start.clone()).await,
    ));

    let other_path = project.join("other.jsonl");
    let bytes = fs::read(&other_path).unwrap();
    // An unterminated last line is treated as an in-progress append.
    fs::write(&other_path, bytes.strip_suffix(b"\n").unwrap()).unwrap();
    let op = install("source-changed", OTHER);
    refusals.push(refusal(&op, management(f, &op).await));
    fs::write(other_path, bytes).unwrap();

    let mut invalid = view.clone();
    invalid["checksum"] = json!("0".repeat(64));
    let op = install_view("invalid-view", route, invalid, checkpoint);
    refusals.push(refusal(&op, management(f, &op).await));

    let op = install_view("install-example-view", route, view.clone(), checkpoint);
    let reply = management(f, &op).await.unwrap();
    record_json(&mut recording, "install-view.request.json", &op);
    record_json(
        &mut recording,
        "install-view.reply.json",
        &json!({"result":reply}),
    );

    let cut = sealed(vec![Edit::new(
        1,
        EditOp::Cut {
            through: "u1".into(),
        },
    )]);
    let op = install_view("different-view", route, cut, checkpoint);
    refusals.push(refusal(&op, management(f, &op).await));
    refusals.push(refused_view_at_start(f).await);

    f.call(&binding, "harness.host_start", start.clone())
        .await
        .unwrap();
    f.call(
        &binding,
        "session.adopt",
        json!({"send_id":"sample-adopt","plan":start["plan"]}),
    )
    .await
    .unwrap();
    let op = install_view("already-adopted", route, view, checkpoint);
    refusals.push(refusal(&op, management(f, &op).await));
    record_json(&mut recording, "refusals.json", &json!(refusals));
    recording
}

fn v1_sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn project_v1_list(mut list: Value) -> Value {
    // V1 predates the parts array, the source-parts map and Pi's row metadata.
    for row in list["messages"].as_array_mut().unwrap() {
        let row = row.as_object_mut().unwrap();
        for added in ["parts", "source_parts", "pi"] {
            row.remove(added);
        }
    }
    list
}

fn check_approved(root: &Path, recording: &Recording) {
    let mut names: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json"))
        .collect();
    names.sort();
    assert_eq!(names, recording.keys().copied().collect::<Vec<_>>());
    for (name, bytes) in recording {
        let mut actual: Value = serde_json::from_slice(bytes).unwrap();
        let mut approved: Value =
            serde_json::from_slice(&fs::read(root.join(name)).unwrap()).unwrap();
        match *name {
            // The list id derives from the request; the hash, length and page data
            // describe the exact serialized bytes, not just their decoded JSON.
            "install.reply.json" => {
                let approved = &mut approved["result"]["installed"]["list"];
                let actual = &actual["result"]["installed"]["list"];
                for key in ["id", "bytes", "sha256"] {
                    *approved.get_mut(key).unwrap() = actual[key].clone();
                }
            }
            "list-page.request.json" => {
                approved["params"]["list_id"] = actual["params"]["list_id"].clone()
            }
            "list.json" => actual = project_v1_list(actual),
            "list-page.reply.json" => {
                approved["list_id"] = actual["list_id"].clone();
                let approved_page = STANDARD
                    .decode(approved["data_base64"].as_str().unwrap())
                    .unwrap();
                let actual_page = STANDARD
                    .decode(actual["data_base64"].as_str().unwrap())
                    .unwrap();
                assert_eq!(approved_page, fs::read(root.join("list.json")).unwrap());
                assert_eq!(
                    project_v1_list(serde_json::from_slice(&actual_page).unwrap()),
                    serde_json::from_slice::<Value>(&approved_page).unwrap(),
                    "approved v1 list in the page"
                );
                approved["data_base64"] = actual["data_base64"].clone();
            }
            "refusals.json" => {
                let expected = approved.as_array_mut().unwrap();
                let received = actual.as_array().unwrap();
                assert_eq!(received.len(), expected.len());
                for (expected, received) in expected.iter_mut().zip(received) {
                    // Readers use codes and structured details, not the human message.
                    assert!(!received["reply"]["message"].as_str().unwrap().is_empty());
                    expected["reply"]["message"] = received["reply"]["message"].clone();
                }
            }
            _ => {}
        }
        assert_eq!(actual, approved, "approved sample: {name}");
    }
}

fn publish_or_check(root: &Path, mut recording: Recording, output_var: &str) {
    let sums: String = recording
        .iter()
        .map(|(name, bytes)| format!("{}  {name}\n", v1_sha256(bytes)))
        .collect();
    recording.insert("SHA256SUMS", sums.into_bytes());
    if let Some(dir) = std::env::var_os(output_var) {
        let dir = Path::new(&dir);
        fs::create_dir_all(dir).unwrap();
        for (name, bytes) in recording {
            fs::write(dir.join(name), bytes).unwrap();
        }
    } else {
        for (name, bytes) in recording {
            let path = root.join(name);
            assert_eq!(
                bytes,
                fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display())),
                "recorded sample: {name}"
            );
        }
    }
}

#[tokio::test]
async fn import_samples_match_approved_wire_examples() {
    // Re-exec just this test with a private Pi source. No process-wide environment
    // mutation in the test runner, and no lookup of a person's actual journals.
    const CHILD: &str = "THALAMUS_IMPORT_SAMPLES_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let isolated = tempfile::tempdir().unwrap();
        let agent = isolated.path().join("agent");
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::import_samples_match_approved_wire_examples");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, &agent)
            .env("PI_CODING_AGENT_DIR", &agent)
            .env("HOME", isolated.path())
            .status()
            .unwrap();
        assert!(status.success(), "isolated sample recorder: {status}");
        assert!(agent.join("checked").is_file(), "isolated test did not run");
        return;
    }
    let agent = std::env::var_os(CHILD).unwrap();
    assert_eq!(std::env::var_os("PI_CODING_AGENT_DIR").unwrap(), agent);
    fs::create_dir(&agent).unwrap();
    let project = Path::new(&agent).join("sessions/project");
    source_journals(&project);

    let f = stand_in::fixture_for("pi");
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    f.host.compaction.store(true, Ordering::SeqCst);
    *f.host.limits.lock().unwrap() = Some((100_000, Some(10_000)));
    let recording = capture(&f, &project).await;
    for (name, bytes) in &recording {
        let text = std::str::from_utf8(bytes).unwrap();
        assert!(
            !text.contains(agent.to_str().unwrap()),
            "unscrubbed path in {name}"
        );
        assert!(
            !text.contains(f._dir.path().to_str().unwrap()),
            "unscrubbed path in {name}"
        );
    }
    let root = Path::new(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/thalamus-import-samples-v1"
    ));
    check_approved(root, &recording);
    let recorded = Path::new(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/thalamus-import-samples-v2.2/recorded"
    ));
    publish_or_check(recorded, recording, "THALAMUS_IMPORT_OPS_SAMPLES");
    fs::write(Path::new(&agent).join("checked"), []).unwrap();
}

fn listing_sources(root: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let pi = root.join("agent").join("sessions");
    let project = pi.join("project");
    fs::create_dir_all(&project).unwrap();
    write_journal(
        &project.join("named.jsonl"),
        &header(CHAT, "Old name", UPDATED),
        &[
            user("u1"),
            json!({"type":"session_info", "id":"named", "parentId":"u1", "timestamp":UPDATED,
                "name":format!("# Notes: {}\nMore details", "界".repeat(80))}),
        ],
    );
    write_journal(
        &project.join("unnamed.jsonl"),
        &header(OTHER, " <!-- cleared name --> ", CREATED),
        &[user("u2")],
    );

    let opencode = root.join("data").join("opencode").join("opencode.db");
    fs::create_dir_all(opencode.parent().unwrap()).unwrap();
    let conn = rusqlite::Connection::open(&opencode).unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute_batch(r#"
        CREATE TABLE session_v2 (
            id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
            time_created INTEGER, time_updated INTEGER, version TEXT
        );
        INSERT INTO session_v2 VALUES
            ('ses_00000000000000000000000000000001', NULL,
             ' <!-- migrated from OpenCode session ses_old at 2026-12-08 -->
               # Review the example
               More details', '/home/example/work/sample', 1796723000000, 1796724000000, '2.4.6'),
            ('ses_00000000000000000000000000000002', NULL, NULL,
             '/home/example/work/sample', 1796723000000, 1796723000000, '2.4.6');
        INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data) VALUES
            ('msg_demo','ses_00000000000000000000000000000002','user',1,1796723000000,1796723000000,'{"content":[]}');
        INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data) VALUES
            ('msg_demo','ses_00000000000000000000000000000002',0,'text',1796723000000,1796723000000,
             '{"type":"text","text":" **Read the example**\nMore details"}');
    "#).unwrap();
    (pi, opencode)
}

#[tokio::test]
async fn import_record_listing_samples_v2_3() {
    const CHILD: &str = "THALAMUS_IMPORT_LISTING_SAMPLES_TEST_CHILD";
    let Some(root) = std::env::var_os(CHILD) else {
        // Set source discovery paths in a child so other tests cannot see them.
        let isolated = tempfile::tempdir().unwrap();
        let root = isolated.path();
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::import_record_listing_samples_v2_3");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, root)
            .env("HOME", root)
            .env("PI_CODING_AGENT_DIR", root.join("agent"))
            .env("XDG_DATA_HOME", root.join("data"))
            .status()
            .unwrap();
        assert!(
            status.success(),
            "isolated listing sample recorder: {status}"
        );
        assert!(root.join("checked").is_file(), "isolated test did not run");
        return;
    };

    let root = Path::new(&root);
    let (pi, opencode) = listing_sources(root);
    let f = fixture_for("pi");
    let mut recording = Recording::new();
    for (harness, path, location, request_file, reply_file) in [
        (
            "opencode2",
            opencode,
            "/home/example/.local/share/opencode/opencode.db",
            "opencode2-list-sources.request.json",
            "opencode2-list-sources.reply.json",
        ),
        (
            "pi",
            pi,
            SOURCE,
            "pi-list-sources.request.json",
            "pi-list-sources.reply.json",
        ),
    ] {
        let op = request(app::LIST_SOURCES, json!({"harness":harness,"limit":2}));
        let mut reply = management(&f, &op).await.unwrap();
        assert_eq!(reply["source"]["location"], json!(path));
        assert_eq!(reply["sessions"].as_array().unwrap().len(), 2);
        reply["source"]["location"] = json!(location);
        record_json(&mut recording, request_file, &op);
        record_json(&mut recording, reply_file, &json!({"result":reply}));
    }
    let recorded = Path::new(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/thalamus-import-samples-v2.3/recorded"
    ));
    publish_or_check(recorded, recording, "THALAMUS_TEST_IMPORT_SAMPLES_V2_3_DIR");
    fs::write(root.join("checked"), []).unwrap();
}

#[tokio::test]
async fn import_record_converted_samples_v4() {
    use crate::runner_tests::runner_import_install_tests::Hosts;
    use thalamus_harness_runner::test_assembly::{use_module_assembly, ModuleAssembly};

    const CHILD: &str = "THALAMUS_TEST_IMPORT_CONVERTED_V3_CHILD";
    let Some(root) = std::env::var_os(CHILD) else {
        let isolated = tempfile::tempdir().unwrap();
        let root = isolated.path();
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::import_record_converted_samples_v4");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, root)
            .env("HOME", root)
            .env("XDG_DATA_HOME", root)
            .status()
            .unwrap();
        assert!(status.success() && root.join("checked").is_file());
        return;
    };
    let root = Path::new(&root);
    let path = root.join("opencode").join("opencode.db");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute_batch(r#"
        CREATE TABLE session_v2 (
            id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
            time_created INTEGER, time_updated INTEGER, version TEXT
        );
        INSERT INTO session_v2 VALUES
            ('ses_00000000000000000000000000000001', NULL, 'Review the example',
            '/home/example/work/sample', 1796723000000, 1796724000000, '1.19.6'),
            ('ses_00000000000000000000000000000002', NULL, 'Read the example',
            '/home/example/work/sample', 1796723000000, 1796723000000, '1.19.6-beta');
        INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data) VALUES
            ('msg_demo_new','ses_00000000000000000000000000000001','assistant',0,
            1796723000000,1796724000000,'{"content":[{"type":"text","text":"Example","native":{}}]}'),
            ('msg_demo_old','ses_00000000000000000000000000000002','assistant',0,
            1796723000000,1796723000000,'{"content":[{"type":"text","text":"Example","state":{}}]}');
    "#).unwrap();
    // Install checks for a destination collision before it reads the source.
    // Give the isolated child an empty stand-in destination without starting a host.
    use_module_assembly(ModuleAssembly {
        adapters: crate::runner_assembly::adapters(),
        move_hosts: |_| Box::new(Hosts::default()),
    });
    let f = fixture_for("opencode2");
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    let list_request = request(app::LIST_SOURCES, json!({"harness":"opencode2","limit":2}));
    let mut reply = management(&f, &list_request).await.unwrap();
    assert_eq!(reply["source"]["location"], json!(path));
    assert_eq!(reply["sessions"][0]["supported"], true);
    assert_eq!(reply["sessions"][1]["supported"], false);

    let source = json!({"harness":"opencode2","session":reply["sessions"][1]["session"]});
    let prepare_request = request(
        app::PREPARE,
        json!({"request_key":"sample-unproven-prepare", "import_id":"sample-unproven",
               "tag_floor":100, "source":source}),
    );
    let refused = management(&f, &prepare_request).await.unwrap_err();
    assert_eq!(refused.code, "unsupported");
    assert_eq!(
        refused.detail,
        Some(json!({"code":"unproven_version","entry":null}))
    );
    // An OpenCode 2 install must name a preparation, so this
    // request is refused before the chat is read.
    let install_request = request(
        app::INSTALL,
        json!({"request_key":"sample-unproven", "import_id":"sample-unproven",
               "tag_floor":100, "source":source}),
    );
    let direct = management(&f, &install_request).await.unwrap_err();
    assert_eq!(direct, Refusal::invalid("prepare_id"));
    reply["source"]["location"] = json!("/home/example/.local/share/opencode/opencode.db");
    let mut recording = Recording::new();
    record_json(
        &mut recording,
        "opencode2-list-sources.request.json",
        &list_request,
    );
    record_json(
        &mut recording,
        "opencode2-list-sources.reply.json",
        &json!({"result":reply}),
    );
    record_json(
        &mut recording,
        "opencode2-prepare.request.json",
        &prepare_request,
    );
    record_json(
        &mut recording,
        "opencode2-prepare.reply.json",
        &json!({"error":refused}),
    );
    record_json(
        &mut recording,
        "opencode2-install.request.json",
        &install_request,
    );
    record_json(
        &mut recording,
        "opencode2-install.reply.json",
        &json!({"error":direct}),
    );
    let vectors =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-import-converted-v4");
    publish_or_check(&vectors, recording, "THALAMUS_TEST_IMPORT_CONVERTED_V4_DIR");
    fs::write(root.join("checked"), []).unwrap();
}

/// The converter that the stand-in hosts of the recording child share with the test.
fn shared_converter() -> std::sync::Arc<Converter> {
    static CONVERTER: std::sync::OnceLock<std::sync::Arc<Converter>> = std::sync::OnceLock::new();
    CONVERTER.get_or_init(Default::default).clone()
}

#[tokio::test(start_paused = true)]
async fn import_record_opencode1_samples_v1() {
    record_opencode1_samples(1).await;
}

/// The first chat's second prompt has the marker of the Magic Context plugin.
#[tokio::test(start_paused = true)]
async fn import_record_opencode1_samples_v2() {
    record_opencode1_samples(2).await;
}

/// Its first prompt has one, too, from a release of the plugin whose summary OpenCode 2 takes
/// for unfinished.
#[tokio::test(start_paused = true)]
async fn import_record_opencode1_samples_v3() {
    record_opencode1_samples(3).await;
}

/// The folder of the process that records the set, with an empty store of OpenCode 1. `None`
/// in the test's own process, after the other one has ended.
fn opencode1_recorder(set: u8) -> Option<(std::path::PathBuf, rusqlite::Connection)> {
    const CHILD: &str = "THALAMUS_TEST_IMPORT_OPENCODE1_CHILD";
    let Some(root) = std::env::var_os(CHILD) else {
        let isolated = tempfile::tempdir().unwrap();
        let root = isolated.path();
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::import_record_opencode1_samples_v{set}");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, root)
            .env("HOME", root)
            .env("XDG_DATA_HOME", root)
            .status()
            .unwrap();
        assert!(status.success() && root.join("checked").is_file());
        return None;
    };
    let root = std::path::PathBuf::from(root);
    let folder = root.join("opencode");
    fs::create_dir_all(&folder).unwrap();
    let conn = store::create(&folder.join("opencode.db"), store::SCHEMA_1_19);
    Some((root, conn))
}

/// Hosts whose converter is [`shared_converter`].
fn use_converting_hosts() {
    use crate::runner_tests::runner_import_install_tests::Hosts;
    use thalamus_harness_runner::test_assembly::{use_module_assembly, ModuleAssembly};
    use_module_assembly(ModuleAssembly {
        adapters: crate::runner_assembly::adapters(),
        move_hosts: |_| Box::new(Hosts::converting(shared_converter())),
    });
}

fn check_opencode1_samples(set: u8, root: &Path, recording: Recording) {
    let vectors = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("test-vectors/thalamus-import-opencode1-v{set}"));
    let output = format!("THALAMUS_TEST_IMPORT_OPENCODE1_V{set}_DIR");
    publish_or_check(&vectors, recording, &output);
    fs::write(root.join("checked"), []).unwrap();
}

/// OpenCode 2 has converted the store, and the person went on in OpenCode 1: with a chat that
/// OpenCode 2 has as it was then, and with one that it doesn't know.
#[tokio::test(start_paused = true)]
async fn import_record_opencode1_samples_v4() {
    let Some((root, conn)) = opencode1_recorder(4) else {
        return;
    };
    const NOT_CONVERTED: &str = "ses_0a11b22c3ffeExample000001";
    const WENT_ON: &str = "ses_0a11b22c3ffeExample000002";
    const AS_CONVERTED: &str = "ses_0a11b22c3ffeExample000003";
    const CONVERTED: i64 = 1_796_720_000_000;
    let add = |id: &str, title: &str, updated: i64| {
        store::chat(&conn, id, title, "1.19.6", updated);
        store::turns(&conn, id, 2);
        conn.execute(
            "UPDATE message SET time_created=time_created+?2, time_updated=time_updated+?2
             WHERE session_id=?1",
            rusqlite::params![id, updated - 60_000],
        )
        .unwrap();
        conn.execute(
            "UPDATE session SET directory='/home/example/work/sample', time_created=?2 WHERE id=?1",
            rusqlite::params![id, updated - 60_000],
        )
        .unwrap();
    };
    add(WENT_ON, "Review the example", CONVERTED - 2_000_000);
    add(AS_CONVERTED, "Name the example", CONVERTED - 1_000_000);
    store::open_opencode_2(&conn);
    conn.execute(
        "UPDATE kv SET time_created=?1, time_updated=?1",
        [CONVERTED],
    )
    .unwrap();
    store::go_on(&conn, WENT_ON, CONVERTED + 1_000_000);
    add(
        NOT_CONVERTED,
        "Write another example",
        CONVERTED + 4_000_000,
    );
    drop(conn);
    use_converting_hosts();
    let fixture = || {
        let f = fixture_for("opencode2");
        f.runner.set_harness_move_root(f._dir.path().to_owned());
        f.clock.store(1_797_523_200_000, Ordering::SeqCst);
        f
    };
    let mut recording = Recording::new();
    let list = request(app::LIST_SOURCES, json!({"harness":"opencode2"}));
    let mut listed = management(&fixture(), &list).await.unwrap();
    listed["source"]["location"] = json!("/home/example/.local/share/opencode/opencode.db");
    let rows: Vec<_> = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["session"].as_str().unwrap(), row.get("read_from")))
        .collect();
    let from_1 = json!("opencode1");
    assert_eq!(
        rows,
        [
            (NOT_CONVERTED, None),
            (WENT_ON, Some(&from_1)),
            (AS_CONVERTED, None)
        ]
    );
    record_json(&mut recording, "list-sources.request.json", &list);
    record_json(
        &mut recording,
        "list-sources.reply.json",
        &json!({"result":listed}),
    );
    for (chat, messages, names) in [
        (
            NOT_CONVERTED,
            4,
            [
                "not-converted-install.request.json",
                "not-converted-install.reply.json",
                "not-converted-list-page.request.json",
                "not-converted-list-page.reply.json",
            ],
        ),
        (
            WENT_ON,
            6,
            [
                "went-on-install.request.json",
                "went-on-install.reply.json",
                "went-on-list-page.request.json",
                "went-on-list-page.reply.json",
            ],
        ),
    ] {
        // The stand-in host has room for one chat.
        let f = fixture();
        let mut install = request(
            app::PREPARE,
            json!({"request_key":format!("prepare-{chat}"),"import_id":"import-example",
                   "tag_floor":FLOOR,"source":{"harness":"opencode2","session":chat}}),
        );
        let ready = management(&f, &install).await.unwrap();
        install["method"] = json!(app::INSTALL);
        install["params"]["request_key"] = json!(format!("install-{chat}"));
        install["params"]["prepare_id"] = ready["prepared"]["prepare_id"].clone();
        let installed = management(&f, &install).await.unwrap();
        assert_eq!(installed["installed"]["list"]["messages"], messages);
        let page = request(
            LIST_PAGE,
            json!({"list_id":installed["installed"]["list"]["id"],"offset":0,"limit":65536}),
        );
        let answer = call(&f.runner, &page).await.unwrap();
        let bodies = [install, json!({"result":installed}), page, answer];
        for (name, body) in names.into_iter().zip(&bodies) {
            record_json(&mut recording, name, body);
        }
    }
    check_opencode1_samples(4, &root, recording);
}

async fn record_opencode1_samples(set: u8) {
    use crate::runner::{import::install::free_bytes_for_test, move_hosts::NotConverted};

    let Some((root, conn)) = opencode1_recorder(set) else {
        return;
    };
    let path = root.join("opencode").join("opencode.db");
    const NEWEST: &str = "ses_0a11b22c3ffeExample000001";
    const SECOND: &str = "ses_0a11b22c3ffeExample000002";
    const OLD: &str = "ses_0a11b22c3ffeExample000003";
    for (id, title, version, updated) in [
        (NEWEST, "Review the example", "1.19.6", 1_796_724_000_000),
        (SECOND, "", "1.2.21", 1_796_723_000_000),
        (
            OLD,
            "Before the first release",
            "0.15.31",
            1_760_000_000_000,
        ),
    ] {
        store::chat(&conn, id, title, version, updated);
        store::turns(&conn, id, 2);
    }
    let messages = 3 + usize::from(set);
    if set > 1 {
        let marked = format!("msg_{NEWEST}_000001_a");
        store::compact(&conn, NEWEST, &marked, 112, store::PLUGIN_SUMMARY);
    }
    if set > 2 {
        let lost = format!("msg_{NEWEST}_000000_a");
        store::compact(&conn, NEWEST, &lost, 102, store::PLUGIN_SUMMARY);
        store::uncompleted(&conn, &lost);
    }
    conn.execute_batch(
        "UPDATE session SET directory='/home/example/work/sample', time_created=time_updated-60000;
         UPDATE message SET time_created=1796723000000+time_created,
             time_updated=1796723000000+time_updated;",
    )
    .unwrap();
    drop(conn);
    use_converting_hosts();
    let converter = shared_converter();
    let f = fixture_for("opencode2");
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    f.clock.store(1_797_523_200_000, Ordering::SeqCst);
    let mut recording = Recording::new();

    let list = request(app::LIST_SOURCES, json!({"harness":"opencode2","limit":3}));
    let mut listed = management(&f, &list).await.unwrap();
    assert_eq!(listed["source"]["location"], json!(path));
    listed["source"]["location"] = json!("/home/example/.local/share/opencode/opencode.db");
    let titles: Vec<_> = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| &row["title"])
        .collect();
    assert_eq!(titles[1], &json!(format!("user 0 of {SECOND}")));
    record_json(&mut recording, "list-sources.request.json", &list);
    record_json(
        &mut recording,
        "list-sources.reply.json",
        &json!({"result":listed}),
    );

    let prepare = |key: &str, session: &str| {
        request(
            app::PREPARE,
            json!({"request_key":key,"import_id":"import-example","tag_floor":FLOOR,
                   "source":{"harness":"opencode2","session":session}}),
        )
    };
    converter.hold.send_replace(true);
    let first = prepare("prepare-example", NEWEST);
    let running = management(&f, &first).await.unwrap();
    assert_eq!(
        running["progress"],
        json!({"done":messages,"total":messages})
    );
    record_json(&mut recording, "prepare.request.json", &first);
    record_json(
        &mut recording,
        "prepare-running.reply.json",
        &json!({"result":running}),
    );

    // Another chat waits in line, so nothing of it has been counted.
    let second = prepare("prepare-second", SECOND);
    let waiting = management(&f, &second).await.unwrap();
    assert_eq!(waiting["state"], "running");
    assert!(waiting.get("progress").is_none());
    record_json(&mut recording, "prepare-second.request.json", &second);
    record_json(
        &mut recording,
        "prepare-second-waiting.reply.json",
        &json!({"result":waiting}),
    );
    let discard = request(app::DISCARD, json!({"request_key":"prepare-second"}));
    let discarded = management(&f, &discard).await.unwrap();
    assert_eq!(discarded, json!({"discarded":true}));
    record_json(&mut recording, "discard-running.request.json", &discard);
    record_json(
        &mut recording,
        "discard-running.reply.json",
        &json!({"result":discarded}),
    );

    converter.hold.send_replace(false);
    let ready = management(&f, &first).await.unwrap();
    record_json(
        &mut recording,
        "prepare-ready.reply.json",
        &json!({"result":ready}),
    );

    for (name, why) in [
        (
            "prepare-conversion-failed.reply.json",
            NotConverted::Failed("sample".into()),
        ),
        (
            "prepare-conversion-timed-out.reply.json",
            NotConverted::TimedOut,
        ),
    ] {
        *converter.fails.lock().unwrap() = Some(why);
        let refused = management(&f, &second).await.unwrap_err();
        record_json(&mut recording, name, &json!({"error":refused}));
    }
    free_bytes_for_test(Some(150_000_000));
    let refused = management(&f, &second).await.unwrap_err();
    assert_eq!(refused.code, "not_enough_space");
    free_bytes_for_test(None);
    record_json(
        &mut recording,
        "prepare-not-enough-space.reply.json",
        &json!({"error":refused}),
    );
    let old = prepare("prepare-old", OLD);
    let refused = management(&f, &old).await.unwrap_err();
    assert_eq!(refused.code, "unsupported");
    record_json(&mut recording, "prepare-unsupported.request.json", &old);
    record_json(
        &mut recording,
        "prepare-unsupported.reply.json",
        &json!({"error":refused}),
    );

    let mut install = first.clone();
    install["method"] = json!(app::INSTALL);
    install["params"]["request_key"] = json!("install-example");
    install["params"]["prepare_id"] = ready["prepared"]["prepare_id"].clone();
    let installed = management(&f, &install).await.unwrap();
    record_json(&mut recording, "install.request.json", &install);
    record_json(
        &mut recording,
        "install.reply.json",
        &json!({"result":installed}),
    );
    let page = request(
        LIST_PAGE,
        json!({"list_id":installed["installed"]["list"]["id"],"offset":0,"limit":65536}),
    );
    let answer = call(&f.runner, &page).await.unwrap();
    record_json(&mut recording, "list-page.request.json", &page);
    record_json(&mut recording, "list-page.reply.json", &answer);

    check_opencode1_samples(set, &root, recording);
}
