//! Record the import wire examples from the handlers using disposable source stores.

use super::app;
use crate::runner::{stand_in::fixture_for, Refusal, Runner};
use cortexkit_role_compaction::view::View;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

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
    use super::install::tests::{add_oc_row, Rig, OC_ID};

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

    let install_request = json!({"method":"import.install","params":{
        "request_key":"sample-opencode-install", "import_id":"sample-opencode", "tag_floor":100,
        "source":{"harness":"opencode2","session":OC_ID},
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
        write_json(output, "install.request.json", &install_request);
        write_json(output, "install.reply.json", &json!({"result":installed}));
        fs::write(output.join("list.json"), &bytes).unwrap();
        write_json(output, "list-page.request.json", &page_request);
        write_json(output, "list-page.reply.json", &page);
    }
}
