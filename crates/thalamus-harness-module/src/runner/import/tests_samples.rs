//! Record the import wire examples from the handlers using a disposable Pi journal.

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
