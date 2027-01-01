use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

type Files = BTreeMap<String, Vec<u8>>;

fn json_file(files: &mut Files, name: &str, value: &Value) {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    files.insert(name.into(), bytes);
}

fn record_request(files: &mut Files, name: &str, input: &Value, path: &str) {
    let mut params = input.clone();
    params["source"]["location"] = json!(path);
    json_file(
        files,
        name,
        &json!({"method":"personal.chat_list","params":params}),
    );
}

fn sample_reply(reply: &Value, app: &str, generation: u64) -> Value {
    let mut reply = reply.clone();
    let (store, native) = if app == "pi" { ("2", PI) } else { ("1", OC) };
    let reference = store.repeat(32);
    reply["session"] = json!(format!("own-{reference}-{native}"));
    reply["session_ref"] = json!(reference);
    reply["source_version"] = json!(format!("{generation:032x}"));
    reply["list"]["id"] = json!(format!("own_{reference}{generation:032x}"));
    reply
}

fn list_file(f: &Fixture, reply: &Value) -> Vec<u8> {
    let list = &reply["list"];
    let bytes = fs::read(f.apps().list_path(list["id"].as_str().unwrap())).unwrap();
    assert_eq!(list["bytes"], bytes.len());
    assert_eq!(list["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    bytes
}

#[tokio::test]
async fn own_chat_list_records_its_wire_examples() {
    let f = Fixture::new();
    let (db, app) = f.oc();
    let (pi, journal) = f.pi();
    let mut files = Files::new();
    for (n, text) in ["Red.", "Blue.", "Green.", "Yellow.", "Purple."]
        .iter()
        .enumerate()
    {
        oc_user(&app, n as i64 + 1, &format!("msg_{:026}", n + 1), text);
        pi_user(
            &journal,
            &format!("{:08}", n + 1),
            (n != 0).then(|| format!("{n:08}")).as_deref(),
            text,
        );
    }
    app.execute("INSERT INTO session_message VALUES(?1,?2,'assistant',6,?3)", params![
        "msg_00000000000000000000000006", OC, json!({"time":{"created":6,"completed":7},"finish":"stop","agent":"build",
            "model":{"providerID":"sample","id":"small"},"content":[
                {"type":"reasoning","text":"Consider the colours.","native":{"signature":"example signature"}},
                {"type":"text","text":"Purple it is."}]}).to_string()
    ]).unwrap();
    oc_user(
        &app,
        7,
        "msg_00000000000000000000000007",
        "A next question.",
    );
    let mut pi_journal = fs::OpenOptions::new().append(true).open(&journal).unwrap();
    writeln!(pi_journal, "{}", json!({"type":"message","id":"00000006","parentId":"00000005","timestamp":WHEN,
        "message":{"role":"assistant","content":[{"type":"thinking","thinking":"Consider the colours.","thinkingSignature":"example signature"},
            {"type":"text","text":"Purple it is."},{"type":"toolCall","id":"example-call","name":"sample","arguments":{}}]}})).unwrap();
    writeln!(pi_journal, "{}", json!({"type":"message","id":"00000007","parentId":"00000006","timestamp":WHEN,
        "message":{"role":"toolResult","toolCallId":"example-call","content":[{"type":"text","text":"Example output."}]}})).unwrap();
    drop(pi_journal);

    let cut = "msg_00000000000000000000000005";
    let oc = request("opencode2", &db, OC, Some(cut));
    let display_db = "/home/example/.local/share/opencode/opencode.db";
    record_request(&mut files, "opencode2.first.request.json", &oc, display_db);
    let reply = f.apps().chat_list(oc.clone()).await.unwrap();
    let sample = sample_reply(&reply, "opencode2", 1);
    json_file(
        &mut files,
        "opencode2.first.reply.json",
        &json!({"result":sample}),
    );
    let list = list_file(&f, &reply);
    assert_eq!(
        serde_json::from_slice::<Value>(&list).unwrap()["messages"][0],
        json!({"entry":1,"mid":"msg_00000000000000000000000001"})
    );
    files.insert("opencode2.first.list.json".into(), list.clone());

    let mut offset = 0;
    let mut fetched = Vec::new();
    for (number, limit) in [(1, 600), (2, 1_048_576)] {
        let mut params = json!({"list_id":reply["list"]["id"],"offset":offset,"limit":limit});
        let mut page = f.apps().chat_list_page(params.clone()).await.unwrap();
        fetched.extend(
            STANDARD
                .decode(page["data_base64"].as_str().unwrap())
                .unwrap(),
        );
        offset = page["next_offset"].as_u64().unwrap_or_default();
        params["list_id"] = sample["list"]["id"].clone();
        page["list_id"] = sample["list"]["id"].clone();
        json_file(
            &mut files,
            &format!("opencode2.page-{number}.request.json"),
            &json!({"method":"harness_move.list_page","params":params}),
        );
        json_file(
            &mut files,
            &format!("opencode2.page-{number}.reply.json"),
            &page,
        );
    }
    assert_eq!(fetched, list);

    let mut again = oc.clone();
    again["known_version"] = reply["source_version"].clone();
    let mut unchanged = f.apps().chat_list(again.clone()).await.unwrap();
    assert_eq!(unchanged["source_version"], reply["source_version"]);
    unchanged["source_version"] = sample["source_version"].clone();
    let mut display_again = again.clone();
    display_again["known_version"] = sample["source_version"].clone();
    record_request(
        &mut files,
        "opencode2.again-unchanged.request.json",
        &display_again,
        display_db,
    );
    json_file(
        &mut files,
        "opencode2.again-unchanged.reply.json",
        &json!({"result":unchanged}),
    );
    oc_user(
        &app,
        8,
        "msg_00000000000000000000000008",
        "And another question.",
    );
    let changed = f.apps().chat_list(again).await.unwrap();
    assert_ne!(changed["source_version"], reply["source_version"]);
    record_request(
        &mut files,
        "opencode2.again-changed.request.json",
        &display_again,
        display_db,
    );
    json_file(
        &mut files,
        "opencode2.again-changed.reply.json",
        &json!({"result":sample_reply(&changed,"opencode2",2)}),
    );
    files.insert(
        "opencode2.again-changed.list.json".into(),
        list_file(&f, &changed),
    );

    let pi_request = request("pi", &pi, PI, Some("00000005"));
    let pi_reply = f.apps().chat_list(pi_request.clone()).await.unwrap();
    record_request(
        &mut files,
        "pi.first.request.json",
        &pi_request,
        "/home/example/.pi/agent/sessions",
    );
    json_file(
        &mut files,
        "pi.first.reply.json",
        &json!({"result":sample_reply(&pi_reply,"pi",3)}),
    );
    let pi_list = list_file(&f, &pi_reply);
    let pi_rows: Value = serde_json::from_slice(&pi_list).unwrap();
    assert_eq!(pi_rows["messages"][6]["numbers"], json!([]));
    assert_eq!(pi_rows["messages"][6]["parts"], json!([]));
    assert_eq!(pi_rows["messages"][6]["pi"]["has_tool_call_id"], true);
    files.insert("pi.first.list.json".into(), pi_list);

    let mut off_path = oc.clone();
    off_path["parts_from"] = json!("msg_outside_path");
    let off_path = f.apps().chat_list(off_path).await.unwrap_err();
    let mut missing = oc.clone();
    missing["source"]["session"] = json!("ses_missing");
    let missing = f.apps().chat_list(missing).await.unwrap_err();
    let mut attempts = 0;
    let unstable = f
        .apps()
        .chat_list_checked(oc.clone(), || {
            attempts += 1;
            oc_user(
                &app,
                8 + attempts,
                &format!("msg_change_{attempts}"),
                "A concurrent edit.",
            );
        })
        .await
        .unwrap_err();
    assert_eq!(attempts, 3);
    assert_eq!(unstable.code, "source_changed");
    let gone = f
        .apps()
        .chat_list_page(json!({"list_id":reply["list"]["id"],"offset":0,"limit":600}))
        .await
        .unwrap_err();
    app.execute("UPDATE session_v2 SET version='2.99.0'", [])
        .unwrap();
    let unsupported = f.apps().chat_list(oc).await.unwrap_err();
    let reference = changed["session_ref"].as_str().unwrap();
    let session = changed["session"].as_str().unwrap();
    let runner = &f.opened.runner;
    runner
        .admit_personal_chat(PersonalChat {
            harness: "opencode2",
            id: OC,
            session,
            folder: "/home/example/colours",
            content: runner.session(reference).unwrap().unwrap().content,
            head: true,
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: crate::MODULE_ID.into(),
                },
                scope_ref: session.into(),
                epoch: 1,
                project_id: None,
            },
            plan: json!({"tool_items":[],"system_text_items":[]}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
    let mut opened = f
        .apps()
        .chat_list(request("opencode2", &db, OC, None))
        .await
        .unwrap_err();
    assert_eq!(opened.detail, Some(json!({"session_ref":reference})));
    opened.detail = Some(json!({"session_ref":sample["session_ref"]}));
    json_file(
        &mut files,
        "refusals.json",
        &json!([
            {"when":"The requested message is not on the active path.","method":"personal.chat_list","reply":off_path},
            {"when":"The chat has already been opened in its app.","method":"personal.chat_list","reply":opened},
            {"when":"The app no longer has the chat.","method":"personal.chat_list","reply":missing},
            {"when":"The app wrote during each read attempt.","method":"personal.chat_list","reply":unstable},
            {"when":"The app version is not supported.","method":"personal.chat_list","reply":unsupported},
            {"when":"A new list replaced the old one.","method":"harness_move.list_page","reply":gone},
        ]),
    );

    let pinned = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/own-chat-list-v1");
    files.insert(
        "README.md".into(),
        fs::read(pinned.join("README.md")).unwrap(),
    );
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>();
    files.insert("SHA256SUMS".into(), sums.into_bytes());
    if let Some(output) = std::env::var_os("THALAMUS_TEST_OWN_CHAT_LIST_V1_DIR") {
        let output = Path::new(&output);
        fs::create_dir_all(output).unwrap();
        for (name, bytes) in files {
            fs::write(output.join(name), bytes).unwrap();
        }
    } else {
        for (name, bytes) in files {
            assert_eq!(
                fs::read(pinned.join(&name)).unwrap_or_else(|error| panic!("{name}: {error}")),
                bytes,
                "{name}"
            );
        }
    }
}
