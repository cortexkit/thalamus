use super::*;
use crate::runner::{
    self,
    store::{
        entries::{EntryInput, SourceCheckpoint},
        harness_content::ContentLocator,
    },
};
use rusqlite::OptionalExtension as _;
use serde::Deserialize;

async fn parked_reply_method_source(
    capture_runner: Option<&runner::Runner>,
) -> (Fixture, Binding, Translate, [String; 4]) {
    let direction = Direction::ToOpenCode;
    let f =
        runner::stand_in::fixture_for_harness_move(direction.source().unwrap(), direction.target());
    let (f, mut owner, mut request) = source_with_fixture(direction, false, f, true).await;
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let reader = capture_runner.unwrap_or(&f.runner);
    reader.set_harness_move_root(f._dir.path().to_path_buf());
    let name = Uuid::nil().to_string();
    owner.identity = subc_protocol::BindIdentity::new(CLAUDE_CODE, &name);
    request.session_ref = owner.session_ref().unwrap();
    let reference = &request.session_ref;
    let file = f._dir.path().join("source-reply-method.jsonl");
    let (_, journal) = map(&[
        user("Please check."),
        assistant(
            "anthropic",
            json!([{"type":"text","text":"Checking."}, tool()]),
        ),
        assistant("anthropic", json!([{"type":"text","text":"Done."}])),
    ]);
    std::fs::write(&file, journal).unwrap();
    let mut journal = Journal::new(&file);
    journal.refresh().unwrap();
    let mids: Vec<_> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|row| row.mid)
        .collect();
    let [user, stamped, result, unstamped] = mids.as_slice() else {
        panic!("expected a user, an assistant, its result and a final assistant: {mids:?}");
    };
    let rows = journal
        .transcript_rows(true, &[user, stamped, result, unstamped])
        .unwrap();
    session.session.clone_from(&name);
    session.key.clone_from(reference);
    session.host = None;
    session.parked = true;
    session.content = Some(ContentLocator::ClaudeCode {
        file,
        session: name,
    });
    reader
        .store
        .write(reference, |tx| {
            tx.put_session(&session, reader.now())?;
            let run = "historical-run";
            tx.put_run(
                run,
                &json!({"run_id":run,"lineage":session.lineage,"send_id":"historical",
            "state":"completed","reply_method":"say"}),
            )?;
            for (mid, role) in [
                (user, "user"),
                (stamped, "assistant"),
                (result, "user"),
                (unstamped, "assistant"),
            ] {
                tx.append_entries_as(
                    crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                    &session.lineage,
                    &[EntryInput {
                        mid,
                        raw: &rows[mid].to_string(),
                        written_at: 1,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "",
                        entry_digest: "",
                        run_id: (mid != unstamped).then_some(run),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            Ok(())
        })
        .unwrap();
    request.session_name = None;
    request.through_mid = Some(unstamped.clone());
    (f, owner, request, mids.try_into().unwrap())
}

#[tokio::test]
async fn reply_method_moves_only_the_source_assistant_stamp() {
    let (f, owner, request, mids) = parked_reply_method_source(None).await;
    let [user, stamped, result, unstamped] = mids.each_ref().map(String::as_str);
    let enabled = runner::declared_host_groups(CLAUDE_CODE).contains(&"reply_method");
    let mut to_broca = params(&request);
    to_broca["to"] = json!(broca::HARNESS);
    freeze(&f, &owner, false, "").await;
    let broca = call(&f, &owner, TRANSLATE, to_broca, "").await.unwrap();
    let read = |path: &Value| std::fs::read(path.as_str().unwrap()).unwrap();
    let map_bytes = read(&broca["source_map"]["path"]);
    let native = read(&broca["source"]["path"]);
    let mapped: Value = serde_json::from_slice(&map_bytes).unwrap();
    let find = |mid: &str| {
        mapped["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["source_mid"] == mid)
            .unwrap()
    };
    assert_eq!(
        find(stamped).get("reply_method").and_then(Value::as_str),
        enabled.then_some("say")
    );
    assert!(find(stamped)["id"].is_string());
    assert!(find(unstamped).get("reply_method").is_none());
    assert!(find(user).get("reply_method").is_none());
    assert_eq!(find(result)["id"], Value::Null);
    assert_eq!(find(result)["merged_into"], find(stamped)["id"]);
    assert!(find(result).get("reply_method").is_none());
    assert!(!String::from_utf8_lossy(&native).contains("reply_method"));
    if !enabled {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyRow<'a> {
            id: Option<&'a str>,
            source_mid: &'a str,
            source_entry: u64,
            merged_into: Option<&'a str>,
        }
        let legacy: LegacyRow<'_> = LegacyRow::deserialize(find(result)).unwrap();
        assert_eq!(
            (
                legacy.id,
                legacy.source_mid,
                legacy.source_entry,
                legacy.merged_into
            ),
            (None, result, 3, find(stamped)["id"].as_str())
        );
        LegacyRow::deserialize(find(stamped)).unwrap();
    }
    let suffix = if enabled { "" } else { "-legacy" };
    capture(
        &format!("claude-to-model-runner-source-map{suffix}.json"),
        &map_bytes,
    );
    capture(
        &format!("claude-to-model-runner-native-export{suffix}.json"),
        &native,
    );
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; synthetic parked Claude Code journal"]
async fn real_reply_method_move_to_opencode() {
    use crate::runner::tests_opencode2_real::{model, Rig};

    let rig = Rig::start("reply-method-move").await;
    let (_source, owner, mut request, mids) = parked_reply_method_source(Some(&rig.runner)).await;
    let [user, stamped, result, unstamped] = mids.each_ref().map(String::as_str);
    request.model = serde_json::from_value(model()).unwrap();
    let call = |method: &'static str, params: Value| {
        let body = json!({"method":method,"params":params}).to_string();
        let route = admit(
            method,
            owner.principal.as_ref(),
            owner.stamp.is_some(),
            Some(&owner),
        )
        .unwrap();
        let runner = &rig.runner;
        Box::pin(async move { serve_route(runner, route, body.as_bytes()).await })
    };
    assert_eq!(
        call(FREEZE, json!({})).await.unwrap(),
        json!({"frozen":true,"busy":false})
    );
    let transfer = call(TRANSLATE, params(&request)).await.unwrap();
    let staged = rig.runner.test_move_artifacts(&request.session_ref);
    assert_eq!(transfer["session_ref_new"], staged["session_ref_new"]);
    let list = std::fs::read(staged["move_list"].as_str().unwrap()).unwrap();
    assert_eq!(transfer["list"]["bytes"], list.len());
    assert!(!String::from_utf8_lossy(&list).contains("reply_method"));
    let parsed: Value = serde_json::from_slice(&list).unwrap();
    let messages = parsed["messages"].as_array().unwrap();
    let row = |source: &str| {
        messages
            .iter()
            .find(|row| row["source_mid"] == source)
            .unwrap()
    };
    assert!(row(result)["entry"].is_null());
    assert_eq!(row(result)["merged_into"], row(stamped)["entry"]);
    let moved_mid = |source: &str| row(source)["mid"].as_str().unwrap();
    let destination = transfer["session_ref_new"].as_str().unwrap();
    let facts = rig
        .runner
        .store
        .snapshot(destination, |tx| {
            let method = |mid| -> rusqlite::Result<Option<Value>> {
                let raw: Option<String> = tx
                    .tx
                    .query_row(
                        "SELECT facts FROM harness_runner_imported_display
                 WHERE session_ref=?1 AND kind='reply_method' AND id=?2",
                        rusqlite::params![destination, mid],
                        |row| row.get(0),
                    )
                    .optional()?;
                Ok(raw.map(|raw| serde_json::from_str(&raw).unwrap()))
            };
            Ok(json!({
                "stamped":method(moved_mid(stamped))?,
                "unstamped":method(moved_mid(unstamped))?,
                "user":method(moved_mid(user))?,
            }))
        })
        .unwrap();
    let enabled = runner::declared_host_groups(CLAUDE_CODE).contains(&"reply_method");
    let suffix = if enabled { "" } else { "-legacy" };
    assert_eq!(
        facts,
        json!({"stamped":enabled.then_some("say"),"unstamped":null,"user":null})
    );
    capture(
        &format!("claude-to-opencode2-move-list{suffix}.json"),
        &list,
    );
    let imported: Vec<_> = facts["stamped"]
        .as_str()
        .map(|method| json!({"mid":moved_mid(stamped),"reply_method":method}))
        .into_iter()
        .collect();
    let data = json!({"session_ref":destination,"facts":imported});
    capture(
        &format!("claude-to-opencode2-imported-display{suffix}.json"),
        &serde_json::to_vec_pretty(&data).unwrap(),
    );
    call(ABORT, json!({})).await.unwrap();
    rig.shutdown().await;
}

fn capture(name: &str, bytes: &[u8]) {
    if let Some(directory) = std::env::var_os("THALAMUS_REPLY_METHOD_SAMPLES") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(name), bytes).unwrap();
    }
}
