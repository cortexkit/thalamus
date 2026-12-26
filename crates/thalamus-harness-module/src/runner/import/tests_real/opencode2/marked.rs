//! Prompts that the Magic Context plugin of OpenCode 1 had marked, compared with what
//! OpenCode 2.6.7 itself stores for the same prompts without the marker.

use super::converted::bin;
use super::from_opencode1::{converted, copy_store};
use super::*;
use crate::runner::import::ordinary_for_test;
use crate::runner_tests::runner_import_install_tests::prepare_opencode1_tests::store;
use rusqlite::Connection;

const TEST: &str = "runner::import::tests_real::opencode2::marked::real_opencode2_import_keeps_the_prompts_that_a_plugin_marked";
const WHOLE_SCHEMA: &str = include_str!(
    "../../../../../../thalamus-harness-runner/src/runner/import/testdata/opencode1-1.19.6-whole.sql"
);
/// `THALAMUS_TEST_IMPORT_PROMPTS` names a file to write it to anew.
const RECORDED: &str = include_str!(
    "../../../../../../thalamus-harness-runner/src/runner/import/testdata/prompts-by-opencode-2.6.7.json"
);
const ORDINARY: &str = "ses_ordinary";
const MARKED: &str = "ses_marked";
/// Marked by a release of the plugin whose summary OpenCode takes for unfinished.
const LOST: &str = "ses_lost";
/// OpenCode compacted this one itself.
const OWN: &str = "ses_own";
const OWN_SUMMARY: &str = "The person waters roses.";

/// The id, type and data of each message that OpenCode 2 has of the chat.
fn stored(conn: &Connection, chat: &str) -> Vec<(String, String, String)> {
    conn.prepare("SELECT id, type, data FROM session_message WHERE session_id=?1 ORDER BY seq")
        .unwrap()
        .query_map([chat], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The prompts that OpenCode stored as the person's, by name, and what the import would make
/// otherwise.
fn compare(conn: &Connection) -> (BTreeMap<&'static str, String>, Vec<String>) {
    let mut by_name = BTreeMap::new();
    let mut different = Vec::new();
    let rows = stored(conn, ORDINARY);
    for (at, prompt) in store::prompts().into_iter().enumerate() {
        let id = store::prompt_id(ORDINARY, at);
        let row = rows.iter().find(|row| row.0 == id).unwrap();
        if row.1 != "user" {
            assert_eq!(
                (prompt.name, &*row.1),
                ("only what OpenCode added", "synthetic")
            );
            continue;
        }
        let made = ordinary_for_test(conn, ORDINARY, &id);
        if made.as_ref() != Some(&row.2) {
            different.push(format!("{}:\n  {}\n  {made:?}", prompt.name, row.2));
        }
        by_name.insert(prompt.name, row.2.clone());
    }
    (by_name, different)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux OpenCode 2.6.7 and the holder image"]
async fn real_opencode2_import_keeps_the_prompts_that_a_plugin_marked() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let target = bin("THALAMUS_OPENCODE2_BIN");
    let place = source.join("opencode");
    fs::create_dir(&place).unwrap();
    let conn = store::create(&place.join("opencode.db"), WHOLE_SCHEMA);
    store::prompt_chat(&conn, ORDINARY, false);
    store::prompt_chat(&conn, MARKED, true);
    store::prompt_chat(&conn, LOST, true);
    for at in 0..store::prompts().len() {
        store::uncompleted(&conn, &store::prompt_id(LOST, at));
    }
    store::chat(&conn, OWN, "Compacted", "1.19.6", 1);
    store::message(&conn, OWN, "msg_own_ask", "user", 10);
    let ask = json!({"type":"text","text":"Which roses?"});
    store::part(&conn, OWN, "msg_own_ask", "prt_own_ask", ask);
    store::message(&conn, OWN, "msg_own_compact", "user", 20);
    store::compact(&conn, OWN, "msg_own_compact", 21, OWN_SUMMARY);
    drop(conn);

    // What the person would get from opening OpenCode 2 on the store.
    let first = Rig::new(target.clone());
    let whole = first.root.path().join("whole");
    copy_store(&place, &whole.join("opencode"));
    let work = first.root.path().join("work");
    fs::create_dir(&work).unwrap();
    let server = SourceServer::start(&target, &whole, &work, false, &first.config.providers).await;
    let whole = whole.join("opencode/opencode.db");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !converted(&whole) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("OpenCode 2 did not convert the store");
    drop(server);
    let conn = Connection::open(&whole).unwrap();
    let marked = stored(&conn, MARKED);
    for at in 0..store::prompts().len() {
        let id = store::prompt_id(MARKED, at);
        let row = marked.iter().find(|row| row.0 == id).unwrap();
        assert_eq!(row.1, "compaction");
        assert!(row.2.contains(store::PLUGIN_SUMMARY), "{}", row.2);
    }
    let lost = stored(&conn, LOST);
    for at in 0..store::prompts().len() {
        let id = store::prompt_id(LOST, at);
        assert!(lost.iter().all(|row| row.0 != id), "OpenCode stored {id}");
    }
    assert_eq!(lost.len(), store::prompts().len(), "the answers");
    let (by_name, different) = compare(&conn);
    drop(conn);
    if let Some(path) = std::env::var_os("THALAMUS_TEST_IMPORT_PROMPTS") {
        fs::write(path, serde_json::to_string_pretty(&by_name).unwrap() + "\n").unwrap();
    } else {
        let recorded: BTreeMap<&str, String> = serde_json::from_str(RECORDED).unwrap();
        assert_eq!(by_name, recorded);
    }
    assert!(different.is_empty(), "{}", different.join("\n"));

    // Import the chats from the store as it was, and after OpenCode 2 has opened it.
    for already_converted in [false, true] {
        if already_converted {
            fs::remove_dir_all(&place).unwrap();
            copy_store(whole.parent().unwrap(), &place);
        }
        let rig = Rig::new(target.clone());
        let (runner, running) = rig.open().await;
        let listed = management(
            &runner,
            "magic-context",
            app::LIST_SOURCES,
            json!({"harness":"opencode2"}),
        )
        .await;
        for chat in [MARKED, LOST, OWN] {
            let mut params = json!({"request_key":format!("prepare-{chat}"), "import_id":"marked",
                "tag_floor":FLOOR, "source":{"harness":"opencode2","session":chat}});
            let prepared = loop {
                let answer =
                    management(&runner, "prefrontal-core", app::PREPARE, params.clone()).await;
                if answer["state"] != "running" {
                    break answer;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            params["request_key"] = json!(chat);
            params["prepare_id"] = prepared["prepared"]["prepare_id"].clone();
            let reply = management(&runner, "prefrontal-core", app::INSTALL, params).await;
            let list = list_page(&runner, &reply["installed"]["list"]).await;
            let client = running.host().running_client().await.unwrap();
            let (landed, _) = client.messages(chat, "asc", None, 100).await.unwrap();
            assert!(landed.len() < 100, "{chat} has more than a page");
            let entries: Vec<_> = landed
                .iter()
                .filter(|row| row["type"] != "compaction")
                .map(|row| &row["id"])
                .collect();
            let in_list: Vec<_> = list["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| &row["mid"])
                .collect();
            assert_eq!(in_list, entries, "{chat}");
            if already_converted {
                let count = landed
                    .iter()
                    .filter(|row| row["type"] == "user" || row["type"] == "assistant")
                    .count();
                // The list doesn't look for the prompts without a row.
                let own = store::prompts().iter().filter(|prompt| prompt.own).count();
                let count = if chat == LOST { count - own } else { count };
                let sessions = listed["sessions"].as_array().unwrap();
                let row = sessions.iter().find(|row| row["session"] == chat).unwrap();
                // It ends with the answer that holds the summary, which OpenCode 2 has no row
                // of, so it is listed as OpenCode 1 has it.
                let (count, read_from) = if chat == OWN {
                    (3, json!("opencode1"))
                } else {
                    (count, Value::Null)
                };
                assert_eq!(row["read_from"], read_from, "{chat}");
                assert_eq!(row["message_count"], count, "{chat}");
            }
            let find = |id: &str| landed.iter().find(|row| row["id"] == id).unwrap();
            if chat == OWN {
                assert_eq!(find("msg_own_compact")["summary"], OWN_SUMMARY);
                continue;
            }
            let ids: Vec<_> = landed
                .iter()
                .map(|row| row["id"].as_str().unwrap())
                .collect();
            assert!(ids.is_sorted(), "{chat}: {ids:?}");
            for (at, prompt) in store::prompts().into_iter().enumerate() {
                let id = store::prompt_id(chat, at);
                if chat == LOST && !prompt.own {
                    assert!(!ids.contains(&&*id), "{}", prompt.name);
                    continue;
                }
                let row = find(&id);
                if !prompt.own {
                    assert_eq!(row["summary"], store::PLUGIN_SUMMARY, "{}", prompt.name);
                    continue;
                }
                let mut expected: Value = serde_json::from_str(&by_name[prompt.name]).unwrap();
                expected["id"] = json!(id);
                expected["type"] = json!("user");
                assert_eq!(*row, expected, "{}", prompt.name);
            }
        }
        running.shutdown().await;
    }
}
