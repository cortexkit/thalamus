//! A person opens OpenCode 2 once and then goes on in OpenCode 1, in a chat that OpenCode 2 has
//! converted and in a new one. OpenCode 2 never looks at either again. Both are imported whole.

use super::converted::{bin, run_v1};
use super::from_opencode1::{converted, copy_store, digests};
use super::*;
use rusqlite::Connection;

const TEST: &str = "runner::import::tests_real::opencode2::both_programs::real_opencode2_imports_chats_that_went_on_in_open_code_1";
const VERSION: &str = "1.19.6";

/// The ids of the chat's messages in `table`, in their order.
fn ids(store: &Path, table: &str, chat: &str) -> Vec<String> {
    Connection::open(store)
        .unwrap()
        .prepare(&format!(
            "SELECT id FROM {table} WHERE session_id=?1 ORDER BY time_created, id"
        ))
        .unwrap()
        .query_map([chat], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux OpenCode 1.19.6 in THALAMUS_OPENCODE1_BIN, 2.6.7 in THALAMUS_OPENCODE2_BIN and the holder image"]
async fn real_opencode2_imports_chats_that_went_on_in_open_code_1() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let (writer, target) = (bin("THALAMUS_OPENCODE1_BIN"), bin("THALAMUS_OPENCODE2_BIN"));
    let rig = Rig::new(target.clone());
    let folder = rig.root.path().join("project");
    let person = rig.root.path().join("person");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&person).unwrap();
    let write = |chats: Value| run_v1(&writer, VERSION, &person, &folder, Some(chats));
    let made = write(json!([
        {"session": null, "prompts": ["SAY_ONE", "SAY_TWO"]},
        {"session": null, "prompts": ["SAY_LEFT"]},
    ]));
    let [on, left] = &made[..] else {
        panic!("{made:?}");
    };

    // The writer made this folder, and the server makes it, too.
    fs::remove_dir_all(person.join("tmp")).unwrap();
    let server = SourceServer::start(&target, &person, &folder, false, &rig.config.providers).await;
    let written = person.join("opencode/opencode.db");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !converted(&written) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("OpenCode 2 did not convert the store");
    drop(server);

    let went_on = write(json!([
        {"session": on, "prompts": ["SAY_THREE", "SAY_FOUR"]},
        {"session": null, "prompts": ["SAY_FIVE", "SAY_SIX"]},
    ]));
    let [same, new] = &went_on[..] else {
        panic!("{went_on:?}");
    };
    assert_eq!(same, on);
    let store = source.join("opencode");
    copy_store(&person.join("opencode"), &store);
    let database = store.join("opencode.db");
    let (all, new_ids) = (
        ids(&database, "message", on),
        ids(&database, "message", new),
    );
    assert_eq!((all.len(), new_ids.len()), (8, 4));
    assert_eq!(ids(&database, "session_message", on), all[..4]);
    assert!(ids(&database, "session_message", new).is_empty());
    let before = digests(&store);

    let (runner, running) = rig.open().await;
    let listed = management(
        &runner,
        "magic-context",
        app::LIST_SOURCES,
        json!({"harness":"opencode2"}),
    )
    .await;
    let sessions = listed["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 3, "{listed}");
    let row = sessions.iter().find(|row| row["session"] == *left).unwrap();
    assert_eq!(
        (&row["message_count"], row.get("read_from")),
        (&json!(2), None)
    );

    for (native, ids, cut, words, read_from, prompt) in [
        (
            on,
            &all,
            2,
            ["ONE", "TWO", "THREE", "FOUR"].as_slice(),
            Some(json!("opencode1")),
            "AFTER_THE_FIRST",
        ),
        (
            new,
            &new_ids,
            0,
            ["FIVE", "SIX"].as_slice(),
            None,
            "AFTER_THE_SECOND",
        ),
    ] {
        let texts: Vec<_> = words
            .iter()
            .flat_map(|word| [(0, format!("SAY_{word}")), (1, format!("Said {word}"))])
            .collect();
        // The answer's first part is its thinking, which has no number.
        let numbered: Vec<_> = texts
            .iter()
            .map(|(part, text)| [(*part, text.as_str())])
            .collect();
        let rows: Vec<_> = ids
            .iter()
            .zip(&numbered)
            .map(|(mid, numbered)| Row { mid, numbered })
            .collect();
        let (chat, _) = Chat::install_with(
            &runner,
            &folder,
            "opencode2",
            native,
            &rows,
            ids.len(),
            |source| {
                assert_eq!(source["writer_version"], VERSION);
                assert_eq!(source.get("read_from"), read_from.as_ref());
            },
        )
        .await;
        chat.start(&runner, &rig.mc, cut, None).await;
        let sent = chat.turn(&runner, &rig.model, prompt).await;
        chat.assert_first_request(&sent, cut, None, prompt);
        for (_, text) in &texts[cut..] {
            assert_eq!(sent.matches(text).count(), 1, "{text}: {sent}");
        }
    }
    assert_eq!(digests(&store), before, "the person's store was written");
    running.shutdown().await;
}
