use super::*;
use crate::{
    personal::{
        intake::{self, pi::PiChat},
        live::{IntakeObserver, Live, Store},
        Opened,
    },
    runner::{
        self,
        person_store::OpenCodeStore,
        test_providers::{attach_to_runner, Mc},
        PersonalChat,
    },
};
use base64::{engine::general_purpose::STANDARD, Engine};
use rusqlite::{params, Connection};
use std::{fs, io::Write, path::Path, sync::Arc};

const OC: &str = "ses_00000000000000000000000000001";
const PI: &str = "00000000-0000-4000-8000-000000000001";
const WHEN: &str = "2025-01-01T00:00:00Z";
const FLOOR: u64 = 4821;

struct Fixture {
    data: tempfile::TempDir,
    home: tempfile::TempDir,
    opened: Opened,
    mc: Arc<Mc>,
}

impl Fixture {
    fn new() -> Self {
        let data = crate::tests::module_data_dir();
        let home = tempfile::tempdir().unwrap();
        let opened = Self::open(data.path());
        let mc = Arc::new(Mc::default());
        attach_to_runner(&opened.runner, opened.apps.db(), &mc);
        Self {
            data,
            home,
            opened,
            mc,
        }
    }

    fn open(root: &Path) -> Opened {
        Opened::open(
            root,
            root.join("connection.json"),
            Default::default(),
            Default::default(),
        )
        .unwrap()
    }

    fn apps(&self) -> &Apps {
        &self.opened.apps
    }

    fn oc(&self) -> (PathBuf, Connection) {
        let database = self.home.path().join("opencode.db");
        let app = Connection::open(&database).unwrap();
        app.execute_batch("CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL, parent_id TEXT,
            fork_session_id TEXT, fork_boundary TEXT, revert TEXT, version TEXT NOT NULL);
            CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL);
            CREATE UNIQUE INDEX msg_seq ON session_message(session_id,seq);
            CREATE INDEX msg_kind ON session_message(session_id,type,seq);
            CREATE TABLE session_part(session_id TEXT NOT NULL, message_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
                type TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id,ordinal));
            CREATE INDEX part_msg ON session_part(session_id,message_id,ordinal);
            CREATE TABLE event_sequence(aggregate_id TEXT NOT NULL PRIMARY KEY, seq INTEGER NOT NULL);").unwrap();
        app.execute("INSERT INTO session_v2 VALUES (?1,'/home/example/colours',NULL,NULL,NULL,NULL,'2.6.7')", [OC]).unwrap();
        app.execute("INSERT INTO event_sequence VALUES (?1,0)", [OC])
            .unwrap();
        (database, app)
    }

    fn pi(&self) -> (PathBuf, PathBuf) {
        let root = self.home.path().join("sessions");
        fs::create_dir_all(root.join("--example--")).unwrap();
        let file = root
            .join("--example--")
            .join(format!("2025-01-01T00-00-00_{PI}.jsonl"));
        fs::write(&file, format!("{}\n", json!({"type":"session","version":3,"id":PI,"cwd":"/home/example/colours","timestamp":WHEN}))).unwrap();
        (root, file)
    }

    async fn rows(&self, reply: &Value) -> Value {
        let page = self
            .apps()
            .chat_list_page(json!({"list_id":reply["list"]["id"],"offset":0,"limit":1_048_576}))
            .await
            .unwrap();
        assert!(page["next_offset"].is_null());
        serde_json::from_slice(
            &STANDARD
                .decode(page["data_base64"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap()
    }

    async fn check_opened(
        &self,
        input: &Value,
        file: Option<&Path>,
        reply: &Value,
        listed: &Value,
        fork: bool,
    ) {
        let reference = reply["session_ref"].as_str().unwrap();
        let session = reply["session"].as_str().unwrap();
        let source: Source = serde_json::from_value(input["source"].clone()).unwrap();
        let profile = self.apps().list_profile(&source).unwrap();
        let harness = profile.app.harness();
        let scope = crate::management::SessionScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: crate::MODULE_ID.into(),
            },
            scope_ref: session.into(),
            epoch: 1,
            project_id: None,
        };
        let runner = &self.opened.runner;
        let old_lineage = runner
            .session(reference)
            .unwrap()
            .map(|record| record.lineage);
        runner
            .admit_personal_chat(PersonalChat {
                harness,
                id: &source.session,
                session,
                folder: "/home/example/colours",
                content: content(&profile, &source.session, file),
                head: true,
                scope,
                plan: json!({"tool_items":[],"system_text_items":[]}),
                provider_order: &[],
                renew: false,
            })
            .await
            .unwrap();
        let mut record = runner.session(reference).unwrap().unwrap();
        if let Some(old_lineage) = old_lineage {
            assert_eq!(record.lineage, old_lineage);
        }
        assert!(
            record.plan_identity.is_some(),
            "first app admission never froze the plan"
        );
        record.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        runner
            .store
            .write(reference, |tx| tx.put_session(&record, crate::now().0))
            .unwrap();
        let asked = self
            .apps()
            .asked(session, reference.into(), || {
                Ok(Live::new(match file {
                    Some(file) => Store::Pi(PiChat::new(file, &source.session)),
                    None => Store::OpenCode(
                        OpenCodeStore::open(&profile.store_path)?.chat(source.session.clone()),
                    ),
                }))
            })
            .unwrap();
        let newest = &listed["newest"]["mid"];
        let body = json!({"request":"question","wait_ms":20000,
            "session_id":source.session,"at_ms":crate::now().0,"provider":"probe","model":"small",
            "context":200000,"output":8000,"newest":newest,"leaf":newest});
        let mut step = asked
            .clone()
            .answer("/own/step", body.clone())
            .await
            .unwrap();
        let expected = listed["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| {
                let tags = row["numbers"]
                    .as_array()?
                    .iter()
                    .map(|number| number["number"].as_u64().unwrap())
                    .collect::<Vec<_>>();
                (!tags.is_empty()).then_some((
                    row["entry"].as_u64().unwrap(),
                    row["mid"].as_str().unwrap().to_owned(),
                    tags,
                ))
            })
            .collect::<Vec<_>>();
        if fork {
            // While the shared prefix is being checked, the app uses its own history.
            // The first intake has already numbered the copy, before any provider plan.
            assert_eq!(step["history"], "app");
            let highest = expected
                .iter()
                .flat_map(|(_, _, numbers)| numbers)
                .max()
                .unwrap();
            assert_eq!(
                runner.personal_listing_cut(reference, None).unwrap().2,
                *highest
            );
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while asked
                    .live
                    .fork_check_running
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            step = asked.answer("/own/step", body).await.unwrap();
        }
        let plan = step["plan"]["items"]
            .as_array()
            .unwrap_or_else(|| panic!("{step}"));
        for (_, mid, tags) in &expected {
            let item = plan
                .iter()
                .find(|row| row["mid"] == *mid)
                .unwrap_or_else(|| panic!("{mid} not in {step}"));
            let planned = item["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|part| part["tag"].as_u64())
                .collect::<Vec<_>>();
            assert_eq!(&planned, tags, "the first app plan renumbered {mid}");
        }
        let binding = runner::Binding {
            identity: subc_protocol::BindIdentity::new(harness, session),
            principal: Some(subc_protocol::Principal::Reserved {
                module_id: "magic-context".into(),
            }),
            stamp: None,
            role_versions: None,
            neutral_roles: false,
            spend_keys_exhausted: false,
            person_app: false,
        };
        let answer = runner
            .compaction_serve(
                &binding,
                "session.entries",
                json!({"select":{"by":"after"},"detail":"full"}),
            )
            .await
            .unwrap();
        for (entry, mid, tags) in &expected {
            let row = answer["entries"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["mid"] == *mid)
                .unwrap_or_else(|| panic!("{mid} not in {answer}"));
            assert_eq!(row["ordinal"], *entry);
            let read = row["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|part| part["tag"].as_u64())
                .collect::<Vec<_>>();
            assert_eq!(&read, tags, "session.entries renumbered {mid}");
        }
        let setup = self.mc.calls_to("compaction.setup");
        let first = setup
            .iter()
            .find(|call| call["session"] == session)
            .unwrap();
        assert_eq!(first["params"]["view_in_setup"], true);
        let mut changed_floor = input.clone();
        changed_floor["tag_floor"] = json!(1);
        let error = self.apps().chat_list(changed_floor).await.unwrap_err();
        assert_eq!(error.code, "already_open");
        assert_eq!(
            self.apps()
                .chat_list_drop(json!({"sessions":[session,"own-unknown"]}))
                .await
                .unwrap(),
            json!({"dropped":["own-unknown"],"kept":[{"session":session,"reason":"already_open"}]})
        );
    }
}

fn request(app: &str, path: &Path, id: &str, parts_from: Option<&str>) -> Value {
    let mut request =
        json!({"source":{"harness":app,"location":path,"session":id},"tag_floor":FLOOR});
    if let Some(mid) = parts_from {
        request["parts_from"] = json!(mid);
    }
    request
}

fn oc_user(app: &Connection, seq: i64, id: &str, text: &str) {
    app.execute(
        "INSERT INTO session_message VALUES(?1,?2,'user',?3,?4)",
        params![
            id,
            OC,
            seq,
            json!({"text":text,"time":{"created":seq}}).to_string()
        ],
    )
    .unwrap();
    app.execute("UPDATE event_sequence SET seq=seq+1", [])
        .unwrap();
}

fn pi_user(file: &Path, id: &str, parent: Option<&str>, text: &str) {
    let mut file = fs::OpenOptions::new().append(true).open(file).unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"message","id":id,"parentId":parent,"timestamp":WHEN,
        "message":{"role":"user","content":[{"type":"text","text":text}]}})
    )
    .unwrap();
}

#[tokio::test]
async fn personal_pi_keeps_native_tool_details_out_of_index_standing_and_compaction() {
    let f = Fixture::new();
    let (_, journal) = f.pi();
    pi_user(&journal, "user", None, "Read a file.");
    let assistant = json!({"type":"message","id":"assistant","parentId":"user","timestamp":WHEN,
        "message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"call","name":"read","arguments":{"path":"note"}}]}});
    let result = json!({"type":"message","id":"result","parentId":"assistant","timestamp":WHEN,
        "message":{"role":"toolResult","toolCallId":"call","toolName":"read","isError":false,
                   "content":[{"type":"text","text":"model's file text"}]}});
    let prefix = format!("{}{assistant}\n", fs::read_to_string(&journal).unwrap());
    let mut with_display = result.clone();
    with_display["message"]["details"] =
        json!({"cortexkit/harness-display":{"diff":"display-only sentinel"}});
    let mut assistant2 = assistant.clone();
    assistant2["id"] = json!("assistant2");
    assistant2["parentId"] = json!("result");
    assistant2["message"]["content"][0]["id"] = json!("call2");
    let mut native_details = result.clone();
    native_details["id"] = json!("native");
    native_details["parentId"] = json!("assistant2");
    native_details["message"]["toolCallId"] = json!("call2");
    native_details["message"]["details"] = json!({"truncation":{"truncated":false}});
    let write = |first: &Value| {
        fs::write(
            &journal,
            format!("{prefix}{first}\n{assistant2}\n{native_details}\n"),
        )
        .unwrap()
    };
    write(&with_display);

    let runner = &f.opened.runner;
    let session = "own-pi-display";
    let reference = runner::route_session_ref("pi", session);
    runner
        .admit_personal_chat(PersonalChat {
            harness: "pi",
            id: PI,
            session,
            folder: f.home.path().to_str().unwrap(),
            content: Some(runner::store::harness_content::ContentLocator::Pi {
                file: journal.clone(),
                session: PI.into(),
            }),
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
    let live = Live::new(Store::Pi(PiChat::new(&journal, PI)));
    intake::index_for_list(runner, &reference, &live)
        .await
        .unwrap();

    let standing = ("result".to_owned(), result.clone());
    assert!(matches!(
        runner
            .line_standing(&reference, &[standing])
            .unwrap()
            .as_slice(),
        [runner::host_journal::Standing::Same(_)]
    ));
    let db = Connection::open(f.data.path().join("personal/personal.db")).unwrap();
    let (source, served): (String, String) = db.query_row(
        "SELECT host_semantic_digest, entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid='result'",
        [&reference], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let expected = runner::store::harness_content::entry_digest(&result);
    assert_eq!(source, expected);
    assert_eq!(served, expected);

    let session = runner.session(&reference).unwrap().unwrap();
    let (rows, _, _) = runner
        .compaction_transcript(&reference, &session)
        .await
        .unwrap();
    let row = rows.iter().find(|row| row["id"] == "result").unwrap();
    assert_eq!(row.to_string(), result.to_string());
    let native_row = rows.iter().find(|row| row["id"] == "native").unwrap();
    assert_eq!(native_row.to_string(), native_details.to_string());

    let reader = runner
        .store
        .read(&reference, |tx| tx.content_reader())
        .unwrap();
    let messages = reader.messages(&["result", "native"]).unwrap();
    assert_eq!(messages["result"].to_string(), result.to_string());
    assert_eq!(messages["native"].to_string(), native_details.to_string());

    let binding = runner::Binding {
        identity: subc_protocol::BindIdentity::new("pi", "own-pi-display"),
        principal: None,
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let request = json!({"from_ordinal":1,"limit":10});
    let history = runner.read(&binding, &request).await.unwrap();
    assert!(!history.contains("display-only sentinel"), "{history}");
    assert!(history.contains("model's file text"), "{history}");
    assert!(history.contains(&native_details.to_string()), "{history}");

    // Rewrite the native file, not its index. A change to the result text still breaks the seal.
    with_display["message"]["content"][0]["text"] = json!("changed text");
    write(&with_display);
    // The read before kept the bodies that it had checked.
    runner.store.content.forget(&reference);
    let read = runner.read(&binding, &request).await;
    assert!(read.is_err(), "{read:?}");
}

#[tokio::test]
async fn opencode_undo_keeps_numbers_and_its_first_app_plan_uses_the_new_list() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    for (n, id) in ["msg_a", "msg_b", "msg_c"].into_iter().enumerate() {
        oc_user(&app, n as i64 + 1, id, "An example.");
    }
    let input = request("opencode2", &path, OC, None);
    let first = f.apps().chat_list(input.clone()).await.unwrap();
    let rows = f.rows(&first).await;
    assert_eq!(
        rows["messages"][0]["numbers"],
        json!([{"part":0,"number":4822}])
    );
    let mut again = input.clone();
    again["known_version"] = first["source_version"].clone();
    assert_eq!(
        f.apps().chat_list(again.clone()).await.unwrap(),
        json!({"unchanged":true,"source_version":first["source_version"]})
    );

    app.execute("DELETE FROM session_message WHERE seq>=2", [])
        .unwrap();
    oc_user(&app, 4, "msg_d", "Now on another path.");
    let error = f
        .apps()
        .chat_list(request("opencode2", &path, OC, Some("msg_b")))
        .await
        .unwrap_err();
    assert_eq!(error.code, "not_on_path");
    assert_eq!(
        f.rows(&first).await,
        rows,
        "an unsuccessful relist replaced the sealed file"
    );
    let next = f.apps().chat_list(again).await.unwrap();
    let newest = f.rows(&next).await;
    assert_eq!(newest["messages"][0], rows["messages"][0]);
    assert_eq!(newest["messages"][1]["entry"], 2);
    assert_eq!(
        newest["messages"][1]["numbers"],
        rows["messages"][1]["numbers"]
    );
    assert_eq!(newest["messages"][1]["mid"], "msg_d");
    assert_eq!(
        f.apps()
            .chat_list_page(json!({"list_id":first["list"]["id"],"offset":0,"limit":1}))
            .await
            .unwrap_err()
            .code,
        "harness_move_list_gone"
    );
    f.check_opened(&input, None, &next, &newest, false).await;
}

#[tokio::test]
async fn pi_branch_changes_the_list_and_its_first_app_plan_keeps_the_new_numbers() {
    let f = Fixture::new();
    let (root, journal) = f.pi();
    pi_user(&journal, "note1", None, "A beginning.");
    pi_user(&journal, "note2", Some("note1"), "An abandoned turn.");
    let input = request("pi", &root, PI, None);
    let first = f.apps().chat_list(input.clone()).await.unwrap();
    let rows = f.rows(&first).await;
    pi_user(&journal, "note3", Some("note1"), "On the active branch.");
    assert_eq!(
        f.apps()
            .chat_list(request("pi", &root, PI, Some("note2")))
            .await
            .unwrap_err()
            .code,
        "not_on_path"
    );

    let cut = f
        .apps()
        .chat_list(request("pi", &root, PI, Some("note3")))
        .await
        .unwrap();
    let cut = f.rows(&cut).await;
    assert_eq!(
        cut["messages"][0],
        json!({"entry":1,"mid":"note1","pi":{"type":"message","role":"user"}})
    );
    assert_eq!(cut["numbers_before"], FLOOR + 1);
    let next = f.apps().chat_list(input.clone()).await.unwrap();
    let newest = f.rows(&next).await;
    assert_eq!(newest["messages"][0], rows["messages"][0]);
    assert_eq!(newest["messages"][1]["entry"], 2);
    assert_eq!(
        newest["messages"][1]["numbers"],
        json!([{"part":0,"number":4823}])
    );
    assert_eq!(newest["messages"][1]["mid"], "note3");
    f.check_opened(&input, Some(&journal), &next, &newest, false)
        .await;
}

#[tokio::test]
async fn another_floor_reindexes_unopened_chats_and_drop_removes_the_index_and_list() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    oc_user(&app, 1, "msg_a", "A message.");
    let mut input = request("opencode2", &path, OC, None);
    let first = f.apps().chat_list(input.clone()).await.unwrap();
    input["tag_floor"] = json!(17);
    input["known_version"] = first["source_version"].clone();
    let changed = f.apps().chat_list(input.clone()).await.unwrap();
    assert_eq!(changed["tag_highest"], 18);
    assert_eq!(changed["session"], first["session"]);
    let rows = f.rows(&changed).await;
    assert_eq!(
        rows["messages"][0]["numbers"],
        json!([{"part":0,"number":18}])
    );
    let id = changed["list"]["id"].as_str().unwrap();
    let reference = changed["session_ref"].as_str().unwrap();
    assert_eq!(
        f.apps()
            .chat_list_drop(json!({"sessions":[changed["session"]]}))
            .await
            .unwrap(),
        json!({"dropped":[changed["session"]],"kept":[]})
    );
    assert!(!f.apps().list_path(id).exists());
    assert!(f.opened.runner.session(reference).unwrap().is_none());
    assert_eq!(f.apps().chat_list(input).await.unwrap()["tag_highest"], 18);
}

#[tokio::test]
async fn personal_fork_of_a_listed_chat_inherits_its_floor_without_renumbering_the_origin() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    oc_user(&app, 1, "msg_a", "Shared with the fork.");
    oc_user(&app, 2, "msg_b", "Only in the origin.");
    let input = request("opencode2", &path, OC, None);
    let origin = f.apps().chat_list(input.clone()).await.unwrap();
    let original_list = f.rows(&origin).await;

    let child = "ses_00000000000000000000000000002";
    app.execute(
        "INSERT INTO session_v2 VALUES (?1,'/home/example/colours',NULL,?2,?3,NULL,'2.6.7')",
        params![
            child,
            OC,
            json!({"type":"through","messageID":"msg_a"}).to_string()
        ],
    )
    .unwrap();
    app.execute("INSERT INTO session_message SELECT 'fork_msg_a',?1,type,seq,data FROM session_message WHERE id='msg_a'", [child]).unwrap();
    app.execute(
        "INSERT INTO session_message VALUES ('fork_new',?1,'user',2,?2)",
        params![
            child,
            json!({"text":"Only in the fork.","time":{"created":2}}).to_string()
        ],
    )
    .unwrap();
    let profile = f
        .apps()
        .list_profile(&serde_json::from_value(input["source"].clone()).unwrap())
        .unwrap();
    let child_session = session(&profile, child);
    let child_ref = route_session_ref("opencode2", &child_session);
    let fork = json!({"session":child_session,"session_ref":child_ref});
    let fork_list = json!({"newest":{"entry":2,"mid":"fork_new"},"messages":[
        {"entry":1,"mid":"fork_msg_a","numbers":[{"part":0,"number":FLOOR+1}]},
        {"entry":2,"mid":"fork_new","numbers":[{"part":0,"number":FLOOR+2}]},
    ]});
    f.check_opened(
        &request("opencode2", &path, child, None),
        None,
        &fork,
        &fork_list,
        true,
    )
    .await;
    assert!(f
        .opened
        .runner
        .personal_chat_listed_unopened(origin["session_ref"].as_str().unwrap())
        .unwrap());
    assert_eq!(f.rows(&origin).await, original_list);
    f.check_opened(&input, None, &origin, &original_list, false)
        .await;
}

#[tokio::test]
async fn a_failed_relist_at_another_floor_retires_the_old_file_but_the_app_can_open() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    oc_user(&app, 1, "msg_a", "A message.");
    let mut input = request("opencode2", &path, OC, None);
    let first = f.apps().chat_list(input.clone()).await.unwrap();
    let id = first["list"]["id"].as_str().unwrap();
    input["tag_floor"] = json!(17);
    input["parts_from"] = json!("msg_missing");
    let refused = f.apps().chat_list(input.clone()).await.unwrap_err();
    assert_eq!(refused.code, "not_on_path");
    let gone = f
        .apps()
        .chat_list_page(json!({"list_id":id,"offset":0,"limit":100}))
        .await
        .unwrap_err();
    assert_eq!(gone.code, "harness_move_list_gone");
    assert!(!f.apps().list_path(id).exists());

    // No new list was sealed. The first app request and session.entries must still agree.
    let at_new_floor = json!({"newest":{"entry":1,"mid":"msg_a"},
        "messages":[{"entry":1,"mid":"msg_a","numbers":[{"part":0,"number":18}]}]});
    f.check_opened(&input, None, &first, &at_new_floor, false)
        .await;
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_the_same_unsafe_store_paths_as_profile_setup() {
    let f = Fixture::new();
    let (path, _) = f.oc();
    let link = f.home.path().join("opencode-link.db");
    std::os::unix::fs::symlink(path, &link).unwrap();
    for path in [&link, &f.home.path().to_path_buf()] {
        let error = f
            .apps()
            .chat_list(request("opencode2", path, OC, None))
            .await
            .unwrap_err();
        assert_eq!(error.code, "personal_app_unsupported");
    }
}

#[tokio::test]
async fn dropping_the_runner_mid_intake_restarts_the_same_numbering() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    for seq in 1..=200 {
        oc_user(&app, seq, &format!("msg_{seq:06}"), "A small example.");
    }
    let input = request("opencode2", &path, OC, None);
    let first = f.apps().chat_list(input.clone()).await.unwrap();
    let expected = f.rows(&first).await;
    f.apps()
        .chat_list_drop(json!({"sessions":[first["session"]]}))
        .await
        .unwrap();
    let request: Request = serde_json::from_value(input.clone()).unwrap();
    let profile = f.apps().list_profile(&request.source).unwrap();
    let source = source::Reader::open(&profile, OC).await.unwrap();
    let session = session(&profile, OC);
    let reference = route_session_ref("opencode2", &session);
    *source.live().intake_observer.lock().unwrap() = Some(IntakeObserver {
        largest: 0.into(),
        stop: true,
    });
    assert!(f
        .apps()
        .build_list(&request, &profile, &session, &reference, &source)
        .await
        .is_err());
    assert_eq!(
        f.opened
            .runner
            .personal_listing_cut(&reference, None)
            .unwrap()
            .2,
        FLOOR + runner::person_store::PAGE_SIZE as u64
    );
    assert!(f
        .opened
        .runner
        .personal_list_receipt(&reference)
        .unwrap()
        .is_none());

    let Fixture {
        data,
        home,
        opened,
        mc,
    } = f;
    drop(opened);
    let opened = Fixture::open(data.path());
    let f = Fixture {
        data,
        home,
        opened,
        mc,
    };
    let retried = f.apps().chat_list(input).await.unwrap();
    assert_eq!(f.rows(&retried).await, expected);
}

#[tokio::test]
async fn a_retry_after_an_old_message_changes_recounts_its_unopened_suffix() {
    let f = Fixture::new();
    let (path, app) = f.oc();
    oc_user(&app, 1, "msg_000001", "A beginning.");
    let mut reply = json!({"time":{"created":2,"completed":3},"finish":"stop","agent":"build","model":{"providerID":"sample","id":"small"},
        "content":[{"type":"text","text":"The first reply."}]});
    app.execute(
        "INSERT INTO session_message VALUES('msg_000002',?1,'assistant',2,?2)",
        params![OC, reply.to_string()],
    )
    .unwrap();
    for seq in 3..=150 {
        oc_user(&app, seq, &format!("msg_{seq:06}"), "A small example.");
    }
    let input = request("opencode2", &path, OC, Some("msg_000150"));
    let mut attempts = 0;
    let result = f
        .apps()
        .chat_list_checked(input, || {
            attempts += 1;
            if attempts == 1 {
                reply["content"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"type":"text","text":"Another part."}));
                app.execute(
                    "UPDATE session_message SET data=?1 WHERE id='msg_000002'",
                    [reply.to_string()],
                )
                .unwrap();
                app.execute("UPDATE event_sequence SET seq=seq+1", [])
                    .unwrap();
            }
        })
        .await
        .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(result["tag_highest"], FLOOR + 151);
    let rows = f.rows(&result).await;
    assert_eq!(
        rows["messages"][149]["numbers"],
        json!([{"part":0,"number":4972}])
    );
}

#[tokio::test]
#[ignore = "measures the cost of indexing a large chat"]
async fn own_chat_list_measures_one_hundred_thousand_messages() {
    let f = Fixture::new();
    let (path, mut app) = f.oc();
    let tx = app.transaction().unwrap();
    for seq in 1..=100_000 {
        oc_user(&tx, seq, &format!("msg_{seq:06}"), "A small example.");
    }
    tx.commit().unwrap();
    let request: Request =
        serde_json::from_value(request("opencode2", &path, OC, Some("msg_100000"))).unwrap();
    let profile = f.apps().list_profile(&request.source).unwrap();
    let source = source::Reader::open(&profile, OC).await.unwrap();
    let session = session(&profile, OC);
    let reference = route_session_ref("opencode2", &session);
    *source.live().intake_observer.lock().unwrap() = Some(IntakeObserver {
        largest: 0.into(),
        stop: false,
    });
    let start = std::time::Instant::now();
    let (mut output, highest) = f
        .apps()
        .build_list(&request, &profile, &session, &reference, &source)
        .await
        .unwrap();
    let list = output.publish().unwrap();
    let largest = source
        .live()
        .intake_observer
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .largest
        .load(std::sync::atomic::Ordering::Relaxed);
    println!(
        "own chat listing: {} messages in {:.3}s; largest app read {} bodies; {} list bytes",
        list.messages,
        start.elapsed().as_secs_f64(),
        largest,
        list.bytes
    );
    assert_eq!(list.messages, 100_000);
    assert_eq!(highest, FLOOR + 100_000);
    assert_eq!(largest, runner::person_store::PAGE_SIZE);
}

#[path = "samples.rs"]
mod samples;
