use super::*;
use crate::{
    personal::{intake::pi::PiChat, Opened},
    runner::{
        person_store::OpenCodeStore,
        store::harness_content::ContentLocator,
        test_providers::{attach_to_runner, Mc},
        PersonalChat,
    },
    StoreAssembly,
};
use cortexkit_role_compaction::{
    read::Role,
    view::{Edit, EditOp, InsertAt, InsertedMessage, View},
};
use rusqlite::{params, Connection};

mod forks;
mod notices;

/// The tables of OpenCode 2.6.7 that a chat lies in.
const OPENCODE: &str = "
CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL, parent_id TEXT,
    fork_session_id TEXT, fork_boundary TEXT, revert TEXT, version TEXT NOT NULL);
CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
    seq INTEGER NOT NULL, time_created INTEGER DEFAULT 1, time_updated INTEGER DEFAULT 1, data TEXT NOT NULL);
CREATE UNIQUE INDEX session_message_session_seq_idx ON session_message(session_id,seq);
CREATE INDEX session_message_session_type_seq_idx ON session_message(session_id,type,seq);
CREATE TABLE session_part(session_id TEXT NOT NULL, message_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
    type TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id,ordinal));
CREATE INDEX session_part_session_message_idx ON session_part(session_id,message_id,ordinal);
CREATE TABLE event_sequence(aggregate_id TEXT NOT NULL PRIMARY KEY, seq INTEGER NOT NULL);
INSERT INTO session_v2 VALUES ('ses_1','/place',NULL,NULL,NULL,NULL,'2.6.7');
INSERT INTO event_sequence VALUES ('ses_1',0);
";

/// A chat that a person's app has open, and Magic Context.
struct Chat {
    harness: &'static str,
    asked: Asked,
    opened: Opened,
    mc: Arc<Mc>,
    _data: tempfile::TempDir,
}

/// One in OpenCode, whose store the test writes as `app`.
struct Fixture {
    chat: Chat,
    app: Connection,
    _home: tempfile::TempDir,
}

impl std::ops::Deref for Fixture {
    type Target = Chat;
    fn deref(&self) -> &Chat {
        &self.chat
    }
}

const SESSION: &str = "own-store-ses_1";

/// The app opens the chat, under a scope with `epoch`.
async fn open(runner: &Runner, harness: &'static str, content: ContentLocator, epoch: u64) {
    let scope = crate::management::SessionScope {
        owner: subc_protocol::Principal::Reserved {
            module_id: crate::MODULE_ID.into(),
        },
        scope_ref: SESSION.into(),
        epoch,
        project_id: None,
    };
    runner
        .admit_personal_chat(PersonalChat {
            harness,
            id: "ses_1",
            session: SESSION,
            folder: "/place",
            content: Some(content),
            head: true,
            scope,
            plan: json!({"tool_items": [], "system_text_items": []}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
}

impl Chat {
    async fn new(
        harness: &'static str,
        content: ContentLocator,
        store: impl FnOnce() -> Result<Store, crate::Error>,
    ) -> Self {
        let data = crate::tests::module_data_dir();
        let opened = Opened::open(
            data.path(),
            data.path().join("connection.json"),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let mc = Arc::new(Mc::default());
        attach_to_runner(&opened.runner, opened.apps.db(), &mc);
        open(&opened.runner, harness, content, 1).await;
        let reference = crate::runner::route_session_ref(harness, SESSION);
        let asked = opened
            .apps
            .asked(SESSION, reference, || Ok(Live::new(store()?)))
            .unwrap();
        Self {
            harness,
            asked,
            opened,
            mc,
            _data: data,
        }
    }

    /// Magic Context looks after the chat from now on.
    fn managed(&self) {
        self.manage_ref(&self.asked.reference);
    }

    fn manage_ref(&self, reference: &str) {
        let store = crate::runner::store::Store::open(self.opened.apps.db().clone())
            .unwrap()
            .with_high_water(crate::high_water::test_handle(self.opened.apps.db()));
        let mut session = self.opened.runner.session(reference).unwrap().unwrap();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        store
            .write(reference, |tx| tx.put_session(&session, crate::now().0))
            .unwrap();
    }

    async fn step(&self, newest: &str, more: Value) -> Result<Value, Refusal> {
        let mut body = json!({"request": "question", "wait_ms": 20_000, "session_id": "ses_1",
            "at_ms": crate::now().0, "provider": "probe", "model": "small",
            "context": 200_000, "output": 8_000, "newest": newest, "leaf": newest});
        for (member, value) in more.as_object().unwrap() {
            body[member] = value.clone();
        }
        self.asked.clone().answer("/own/step", body).await
    }

    async fn answer(&self, path: &str, body: Value) -> Value {
        self.asked.clone().answer(path, body).await.unwrap()
    }

    /// Magic Context has a view ready that replaces everything up to `through`.
    fn view_after(&self, through: &str) {
        *self.mc.ride_view.lock().unwrap() = Some(view(1, Some(through)));
    }

    /// Magic Context hands over `view` between two requests.
    async fn hand_over(&self, view: Value) -> Value {
        let mut magic_context = crate::runner::stand_in::binding_as("magic-context");
        magic_context.identity = subc_protocol::BindIdentity::new(self.harness, SESSION);
        let answer = self.opened.runner.compaction_serve(
            &magic_context,
            "session.apply_view",
            json!({"view": view}),
        );
        answer.await.unwrap()
    }

    /// What the newest notice to Magic Context said, once all that wait have gone.
    async fn notice(&self) -> Value {
        let runner = &self.opened.runner;
        runner.drain_compaction_notices(&self.asked.reference).await;
        let notices = self.mc.calls_to("compaction.notice");
        notices.last().expect("a notice went")["params"].clone()
    }

    async fn report(&self, newest: &str) -> Value {
        let report = json!({"session_id": "ses_1", "newest": newest, "leaf": newest,
            "went": "full", "request": "question", "asked": {"bytes": 0}});
        self.answer("/own/step/rendered", report).await
    }

    /// The marker that a report names, once the app has stored messages behind the new view.
    async fn wanted_marker(&self, newest: &str) -> String {
        for _ in 0..200 {
            let report = self.report(newest).await;
            if let Some(marker) = report["marker"].as_str() {
                return marker.to_owned();
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("no report names a marker");
    }

    fn history_version(&self) -> u64 {
        let session = self.opened.runner.session(&self.asked.reference);
        session.unwrap().unwrap().history_version
    }

    fn indexed(&self) -> Vec<String> {
        self.opened
            .runner
            .stored_mids(&self.asked.reference)
            .unwrap()
    }
}

impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("opencode.db");
        let app = Connection::open(&database).unwrap();
        app.execute_batch(OPENCODE).unwrap();
        let content = ContentLocator::PersonOpencode2 {
            database: database.clone(),
            blobs: home.path().join("blobs"),
            session: "ses_1".into(),
        };
        let store = || {
            Ok(Store::OpenCode(
                OpenCodeStore::open(&database)?.chat("ses_1"),
            ))
        };
        Self {
            chat: Chat::new(crate::opencode2::HARNESS, content, store).await,
            app,
            _home: home,
        }
    }

    fn row(&self, id: &str, kind: &str, data: Value) {
        self.app
            .execute(
                "INSERT INTO session_message(id,session_id,type,seq,data)
                 SELECT ?1,'ses_1',?2,COALESCE(MAX(seq),0)+3,?3 FROM session_message
                 WHERE true ON CONFLICT(id) DO UPDATE SET data=excluded.data",
                params![id, kind, data.to_string()],
            )
            .unwrap();
        self.app
            .execute("UPDATE event_sequence SET seq=seq+1", [])
            .unwrap();
    }

    fn user(&self, id: &str, text: &str) {
        self.row(id, "user", json!({"text": text, "time": {"created": 1}}));
    }

    fn reply(&self, id: &str, text: &str) {
        self.row(id, "assistant", reply(text, true));
    }
}

fn reply(text: &str, finished: bool) -> Value {
    let mut row = json!({"agent": "build", "model": {"providerID": "probe", "id": "small"},
        "content": [{"type": "text", "text": text}], "time": {"created": 1}});
    if finished {
        row["time"]["completed"] = json!(2);
        row["finish"] = json!("stop");
    }
    row
}

/// A view that puts a summary in front, in place of everything up to `through` if it's given.
fn view(version: u64, through: Option<&str>) -> Value {
    let texts = vec!["They greeted.".into(), "Nothing is open.".into()];
    let message = InsertedMessage::new("head", Role::User, texts);
    let at = InsertAt::Start;
    let mut edits = vec![Edit::new(1, EditOp::Insert { at, message })];
    if let Some(through) = through {
        let through = through.into();
        edits.push(Edit::new(version, EditOp::Cut { through }));
    }
    serde_json::to_value(View::seal(version, edits)).unwrap()
}

/// The ids and the numbers of the messages that a plan renders.
fn planned(plan: &Value) -> Vec<(String, Vec<u64>)> {
    plan["items"]
        .as_array()
        .unwrap_or_else(|| panic!("{plan}"))
        .iter()
        .filter(|item| item["mid"].is_string())
        .map(|item| {
            let tags = item["parts"].as_array().unwrap().iter();
            (
                item["mid"].as_str().unwrap().to_owned(),
                tags.filter_map(|part| part["tag"].as_u64()).collect(),
            )
        })
        .collect()
}

#[tokio::test]
async fn without_magic_context_the_app_keeps_its_history() {
    let f = Fixture::new().await;
    f.user("msg_1", "Hello.");
    let step = f.step("msg_1", json!({})).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    assert_eq!(f.indexed(), ["msg_1"]);
}

/// The model's limits are known only while the app is open, so a notice can't be written.
#[tokio::test]
async fn a_closed_chats_notice_waits_until_the_person_opens_it_again() {
    let mut f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.step("msg_1", json!({})).await.unwrap();
    f.reply("msg_2", "Hi.");
    f.user("msg_3", "And now?");
    f.step("msg_3", json!({})).await.unwrap();
    f.notice().await;
    let told = f.mc.calls_to("compaction.notice").len();

    let (runner, reference) = (f.opened.runner.clone(), f.asked.reference.clone());
    f.opened.apps.person.closed(SESSION);
    runner.compaction_wrote(&reference);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runner.notice_waits(&reference) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the notice is tried again and again");
    assert_eq!(f.mc.calls_to("compaction.notice").len(), told);

    let database = f._home.path().join("opencode.db");
    let store = || {
        let store = OpenCodeStore::open(&database)?.chat("ses_1");
        Ok(Live::new(Store::OpenCode(store)))
    };
    f.chat.asked = f.opened.apps.asked(SESSION, reference, store).unwrap();
    f.reply("msg_4", "Now this.");
    f.user("msg_5", "Thanks.");
    f.step("msg_5", json!({})).await.unwrap();
    f.notice().await;
    assert!(f.mc.calls_to("compaction.notice").len() > told);
}

#[tokio::test]
async fn a_request_gets_a_numbered_plan_and_the_next_one_only_what_it_appends() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    let first = f.step("msg_1", json!({})).await.unwrap();
    assert_eq!(first["history"], "view", "{first}");
    assert_eq!(first["view_version"], Value::Null, "{first}");
    assert_eq!(planned(&first["plan"]), [("msg_1".to_owned(), vec![1])]);

    f.reply("msg_2", "Hi.");
    f.user("msg_3", "And now?");
    let held = json!({"generation": first["generation"], "view": first["view_version"],
        "epoch": first["render_epoch"], "through": "msg_1", "next": 4, "signs": true,
        "tail": [{"mid": "msg_2", "tags": [2]}, {"mid": "msg_3", "tags": [3]}]});
    let next = f.step("msg_3", json!({"held": held})).await.unwrap();
    assert_eq!(next["held"]["same"], true, "{next}");
    assert!(next.get("plan").is_none(), "{next}");
    assert_eq!(
        planned(&json!({"items": next["held"]["tail"]})),
        [("msg_2".to_owned(), vec![2]), ("msg_3".to_owned(), vec![3])]
    );
    // Nothing was taken away, so no page that a reader holds has expired.
    assert_eq!(f.history_version(), 0);
    // Magic Context hears of the chat once, with the model that the app named.
    let setups = f.mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    assert_eq!(setups[0]["params"]["model"]["model"], "small", "{setups:?}");
}

#[tokio::test]
async fn magic_context_is_set_up_again_when_the_chat_gets_a_new_scope() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.step("msg_1", json!({})).await.unwrap();
    let runner = &f.opened.runner;
    let record = runner.session(&f.asked.reference).unwrap().unwrap();
    let content = record.content.unwrap();
    for (epoch, setups) in [(1, 1), (2, 2), (2, 2)] {
        open(runner, f.harness, content.clone(), epoch).await;
        let answer = f.step("msg_1", json!({})).await.unwrap();
        assert_eq!(answer["history"], "view", "{answer}");
        let calls = f.mc.calls_to("compaction.setup");
        assert_eq!(calls.len(), setups, "scope epoch {epoch}: {calls:?}");
    }
}

#[tokio::test]
async fn an_undo_and_a_rewritten_reply_reach_the_index() {
    let f = Fixture::new().await;
    f.managed();
    for n in 1..=12 {
        f.user(&format!("msg_{n:02}a"), "Go on.");
        f.reply(&format!("msg_{n:02}b"), "Done.");
    }
    f.step("msg_12b", json!({})).await.unwrap();
    assert_eq!(f.indexed().len(), 24);

    f.app
        .execute("DELETE FROM session_message WHERE id>'msg_03a'", [])
        .unwrap();
    f.reply("msg_03c", "Another way.");
    f.row("msg_02b", "assistant", reply("Done, corrected.", true));
    let step = f.step("msg_03c", json!({})).await.unwrap();
    let kept = [
        "msg_01a", "msg_01b", "msg_02a", "msg_02b", "msg_03a", "msg_03c",
    ];
    assert_eq!(f.indexed(), kept);
    let shown: Vec<_> = planned(&step["plan"])
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    assert_eq!(shown, kept);
}

#[tokio::test]
async fn a_reply_in_the_making_is_no_part_of_the_chat_yet() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.row("msg_2", "assistant", reply("Hal", false));
    f.step("msg_2", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["msg_1"]);
    f.reply("msg_2", "Hallo.");
    f.step("msg_2", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["msg_1", "msg_2"]);

    // OpenCode was closed in the middle of this one, and the person went on later.
    f.row("msg_3", "assistant", reply("I was abo", false));
    f.user("msg_4", "Still there?");
    f.step("msg_4", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["msg_1", "msg_2", "msg_3", "msg_4"]);
}

#[tokio::test]
async fn the_app_gets_a_marker_with_the_whole_summary_and_then_the_messages_behind_it() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    f.user("msg_3", "What is left?");
    f.step("msg_3", json!({})).await.unwrap();
    // Without a view there is nothing to write in place of the app's own summary.
    let marker = json!({"session_id": "ses_1"});
    let answer = |body: Value| f.asked.clone().answer("/own/marker", body);
    assert_eq!(answer(marker.clone()).await.unwrap(), json!({}));

    f.view_after("msg_2");
    // Another model starts a new prompt cache, which is when Magic Context is asked.
    let step = f.step("msg_3", json!({"model": "large"})).await.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");
    assert_eq!(planned(&step["plan"]), [("msg_3".to_owned(), vec![3])]);

    // The report of a later request names the marker that the runner wants there, once.
    f.reply("msg_4", "Nothing.");
    let wanted = f.wanted_marker("msg_4").await;
    assert_eq!(f.report("msg_4").await, json!({}));

    let mut asked = marker.clone();
    asked["asked"] = json!(true);
    let text = answer(asked).await.unwrap();
    assert_eq!(text["summary"], "They greeted.\n\nNothing is open.");
    assert_eq!(text["keep"], "msg_3");
    assert_eq!(text["checkpoint"]["through"], "msg_2");
    assert_eq!(text["checkpoint"]["checkpoint"], 2);

    f.row(
        &wanted,
        "compaction",
        json!({"status": "completed", "reason": "manual", "summary": text["summary"],
            "metadata": {"keepID": "msg_3", "cortexkit_checkpoint": text["checkpoint"]},
            "time": {"created": 1}}),
    );
    f.user("msg_5", "Good.");
    let step = f.step("msg_5", json!({"model": "large"})).await.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");
    // It's the runner's own marker, so Magic Context isn't told that the app compacted.
    let told = f.notice().await;
    assert_eq!(told.get("host_compacted_through"), None, "{told}");
    // The person compacts by hand: a second marker at this cut wouldn't make the chat shorter.
    assert_eq!(answer(marker).await.unwrap(), json!({}));

    let rows = f
        .asked
        .clone()
        .answer(
            "/own/rows",
            json!({"session_id": "ses_1", "marker": wanted}),
        )
        .await
        .unwrap();
    let texts = rows["row_texts"].as_array().unwrap();
    assert_eq!(texts.len(), 2, "{rows}");
    assert!(texts[0].as_str().unwrap().contains("What is left?"));
}

#[tokio::test]
async fn personal_rows_hydrate_only_the_requested_page_and_one_lookahead() {
    let f = Fixture::new().await;
    // Keep the database live across pages, as it is when the OpenCode plugin reads them.
    f.app.execute_batch("PRAGMA journal_mode=WAL").unwrap();
    let large = "x".repeat(1 << 20);
    for i in 0..10 {
        f.user(&format!("row-{i}"), &large);
    }
    f.row("marker", "compaction", compacted(Value::Null));
    let Store::OpenCode(chat) = &f.asked.live.store else {
        unreachable!()
    };
    let read = |marker: &str, page: Value| {
        f.asked.clone().answer(
            "/own/rows",
            json!({"marker":marker,"session_id":"ses_1","page":page}),
        )
    };
    let mut page = json!({"from":0});
    let mut read_ids = Vec::new();
    let mut pages = 0;
    loop {
        let before = chat.hydrations_for_test();
        let answer = read("marker", page).await.unwrap();
        let texts = answer["row_texts"]
            .as_array()
            .unwrap_or_else(|| panic!("page {pages} had no rows: {answer}"));
        assert!(
            chat.hydrations_for_test() - before <= texts.len() + 1,
            "page {pages} hydrated rows outside its byte budget"
        );
        for text in texts {
            let row: Value = serde_json::from_str(text.as_str().unwrap()).unwrap();
            read_ids.push(row["id"].as_str().unwrap().to_owned());
        }
        pages += 1;
        let Some(next) = answer["next"].as_u64() else {
            break;
        };
        assert_eq!(next as usize, read_ids.len());
        page = json!({"from":next,"set":answer["set"]});
        if pages == 1 {
            let before = chat.hydrations_for_test();
            assert_eq!(
                read("row-9", page.clone()).await.unwrap()["refused"],
                "rows_changed"
            );
            assert_eq!(chat.hydrations_for_test(), before);
            f.app
                .execute("INSERT INTO event_sequence VALUES('another-chat',1)", [])
                .unwrap();
        }
    }
    assert_eq!(pages, 4);
    assert_eq!(
        read_ids,
        (0..10).map(|i| format!("row-{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn an_app_that_stops_waiting_finds_the_answer_at_its_next_request() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    let (entered, setup) = tokio::sync::oneshot::channel();
    let (go, released) = tokio::sync::oneshot::channel();
    *f.mc.setup_gate.lock().unwrap() = Some((entered, released));
    let late = f
        .step("msg_1", json!({"wait_ms": 1_000}))
        .await
        .unwrap_err();
    assert_eq!(late.code, "personal_step_late");
    setup.await.unwrap();
    go.send(()).unwrap();
    let step = f.step("msg_1", json!({})).await.unwrap();
    assert_eq!(step["history"], "view", "{step}");
    assert_eq!(f.mc.calls_to("compaction.setup").len(), 1);
}

#[tokio::test]
async fn a_store_without_the_chat_is_no_undo() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    f.step("msg_2", json!({})).await.unwrap();
    f.app
        .execute_batch("DELETE FROM session_message; DELETE FROM session_v2")
        .unwrap();
    f.step("msg_2", json!({"wait_ms": 1_000}))
        .await
        .unwrap_err();
    assert_eq!(f.indexed(), ["msg_1", "msg_2"]);
}

/// OpenCode's own compaction, or a copy of ours that a fork brought along.
fn compacted(checkpoint: Value) -> Value {
    json!({"status": "completed", "reason": "auto", "summary": "They talked.",
        "metadata": {"cortexkit_checkpoint": checkpoint}, "time": {"created": 1}})
}

const REACHES_BACK: &str = "compaction-host-compacted/v1";

#[tokio::test]
async fn the_apps_own_compaction_stands_until_a_view_reaches_behind_it() {
    let f = Fixture::new().await;
    f.managed();
    f.mc.provides.lock().unwrap().push(REACHES_BACK.into());
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    f.user("msg_3", "What is left?");
    f.step("msg_3", json!({})).await.unwrap();
    f.view_after("msg_2");
    let large = || json!({"model": "large"});
    let step = f.step("msg_3", large()).await.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");

    f.reply("msg_4", "Nothing.");
    f.row("own_1", "compaction", compacted(Value::Null));
    f.user("msg_5", "Good.");
    // OpenCode's request starts with its own summary now, which that view knows nothing of.
    let step = f.step("msg_5", large()).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    let told = f.notice().await;
    assert_eq!(told["host_compacted_through"]["mid"], "msg_4", "{told}");
    assert_eq!(told["host_compacted_through"]["ordinal"], 4, "{told}");
    assert_eq!(told.get("applied_view"), None, "{told}");
    let refused = f.mc.calls_to("compaction.notice");
    let refused = refused
        .iter()
        .flat_map(|notice| notice["params"]["events"].as_array())
        .flatten()
        .find(|event| event["event"] == "view_refused");
    let cause = json!({"code": "cut_before_host_compaction", "compacted_through": "msg_4"});
    assert_eq!(refused.unwrap()["refusal"], cause, "{refused:?}");

    for through in [None, Some("msg_3")] {
        let answer = f.hand_over(view(2, through)).await;
        assert_eq!(answer["answer"], "refused", "{answer}");
        assert_eq!(answer["refusal"], cause);
    }
    let answer = f.hand_over(view(3, Some("msg_4"))).await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let step = f.step("msg_5", large()).await.unwrap();
    assert_eq!(step["view_version"], 3, "{step}");
    assert_eq!(planned(&step["plan"]), [("msg_5".to_owned(), vec![5])]);
    f.reply("msg_6", "Bye.");
    f.step("msg_6", large()).await.unwrap();
    let told = f.notice().await;
    assert_eq!(told.get("host_compacted_through"), None, "{told}");
}

#[tokio::test]
async fn a_chat_that_the_app_compacted_before_is_told_at_setup_and_again_after_an_undo() {
    let f = Fixture::new().await;
    f.managed();
    f.mc.provides.lock().unwrap().push(REACHES_BACK.into());
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    // A fork brings the marker of the chat that it was made from along.
    f.row(
        "own_1",
        "compaction",
        compacted(json!({"session": "ses_0"})),
    );
    f.user("msg_3", "And now?");
    f.reply("msg_4", "Nothing.");
    f.row("own_2", "compaction", compacted(Value::Null));
    f.user("msg_5", "Good.");
    let step = f.step("msg_5", json!({})).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    let setups = f.mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    let through = &setups[0]["params"]["host_compacted_through"];
    assert_eq!(through["mid"], "msg_4", "{setups:?}");
    // The chat is planned at most once while it waits for a view.
    f.step("msg_5", json!({})).await.unwrap();
    assert_eq!(f.mc.calls_to("compaction.ride").len(), 0);

    let undo = |from: &str| {
        let undo = format!("DELETE FROM session_message WHERE seq >= (SELECT seq FROM session_message WHERE id='{from}')");
        f.app.execute(&undo, []).unwrap();
    };
    undo("msg_4");
    f.user("msg_6", "Another way.");
    f.step("msg_6", json!({})).await.unwrap();
    let told = f.notice().await;
    assert_eq!(told["host_compacted_through"]["mid"], "msg_2", "{told}");

    undo("own_1");
    f.user("msg_7", "From the start.");
    let step = f.step("msg_7", json!({})).await.unwrap();
    let shown: Vec<_> = planned(&step["plan"])
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    assert_eq!(shown, ["msg_1", "msg_2", "msg_7"], "{step}");
    let told = f.notice().await;
    assert_eq!(told.get("host_compacted_through"), None, "{told}");
}

#[tokio::test]
async fn a_view_handed_over_during_setup_serves_the_request_at_hand() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    f.row("own_1", "compaction", compacted(Value::Null));
    f.user("msg_3", "And now?");
    let (entered, setup) = tokio::sync::oneshot::channel();
    let (go, released) = tokio::sync::oneshot::channel();
    *f.mc.setup_gate.lock().unwrap() = Some((entered, released));
    let step = f.step("msg_3", json!({}));
    let saved = async {
        setup.await.unwrap();
        let answer = f.hand_over(view(1, Some("msg_2"))).await;
        assert_eq!(answer["answer"], "accepted", "{answer}");
        go.send(()).unwrap();
    };
    let (step, ()) = tokio::join!(step, saved);
    let step = step.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");
    assert_eq!(planned(&step["plan"]), [("msg_3".to_owned(), vec![3])]);
    let setups = f.mc.calls_to("compaction.setup");
    assert_eq!(setups[0]["params"]["view_in_setup"], true, "{setups:?}");
}

#[tokio::test]
async fn a_person_who_leaves_compaction_to_the_app_gets_only_messages_in_front() {
    let f = Fixture::new().await;
    f.managed();
    let left = json!({"answer": "host_compacts", "head": true});
    *f.mc.setup_answer.lock().unwrap() = Some(left);
    f.user("msg_1", "Hello.");
    let compacts = || json!({"compacts": true});
    let step = f.step("msg_1", compacts()).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    let setups = f.mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    assert_eq!(setups[0]["params"]["host_can_compact"], true, "{setups:?}");

    let answer = f.hand_over(view(1, Some("msg_1"))).await;
    let cause = json!({"code": "unsupported_edit", "index": 1});
    assert_eq!(answer["refusal"], cause, "{answer}");
    let answer = f.hand_over(view(2, None)).await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    f.reply("msg_2", "Hi.");
    // OpenCode's own compaction makes no difference to what stands in front of the chat.
    for id in ["msg_3", "msg_4"] {
        f.user(id, "And now?");
        let step = f.step(id, compacts()).await.unwrap();
        assert_eq!(step["history"], "app", "{step}");
        let head = json!([{"item": "insert", "id": "head", "role": "user",
            "texts": ["They greeted.", "Nothing is open."]}]);
        assert_eq!(step["head"], head, "{step}");
        f.row("own_1", "compaction", compacted(Value::Null));
    }
    let marker = f.answer("/own/marker", json!({"session_id": "ses_1"}));
    assert_eq!(marker.await, json!({}));
    assert_eq!(f.mc.calls_to("compaction.setup").len(), 1);
}

/// The person switches Magic Context off for a chat that it had summarized, and on again. OpenCode's
/// requests start with our marker then, which holds the summary, so nothing gets longer.
#[tokio::test]
async fn a_chat_goes_on_from_its_marker_when_magic_context_is_switched_off() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    f.reply("msg_2", "Hi.");
    f.user("msg_3", "What is left?");
    f.step("msg_3", json!({})).await.unwrap();
    f.view_after("msg_2");
    let large = || json!({"model": "large"});
    let step = f.step("msg_3", large()).await.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");
    f.reply("msg_4", "Nothing.");
    let wanted = f.wanted_marker("msg_4").await;
    let asked = json!({"session_id": "ses_1", "asked": true});
    let ours = f.answer("/own/marker", asked).await;
    f.row(&wanted, "compaction", compacted(ours["checkpoint"].clone()));

    let runner = &f.opened.runner;
    let record = runner.session(&f.asked.reference).unwrap().unwrap();
    let content = record.content.unwrap();
    let off = json!({"answer": "host_compacts", "head": false});
    *f.mc.setup_answer.lock().unwrap() = Some(off);
    f.user("msg_5", "And now?");
    open(runner, f.harness, content.clone(), 2).await;
    let step = f.step("msg_5", large()).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));

    *f.mc.setup_answer.lock().unwrap() = None;
    f.reply("msg_6", "Now this.");
    f.user("msg_7", "Go on.");
    open(runner, f.harness, content, 3).await;
    // The marker serves until Magic Context hands its view over, which it does at Setup.
    let step = f.step("msg_7", large()).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    let answer = f.hand_over(view(2, Some("msg_2"))).await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let step = f.step("msg_7", large()).await.unwrap();
    assert_eq!(step["view_version"], 2, "{step}");
    assert_eq!(planned(&step["plan"]).first().unwrap().0, "msg_3", "{step}");
}

/// The person can always compact a chat by hand. So Setup says that the app can also when it does
/// nothing by itself, and Magic Context may leave the chat to it.
#[tokio::test]
async fn setup_says_that_the_app_can_compact_whatever_it_does_by_itself() {
    let f = Fixture::new().await;
    f.managed();
    f.user("msg_1", "Hello.");
    let sized = json!({"context": 200_000});
    f.step("msg_1", sized).await.unwrap();
    let setups = f.mc.calls_to("compaction.setup");
    assert_eq!(setups[0]["params"]["host_can_compact"], true, "{setups:?}");
    let person = &f.opened.apps.person;
    assert_eq!(person.compacts(SESSION), Some(false));
    f.step("msg_1", json!({"compacts": true})).await.unwrap();
    assert_eq!(person.compacts(SESSION), Some(true));
    // Opened again, before its first request.
    person.closed(SESSION);
    person.note_opening(SESSION, false);
    assert_eq!(person.compacts(SESSION), Some(false));
}

#[test]
fn magic_context_plans_with_room_before_the_app_compacts() {
    // The reserved output already ends before that.
    let early = before_the_app(200_000, Some(64_000), Some(183_616));
    assert_eq!(early, (200_000, Some(64_000)));
    // The person set Pi to compact at 100,000 tokens.
    let set = before_the_app(200_000, Some(32_000), Some(100_000));
    assert_eq!(set, (132_000, Some(32_000)));
    // Half of a small window is the most that is reserved for the output.
    let small = before_the_app(32_000, Some(32_000), Some(12_000));
    assert_eq!(small, (24_000, Some(12_000)));
    assert_eq!(before_the_app(200_000, None, Some(1)), (200_000, None));
}

/// One in Pi, whose file the test writes.
struct PiFixture {
    chat: Chat,
    home: tempfile::TempDir,
}

impl std::ops::Deref for PiFixture {
    type Target = Chat;
    fn deref(&self) -> &Chat {
        &self.chat
    }
}

impl PiFixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("chat.jsonl");
        let content = ContentLocator::Pi {
            file: file.clone(),
            session: "ses_1".into(),
        };
        let store = || Ok(Store::Pi(PiChat::new(&file, "ses_1")));
        Self {
            chat: Chat::new(crate::pi_head::HARNESS, content, store).await,
            home,
        }
    }

    fn write(&self, line: Value) {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.home.path().join("chat.jsonl"))
            .unwrap();
        writeln!(file, "{line}").unwrap();
    }

    fn header(&self) {
        self.write(json!({"type": "session", "version": 3, "id": "ses_1",
            "timestamp": "2026-12-29T10:00:00.000Z", "cwd": "/place"}));
    }

    fn entry(&self, id: &str, parent: Option<&str>, more: Value) {
        let mut entry =
            json!({"id": id, "parentId": parent, "timestamp": "2026-12-29T10:00:01.000Z"});
        for (member, value) in more.as_object().unwrap() {
            entry[member] = value.clone();
        }
        self.write(entry);
    }

    fn user(&self, id: &str, parent: Option<&str>, text: &str) {
        let message = json!({"role": "user", "content": [{"type": "text", "text": text}],
            "timestamp": 1});
        self.entry(id, parent, json!({"type": "message", "message": message}));
    }

    fn reply(&self, id: &str, parent: &str, text: &str) {
        let none = json!({"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0});
        let usage = json!({"input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0,
            "totalTokens": 2, "cost": none});
        let message = json!({"role": "assistant", "content": [{"type": "text", "text": text}],
            "api": "probe", "provider": "probe", "model": "small", "stopReason": "stop",
            "timestamp": 2, "usage": usage});
        self.entry(
            id,
            Some(parent),
            json!({"type": "message", "message": message}),
        );
    }
}

#[tokio::test]
async fn a_new_pi_chat_has_no_file_until_its_first_reply() {
    let f = PiFixture::new().await;
    f.managed();
    let first = f.step("a1", json!({})).await.unwrap();
    assert_eq!(first["history"], "view", "{first}");
    assert_eq!(planned(&first["plan"]), []);
    f.header();
    f.user("a1", None, "Hello.");
    f.reply("a2", "a1", "Hi.");
    f.user("a3", Some("a2"), "And now?");
    let next = f.step("a3", json!({})).await.unwrap();
    assert_eq!(
        planned(&next["plan"]),
        [("a1", 1), ("a2", 2), ("a3", 3)].map(|(mid, tag)| (mid.to_owned(), vec![tag]))
    );
    assert_eq!(f.history_version(), 0);
}

#[tokio::test]
async fn going_back_in_a_pi_chat_and_hiding_an_entry_reach_the_index() {
    let f = PiFixture::new().await;
    f.managed();
    f.header();
    f.user("a1", None, "Hello.");
    f.reply("a2", "a1", "Hi.");
    f.user("a3", Some("a2"), "Try this.");
    f.reply("a4", "a3", "Done.");
    f.step("a4", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["a1", "a2", "a3", "a4"]);

    // The person goes back to the first reply and asks something else.
    f.user("b3", Some("a2"), "Try that.");
    f.reply("b4", "b3", "Done, too.");
    f.step("b4", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["a1", "a2", "b3", "b4"]);

    // An extension hides an earlier reply from the model.
    f.entry(
        "b5",
        Some("b4"),
        json!({"type": "context_edit", "targetId": "a2", "replacement": null}),
    );
    f.user("b6", Some("b5"), "Go on.");
    let step = f.step("b6", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["a1", "a2", "b3", "b4", "b6"]);
    let hidden = planned(&step["plan"])
        .into_iter()
        .find(|(mid, _)| mid == "a2");
    assert!(hidden.is_none_or(|(_, tags)| tags.is_empty()), "{step}");

    // The chat starts over from its first message.
    f.user("c1", None, "Something else.");
    f.step("c1", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["c1"]);
}

#[tokio::test]
async fn a_pi_file_that_is_gone_is_no_word_about_the_chat() {
    let f = PiFixture::new().await;
    f.managed();
    f.header();
    f.user("a1", None, "Hello.");
    f.reply("a2", "a1", "Hi.");
    f.step("a2", json!({})).await.unwrap();
    std::fs::remove_file(f.home.path().join("chat.jsonl")).unwrap();
    f.step("a2", json!({})).await.unwrap_err();
    assert_eq!(f.indexed(), ["a1", "a2"]);
}

#[tokio::test]
async fn pi_gets_the_marker_that_it_was_told_of() {
    let f = PiFixture::new().await;
    f.managed();
    f.header();
    f.user("a1", None, "Hello.");
    f.reply("a2", "a1", "Hi.");
    f.user("a3", Some("a2"), "What is left?");
    f.step("a3", json!({})).await.unwrap();
    f.view_after("a2");
    f.step("a3", json!({"model": "large"})).await.unwrap();
    f.reply("a4", "a3", "Nothing.");
    let wanted = f.wanted_marker("a4").await;
    let text = f
        .answer("/own/marker", json!({"session_id": "ses_1", "asked": true}))
        .await;
    assert_eq!(text["id"], wanted);
    f.entry(
        "a5",
        Some("a4"),
        json!({"type": "compaction", "summary": text["summary"],
        "firstKeptEntryId": text["keep"], "tokensBefore": 0,
        "details": {"cortexkit_checkpoint": text["checkpoint"], "thalamus_marker": wanted}}),
    );
    f.user("a6", Some("a5"), "Good.");
    let step = f.step("a6", json!({"model": "large"})).await.unwrap();
    assert_eq!(step["view_version"], 1, "{step}");
    let told = f.notice().await;
    assert_eq!(told.get("host_compacted_through"), None, "{told}");
    assert!(f.asked.live.wanted_marker().is_none());
    assert_eq!(f.indexed(), ["a1", "a2", "a3", "a4", "a6"]);
}

#[tokio::test]
async fn pis_own_compaction_stands_for_what_lies_before_the_entry_that_it_keeps() {
    let f = PiFixture::new().await;
    f.managed();
    f.mc.provides.lock().unwrap().push(REACHES_BACK.into());
    f.header();
    f.user("a1", None, "Hello.");
    f.reply("a2", "a1", "Hi.");
    f.user("a3", Some("a2"), "What is left?");
    f.reply("a4", "a3", "Nothing.");
    f.entry(
        "c1",
        Some("a4"),
        json!({"type": "compaction", "summary": "They greeted.",
            "firstKeptEntryId": "a3", "tokensBefore": 9}),
    );
    f.user("a5", Some("c1"), "Good.");
    let step = f.step("a5", json!({"compacts_at": 180_000})).await.unwrap();
    assert_eq!(step, json!({"history": "app", "guidance": null}));
    let setups = f.mc.calls_to("compaction.setup");
    let through = &setups[0]["params"]["host_compacted_through"];
    assert_eq!(through["mid"], "a2", "{setups:?}");
    assert_eq!(setups[0]["params"]["host_can_compact"], true, "{setups:?}");

    let answer = f.hand_over(view(1, Some("a2"))).await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let step = f.step("a5", json!({})).await.unwrap();
    let shown: Vec<_> = planned(&step["plan"])
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    assert_eq!(shown, ["a3", "a4", "a5"], "{step}");

    // The person goes back to where that compaction wasn't made yet.
    f.user("b3", Some("a2"), "Something else.");
    f.step("b3", json!({})).await.unwrap();
    assert_eq!(f.indexed(), ["a1", "a2", "b3"]);
    let told = f.notice().await;
    assert_eq!(told.get("host_compacted_through"), None, "{told}");
}
