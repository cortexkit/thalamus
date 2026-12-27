//! A chat that was lost and restored from its stream, or moved to another computer, against
//! the real agent: it goes on with the very request it would have sent without that.
use super::*;
use crate::agent_streams::journal::{ChatFolders, Column, Row, Stand};
use crate::agent_streams::round_trip::{for_agent_move, Listed, StreamMove, Streaming};
use crate::agent_streams::sources::Source;
use crate::antigravity::backup::REQUEST;
use crate::opencode2::runner_hosts::LiveHosts;

/// A request's `contents`, `tools` and system text, as sent.
#[derive(Clone, Debug, PartialEq)]
struct Sent {
    contents: String,
    tools: String,
    system: String,
}

impl Sent {
    /// The request with every occurrence of `from` as `to`.
    fn naming(&self, from: &str, to: &str) -> Self {
        let named = |text: &str| text.replace(from, to);
        Self {
            contents: named(&self.contents),
            tools: named(&self.tools),
            system: named(&self.system),
        }
    }
}

/// How `folder` reads in the JSON of a request: as the system spells it, and with the slashes
/// of a link. Windows spells it with backslashes, which JSON doubles, and [`planners`] leaves
/// out the `\\?\` that a resolved path starts with there.
fn as_sent(folder: &Path) -> [String; 2] {
    let folder = folder.display().to_string();
    let folder = folder.strip_prefix(r"\\?\").unwrap_or(&folder);
    let quoted = json!(folder).to_string();
    let quoted = quoted.trim_matches('"').to_owned();
    [quoted, folder.replace('\\', "/")]
}

/// `text` without the times the agent puts beside each prompt and into its notice after a
/// restart, which no two runs share. The agent writes them in the computer's own time zone:
/// a `Z` in UTC, the distance to it elsewhere.
fn without_time(text: &str) -> String {
    const LENGTH: usize = "2026-01-01T00:00:00".len();
    let mut text = text.to_owned();
    for time in ["The current local time is: ", "[Message] timestamp="] {
        let mut out = String::new();
        let mut rest = text.as_str();
        while let Some((before, after)) = rest.split_once(time) {
            out.push_str(before);
            out.push_str(time);
            let zone = match after.as_bytes()[LENGTH] {
                b'Z' => 1,
                b'+' | b'-' => "+00:00".len(),
                _ => panic!("no time zone: {}", &after[..LENGTH + 1]),
            };
            rest = &after[LENGTH + zone..];
        }
        text = out + rest;
    }
    text
}

/// The planner requests after line `from` of the stand-in's log, each path without the
/// `\\?\` that Windows puts in front of a resolved one.
fn planners(rig: &Rig, from: usize) -> Vec<Sent> {
    #[derive(serde::Deserialize)]
    struct Envelope {
        request: Request,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Request {
        contents: Box<RawValue>,
        tools: Option<Box<RawValue>>,
        system_instruction: Option<Box<RawValue>>,
    }
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .skip(from)
        .filter_map(|line| serde_json::from_str::<Envelope>(line).ok())
        .filter_map(|line| {
            Some(Sent {
                contents: without_time(line.request.contents.get()),
                tools: line.request.tools?.get().to_owned(),
                system: line.request.system_instruction?.get().to_owned(),
            })
        })
        .map(|sent: Sent| sent.naming(r"\\\\?\\", ""))
        .collect()
}

fn logged(rig: &Rig) -> usize {
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .count()
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        let target = to.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &target);
        } else if kind.is_file() {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// The chat's files and the module's store as they are while no module runs, to go back to.
struct Saved {
    chats: PathBuf,
    store: PathBuf,
}

impl Rig {
    fn save(&self, name: &str) -> Saved {
        let folder = self.root.join(format!("saved-{name}"));
        copy_tree(&self.root.join(HARNESS), &folder.join("chats"));
        std::fs::create_dir(folder.join("store")).unwrap();
        let store = folder.join("store/store.db");
        self.store
            .with_conn(|conn| {
                conn.execute("VACUUM INTO ?1", [store.to_str().unwrap()])
                    .map(drop)
            })
            .unwrap();
        Saved {
            chats: folder.join("chats"),
            store,
        }
    }

    fn go_back(&mut self, saved: &Saved) {
        std::fs::remove_dir_all(self.root.join(HARNESS)).unwrap();
        copy_tree(&saved.chats, &self.root.join(HARNESS));
        (self.store, self.ledger) = crate::tests::open(&saved.store);
        // The chats are as old as this copy, so its sessions aren't behind their harness, as
        // those of a restored store can be, and need no repair before a move.
        self.store
            .with_conn(|conn| {
                conn.execute("DELETE FROM high_water_affected", [])
                    .map(drop)
            })
            .unwrap();
    }

    fn change_plan_text(&self, text: &str) -> Value {
        self.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), text.into());
        let mut plan = plan();
        plan["system_text_items"][0]["params"]["role"] = json!("changed");
        plan
    }

    fn echo_a_picture(&self, png: &[u8]) {
        use base64::Engine as _;
        let data = base64::engine::general_purpose::STANDARD.encode(png);
        self.provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            json!({"content":[
                {"type":"text","text":"ECHO_RECOVERED"},
                {"type":"image","mimeType":"image/png","data":data},
            ]}),
        );
    }
}

async fn turn(module: &Module, binding: &crate::runner::Binding, id: &str, prompt: &str) {
    let run = module
        .start_run_with(binding, json!({"send_id": id, "prompt": prompt}))
        .await;
    let ended = settle(&module.runner, binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
}

const CHANGED: &str = "The plan text that applies since the second turn.";

/// Three turns: one that makes the chat, one whose tool answers with a picture, and one
/// after the plan's text changed. Answers the chat's folder and conversation.
async fn chat(rig: &Rig, module: &Module, binding: &crate::runner::Binding) -> (PathBuf, Uuid) {
    module
        .start_run(binding, "first", "ANTIGRAVITY_TOOL_CASE")
        .await;
    let reference = binding.session_ref().unwrap();
    let head = module.runner.session(&reference).unwrap().unwrap();
    assert!(!head.expired_at.is_some());
    settle_all(module, binding).await;
    rig.echo_a_picture(&picture(300));
    turn(module, binding, "picture", "ANTIGRAVITY_STREAMED_TOOL show").await;
    let plan = rig.change_plan_text(CHANGED);
    module
        .call(
            binding,
            "session.refresh",
            json!({"plan":plan,"policy":"immediately","generation":1,"required":false}),
        )
        .await;
    turn(module, binding, "changed", "Go on under the changed plan.").await;
    let session = module.host.open_session(&reference).unwrap();
    (session.folder.clone(), session.native)
}

/// Wait until the session's run is over.
async fn settle_all(module: &Module, binding: &crate::runner::Binding) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let head = module.call(binding, "session.head", json!({})).await;
            if head["active_run"].is_null()
                && head["pending_runs"].as_array().is_none_or(Vec::is_empty)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the first turn never ended");
}

async fn messages(module: &Module, binding: &crate::runner::Binding) -> Vec<Value> {
    module.call(binding, "session.read", json!({})).await["messages"]
        .as_array()
        .unwrap()
        .clone()
}

fn hosts(host: &Arc<AntigravityHost>) -> Arc<LiveHosts> {
    Arc::new(LiveHosts {
        opencode2: None,
        claude_code_version: None,
        journals: Some(host.clone()),
    })
}

/// Every row of the chat's database, as SQL literals. The data of the newest model request are
/// given as `newest`, if that is set: the stream leaves out of them what the agent takes out at
/// the next request ([`shortened`]).
fn dump(file: &Path, newest: Option<&[u8]>) -> Vec<String> {
    let db = rusqlite::Connection::open(file).unwrap();
    if let Some(newest) = newest {
        db.execute("CREATE TEMP TABLE newest(data)", []).unwrap();
        db.execute("INSERT INTO temp.newest VALUES (?1)", [newest])
            .unwrap();
    }
    let tables: Vec<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut all = Vec::new();
    for table in tables {
        let columns: Vec<String> = db
            .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|name| match (table.as_str(), name.unwrap()) {
                ("gen_metadata", name) if name == "data" && newest.is_some() => {
                    "quote(CASE WHEN idx=(SELECT max(idx) FROM gen_metadata)
                        THEN (SELECT data FROM temp.newest) ELSE data END)"
                        .into()
                }
                (_, name) => format!("quote(\"{name}\")"),
            })
            .collect();
        let mut query = db
            .prepare(&format!(
                "SELECT {} FROM \"{table}\" ORDER BY 1",
                columns.join("||','||")
            ))
            .unwrap();
        let rows = query.query_map([], |row| row.get::<_, String>(0)).unwrap();
        all.extend(rows.map(|row| format!("{table}: {}", row.unwrap())));
    }
    all
}

/// The number and the data of the newest model request.
fn newest_request(db: &rusqlite::Connection) -> (i64, Vec<u8>) {
    db.query_row(
        "SELECT idx, data FROM gen_metadata ORDER BY idx DESC LIMIT 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

/// What the stream takes of `request`, the data of the chat's newest model request.
fn shortened(module: &Module, reference: &str, request: &[u8]) -> Vec<u8> {
    let locator = module.runner.recorded_content_locator(reference).unwrap();
    let source = Source::of(&locator.unwrap()).unwrap().0;
    let row = Row {
        key: crate::agent_streams::journal::Key::Number(0),
        columns: vec![("data".into(), Column::Blob(request.into()))],
    };
    let rules = module.host.rules(&source).unwrap();
    let short = rules.shorten("gen_metadata", &row).unwrap();
    let Some(Column::Blob(short)) = short.get("data") else {
        unreachable!("the row keeps its column");
    };
    short.clone()
}

/// Compare without printing a request, whose text would fill the log.
fn assert_same(what: &str, found: &[Sent], wanted: &[Sent]) {
    assert_eq!(found.len(), wanted.len(), "{what}: the number of requests");
    for (n, (found, wanted)) in found.iter().zip(wanted).enumerate() {
        for (part, found, wanted) in [
            ("contents", &found.contents, &wanted.contents),
            ("tools", &found.tools, &wanted.tools),
            ("system text", &found.system, &wanted.system),
        ] {
            let at = found.bytes().zip(wanted.bytes()).position(|(a, b)| a != b);
            let around = |text: &str| {
                let at = at.unwrap_or(text.len().min(found.len().min(wanted.len())));
                String::from_utf8_lossy(
                    &text.as_bytes()[at.saturating_sub(80)..(at + 160).min(text.len())],
                )
                .into_owned()
            };
            assert!(
                found == wanted,
                "{what}: request {n} has other {part}, from byte {at:?}:\n  {}\n  {}",
                around(found),
                around(wanted)
            );
        }
    }
}

/// The chat's folder is lost and restored from the stream. The agent goes on, and its next
/// request is byte for byte the one it would have sent without the loss: under the plan text
/// in effect, although the chat started with another. The picture is back in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_a_restored_chat_sends_the_request_it_would_have_sent() {
    let mut rig = Rig::new();
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let module = rig.start().await;
    let (folder, native) = chat(&rig, &module, &binding).await;
    let listed = Listed::new(&module.runner, &[&reference]);
    let mut streaming = Streaming::start(listed.clone(), hosts(&module.host));
    streaming.settle().await;
    let read = messages(&module, &binding).await;
    let journal = history::path(&process::home(&folder), native);
    let newest = newest_request(&rusqlite::Connection::open(&journal).unwrap());
    let short = shortened(&module, &reference, &newest.1);
    assert!(short.len() < newest.1.len(), "nothing was left out");
    let decoder = module.host.decoder().await.unwrap().1;
    module.stop().await;
    let layouts: Vec<u64> = std::fs::read_dir(rig.root.join(HARNESS).join("step-layouts"))
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .collect();
    eprintln!("the saved step layouts take {layouts:?} bytes");
    let saved = rig.save("before");
    let before = dump(&journal, Some(&short));
    let pictures = process::home(&folder).join(format!(
        ".gemini/antigravity-cli/brain/{native}/.system_generated/steps"
    ));
    let find = || -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = std::fs::read_dir(&pictures)
            .into_iter()
            .flatten()
            .map(|step| step.unwrap().path().join("media_0.png"))
            .filter(|file| file.exists())
            .collect();
        found.sort();
        found
    };
    let shown = find();
    assert!(
        !shown.is_empty(),
        "the agent put no picture beside its journal"
    );

    let ask = "ANTIGRAVITY_TOOL_CASE what comes next?";
    let from = logged(&rig);
    let module = rig.start().await;
    turn(&module, &binding, "next", ask).await;
    module.stop().await;
    let control = planners(&rig, from);
    assert!(control[0].system.contains(CHANGED));
    assert!(!control[0].system.contains(SYSTEM));
    // The agent itself leaves the same of that request once it has sent the next one.
    let left: Vec<u8> = rusqlite::Connection::open(&journal)
        .unwrap()
        .query_row(
            "SELECT data FROM gen_metadata WHERE idx=?1",
            [newest.0],
            |row| row.get(0),
        )
        .unwrap();
    let ordered = |request: &[u8]| decoder.with_ordered_maps(REQUEST, request).unwrap();
    assert!(
        ordered(&left) == ordered(&short),
        "the agent left another request"
    );

    rig.go_back(&saved);
    std::fs::remove_dir_all(&folder).unwrap();
    let module = rig.start().await;
    listed.set_runner(&module.runner);
    streaming
        .restore_with(&reference, None, Some(module.host.clone()))
        .await;
    assert_eq!(dump(&journal, None), before);
    assert_eq!(find(), shown);
    for file in shown {
        assert_eq!(std::fs::read(file).unwrap(), picture(300));
    }
    assert_eq!(messages(&module, &binding).await, read);
    let from = logged(&rig);
    turn(&module, &binding, "next", ask).await;
    module.stop().await;
    assert_same("after the restore", &planners(&rig, from), &control);
}

/// The chat moves to a second module that has its own folders. Its next request is the one
/// the first would have sent, but for the folder the agent works in, and its old messages
/// are read there with the layout the stream brought, although the program that wrote them
/// was never on that computer.
async fn moves(mut from: Rig, to: Rig, follows_folder: bool) {
    let mut source = for_agent_move(from.binding());
    let target = for_agent_move(to.binding());
    let reference = source.session_ref().unwrap();
    let module = from.start().await;
    let (folder, native) = chat(&from, &module, &source).await;
    if follows_folder {
        let before = messages(&module, &source).await;
        let prior = planners(&from, 0)
            .pop()
            .expect("there was a request before the rename");
        let moved = source
            .project_root()
            .unwrap()
            .with_file_name("renamed-project");
        std::fs::rename(source.project_root().unwrap(), &moved).unwrap();
        source.set_folder(&moved);
        source.stamp.as_mut().unwrap().scope_epoch += 1;
        module.runner.set_follows_folder(true);
        let at = logged(&from);
        turn(
            &module,
            &source,
            "renamed",
            "The project moved on this computer.",
        )
        .await;
        let record = module.runner.session(&reference).unwrap().unwrap();
        assert_eq!(record.project_root, moved.to_str().unwrap());
        let after = messages(&module, &source).await;
        assert!(after.starts_with(&before));
        let next = planners(&from, at).into_iter().next().unwrap();
        let prefix = prior.contents.strip_suffix(']').unwrap();
        assert!(
            next.contents.starts_with(prefix),
            "earlier request contents changed"
        );
    }
    let read = messages(&module, &source).await;
    let Some(ContentLocator::Antigravity {
        version, sha256, ..
    }) = module.runner.recorded_content_locator(&reference).unwrap()
    else {
        panic!("the chat has no step journal");
    };
    let journal = history::path(&process::home(&folder), native);
    let newest = newest_request(&rusqlite::Connection::open(&journal).unwrap());
    let short = shortened(&module, &reference, &newest.1);
    module.stop().await;
    let saved = from.save("before-the-move");
    let before = dump(&journal, Some(&short));
    let ask = "ANTIGRAVITY_TOOL_CASE what comes after the move?";
    let at = logged(&from);
    let module = from.start().await;
    turn(&module, &source, "after", ask).await;
    module.stop().await;
    let control = planners(&from, at);

    from.go_back(&saved);
    let module = from.start().await;
    let cut = StreamMove::export_with_hosts(
        &module.runner,
        &reference,
        None,
        "antigravity-session",
        hosts(&module.host),
        true,
    )
    .await;
    module.stop().await;

    let there = to.start().await;
    there.runner.set_move_receiver(
        crate::agent_data::receive::Receiver::new(
            &to.root,
            cut.receiver_door(),
            Arc::new(crate::agent_data::receive::TestInventory {
                roots: vec![crate::agent_data::receive::test_root(
                    target.project_root().unwrap(),
                    "bound",
                )],
                resolves: "the-project",
            }),
            None,
        )
        .with_chats(Some(there.host.clone())),
    );
    cut.receive_step(&there.runner, "import").await;
    cut.receive_step(&there.runner, "activate").await;
    let place = to.root.join(HARNESS).join(native.to_string());
    let moved = history::path(&process::home(&place), native);
    assert_eq!(dump(&moved, None), before);

    // Forget what this process knows of the program, as another computer never knew it.
    descriptor::forget(&sha256);
    let old = history::reader(
        &moved,
        Path::new("/gone"),
        &version,
        &sha256,
        crate::neutral::antigravity::StepNames::plain(),
    )
    .unwrap();
    let old = old.transcript_after(None).unwrap().unwrap();
    let shown: Vec<&str> = read
        .iter()
        .filter_map(|message| message["id"].as_str().or(message["mid"].as_str()))
        .collect();
    assert!(!shown.is_empty());
    for id in shown {
        assert!(old.iter().any(|row| row["id"] == id), "{id} isn't read");
    }

    let plan = to.change_plan_text(CHANGED);
    to.echo_a_picture(&picture(300));
    let started = there
        .call(
            &target,
            "harness.host_start",
            json!({"send_id":"start-moved","plan":plan,
                "model":{"provider":"google","model":AGENT_MODEL}}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    there
        .call(
            &target,
            "session.adopt",
            json!({"send_id":"adopt-moved","plan":plan}),
        )
        .await;
    // The runs that ended on the first computer have no record here, so no message is known as
    // the last of its run, whatever the harness.
    let but_the_last = |messages: Vec<Value>| -> Vec<Value> {
        let each = messages.into_iter().map(|mut message| {
            if let Some(run) = message["run"].as_object_mut() {
                run.remove("final");
            }
            message
        });
        each.collect()
    };
    assert_eq!(
        but_the_last(messages(&there, &target).await),
        but_the_last(read)
    );
    let at = logged(&to);
    turn(&there, &target, "after", ask).await;
    there.stop().await;
    let (here, away) = (as_sent(&folder), as_sent(&place));
    // The agent lists the folder it works in now beside the one its journal names, in either
    // order.
    let one = format!("- {}\\n", as_sent(&process::cwd(&folder))[0]);
    let both = format!("{one}{one}");
    let sent: Vec<Sent> = planners(&to, at)
        .iter()
        .map(|sent| {
            let sent = sent.naming(&away[0], &here[0]);
            let sent = sent.naming(&away[1], &here[1]);
            assert_eq!(
                sent.system.matches(&both).count(),
                1,
                "{both:?} isn't in the system text: {:?}",
                sent.system
                    .split("\\n")
                    .filter(|line| line.contains("workspace") || line.starts_with("- "))
                    .collect::<Vec<_>>()
            );
            sent.naming(&both, &one)
        })
        .collect();
    let releases_differ = from.config.version != to.config.version;
    if releases_differ {
        // Another release writes its own system text and tools around the plan's.
        let contents = |sent: &[Sent]| -> Vec<Sent> {
            let alone = sent.iter().map(|sent| Sent {
                contents: sent.contents.clone(),
                tools: String::new(),
                system: String::new(),
            });
            alone.collect()
        };
        assert_same(
            "after the move to a newer release",
            &contents(&sent),
            &contents(&control),
        );
        assert!(sent[0].system.contains(CHANGED) && !sent[0].system.contains(SYSTEM));
    } else {
        assert_same("after the move", &sent, &control);
    }
    let picture_there = process::home(&place).join(format!(
        ".gemini/antigravity-cli/brain/{native}/.system_generated/steps"
    ));
    let found: Vec<Vec<u8>> = std::fs::read_dir(picture_there)
        .unwrap()
        .filter_map(|step| std::fs::read(step.unwrap().path().join("media_0.png")).ok())
        .collect();
    assert!(found.contains(&picture(300)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_a_moved_chat_goes_on_with_the_same_request() {
    moves(Rig::new(), Rig::new(), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_follows_folder_then_moves_to_another_computer() {
    moves(Rig::new(), Rig::new(), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs two pinned Antigravity releases in THALAMUS_ANTIGRAVITY_BIN and THALAMUS_ANTIGRAVITY_OTHER_BIN, the module image and python3"]
async fn real_antigravity_a_chat_of_an_older_release_moves_to_a_newer_one() {
    let (mut older, mut newer) = (Rig::new(), Rig::new());
    let other = Config {
        executable: PathBuf::from(
            std::env::var_os("THALAMUS_ANTIGRAVITY_OTHER_BIN")
                .expect("set THALAMUS_ANTIGRAVITY_OTHER_BIN to the other pinned executable"),
        )
        .canonicalize()
        .unwrap(),
        version: std::env::var("THALAMUS_ANTIGRAVITY_OTHER_VERSION").unwrap(),
        gateway: true,
    };
    if other.version < older.config.version {
        older.config = other;
    } else {
        newer.config = other;
    }
    assert!(older.config.version < newer.config.version);
    moves(older, newer, false).await;
}

/// The computer of a chat is lost, and its store comes back on a computer whose user has
/// another home folder and no agent installed yet. The store is older than the chat's stream.
/// The chat waits for its folder and comes back whole in this computer's places. It goes on
/// there once the agent is installed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_a_chat_comes_back_on_another_computer() {
    use crate::agent_streams::round_trip::{
        back_up_store, backed_up, comes_back_on_another_computer, whole_chat, NewComputer,
    };

    let old = Rig::new();
    let mut new = Rig::new();
    let there = old.binding();
    let reference = there.session_ref().unwrap();
    let module = old.start().await;
    let first = json!({"send_id":"first", "prompt":"ANTIGRAVITY_TOOL_CASE", "plan":plan(),
        "model":{"provider":"google","model":AGENT_MODEL}, "retention_policy":backed_up()});
    let run = module.start_run_with(&there, first).await;
    let ended = settle(&module.runner, &there, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let copy = new.root.join("restored");
    back_up_store(&old.root, &copy);
    turn(&module, &there, "tool", "ANTIGRAVITY_STREAMED_TOOL show").await;
    turn(&module, &there, "words", "Please keep these words.").await;
    let listed = Listed::new(&module.runner, &[&reference]);
    let mut streaming = Streaming::start(listed, hosts(&module.host));
    streaming.settle().await;
    streaming.stop();
    let said = whole_chat(&module.runner, &there).await;
    let session = module.host.open_session(&reference).unwrap();
    let native = session.native;
    let journal = history::path(&process::home(&session.folder), native);
    let newest = newest_request(&rusqlite::Connection::open(&journal).unwrap());
    let short = shortened(&module, &reference, &newest.1);
    let before = dump(&journal, Some(&short));
    drop(session);
    let record = module.runner.session(&reference).unwrap().unwrap();
    let Some(ContentLocator::Antigravity { sha256, .. }) = &record.content else {
        panic!("the chat has no step journal");
    };
    module.stop().await;
    drop(old);
    descriptor::forget(sha256);

    (new.store, new.ledger) = crate::tests::open(&copy.join("store.db"));
    let here = new.binding();
    let installed = new.config.clone();
    new.config.executable = new.root.join("not-installed");
    let module = new.start().await;
    let computer = NewComputer {
        opencode2: None,
        journals: Some(module.host.clone()),
    };
    comes_back_on_another_computer(
        &module.runner,
        &here,
        &streaming.door,
        &computer,
        &record.project_root,
    )
    .await;
    let place = new.root.join(HARNESS).join(native.to_string());
    let journal = history::path(&process::home(&place), native);
    let record = module.runner.session(&reference).unwrap().unwrap();
    let Some(ContentLocator::Antigravity { file, .. }) = &record.content else {
        panic!("the chat has no step journal");
    };
    assert_eq!(*file, journal);
    assert_eq!(dump(&journal, None), before);
    assert_eq!(whole_chat(&module.runner, &here).await, said);
    assert_eq!(logged(&new), 0, "nothing was sent to the model");
    module.stop().await;

    new.config = installed;
    let module = new.start().await;
    module.runner.background_recovery().await;
    assert_eq!(whole_chat(&module.runner, &here).await, said);
    turn(&module, &here, "next", "What comes on this computer?").await;
    module.stop().await;
    let sent = planners(&new, 0);
    let request = &sent.last().unwrap().contents;
    for text in [
        "ANTIGRAVITY_TOOL_CASE",
        "ANTIGRAVITY_STREAMED_TOOL show",
        "Please keep these words.",
        "What comes on this computer?",
    ] {
        assert!(request.contains(text), "{text}: {request}");
    }
}

/// A chat that was switched here from another harness starts with a marker instead of a plan
/// text, and its calls name another conversation than its own. Both come from what the
/// stream holds: restored without them the agent isn't started at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_a_restored_chat_from_another_harness_keeps_its_marker_and_root() {
    use std::io::{Seek, Write};
    const REFERENCE: &str = "0123456789abcdef0123456789abcdef";
    let rig = Rig::new();
    let module = rig.start().await;
    let id = Uuid::new_v4();
    let mut steps = tempfile::tempfile().unwrap();
    for n in 0..4 {
        let step = crate::runner::move_hosts::AntigravityStep::Prompt {
            text: format!("Words {n} from the other harness."),
            media: Vec::new(),
            at_ms: 1_700_000_000_000,
        };
        writeln!(steps, "{}", serde_json::to_string(&step).unwrap()).unwrap();
    }
    steps.rewind().unwrap();
    let model = OpenModel {
        provider: "google".into(),
        id: AGENT_MODEL.into(),
    };
    module.host.publish_moved(id, &model, steps).await.unwrap();
    let program = module.host.program().await.map_err(String::from).unwrap();
    let place = module.host.root.join(id.to_string());
    let journal = history::path(&process::home(&place), id);
    let before = dump(&journal, None);
    let source = Source::Journal {
        file: journal.clone(),
        native: id.to_string(),
        program: crate::agent_streams::sources::Program {
            executable: program.path.clone(),
            version: program.version.clone(),
            sha256: program.sha256.clone(),
        },
    };
    let mut streaming = Streaming::of_head(
        crate::agent_streams::producer::Head {
            session_ref: REFERENCE.into(),
            harness: HARNESS.into(),
            native: id.to_string(),
            source,
            project_root: String::new(),
            last_activity: 1,
        },
        hosts(&module.host),
    );
    streaming.settle().await;
    std::fs::remove_dir_all(&place).unwrap();
    streaming
        .restore_with(REFERENCE, None, Some(module.host.clone()))
        .await;
    assert_eq!(dump(&journal, None), before);
    let mut launch: Launch = serde_json::from_value(json!({
        "project_root": "/p", "open_id": Uuid::new_v4(), "native_id": id.to_string(),
        "session_ref": REFERENCE, "model": {"provider":"google","id":AGENT_MODEL},
    }))
    .unwrap();
    launch.open_surface = Some(crate::runner::host::OpenSurface {
        generation: 0,
        system_text: Some("The plan in effect.".into()),
        tools: Vec::new(),
        pre_tool_wait_ms: Default::default(),
    });
    let launched = module
        .host
        .launch("switched", &launch, None)
        .await
        .unwrap_or_else(|refused| panic!("{refused}"));
    let session = module.host.open_session(REFERENCE).unwrap();
    let live = session.live.lock().await.clone().unwrap();
    assert_eq!(live.start_text, AntigravityHost::moved_marker(id));
    let ready = live.gate.ready.get().unwrap();
    assert_eq!(ready.native, id.to_string());
    assert_ne!(
        ready.root, ready.native,
        "the root of the switched chat is lost"
    );
    drop((launched, live, session));
    module.stop().await;
}

/// Before each start the module saves every step whole, and the agent then empties old ones.
/// What the stream takes for an emptied step is the row as the agent first stored it, in
/// every column; and emptying a step the stream has sends nothing for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_emptied_steps_are_streamed_as_they_were_stored() {
    use crate::antigravity::steps;
    use crate::runner::move_hosts::AntigravityStep;
    let rig = Rig::new();
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let module = rig.start().await;
    let run = module
        .start_run(&binding, "seed", "ANTIGRAVITY_TOOL_CASE")
        .await;
    let ended = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let session = module.host.open_session(&reference).unwrap();
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop(session);
    module.stop().await;
    let mut agent = rusqlite::Connection::open(&file).unwrap();
    let tx = agent.transaction().unwrap();
    let first: i64 = tx
        .query_row("SELECT max(idx)+1 FROM steps", [], |row| row.get(0))
        .unwrap();
    for n in 0..3300 {
        let text = format!("{n:08} {}", "sample words ".repeat(630));
        let at_ms = 1_700_000_000_000 + n as u64 * 1000;
        let step = if n % 2 == 0 {
            AntigravityStep::Prompt {
                text,
                media: Vec::new(),
                at_ms,
            }
        } else {
            AntigravityStep::Model {
                text,
                calls: Vec::new(),
                at_ms,
            }
        };
        let row = steps::encode(&decoder, &step).unwrap();
        tx.execute(
            "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, step_payload)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            rusqlite::params![
                first + n,
                row.kind as i64,
                row.status as i64,
                row.metadata,
                row.payload
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    drop(agent);
    let whole = step_rows(&file);
    let module = rig.start().await;
    let listed = Listed::new(&module.runner, &[&reference]);
    let mut streaming = Streaming::start(listed, hosts(&module.host));
    streaming.settle().await;
    let sent = streaming.door.stream(&reference).1.len();
    module.runner.background_recovery().await;
    let run = module
        .start_run(&binding, "long", "Please list the labels.")
        .await;
    let ended = settle(&module.runner, &binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    streaming.settle().await;

    let source = Source::of(
        &module
            .runner
            .recorded_content_locator(&reference)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
    .0;
    let rules = module.host.rules(&source).unwrap();
    let mut emptied = 0;
    for mut row in step_rows(&file) {
        let was = whole.iter().find(|was| was.key == row.key);
        if row.get("status") != Some(&Column::Integer(5)) {
            continue;
        }
        emptied += 1;
        assert_eq!(rules.stand(&mut row).unwrap(), Stand::Finished);
        assert!(Some(&row) == was, "step {} isn't as it was stored", row.key);
    }
    assert!(emptied > 50, "the agent emptied only {emptied} steps");
    let mut decoder = crate::agent_streams::frame::Decoder::new(sent as u64);
    let later = decoder
        .feed(&streaming.door.stream(&reference).1[sent..])
        .unwrap();
    assert!(!later.is_empty());
    for frame in later {
        let put: Value = serde_json::from_slice(&frame.payload).unwrap();
        if put["table"] == "steps" {
            assert!(
                put["key"].as_i64().unwrap() >= first + 3300,
                "emptying step {} was sent",
                put["key"]
            );
        }
    }
    module.stop().await;
}

fn step_rows(file: &Path) -> Vec<Row> {
    let db = rusqlite::Connection::open(file).unwrap();
    let mut query = db.prepare("SELECT * FROM steps ORDER BY idx").unwrap();
    let names: Vec<String> = query.column_names().map(str::to_owned).collect();
    query
        .query_map([], |row| {
            Ok(Row {
                key: crate::agent_streams::journal::Key::Number(row.get(0)?),
                columns: names
                    .iter()
                    .enumerate()
                    .map(|(at, name)| Ok((name.clone(), row.get(at)?)))
                    .collect::<rusqlite::Result<_>>()?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A PNG picture of `side` pixels each way that no compression makes smaller.
fn picture(side: usize) -> Vec<u8> {
    fn crc(bytes: &[u8]) -> u32 {
        !bytes.iter().fold(!0u32, |crc, byte| {
            (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
                if crc & 1 == 1 {
                    (crc >> 1) ^ 0xedb8_8320
                } else {
                    crc >> 1
                }
            })
        })
    }
    let chunk = |kind: &[u8], data: &[u8]| {
        let body = [kind, data].concat();
        [
            &(data.len() as u32).to_be_bytes()[..],
            &body,
            &crc(&body).to_be_bytes(),
        ]
        .concat()
    };
    let mut seed = 7u32;
    let mut noise = || {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (seed >> 24) as u8
    };
    let raw: Vec<u8> = (0..side)
        .flat_map(|_| {
            let row: Vec<u8> = (0..side * 3).map(|_| noise()).collect();
            std::iter::once(0).chain(row)
        })
        .collect();
    // Stored, not compressed.
    let mut packed = vec![0x78, 0x01];
    let mut blocks = raw.chunks(65_535).peekable();
    while let Some(block) = blocks.next() {
        packed.push(u8::from(blocks.peek().is_none()));
        packed.extend((block.len() as u16).to_le_bytes());
        packed.extend((!(block.len() as u16)).to_le_bytes());
        packed.extend(block);
    }
    let (a, b) = raw.iter().fold((1u32, 0u32), |(a, b), byte| {
        let a = (a + u32::from(*byte)) % 65_521;
        (a, (b + a) % 65_521)
    });
    packed.extend(((b << 16) | a).to_be_bytes());
    let size = (side as u32).to_be_bytes();
    let header = [&size[..], &size, &[8, 2, 0, 0, 0]].concat();
    [
        b"\x89PNG\r\n\x1a\n".to_vec(),
        chunk(b"IHDR", &header),
        chunk(b"IDAT", &packed),
        chunk(b"IEND", &[]),
    ]
    .concat()
}
