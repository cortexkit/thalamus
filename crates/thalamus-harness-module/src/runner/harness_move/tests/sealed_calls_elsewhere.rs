//! Chats that go to another module's runner and come back from it, as packages over a route.
//! A stand-in for that runner serves the pages as the contract says.
use super::super::border::numbers;
use super::packaged::list_of;
use super::*;
use crate::runner::harness_move::{PackageRoute, PackageSource, PageError};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::harness_move::{Decoder, Encoder, Entry, Header};
use std::time::Duration;
use thalamus_harness_archive::{part_folders, HARNESSES, MODEL_RUNNER};

const PAGE: &str = "harness_move.package_page";
const MEDIA_PAGE: &str = "harness_move.media_page";
const EXPORT: &str = "harness_move.export";
const IMPORT: &str = "harness_move.import";
const LEAVE: &str = "sealed_history.leave";
/// The name of the chat's session at the other runner.
const THEIR_SESSION: &str = "ses_Their own-name:7";
/// Fewer bytes than are asked for, so that every package has several pages.
const PAGE_BYTES: usize = 3_000;

/// A tool result can end the imported turn, but only when the package
/// proves that every call ended and identifies the same finished turn.
#[tokio::test]
async fn a_final_tool_result_needs_a_complete_exchange() {
    for case in [
        "finished",
        "not-final",
        "other-turn",
        "no-turn",
        "running",
        "duplicate",
        "unpaired",
    ] {
        let (mut world, rig, original) = from_there(Shape::Opencode2).await;
        let (header, _) = decoded(&made_by_hand(&original).bytes);
        let mut header = json!(header);
        let border = header["sealed"]["parts"][0]["through"]["ordinal"]
            .as_u64()
            .unwrap();
        header["through"] = json!({"mid":"result","source_entry":border+3});
        header["entries"] = json!(3);
        header["media"] = json!({"count":0,"bytes":0});
        let run = json!({"run_id":"turn","episode":"turn","final":false});
        let user = json!({"source_entry":border+1,"source_mid":"prompt","role":"user",
            "parts":[{"id":"p","kind":"text","text":"Check this."}],"facts":{"written_at":101,"run":run}});
        let tool = json!({"kind":"tool","id":"c","call_id":"check-1","name":"check","input":{},
            "status":"completed","output_format":"text","output":"Checked.","output_bytes":8,
            "result_entry":border+3,"result_index":0});
        let mut reply = json!({"source_entry":border+2,"source_mid":"reply","role":"assistant",
            "parts":[{"id":"p","kind":"text","text":"Checking."},tool],"facts":{"written_at":102,"run":run}});
        let mut result = json!({"source_entry":border+3,"source_mid":"result","role":"tool","parts":[],
            "facts":{"written_at":103,"run":run}});
        result["facts"]["run"]["final"] = json!(true);
        match case {
            "not-final" => result["facts"]["run"]["final"] = json!(false),
            "other-turn" => result["facts"]["run"]["run_id"] = json!("other"),
            "no-turn" => {
                result["facts"].as_object_mut().unwrap().remove("run");
            }
            "running" => reply["parts"][1]["status"] = json!("running"),
            "duplicate" => {
                let mut other = tool;
                other["id"] = json!("other");
                other["result_index"] = json!(1);
                other["output"] = json!("Checked again.");
                other["output_bytes"] = json!(14);
                reply["parts"].as_array_mut().unwrap().push(other);
            }
            "unpaired" => reply["parts"][1]["result_entry"] = json!(border + 4),
            "finished" => {}
            _ => unreachable!(),
        }
        let package = Package {
            bytes: format!("{header}\n{user}\n{reply}\n{result}\n").into_bytes(),
            media: BTreeMap::new(),
        };
        let request = serve_theirs(&world, package, case, OPENCODE2);
        let route = import_route(&rig, case, OPENCODE2);
        let answer = call(&rig.runner, &route, IMPORT, request).await;
        if !matches!(case, "finished" | "duplicate") {
            // The coordinator knows the contract's codes, and no others end the import for it.
            let refusal = answer.unwrap_err();
            assert_eq!(
                refusal.code, "harness_move_package_invalid",
                "{case}: {refusal:?}"
            );
            continue;
        }
        let imported = answer.unwrap();
        let (intent, _) = rig
            .runner
            .test_staged_at(imported["session_ref_new"].as_str().unwrap())
            .unwrap();
        let list = list_of(&world, &intent);
        cortexkit_role_compaction::move_list::check(&list).unwrap();
        assert_eq!(list.source_newest.mid, "result");
        let (intent, view) = start(&mut world, &rig, &imported, FirstCut::Border).await;
        let mut second = chat_at(&world, &rig, Shape::Opencode2, &intent, &view);
        let (system, tools) = surface();
        second.step(&system, &tools).await;
        let rows = rows_in_use(&second, border).await;
        let messages: String = rows.iter().map(|row| row["message"].to_string()).collect();
        for text in ["Check this.", "Checking.", "Checked."] {
            assert_eq!(messages.matches(text).count(), 1, "{rows:?}");
        }
        if case == "duplicate" {
            assert_eq!(messages.matches("Checked again.").count(), 1, "{rows:?}");
            assert_eq!(messages.matches("\"check-1\"").count(), 1, "{rows:?}");
        }
    }
}

type OnPage = Box<dyn Fn(usize) -> Option<PageError> + Send + Sync>;

/// The other runner: the packages it serves, by id, and what it does at each page.
#[derive(Default)]
pub(super) struct OtherRunner(Arc<Pages>);

impl std::ops::Deref for OtherRunner {
    type Target = Pages;
    fn deref(&self) -> &Pages {
        &self.0
    }
}

#[derive(Default)]
pub(super) struct Pages {
    packages: Mutex<BTreeMap<String, Package>>,
    pages: AtomicUsize,
    on_page: Mutex<Option<OnPage>>,
    /// While it is set, pages are asked for and never answered.
    silent: AtomicBool,
    /// The sessions whose names its routes carried.
    routes: Mutex<Vec<(String, String)>>,
}

#[derive(Clone, Default)]
struct Package {
    bytes: Vec<u8>,
    media: BTreeMap<String, Vec<u8>>,
}

struct Route(Arc<Pages>);

#[async_trait::async_trait]
impl PackageSource for OtherRunner {
    async fn open(&self, module: &str, session: &str) -> Result<Box<dyn PackageRoute>, PageError> {
        let named = (module.to_owned(), session.to_owned());
        self.routes.lock().unwrap().push(named);
        Ok(Box::new(Route(self.0.clone())))
    }
}

#[async_trait::async_trait]
impl PackageRoute for Route {
    async fn call(&self, method: &str, params: Value, _: Duration) -> Result<Value, PageError> {
        let nth = self.0.pages.fetch_add(1, Ordering::SeqCst);
        while self.0.silent.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if let Some(on_page) = &*self.0.on_page.lock().unwrap() {
            if let Some(error) = on_page(nth) {
                return Err(error);
            }
        }
        let refused = |code: &str| PageError::Refused {
            code: code.into(),
            message: "refused".into(),
        };
        let packages = self.0.packages.lock().unwrap();
        let id = params["package_id"].as_str().unwrap();
        let package = packages
            .get(id)
            .ok_or_else(|| refused("harness_move_package_gone"))?;
        let whole = match method {
            PAGE => &package.bytes,
            MEDIA_PAGE => &package.media[params["media_ref"].as_str().unwrap()],
            other => panic!("the importer asked for {other}"),
        };
        let offset = params["offset"].as_u64().unwrap() as usize;
        if offset > whole.len() {
            return Err(refused("invalid_params"));
        }
        let end = whole.len().min(offset + PAGE_BYTES);
        let data = &whole[offset..end];
        let mut answer = json!({"package_id": id, "offset": offset,
            "data_base64": STANDARD.encode(data), "sha256": digest(data),
            "next_offset": (end < whole.len()).then_some(end)});
        if method == MEDIA_PAGE {
            answer["media_ref"] = params["media_ref"].clone();
        }
        Ok(answer)
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", sha2_digest(bytes))
}

fn as_module(binding: &Binding, id: &str) -> Binding {
    let mut binding = binding.clone();
    binding.principal = Some(Principal::Reserved {
        module_id: id.into(),
    });
    binding
}

/// All bytes of a package or of one of its media, as `reader` gets them in pages.
async fn read_whole(runner: &Arc<Runner>, reader: &Binding, method: &str, asked: Value) -> Vec<u8> {
    let (mut bytes, mut next) = (Vec::new(), Some(0));
    while let Some(offset) = next {
        let mut params = asked.clone();
        params["offset"] = json!(offset);
        params["limit"] = json!(1_000);
        let page = call(runner, reader, method, params).await.unwrap();
        let data = STANDARD.decode(page["data_base64"].as_str().unwrap());
        let data = data.unwrap();
        assert_eq!(page["sha256"], digest(&data));
        bytes.extend(data);
        next = page["next_offset"].as_u64();
    }
    bytes
}

/// Read a package that this module exported for the other runner, as that runner does.
async fn taken(runner: &Arc<Runner>, owner: &Binding, package: &Value) -> Package {
    let reader = as_module(owner, MODEL_RUNNER);
    let id = json!({"package_id": package["package_id"]});
    let bytes = read_whole(runner, &reader, PAGE, id.clone()).await;
    assert_eq!(package["bytes"], bytes.len());
    assert_eq!(package["sha256"], digest(&bytes));
    let mut media = BTreeMap::new();
    for reference in references(&bytes) {
        let mut asked = id.clone();
        asked["media_ref"] = json!(reference);
        let data = read_whole(runner, &reader, MEDIA_PAGE, asked).await;
        media.insert(reference, data);
    }
    Package { bytes, media }
}

fn decoded(bytes: &[u8]) -> (Header, Vec<Entry>) {
    let mut decoder = Decoder::new(bytes).unwrap();
    let header = decoder.header().clone();
    let mut entries = Vec::new();
    while let Some(found) = decoder.next_entry().unwrap() {
        entries.push(found.entry);
    }
    decoder.finish().unwrap();
    (header, entries)
}

/// Every media reference in the package, wherever it stands.
fn references(bytes: &[u8]) -> BTreeSet<String> {
    fn find(value: &Value, found: &mut BTreeSet<String>) {
        match value {
            Value::Object(members) => {
                found.extend(
                    members
                        .get("media_ref")
                        .map(|r| r.as_str().unwrap().to_owned()),
                );
                members.values().for_each(|value| find(value, found));
            }
            Value::Array(items) => items.iter().for_each(|value| find(value, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        find(&serde_json::from_slice(line).unwrap(), &mut found);
    }
    found
}

/// `package` as the other runner writes it after it ran the chat, with the header that `change`
/// leaves.
fn theirs(package: &Package, change: impl FnOnce(&mut Header)) -> Package {
    let (mut header, entries) = decoded(&package.bytes);
    header.package_id = "pkg-of-the-other".into();
    header.source.runner_module = MODEL_RUNNER.into();
    header.source.harness = MODEL_RUNNER.into();
    header.source.session = Some(THEIR_SESSION.into());
    change(&mut header);
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for entry in &entries {
        encoder.write_entry(entry).unwrap();
    }
    Package {
        bytes: encoder.finish().unwrap(),
        media: package.media.clone(),
    }
}

/// Serve `package` from the other runner, and the request to import it.
fn serve_theirs(world: &World, package: Package, move_id: &str, to: &str) -> Value {
    let header = package.bytes.split(|byte| *byte == b'\n').next().unwrap();
    let header: Value = serde_json::from_slice(header).unwrap();
    let request = json!({
        "package": {"runner_module": MODEL_RUNNER, "package_id": header["package_id"],
            "bytes": package.bytes.len(), "sha256": digest(&package.bytes)},
        "move_id": move_id, "to": to, "model": model(to),
        "session_name": format!("chat-{move_id}"),
        "request_key": format!("{move_id}/import"),
        "sealed": header["sealed"]});
    let id = header["package_id"].as_str().unwrap().to_owned();
    world.other.packages.lock().unwrap().insert(id, package);
    request
}

/// The coordinator's route to the new session of `move_id`, whose scope names the agent and its
/// folder.
fn import_route(rig: &Rig, move_id: &str, to: &str) -> Binding {
    let mut route = destination_route(&owner_of(rig), to, &format!("chat-{move_id}"));
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    route.set_folder(&session.project_root);
    let stamp = route.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = session.launch.agent.clone();
    stamp.project_id = session.launch.scope.and_then(|scope| scope.project_id);
    route
}

/// What an export for the other runner answers, after the freeze.
async fn exported(rig: &Rig, move_id: &str) -> (Value, Value) {
    let owner = owner_of(rig);
    let frozen = freeze(&rig.runner, &owner, move_id, MODEL_RUNNER)
        .await
        .unwrap();
    let mut request = export_request(move_id, &frozen);
    request["reader"] = json!(MODEL_RUNNER);
    let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    (frozen, package)
}

/// Take the chat to the other runner: export it, let the other one read it, and leave.
async fn go_there(world: &World, rig: &mut Rig, move_id: &str) -> (Value, Package) {
    let owner = owner_of(rig);
    let (frozen, package) = exported(rig, move_id).await;
    rig.runner = world.runner();
    let bytes = taken(&rig.runner, &owner, &package).await;
    rig.runner = world.runner();
    let release = json!({"package_id": package["package_id"]});
    call(&rig.runner, &owner, "harness_move.release_package", release)
        .await
        .unwrap();
    let leave = json!({"move_id": move_id, "request_key": format!("{move_id}/leave")});
    for _ in 0..2 {
        let left = call(&rig.runner, &owner, LEAVE, leave.clone()).await;
        assert_eq!(left.unwrap(), json!({}));
        rig.runner = world.runner();
    }
    (frozen, bytes)
}

fn mine(world: &World) -> usize {
    let folder = world.root().join("harness-move-fetches");
    std::fs::read_dir(folder).map_or(0, Iterator::count)
}

/// How many move lists are on disk.
fn lists(world: &World) -> usize {
    fn count(folder: &Path) -> usize {
        let children = std::fs::read_dir(folder)
            .unwrap()
            .map(|child| child.unwrap());
        children
            .map(|child| match child.file_type().unwrap().is_dir() {
                true => count(&child.path()),
                false => {
                    let name = child.file_name().into_string().unwrap();
                    usize::from(
                        name.ends_with("move-list.json") || name.ends_with("harness-move-list"),
                    )
                }
            })
            .sum()
    }
    count(&world.root())
}

/// Nothing of an import is on disk or in the store.
fn assert_nothing_staged(world: &World, route: &Binding, case: &str) {
    let destination = route.session_ref().unwrap();
    let runner = world.runner();
    assert!(runner.test_staged_at(&destination).is_none(), "{case}");
    assert_eq!(mine(world), 0, "{case}");
    assert!(world.moves.opencode.lock().unwrap().is_empty(), "{case}");
    assert_eq!(lists(world), 0, "{case}");
    for name in [
        ".harness-move-import",
        ".harness-move-journal",
        ".harness-move-spool",
    ] {
        assert!(find(&world.root(), name).is_empty(), "{case}: {name}");
    }
    let named = world
        .store
        .with_read(|tx| {
            tx.query_row(
                "SELECT (SELECT COUNT(*) FROM harness_runner_pending_import)
                      + (SELECT COUNT(*) FROM harness_runner_closed_session WHERE session_ref=?1)
                      + (SELECT COUNT(*) FROM harness_runner_imported_display WHERE session_ref=?1)",
                [&destination],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(named, 0, "{case}");
}

/// Model Runner's part with the messages that this module sealed as `part`.
fn as_theirs(world: &World, part: &SealedPart) -> SealedPart {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for file in std::fs::read_dir(from).unwrap() {
            let (file, to) = (file.unwrap(), to.to_owned());
            let to = to.join(file.file_name());
            if file.file_type().unwrap().is_dir() {
                copy(&file.path(), &to);
            } else {
                std::fs::copy(file.path(), to).unwrap();
            }
        }
    }
    let data = world.root().join("closed-history");
    copy(
        &part_folders(&data, HARNESSES)[0],
        &part_folders(&data, MODEL_RUNNER)[0],
    );
    let mut theirs = part.clone();
    theirs.store = MODEL_RUNNER.into();
    theirs
}

/// The rows after `border`, as the chat's owner reads them.
async fn rows_in_use(rig: &Rig, border: u64) -> Vec<Value> {
    let page = json!({"from_ordinal": border + 1, "limit": 200, "include_display_facts": true});
    let page = dispatch(&rig.runner, &owner_of(rig), "session.read", page)
        .await
        .unwrap();
    page["messages"].as_array().unwrap().clone()
}

#[tokio::test]
async fn turn_end_stamp_package_writes_only_when_enabled_and_imports_when_off() {
    use super::beside::{assert_turn_end_stamps, chat_with_records, seed_turn_end_stamps};
    use cortexkit_role_llm_runner::turn_end_stamp::TurnEndStamp;

    let mut legacy_entries = None;
    for (recorded, stamps) in [(false, false), (true, false), (true, true)] {
        let (mut world, mut first) = chat_with_records(Shape::Opencode2).await;
        first.runner = world.runner();
        if recorded {
            seed_turn_end_stamps(&first);
        }
        first.runner.set_turn_end_stamps(stamps);
        let (frozen, package) = go_there(&world, &mut first, "one").await;
        let (_, entries) = decoded(&package.bytes);
        let words: Vec<_> = entries
            .iter()
            .filter_map(|entry| entry.facts.as_ref()?.turn_end_word.as_ref())
            .cloned()
            .collect();
        if !stamps {
            assert!(words.is_empty());
            // The package envelope has a fresh package ID; its message bytes must
            // be unchanged when the store has stamps but export is switched off.
            let rows = serde_json::to_vec(&entries).unwrap();
            if recorded {
                assert_eq!(legacy_entries.as_ref(), Some(&rows));
            } else {
                legacy_entries = Some(rows);
            }
            continue;
        }
        assert_eq!(
            words,
            [
                TurnEndStamp::Word("sent".into()),
                TurnEndStamp::NoWord,
                TurnEndStamp::NoWord
            ]
        );

        // The runner recreated by go_there has the switch off. It still takes the facts in.
        let to = Shape::ClaudeCode;
        let request = serve_theirs(&world, theirs(&package, |_| {}), "two", to.harness());
        let route = import_route(&first, "two", to.harness());
        let imported = call(&first.runner, &route, IMPORT, request).await.unwrap();
        let (intent, view) = start(&mut world, &first, &imported, FirstCut::Translated).await;
        let mut second = chat_at(&world, &first, to, &intent, &view);
        let (system, tools) = surface();
        second.step(&system, &tools).await;
        assert_turn_end_stamps(&second, border_of(&frozen) + 1).await;
    }
}

/// The chat goes there and back twice, and the second time its last closed messages lie in a
/// part that the other runner wrote.
#[tokio::test]
async fn a_chat_goes_to_another_runner_and_comes_back_and_keeps_its_old_messages() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = usual(from).await;
        let ids = mids(&first);
        let (frozen, package) = go_there(&world, &mut first, "one").await;
        assert_left(&first).await;
        let owner = owner_of(&first);
        let abort = json!({"move_id": "one", "request_key": "late"});
        let late = call(&first.runner, &owner, ABORT, abort).await;
        assert_eq!(late.unwrap_err().code, "harness_move_started", "{case}");
        let border = border_of(&frozen);
        let parts = sealed_parts(&frozen);

        // Every member that the importer has to copy comes from the source.
        let (header, _) = decoded(&package.bytes);
        let compaction = header.compaction.clone().unwrap();
        assert_eq!(compaction.provider, "magic-context");
        let request = serve_theirs(&world, theirs(&package, |_| {}), "two", to.harness());
        let route = import_route(&first, "two", to.harness());
        let imported = call(&first.runner, &route, IMPORT, request.clone())
            .await
            .unwrap();
        assert_eq!(
            mine(&world),
            0,
            "{case}: the package is gone after its import"
        );
        first.runner = world.runner();
        let pages = world.other.pages.load(Ordering::SeqCst);
        let again = call(&first.runner, &route, IMPORT, request.clone()).await;
        assert_eq!(again.unwrap(), imported, "{case}: the kept answer");
        let mut other_key = request;
        other_key["request_key"] = json!("another");
        let again = call(&first.runner, &route, IMPORT, other_key).await;
        assert_eq!(again.unwrap(), imported, "{case}: what is staged");
        assert_eq!(world.other.pages.load(Ordering::SeqCst), pages, "{case}");
        assert_eq!(
            world.other.routes.lock().unwrap()[0],
            ("broca".to_owned(), "chat-two".to_owned())
        );

        let new = imported["session_ref_new"].as_str().unwrap();
        let (intent, _) = first.runner.test_staged_at(new).unwrap();
        let list = list_of(&world, &intent);
        cortexkit_role_compaction::move_list::check(&list).unwrap();
        assert_eq!(json!(list.view), json!(compaction.view), "{case}");
        assert_eq!(list.preset, compaction.preset);
        assert_eq!(list.tag_floor, header.tag_floor, "{case}");
        // The provider finds the chat's data by these words alone, so they come unchanged.
        assert_eq!(list.source_harness, "broca");
        assert_eq!(list.source_session, THEIR_SESSION, "{case}");
        let named = &first.runner.session(&first.key).unwrap().unwrap().session;
        assert_eq!(header.source.session.as_ref(), Some(named), "{case}");
        assert_ne!(*named, header.source.session_ref, "{case}: not the hash");
        assert_eq!(list.messages[0].entry.ordinal, border + 1, "{case}");
        assert_eq!(list.source_newest.mid, *ids.last().unwrap(), "{case}");
        assert_eq!(list.project.as_ref().unwrap().id, "prj_colors");

        // The provider reads the list on the new session's route, and nobody else does.
        let asked = json!({"list_id": imported["list"]["id"], "offset": 0, "limit": 1 << 20});
        let page = call(
            &first.runner,
            &as_module(&route, "magic-context"),
            "harness_move.list_page",
            asked.clone(),
        )
        .await
        .unwrap();
        let served = STANDARD
            .decode(page["data_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(digest(&served), imported["list"]["sha256"], "{case}");
        let refused = call(
            &first.runner,
            &as_module(&route, "another-memory"),
            "harness_move.list_page",
            asked,
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code, "compaction_not_permitted", "{case}");

        let before = rows_facts(&package);
        let (intent, view) = start(&mut world, &first, &imported, FirstCut::Translated).await;
        first.runner = world.runner();
        assert_eq!(lists(&world), 0, "{case}: a started chat leaves no list");
        let mut second = chat_at(&world, &first, to, &intent, &view);
        second.step(&system, &tools).await;
        let read = closed_messages(&second.runner, &owner_of(&second), border).await;
        let read_ids: Vec<_> = read.iter().map(|row| row.1.clone()).collect();
        assert_eq!(read_ids, ids[..border as usize], "{case}");
        assert_eq!(numbers(&second)[0].0, border + 1, "{case}");
        let rows = rows_in_use(&second, border).await;
        let after: Vec<_> = rows
            .iter()
            .filter(|row| row["role"] == "assistant")
            .map(|row| row["written_at"].clone())
            .collect();
        assert_eq!(after, before, "{case}: the times of the replies");

        // It goes on here, closes more messages in a part of its own, and goes there again.
        take_turns(&mut second, 4).await;
        second.hand_over(4).await;
        second.step(&system, &tools).await;
        let mut known = ids[..border as usize].to_vec();
        known.extend(mids(&second));
        let (frozen, package) = go_there(&world, &mut second, "three").await;
        assert_left(&second).await;
        let grown = sealed_parts(&frozen);
        check_successor(&parts, &grown).unwrap();
        assert_eq!(
            grown.len(),
            2,
            "{case}: a new part after the other runner's time"
        );
        assert_eq!(grown[1].first, border + 1, "{case}");
        let last = border_of(&frozen);

        // Say the other runner wrote the second part, and take the chat back once more.
        let mixed = vec![grown[0].clone(), as_theirs(&world, &grown[1])];
        let package = theirs(&package, |header| {
            header.package_id = "pkg-of-the-other-2".into();
            header.sealed.as_mut().unwrap().parts.clone_from(&mixed);
        });
        let request = serve_theirs(&world, package, "four", from.harness());
        let route = import_route(&second, "four", from.harness());
        second.runner = world.runner();
        let imported = call(&second.runner, &route, IMPORT, request).await.unwrap();
        let (intent, view) = start(&mut world, &second, &imported, FirstCut::Translated).await;
        let mut third = chat_at(&world, &second, from, &intent, &view);
        third.step(&system, &tools).await;
        let read = closed_messages(&third.runner, &owner_of(&third), last).await;
        let read_ids: Vec<_> = read.iter().map(|row| row.1.clone()).collect();
        assert_eq!(
            read_ids,
            known[..last as usize],
            "{case}: both runners' parts"
        );
        assert_eq!(numbers(&third)[0].0, last + 1, "{case}");
        assert!(read[0].2.contains("[0]"), "{case}: {}", read[0].2);
    }
}

/// When each reply in use was written, as its package says.
fn rows_facts(package: &Package) -> Vec<Value> {
    let (_, entries) = decoded(&package.bytes);
    let entries = entries.iter().map(|entry| json!(entry));
    entries
        .filter(|entry| entry["role"] == "assistant")
        .map(|entry| entry["facts"]["written_at"].clone())
        .collect()
}

/// A chat here, and its package as the other runner would write it.
async fn from_there(shape: Shape) -> (World, Rig, Package) {
    let (world, mut rig) = usual(shape).await;
    let (_, package) = go_there(&world, &mut rig, "one").await;
    (world, rig, package)
}

/// A source that is away is asked again with the same request, and what it sent before leaves
/// nothing behind.
#[tokio::test]
async fn an_import_waits_for_a_source_that_is_away() {
    let (world, mut rig, package) = from_there(Shape::Opencode2).await;
    let request = serve_theirs(&world, theirs(&package, |_| {}), "two", CLAUDE_CODE);
    let route = import_route(&rig, "two", CLAUDE_CODE);
    for (case, away_from) in [("at the first page", 0), ("in the middle", 2)] {
        let begin = world.other.pages.load(Ordering::SeqCst);
        *world.other.on_page.lock().unwrap() = Some(Box::new(move |nth| {
            (nth - begin >= away_from).then(|| PageError::Away("starting again".into()))
        }));
        for _ in 0..2 {
            let refused = call(&rig.runner, &route, IMPORT, request.clone())
                .await
                .unwrap_err();
            assert_eq!(refused.code, "harness_move_source_unavailable", "{case}");
            assert!(cortexkit_role_llm_runner::errors::is_retryable(
                &refused.code
            ));
            assert_nothing_staged(&world, &route, case);
            rig.runner = world.runner();
        }
    }
    *world.other.on_page.lock().unwrap() = None;
    let gone = world
        .other
        .packages
        .lock()
        .unwrap()
        .remove("pkg-of-the-other");
    let refused = call(&rig.runner, &route, IMPORT, request.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "harness_move_package_gone");
    assert_nothing_staged(&world, &route, "gone");
    world
        .other
        .packages
        .lock()
        .unwrap()
        .insert("pkg-of-the-other".into(), gone.unwrap());
    call(&rig.runner, &route, IMPORT, request).await.unwrap();
}

/// A stop in the middle of an import is over with the next try, wherever it happened: a staged
/// chat isn't read again, and a half-translated one is.
#[tokio::test]
async fn an_import_goes_on_after_a_stop_in_the_middle() {
    let (world, mut rig, package) = from_there(Shape::ClaudeCode).await;
    let request = serve_theirs(&world, theirs(&package, |_| {}), "two", OPENCODE2);
    let route = import_route(&rig, "two", OPENCODE2);
    let destination = route.session_ref().unwrap();
    for half_translated in [false, true] {
        let case = format!("half translated: {half_translated}");
        world.moves.opencode_hangs.store(true, Ordering::SeqCst);
        let stopped = {
            let (runner, route, request) = (rig.runner.clone(), route.clone(), request.clone());
            tokio::spawn(async move { call(&runner, &route, IMPORT, request).await })
        };
        let import_reached = || {
            let staged = rig.runner.test_staged_at(&destination);
            staged.is_some_and(|(_, ready)| ready.is_some_and(|r| r.import_may_have_reached_host))
        };
        while !import_reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stopped.abort();
        assert!(stopped.await.unwrap_err().is_cancelled());
        world.moves.opencode_hangs.store(false, Ordering::SeqCst);
        if half_translated {
            // What the store says when the stop comes before the translation is done.
            let changed = world.store.with_conn(|tx| {
                tx.execute(
                    "UPDATE runner_move_reply
                     SET reply=json_set(reply,'$.phase','Building','$.ready',NULL)
                     WHERE json_extract(reply,'$.intent.destination')=?1",
                    [&destination],
                )
            });
            assert_eq!(changed.unwrap(), 1);
        }
        // The other runner may be away once everything is here.
        let begin = world.other.pages.load(Ordering::SeqCst);
        rig.runner = world.runner();
        assert_eq!(mine(&world), 0, "{case}");
        let imported = call(&rig.runner, &route, IMPORT, request.clone())
            .await
            .unwrap();
        let read = world.other.pages.load(Ordering::SeqCst) - begin;
        assert_eq!(read > 0, half_translated, "{case}");
        let natives = world.moves.opencode.lock().unwrap().len();
        assert_eq!(natives, 1, "{case}: staged once");
        let staged = world.store.with_read(|tx| {
            tx.query_row(
                "SELECT COUNT(*) FROM harness_runner_pending_import WHERE session_ref=?1",
                [&destination],
                |row| row.get::<_, i64>(0),
            )
        });
        assert_eq!(staged.unwrap(), 1, "{case}");
        assert!(imported["list"]["messages"].as_u64().unwrap() > 0);
        // Start over for the next case.
        let abort = json!({"move_id": "two", "request_key": case});
        call(&rig.runner, &route, ABORT, abort).await.unwrap();
        world
            .store
            .with_conn(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_sealed_reply WHERE route=?1",
                    [&destination],
                )
            })
            .unwrap();
        assert_nothing_staged(&world, &route, &case);
    }
}

/// What the header says about parts, numbers and compaction has to fit the request and the
/// messages, and otherwise nothing is staged.
#[tokio::test]
async fn an_import_refuses_a_header_that_contradicts_its_chat() {
    let (world, rig, package) = from_there(Shape::Opencode2).await;
    let route = import_route(&rig, "two", CLAUDE_CODE);
    let good = theirs(&package, |_| {});
    let (header, _) = decoded(&good.bytes);
    let border = header.sealed.as_ref().unwrap().parts[0].through.clone();
    let floor = header.tag_floor.unwrap();
    assert!(floor > border.tag_checkpoint);
    // The contract's own encoder writes none of these.
    let edited = |change: &dyn Fn(&mut Value)| {
        let text = String::from_utf8(good.bytes.clone()).unwrap();
        let (first, rest) = text.split_once('\n').unwrap();
        let mut header: Value = serde_json::from_str(first).unwrap();
        change(&mut header);
        Package {
            bytes: format!("{header}\n{rest}").into_bytes(),
            media: good.media.clone(),
        }
    };
    let low = border.tag_checkpoint - 1;
    let cases: Vec<(&str, Package, &str)> = vec![
        (
            "no floor",
            theirs(&package, |header| header.tag_floor = None),
            "invalid_tag_floor",
        ),
        (
            "no session name",
            theirs(&package, |header| header.source.session = None),
            "missing_source_session",
        ),
        (
            "an empty session name",
            edited(&|header| header["source"]["session"] = json!("")),
            "invalid_source_session",
        ),
        (
            "a floor below the border's",
            edited(&|header| header["tag_floor"] = json!(low)),
            "invalid_tag_floor",
        ),
        (
            "no preset",
            edited(&|header| header["compaction"]["preset"] = json!("")),
            "invalid_compaction",
        ),
        (
            "a changed view",
            edited(&|header| header["compaction"]["view"]["version"] = json!(77)),
            "invalid_compaction",
        ),
        (
            "a view that cuts at another chat's message",
            theirs(&package, |header| {
                let view = json!(first_view(9, "msg-of-nobody"));
                header.compaction.as_mut().unwrap().view = Some(view);
            }),
            "invalid_compaction",
        ),
        (
            "another harness's name",
            edited(&|header| header["source"]["runner_module"] = json!("another")),
            "header_mismatch",
        ),
    ];
    for (nth, (case, package, reason)) in cases.into_iter().enumerate() {
        let mut request = serve_theirs(&world, package, "two", CLAUDE_CODE);
        request["request_key"] = json!(format!("try {nth}"));
        let refused = call(&rig.runner, &route, IMPORT, request.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, "harness_move_package_invalid", "{case}");
        assert_eq!(refused.detail.as_ref().unwrap()["reason"], reason, "{case}");
        assert_nothing_staged(&world, &route, case);
        let kept = call(&world.runner(), &route, IMPORT, request).await;
        assert_eq!(kept.unwrap_err().detail, refused.detail, "{case}: kept");
    }

    // The coordinator's list has to be the package's, and every part has to open.
    let mut request = serve_theirs(&world, good, "two", CLAUDE_CODE);
    let position = request["sealed"]["parts"][0]["position"].take();
    request["sealed"]["parts"][0]["position"] = json!("another");
    let refused = call(&rig.runner, &route, IMPORT, request.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.detail, Some(json!({"reason": "sealed_mismatch"})));
    assert_nothing_staged(&world, &route, "another list");
    let unreadable = theirs(&package, |header| {
        header.sealed.as_mut().unwrap().parts[0].locator = "nowhere".into();
    });
    let mut missing = serve_theirs(&world, unreadable, "two", CLAUDE_CODE);
    missing["request_key"] = json!("missing part");
    let refused = call(&rig.runner, &route, IMPORT, missing)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_part_unreadable");
    assert_nothing_staged(&world, &route, "no such part");
    assert_ne!(position, Value::Null);
}

/// New part numbers start above every one that the chat ever gave, whether the package's number
/// or the messages' own reach higher.
#[tokio::test]
async fn new_numbers_start_above_the_packages_floor() {
    let (system, tools) = surface();
    for (case, raise) in [("above the messages in use", 500), ("the border's own", 0)] {
        let (mut world, rig, package) = from_there(Shape::Opencode2).await;
        let mut floor = 0;
        let package = theirs(&package, |header| {
            let parts = &header.sealed.as_ref().unwrap().parts;
            floor = parts[0].through.tag_checkpoint + raise;
            header.tag_floor = Some(floor);
        });
        let request = serve_theirs(&world, package, "two", CLAUDE_CODE);
        let route = import_route(&rig, "two", CLAUDE_CODE);
        let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
        let new = imported["session_ref_new"].as_str().unwrap();
        let (_, ready) = rig.runner.test_staged_at(new).unwrap();
        let ready = ready.unwrap();
        assert_eq!(ready.tag_floor, floor, "{case}");
        let above = ready.after_border.unwrap().resumes_above;
        if raise > 0 {
            assert_eq!(above, floor, "{case}");
        } else {
            assert!(
                above > floor,
                "{case}: the messages in use have numbers, too"
            );
        }
        // The coordinator can say the number again, and only this one.
        let view = json!({"view": first_view(1, &ready.cut), "tag_checkpoint": above + 1});
        let refused = call(&rig.runner, &route, INSTALL_FIRST_VIEW, view).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code, "tag_checkpoint_mismatch", "{case}");
        assert_eq!(refused.detail.unwrap()["expected"], above, "{case}");
        let (intent, view) = start_at(&mut world, &rig, &imported, above).await;
        let mut second = chat_at(&world, &rig, Shape::ClaudeCode, &intent, &view);
        second.step(&system, &tools).await;
        let moved = numbers(&second).len();
        take_turns(&mut second, 1).await;
        let next = numbers(&second)[moved..]
            .iter()
            .find_map(|(_, _, numbers)| *numbers)
            .unwrap();
        assert_eq!(next.0, above + 1, "{case}");
    }
}

/// [`start`] of a chat whose highest number isn't its border's.
async fn start_at(world: &mut World, rig: &Rig, imported: &Value, above: u64) -> (Intent, View) {
    let new = imported["session_ref_new"].as_str().unwrap();
    let (intent, ready) = rig.runner.test_staged_at(new).unwrap();
    let view =
        without_broken_signatures(first_view(1, &ready.unwrap().cut), &list_of(world, &intent));
    let route = destination_route(
        &owner_of(rig),
        intent.setup_target(imported),
        &intent.route_name(),
    );
    let params = json!({"view": view, "tag_checkpoint": above});
    call(&rig.runner, &route, INSTALL_FIRST_VIEW, params)
        .await
        .unwrap();
    started(world, rig, imported, intent, view)
}

/// The header carries the view that the chat's requests go out under. A newer one that waits
/// isn't told, and neither is any without a compaction provider.
#[tokio::test]
async fn the_header_tells_the_applied_view_also_when_another_one_waits() {
    let (_world, mut rig) = usual(Shape::Opencode2).await;
    let applied = rig.version;
    let views = rig.compaction().sessions.views(&rig.key).unwrap();
    let expected = json!(views.applied);
    assert_eq!(expected["version"], applied);
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", MODEL_RUNNER)
        .await
        .unwrap();
    // A freeze applies the view that waits, so only a later one can wait at the export.
    rig.hand_over(per_turn(Shape::Opencode2)).await;
    let views = rig.compaction().sessions.views(&rig.key).unwrap();
    assert_eq!(views.pending.as_ref().unwrap().version, applied + 1);
    let mut request = export_request("one", &frozen);
    request["reader"] = json!(MODEL_RUNNER);
    let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    let package = taken(&rig.runner, &owner_of(&rig), &package).await;
    let (header, entries) = decoded(&package.bytes);
    let told = header.compaction.unwrap();
    assert_eq!(told.view, Some(expected));
    assert_eq!((&*told.provider, &*told.preset), ("magic-context", "head"));
    // The view, the parts and the messages belong together.
    let border = &sealed_parts(&frozen)[0].through;
    let highest = numbers(&rig)
        .iter()
        .filter_map(|row| row.2)
        .map(|row| row.1)
        .max();
    assert_eq!(header.tag_floor, highest);
    assert!(header.tag_floor.unwrap() > border.tag_checkpoint);
    assert_eq!(entries[0].source_entry, border.ordinal + 1);
}

/// The header names the view that the messages belong to. When another one applies while they
/// are read, the export says so and leaves nothing, and the next try has the new one.
#[tokio::test]
async fn a_view_that_changes_during_an_export_is_never_told_with_the_old_messages() {
    let (world, rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", MODEL_RUNNER)
        .await
        .unwrap();
    let mut request = export_request("one", &frozen);
    request["reader"] = json!(MODEL_RUNNER);
    let (runner, key) = (rig.runner.clone(), rig.key.clone());
    let changes = move || {
        let compaction = runner.compaction().unwrap();
        let store = compaction.sessions.store_for_test();
        let mut stored = store.load(&key).unwrap();
        let views = Arc::make_mut(&mut stored.views);
        views.applied.as_mut().unwrap().version += 1;
        store.put(&key, &stored).unwrap();
    };
    let host = &world.harnesses[OPENCODE2];
    *host.on_read.lock().unwrap() = Some(Box::new(changes));
    let refused = call(&rig.runner, &owner, EXPORT, request.clone()).await;
    let refused = refused.unwrap_err();
    assert!(host.on_read.lock().unwrap().is_none(), "the view changed");
    assert!(cortexkit_role_llm_runner::errors::is_retryable(
        &refused.code
    ));
    assert!(find(&world.root(), "package.jsonl").is_empty());

    let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    let package = taken(&rig.runner, &owner, &package).await;
    let told = decoded(&package.bytes).0.compaction.unwrap();
    assert_eq!(told.view.unwrap()["version"], rig.version + 1);
}

/// Another module can take its time over a page. Meanwhile nobody waits for a session.
#[tokio::test]
async fn no_session_is_locked_while_a_page_is_read_and_an_abort_ends_the_wait() {
    let (world, rig, package) = from_there(Shape::Opencode2).await;
    let request = serve_theirs(&world, theirs(&package, |_| {}), "two", CLAUDE_CODE);
    let route = import_route(&rig, "two", CLAUDE_CODE);
    let destination = route.session_ref().unwrap();
    world.other.silent.store(true, Ordering::SeqCst);
    let import = {
        let (runner, route, request) = (rig.runner.clone(), route.clone(), request.clone());
        tokio::spawn(async move { call(&runner, &route, IMPORT, request).await })
    };
    while world.other.pages.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(mine(&world), 1);
    assert!(rig.runner.test_is_free(&destination).await);
    assert!(rig.runner.test_is_free(&rig.key).await);

    let other = json!({"move_id": "another", "request_key": "k1"});
    let unanswered = tokio::time::timeout(
        Duration::from_millis(100),
        call(&rig.runner, &route, ABORT, other),
    );
    assert!(
        unanswered.await.is_err(),
        "another move's abort stops nothing"
    );
    let abort = json!({"move_id": "two", "request_key": "k2"});
    let aborted = tokio::time::timeout(
        Duration::from_secs(20),
        call(&rig.runner, &route, ABORT, abort),
    );
    assert_eq!(aborted.await.expect("it doesn't wait").unwrap(), json!({}));
    let refused = import.await.unwrap().unwrap_err();
    assert_eq!(refused.code, "unavailable", "{refused:?}");
    assert_nothing_staged(&world, &route, "aborted while reading");

    // What is staged goes with an abort, too, and the chat can come again.
    world.other.silent.store(false, Ordering::SeqCst);
    let mut again = request.clone();
    again["request_key"] = json!("again");
    call(&rig.runner, &route, IMPORT, again).await.unwrap();
    assert!(rig.runner.test_staged_at(&destination).is_some());
    let stranger = as_module(&route, "prefrontal-core-2");
    let abort = json!({"move_id": "two", "request_key": "k3"});
    assert!(call(&rig.runner, &stranger, ABORT, abort).await.is_err());
    assert!(rig.runner.test_staged_at(&destination).is_some());
    // A move of the same id that somebody else imported is none of this caller's business.
    let owned_by = |owner: Value| {
        let changed = world.store.with_conn(|tx| {
            tx.execute(
                "UPDATE runner_move_reply
                 SET reply=json_set(reply,'$.intent.elsewhere.owner',json(?2))
                 WHERE json_extract(reply,'$.intent.destination')=?1",
                rusqlite::params![destination, owner.to_string()],
            )
        });
        assert_eq!(changed.unwrap(), 1);
    };
    owned_by(json!(stranger.principal));
    let abort = json!({"move_id": "two", "request_key": "k5"});
    let answer = call(&rig.runner, &route, ABORT, abort).await;
    assert_eq!(answer.unwrap(), json!({}));
    assert!(rig.runner.test_staged_at(&destination).is_some());
    owned_by(json!(route.principal));
    let abort = json!({"move_id": "two", "request_key": "k4"});
    call(&rig.runner, &route, ABORT, abort).await.unwrap();
    assert_nothing_staged(&world, &route, "aborted when staged");
}

/// `leave` is what ends a session whose chat went to another module. It must work long after
/// the package is gone, and only for the move that exported it.
#[tokio::test]
async fn a_session_is_left_for_another_runner_only_after_its_export() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let leave = |key: &str, id: &str| json!({"move_id": id, "request_key": key});
    let frozen = freeze(&rig.runner, &owner, "one", MODEL_RUNNER)
        .await
        .unwrap();
    let refused = call(&rig.runner, &owner, LEAVE, leave("k1", "one")).await;
    assert_eq!(
        refused.unwrap_err().code,
        "session_not_frozen",
        "no export yet"
    );
    let mut request = export_request("one", &frozen);
    request["reader"] = json!(MODEL_RUNNER);
    call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    let refused = call(&rig.runner, &owner, LEAVE, leave("k2", "another")).await;
    assert_eq!(
        refused.unwrap_err().code,
        "session_not_frozen",
        "another move"
    );
    // The day after, the package has expired.
    world
        .clock
        .fetch_add(25 * 60 * 60 * 1_000, Ordering::SeqCst);
    rig.runner = world.runner();
    rig.runner.expire_harness_move_packages();
    assert!(find(&world.root(), "package.jsonl").is_empty());
    // A chat in which a tool call still runs isn't left: its result would be lost.
    let live = |sql: &str| {
        world
            .store
            .with_conn_fenced(|tx| tx.execute(sql, [&rig.key]))
            .unwrap()
    };
    live(
        "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
         VALUES (?1,'running',1000,'{}','{\"state\":\"active\"}')",
    );
    live(
        "INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record)
         VALUES (?1,'running','msg_running',0,'call_running','{\"name\":\"bash\"}')",
    );
    let refused = call(&rig.runner, &owner, LEAVE, leave("k3", "one")).await;
    assert_eq!(refused.unwrap_err().code, "session_not_frozen");
    live("DELETE FROM harness_runner_live_call WHERE session_ref=?1");
    live("DELETE FROM harness_runner_run WHERE session_ref=?1 AND run_id='running'");
    call(&rig.runner, &owner, LEAVE, leave("k5", "one"))
        .await
        .unwrap();
    assert_left(&rig).await;
    rig.runner = world.runner();
    let again = call(&rig.runner, &owner, LEAVE, leave("k4", "one")).await;
    assert_eq!(again.unwrap(), json!({}), "leaving again changes nothing");

    // The coordinator gives the part up once no chat names it, and the session goes with it.
    let part = &sealed_parts(&frozen)[0];
    let release = json!({"part": {"store": part.store, "locator": part.locator,
        "incarnation": part.incarnation}, "request_key": "release"});
    let gone = call(&rig.runner, &owner, "sealed_history.release_part", release).await;
    assert_eq!(gone.unwrap(), json!({"released": true}));
    let left = rig.runner.session(&rig.key).unwrap().unwrap();
    assert!(left.expired_at.is_some());
}

/// The messages of the contract's own sample of facts after the closed ones of `package`, with a
/// question and an answer at the end.
fn made_by_hand(package: &Package) -> Package {
    let sample = cortexkit_role_llm_runner::vectors::harness_move_facts::FILES;
    let (_, sample) = sample
        .iter()
        .find(|(file, _)| *file == "package.jsonl")
        .unwrap();
    let (header, _) = decoded(&package.bytes);
    let mut header = json!(header);
    let border = header["sealed"]["parts"][0]["through"]["ordinal"]
        .as_u64()
        .unwrap();
    let mut entries: Vec<Value> = sample
        .lines()
        .skip(1)
        .map(|line| {
            let mut entry: Value = serde_json::from_str(line).unwrap();
            let shift = |number: &mut Value| *number = json!(number.as_u64().unwrap() + border);
            shift(&mut entry["source_entry"]);
            for part in entry["parts"].as_array_mut().unwrap() {
                if let Some(result) = part.get_mut("result_entry") {
                    shift(result);
                }
            }
            entry
        })
        .collect();
    for (number, role, text) in [
        (9, "user", "And blue?"),
        (10, "assistant", "There is none."),
    ] {
        entries.push(
            json!({"source_entry": border + number, "source_mid": format!("msg-{number}"),
            "role": role, "parts": [{"kind": "text", "id": "p", "text": text}],
            "facts": {"written_at": 300 + number, "sender": (role == "user").then_some("owner"),
                "run": {"run_id": "run-2", "episode": "episode-1", "final": role == "assistant"}}}),
        );
    }
    // Reasoning that no other model may take: its words, and a summary for hidden ones.
    entries[9]["parts"] = json!([{"kind": "reasoning", "id": "r", "text": "Blue is missing."},
        {"kind": "reasoning", "id": "s", "summary": "Looked at the list"}, entries[9]["parts"][0]]);
    entries[8]["facts"].as_object_mut().unwrap().remove("run");
    // A module of the other runner replaced a word in the last question.
    entries[8]["facts"]["changed_by"] = json!(["hide-phones"]);
    entries[9]["facts"]
        .as_object_mut()
        .unwrap()
        .remove("sender");
    entries[9]["facts"]["reply_model"] = json!({"provider": "acme", "model": "large-1"});
    header["source"]["runner_module"] = json!(MODEL_RUNNER);
    header["source"]["harness"] = json!(MODEL_RUNNER);
    header["source"]["session"] = json!(THEIR_SESSION);
    header["package_id"] = json!("pkg-by-hand");
    header["through"] = json!({"mid": "msg-10", "source_entry": border + 10});
    header["entries"] = json!(entries.len());
    header["media"] = json!({"count": 1, "bytes": 3});
    // Its view cuts at the last closed message.
    let mid = header["sealed"]["parts"][0]["through"]["mid"]
        .as_str()
        .unwrap();
    header["compaction"]["view"] = json!(first_view(3, mid));
    let lines = std::iter::once(&header).chain(&entries);
    Package {
        bytes: lines
            .map(|line| format!("{line}\n"))
            .collect::<String>()
            .into_bytes(),
        media: BTreeMap::from([("file-1".to_owned(), b"abc".to_vec())]),
    }
}

/// A summary can cover the very last answer. Model Runner then exports just
/// that answer, with the preceding messages in the sealed part.
#[tokio::test]
async fn one_remaining_answer_after_a_sealed_prefix_imports_into_every_harness() {
    for to in [CLAUDE_CODE, OPENCODE2, PI, ANTIGRAVITY] {
        let (mut world, rig, original) = from_there(Shape::Opencode2).await;
        let sample = made_by_hand(&original);
        let (header, _) = decoded(&sample.bytes);
        let mut header = json!(header);
        let last = header["sealed"]["parts"][0]["through"]["ordinal"]
            .as_u64()
            .unwrap()
            + 1;
        header["compaction"]["view"] = json!(first_view(3, "last"));
        header["through"] = json!({"mid":"last","source_entry":last});
        header["entries"] = json!(1);
        header["media"] = json!({"count":0,"bytes":0});
        let answer = json!({"source_entry":last,"source_mid":"last","role":"assistant",
            "parts":[{"id":"p","kind":"text","text":"Last answer."}],
            "facts":{"written_at":310,"run":{"run_id":"run-2","episode":"episode-1","final":true}}});
        let package = Package {
            bytes: format!("{header}\n{answer}\n").into_bytes(),
            media: BTreeMap::new(),
        };
        decoded(&package.bytes);
        let request = serve_theirs(&world, package, "two", to);
        let route = import_route(&rig, "two", to);
        let imported = call(&rig.runner, &route, IMPORT, request)
            .await
            .unwrap_or_else(|e| panic!("{to}: {e:?}"));
        let (intent, ready) = rig
            .runner
            .test_staged_at(imported["session_ref_new"].as_str().unwrap())
            .unwrap();
        let list = list_of(&world, &intent);
        cortexkit_role_compaction::move_list::check(&list).unwrap();
        assert_eq!(list.messages.len(), 1, "{to}");
        assert_eq!(list.messages[0].entry.ordinal, last, "{to}");
        assert_eq!(list.source_newest.mid, "last", "{to}");
        let ready = ready.unwrap();
        assert_eq!(ready.cut, list.sealed_through.mid, "{to}");
        assert!(ready.after_border.unwrap().marker.is_none(), "{to}");
        let view = first_view(1, &list.sealed_through.mid);
        call(
            &rig.runner,
            &route,
            INSTALL_FIRST_VIEW,
            json!({"view":view}),
        )
        .await
        .unwrap();
        host_start(&mut world, &rig.runner, &route, true)
            .await
            .unwrap();
    }
}

/// A package that no code of this module wrote goes to every harness, and a reader of the new
/// session gets the senders, times, runs and call keys that the package gives.
#[tokio::test]
async fn a_package_made_by_hand_goes_to_every_harness_with_its_facts() {
    let (system, tools) = surface();
    for to in [OPENCODE2, CLAUDE_CODE, PI, ANTIGRAVITY] {
        let (mut world, rig, package) = from_there(Shape::Opencode2).await;
        let package = made_by_hand(&package);
        decoded(&package.bytes);
        let request = serve_theirs(&world, package, "two", to);
        let route = import_route(&rig, "two", to);
        let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
        let new = imported["session_ref_new"].as_str().unwrap();
        let (intent, _) = rig.runner.test_staged_at(new).unwrap();
        let list = list_of(&world, &intent);
        cortexkit_role_compaction::move_list::check(&list).unwrap();
        let border = list.sealed_through.ordinal;
        assert_eq!(list.source_newest.ordinal, border + 10, "{to}");
        let shape = match to {
            OPENCODE2 => Shape::Opencode2,
            CLAUDE_CODE => Shape::ClaudeCode,
            _ => continue,
        };
        let (intent, view) = start(&mut world, &rig, &imported, FirstCut::Border).await;
        let mut second = chat_at(&world, &rig, shape, &intent, &view);
        second.step(&system, &tools).await;
        let rows = rows_in_use(&second, border).await;
        let of = |text: &str| {
            let row = rows
                .iter()
                .find(|row| row["message"].to_string().contains(text));
            row.unwrap_or_else(|| panic!("{to}: no row says {text:?}: {rows:?}"))
        };
        let first = of("Which colors");
        assert_eq!(first["sender"], "chat-gateway", "{to}");
        assert_eq!(first["client_message_id"], "client-1", "{to}");
        assert_eq!(first["written_at"], 110, "{to}");
        assert_eq!(first["speaks_for"]["name"], "Ada", "{to}");
        let reply = of("I read the file.");
        assert_eq!(reply["run"]["run_id"], "run-1", "{to}");
        assert_eq!(reply["completed_at"], 190, "{to}");
        let call = &reply["tool_calls"][0];
        assert_eq!(call["call_key"], "key-1", "{to}");
        assert_eq!(call["call_carrier"], "runner-maple", "{to}");
        let last = of("There is none.");
        assert_eq!(
            last["run"],
            json!({"run_id": "run-2", "episode": "episode-1", "final": true})
        );
        let thinking = last["display_reasoning"].as_array().unwrap();
        let thinking: Vec<_> = thinking
            .iter()
            .map(|block| (&block["before"], &block["text"]))
            .collect();
        assert_eq!(
            thinking,
            [
                (&json!(0), &json!("Blue is missing.")),
                (&json!(0), &json!("Looked at the list"))
            ],
            "{to}"
        );
        assert_eq!(rows.last().unwrap(), last, "{to}");
        // The messages taken from the contract's sample have a changed one, too.
        let changed = ["Only the warm ones.", "And blue?"];
        for row in &rows {
            let said = row["message"].to_string();
            let by = if changed.iter().any(|text| said.contains(text)) {
                json!(["hide-phones"])
            } else {
                Value::Null
            };
            assert_eq!(row["changed_by"], by, "{to}: {row}");
        }
        for text in changed {
            of(text);
        }
        // Which model wrote it, on the read page and on the display row.
        let told = json!({"provider": "acme", "model": "large-1"});
        assert_eq!(last["reply_model"], told, "{to}");
        let sample = json!({"provider": "sample-provider", "model": "sample-model"});
        assert_eq!(reply["reply_model"], sample, "{to}");
        assert!(first.get("reply_model").is_none(), "{to}");
        let page = json!({"form": "display", "limit": 2});
        let page = super::sealed_calls::dispatch(
            &second.runner,
            &super::border::owner_of(&second),
            "session.history",
            page,
        )
        .await;
        let page = page.unwrap();
        let shown = page["messages"].as_array().unwrap();
        assert_eq!(shown[1]["row"]["model"], "acme/large-1", "{to}: {page}");
        let by = &shown[0]["row"]["changed_by"];
        assert_eq!(*by, json!(["hide-phones"]), "{to}: {page}");
    }
}

/// The host start as the coordinator asks for it, with or without a compaction provider in the
/// plan.
async fn host_start(
    world: &mut World,
    runner: &Arc<Runner>,
    route: &Binding,
    provider: bool,
) -> Result<Value, Refusal> {
    let to = route.identity.harness.clone();
    let (intent, _) = runner
        .test_staged_at(&route.session_ref().unwrap())
        .unwrap();
    let harness = world.harnesses[to.as_str()].clone();
    harness.launches.store(true, Ordering::SeqCst);
    if to == CLAUDE_CODE {
        let native = intent.native();
        *harness.content.lock().unwrap() = Some(ContentLocator::ClaudeCode {
            file: find(&world.root(), &format!("{native}.jsonl")).remove(0),
            session: native,
        });
        world.claude.push(intent.destination.clone());
    }
    if to == PI {
        // Pi's real attach reports the very journal the import staged.
        let file = hosts()
            .import_pi_path(&world.root(), &intent.destination)
            .unwrap();
        assert!(file.is_file());
        *harness.content.lock().unwrap() = Some(ContentLocator::Pi {
            file,
            session: intent.native(),
        });
    }
    let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
    if provider {
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let start = json!({"plan": plan, "send_id": "start", "model": model(&to)});
    dispatch(runner, route, "harness.host_start", start).await
}

/// A chat without a compaction provider has no list, takes no view and starts right away. One
/// with a provider waits for its view.
#[tokio::test]
async fn a_chat_without_a_compaction_provider_comes_without_a_list() {
    for to in [CLAUDE_CODE, OPENCODE2] {
        for provider in [true, false] {
            let case = format!("{to}, provider: {provider}");
            let shape = match to {
                CLAUDE_CODE => Shape::Opencode2,
                _ => Shape::ClaudeCode,
            };
            let (mut world, mut rig, package) = from_there(shape).await;
            let package = theirs(&package, |header| {
                if !provider {
                    header.compaction = None;
                }
            });
            let request = serve_theirs(&world, package, "two", to);
            let route = import_route(&rig, "two", to);
            let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
            assert_eq!(imported.get("list").is_some(), provider, "{case}");
            let (_, ready) = {
                let new = imported["session_ref_new"].as_str().unwrap();
                rig.runner.test_staged_at(new).unwrap()
            };
            let view = json!({"view": first_view(1, &ready.unwrap().cut)});
            if provider {
                let runner = rig.runner.clone();
                let early = host_start(&mut world, &runner, &route, true).await;
                assert_eq!(early.unwrap_err().code, "session_moving", "{case}");
                call(&rig.runner, &route, INSTALL_FIRST_VIEW, view)
                    .await
                    .unwrap();
            } else {
                let refused = call(&rig.runner, &route, INSTALL_FIRST_VIEW, view).await;
                assert_eq!(refused.unwrap_err().code, "install_view_refused", "{case}");
                // The list isn't told, and nobody gets it who guesses its id.
                let new = imported["session_ref_new"].as_str().unwrap();
                let (intent, _) = rig.runner.test_staged_at(new).unwrap();
                let asked = json!({"list_id": intent.cut_id(), "offset": 0, "limit": 10});
                let reader = as_module(&route, "magic-context");
                let page = call(&rig.runner, &reader, "harness_move.list_page", asked).await;
                assert_eq!(page.unwrap_err().code, "compaction_not_permitted", "{case}");
            }
            let runner = world.runner();
            let wrong = host_start(&mut world, &runner, &route, !provider).await;
            let wrong = wrong.unwrap_err();
            assert_eq!(wrong.code, "harness_move_plan_mismatch", "{case}");
            rig.runner = world.runner();
            let runner = rig.runner.clone();
            let started = host_start(&mut world, &runner, &route, provider).await;
            assert_eq!(started.unwrap()["started"], true, "{case}");
            assert_eq!(lists(&world), 0, "{case}: the used list is deleted");
            let abort = json!({"move_id": "two", "request_key": "late"});
            let late = call(&rig.runner, &route, ABORT, abort).await;
            assert_eq!(late.unwrap_err().code, "harness_move_started", "{case}");
            rig.runner = world.runner();
            let session = rig.runner.session(&route.session_ref().unwrap());
            assert_eq!(session.unwrap().unwrap().compaction.is_some(), provider);
        }
    }
}

#[path = "sealed_signs.rs"]
mod signs;
#[path = "sealed_young.rs"]
mod young;
