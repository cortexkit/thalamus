//! A chat with sealed parts moves to another computer: each computer has its own store, archive
//! folder and runner, both have the same storage key, and one stand-in door carries the streams.
//!
//! The chat has changed its harness before, so its oldest messages are only in sealed files. It
//! runs on Pi here, whose journal the live session's stream carries.
use super::*;
use crate::agent_data::decode;
use crate::agent_data::parts::{container, REF_KIND};
use crate::agent_data::receive::{test_root, FileHost, JournalHost, Receiver, TestInventory};
use crate::agent_streams::producer::{self, Producer};
use crate::agent_streams::{
    door::{Door, Transport},
    round_trip::{FileHosts, Listed},
    stand_in::StandInDoor,
    ContainerNaming, Pacing,
};
use crate::runner::host::PrivateHostPaths;
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use std::time::Duration;

#[path = "sealed_left_copy.rs"]
mod left_copy;

const AGENT: &str = "agent-1";
const PI_VERSION: &str = "1.11.0";
const PI_KIND: &str = "pi-session";

/// Where a computer keeps the journals of its chats on Pi.
struct Journals(PathBuf);

#[async_trait::async_trait]
impl JournalHost for Journals {
    fn data_root(&self) -> &Path {
        &self.0
    }
    async fn move_version(&self) -> Result<String, crate::runner::program_refusal::NoProgram> {
        Ok(PI_VERSION.into())
    }
    fn target(
        &self,
        _root: &Path,
        key: &str,
        _native: &str,
        _project: &Path,
        stored: Option<&PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody> {
        let paths = stored.cloned().map_or_else(|| self.pi_paths(key), Ok)?;
        Ok(paths.session_dir.join("session.jsonl"))
    }
    fn pi_paths(&self, key: &str) -> Result<PrivateHostPaths, ErrorBody> {
        Ok(PrivateHostPaths {
            holder_id: format!("pi-{key}"),
            session_dir: self.0.join("moved-in").join(key),
        })
    }
    fn advance_return_billing_cut(&self, _: &Path, _: &str, _: &str, _: u64) -> Result<(), String> {
        Ok(())
    }
    fn verify(
        &self,
        _: &Path,
        _: std::fs::File,
        _: &Path,
        _: &str,
        _: Option<&str>,
    ) -> Result<bool, ErrorBody> {
        Ok(true)
    }
}

/// One computer, and its copy of the chat while the chat is there.
struct Computer {
    world: World,
    rig: Rig,
    door: Arc<StandInDoor>,
    producer: Option<Producer>,
}

/// The requests and answers of one move, as they went over the wire.
type Sample = Vec<(String, Value, Value)>;

impl Computer {
    /// A new runner on this computer's store, set up as the module sets it up.
    fn restart(&mut self) {
        self.producer = None;
        self.rig.runner = self.world.runner();
        self.set_up();
    }

    fn set_up(&mut self) {
        let runner = &self.rig.runner;
        runner.set_moves_sealed_parts(true);
        let root = self.world.root();
        let receiver = Receiver::new(
            &root,
            self.door.clone(),
            Arc::new(TestInventory {
                roots: vec![test_root(root.join("project"), "bound")],
                resolves: "the-project",
            }),
            None,
        );
        let host = FileHost::Pi(Arc::new(Journals(root)));
        runner.set_move_receiver(receiver.with_file_hosts(Some(host), None));
    }

    /// Stream the chat from now on, which a move needs at its source.
    fn stream(&mut self) {
        let runner = &self.rig.runner;
        let producer = producer::spawn(producer::Parts {
            store: self.world.store.clone(),
            door: self.door.clone(),
            heads: Listed::new(runner, &[&self.rig.key]),
            hosts: Arc::new(FileHosts(PI_VERSION.into())),
            pacing: Pacing::default(),
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap();
        runner.set_move_cover(producer.cover.clone());
        let native = self.native();
        runner.note_pi_move_version(&self.rig.key, &native, PI_VERSION);
        self.producer = Some(producer);
    }

    fn native(&self) -> String {
        let session = self.rig.runner.session(&self.rig.key).unwrap().unwrap();
        session.launch.native_id.unwrap().0
    }

    fn journal(&self) -> PathBuf {
        let paths = Journals(self.world.root()).pi_paths(&self.rig.key);
        paths.unwrap().session_dir.join("session.jsonl")
    }

    /// Write what Pi has said since the journal was written last.
    fn write_journal(&self) {
        let path = self.journal();
        let mut text = std::fs::read_to_string(&path).unwrap_or_default();
        if text.is_empty() {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let header = json!({"type": "session", "version": 3, "id": self.native(),
                "cwd": self.world.root().join("project")});
            text = format!("{header}\n");
        }
        for row in self.rig.host.rows.lock().unwrap().iter() {
            let id = format!("\"id\":{}", row["id"]);
            if !text.contains(&id) {
                text.push_str(&format!("{row}\n"));
            }
        }
        std::fs::write(path, text).unwrap();
    }

    async fn call(&self, op: &str, params: Value) -> Result<Value, ErrorBody> {
        let body = json!({"method": format!("agent_data.{op}"), "params": params}).to_string();
        let request = decode(body.as_bytes())?;
        self.rig.runner.agent_data(request).await
    }

    fn reads(&self) -> Arc<Runner> {
        self.rig.runner.clone()
    }

    fn archive(&self) -> PathBuf {
        self.world.root().join("closed-history/closed-history")
    }

    fn count(&self, table: &str) -> u64 {
        self.world
            .store
            .with_read(|conn| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
            })
            .unwrap() as u64
    }

    /// Nothing runs in the chat, and its journal has everything.
    fn at_rest(&mut self) {
        self.write_journal();
        end_turn(&self.rig.runner, &self.rig.key);
        // A runner takes one producer, which goes on with what the journal has gained.
        if self.producer.is_none() {
            self.stream();
        }
    }

    /// `prepare`, repeated as the mover repeats it while the chat's stream is still filled for
    /// the first time.
    async fn prepare(&self, params: Value) -> Result<Value, ErrorBody> {
        let mut answer = self.call("prepare", params.clone()).await;
        for _ in 0..1_000 {
            if !matches!(&answer, Err(error) if error.code == RefusalCode::Busy) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            answer = self.call("prepare", params.clone()).await;
        }
        answer
    }

    /// Everything a person or the chat's compaction provider can ask of the old messages.
    async fn old_messages(&self, border: u64) -> Value {
        let owner = owner_of(&self.rig);
        let rows = closed_messages(&self.reads(), &owner, border).await;
        let mut tags = Vec::new();
        for tag in 1..=60 {
            let page = json!({"select": {"by": "tags", "tags": [tag]}, "detail": "full"});
            let page = dispatch(&self.reads(), &self.rig.provider, "session.entries", page).await;
            tags.push(page.unwrap()["entries"].clone());
        }
        json!({"rows": rows, "tags": tags})
    }
}

/// The parts a chat needs, as the cut of `computer` names them.
fn part_refs(parts: &[SealedPart]) -> Vec<Value> {
    let refs = parts.iter();
    refs.map(|part| json!({"ref_kind": REF_KIND, "ref": part.locator}))
        .collect()
}

fn refs_of(chat: &str, parts: &[SealedPart]) -> Value {
    let mut refs = vec![json!({"ref_kind": PI_KIND, "ref": chat})];
    refs.extend(part_refs(parts));
    json!(refs)
}

/// A cut of its own for every move.
fn cut(n: u32) -> String {
    format!("{n:032x}")
}

/// A chat whose first half was on OpenCode and is sealed, on Pi, and an empty second computer.
async fn two() -> (Computer, Computer, u64, Vec<SealedPart>) {
    let door = Arc::new(StandInDoor::uploading());
    let (mut world, mut first) = usual(Shape::Opencode2).await;
    first.rewrite(|session| session.launch.agent = Some(AGENT.into()));
    let moved = move_chat(&mut world, &mut first, "one", PI).await;
    let mut rig = chat_at(&world, &first, Shape::Pi, &moved.intent, &moved.view);
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let border = border_of(&moved.frozen);
    let parts = sealed_parts(&moved.frozen);
    let journal = Files::new(&world.root(), &moved.intent, hosts());
    let journal = journal.file.unwrap();
    let mut here = Computer {
        world,
        rig,
        door: door.clone(),
        producer: None,
    };
    let to = here.journal();
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    std::fs::copy(journal, &to).unwrap();
    let paths = Journals(here.world.root()).pi_paths(&here.rig.key).unwrap();
    let native = here.native();
    here.rig.rewrite(|session| {
        session.launch.private_host_paths = Some(paths);
        session.content = Some(ContentLocator::Pi {
            file: to,
            session: native,
        });
    });
    here.restart();

    let (world, rig) = usual(Shape::Opencode2).await;
    let mut there = Computer {
        world,
        rig,
        door,
        producer: None,
    };
    there.restart();
    install_fences(&here);
    install_fences(&there);
    (here, there, border, parts)
}

/// A store in use has these: they keep rows of deleted chats from coming back.
fn install_fences(computer: &Computer) {
    let fences: i64 = computer
        .world
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='trigger'
                 AND tbl_name='harness_runner_closed_session'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(fences > 0, "the store has its write fences");
}

/// Prepare, seal and export at the source, as the mover does.
async fn send(from: &mut Computer, id: &str, parts: &[SealedPart], sample: &mut Sample) -> Value {
    from.at_rest();
    let refs = refs_of(&from.rig.key, parts);
    let busy = from.call("busy", json!({"refs": refs})).await.unwrap();
    for state in busy["refs"].as_array().unwrap() {
        assert_eq!(state["state"], "idle", "{busy}");
    }
    let params = json!({"refs": refs, "cutId": id, "others": []});
    let prepared = from.prepare(params.clone()).await.unwrap();
    sample.push(("prepare".into(), params.clone(), prepared.clone()));
    assert_eq!(from.call("prepare", params).await.unwrap(), prepared);
    for item in prepared["items"].as_array().unwrap() {
        let (stream, end) = (item["sessionRef"].as_str(), item["endOffset"].as_u64());
        from.door.seal_for_move(id, stream.unwrap(), end.unwrap());
    }
    let params = json!({"refs": refs, "cutId": id});
    let exported = from.call("export", params.clone()).await.unwrap();
    sample.push(("export".into(), params, exported));
    refs
}

/// The same admission that a chat's first start on the other computer makes, after a restart of
/// the module there.
fn admit(from: &Computer, to: &mut Computer) {
    admit_running(from, to);
    to.restart();
}

/// [`admit`] in the runner that took the chat in.
fn admit_running(from: &Computer, to: &mut Computer) {
    let mut session = from.rig.runner.session(&from.rig.key).unwrap().unwrap();
    let project = to.world.root().join("project");
    session.project_root = project.to_str().unwrap().to_owned();
    let paths = Journals(to.world.root()).pi_paths(&from.rig.key).unwrap();
    session.content = Some(ContentLocator::Pi {
        file: paths.session_dir.join("session.jsonl"),
        session: from.native(),
    });
    session.launch.private_host_paths = Some(paths);
    // The start begins a line of its own, and the one that came along takes its place.
    session.lineage = "lin_started".into();
    to.rig
        .runner
        .store
        .write(&from.rig.key, |tx| {
            tx.put_session(&session, to.rig.runner.now())?;
            assert!(runner_snapshot::take_pending(tx.tx, &from.rig.key).unwrap());
            Ok(())
        })
        .unwrap();
    let host = &to.world.harnesses[PI].rows;
    *host.rows.lock().unwrap() = from.rig.host.rows.lock().unwrap().clone();
    to.rig.host = host.clone();
    to.rig.shape = Shape::Pi;
    to.rig.key.clone_from(&from.rig.key);
    to.rig.provider = from.rig.provider.clone();
    to.rig.version = from.rig.version;
    to.rig.at_ms = from.rig.at_ms;
}

/// Import and activate at the receiver, and let the source go.
async fn arrive(
    from: &mut Computer,
    to: &mut Computer,
    id: &str,
    refs: &Value,
    sample: &mut Sample,
) {
    let params = json!({"refs": refs, "cutId": id});
    let diverged = to.call("diverged", params.clone()).await.unwrap();
    for state in diverged["refs"].as_array().unwrap() {
        assert_eq!(state["state"], "at_cut", "{diverged}");
    }
    sample.push(("diverged".into(), params.clone(), diverged));
    for op in ["import", "activate"] {
        let answer = to.call(op, params.clone()).await;
        let answer = answer.unwrap_or_else(|error| panic!("{op}: {error:?}"));
        sample.push((op.into(), params.clone(), answer.clone()));
        to.restart();
        assert_eq!(to.call(op, params.clone()).await.unwrap(), answer);
    }
    let mut released = params;
    released["holder"] = json!("the-other-computer");
    let answer = from.call("release", released.clone()).await.unwrap();
    sample.push(("release".into(), released, answer));
    admit(from, to);
}

async fn go(from: &mut Computer, to: &mut Computer, id: &str, parts: &[SealedPart]) -> Sample {
    let mut sample = Vec::new();
    let refs = send(from, id, parts, &mut sample).await;
    arrive(from, to, id, &refs, &mut sample).await;
    sample
}

/// The parts of the chat as its records name them now.
fn parts_now(computer: &Computer) -> Vec<SealedPart> {
    computer.rig.runner.test_closed_parts(&computer.rig.key)
}

/// Agent Coordination's call at the computer the chat has left for good.
async fn release_part(computer: &Computer, part: &SealedPart, key: &str) -> Result<Value, Refusal> {
    let request = json!({"part": {"store": part.store, "locator": part.locator,
        "incarnation": part.incarnation}, "request_key": key});
    let owner = owner_of(&computer.rig);
    call(
        &computer.rig.runner,
        &owner,
        "sealed_history.release_part",
        request,
    )
    .await
}

/// Every file of the archive with its bytes, without the leases.
fn files(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut folders = vec![folder.to_owned()];
    while let Some(at) = folders.pop() {
        for entry in std::fs::read_dir(at).into_iter().flatten() {
            let path = entry.unwrap().path();
            let name = path
                .strip_prefix(folder)
                .unwrap()
                .to_str()
                .unwrap()
                // As the module names them, on Windows too.
                .replace('\\', "/");
            if name.starts_with("leases") || name.contains("floor") {
                continue;
            }
            if path.is_dir() {
                folders.push(path);
            } else {
                found.insert(name, std::fs::read(path).unwrap());
            }
        }
    }
    found
}

fn reason(error: &ErrorBody) -> &str {
    error.detail.as_ref().unwrap()["reason"].as_str().unwrap()
}

#[tokio::test]
async fn a_chat_goes_to_another_computer_and_back_and_there_again_with_its_old_messages() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    let sent = files(&here.archive());

    let sample = go(&mut here, &mut there, &cut(1), &parts).await;
    record(&sample, "move", &parts, &here);
    assert_eq!(files(&there.archive()), sent, "byte for byte");
    assert_eq!(there.old_messages(border).await, before);
    assert_eq!(parts_now(&there), parts);

    // The chat goes on there, and its part grows.
    let (system, tools) = surface();
    take_turns(&mut there.rig, 3).await;
    there.rig.hand_over(4).await;
    there.rig.step(&system, &tools).await;
    end_turn(&there.rig.runner, &there.rig.key);
    let grown = grown(&there, &parts[0]).await;
    assert!(grown.through.ordinal > border);

    // The part here is an older state of the one that comes back.
    go(&mut there, &mut here, &cut(2), &parts).await;
    assert_eq!(here.old_messages(border).await, before);
    assert_eq!(files(&here.archive()), files(&there.archive()));
    assert_eq!(own_part(&here), grown);

    // Now each computer's part goes once the chat has left it for good.
    assert_eq!(
        release_part(&there, &parts[0], "gone").await.unwrap(),
        json!({"released": true})
    );
    assert!(files(&there.archive()).is_empty());
    go(&mut here, &mut there, &cut(3), &parts).await;
    assert_eq!(there.old_messages(border).await, before);
    let in_use = release_part(&there, &parts[0], "in use").await.unwrap_err();
    assert_eq!(in_use.code, "sealed_part_in_use");
    assert_eq!(
        release_part(&here, &parts[0], "gone").await.unwrap(),
        json!({"released": true})
    );
    assert!(files(&here.archive()).is_empty());
    go(&mut there, &mut here, &cut(4), &parts).await;
    assert_eq!(here.old_messages(border).await, before);
}

/// The chat changed its program on this computer once, and that change is still on record here.
/// The move back ends with the chat's next start, so that record must not refuse it. A chat on Pi
/// starts with its next message, one on another harness when Agent Coordination calls
/// `harness.host_start`. Both ask the same question about the record.
#[tokio::test]
async fn a_chat_that_comes_back_to_where_it_changed_its_program_starts_again() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    assert!(here.rig.runner.test_staged_at(&here.rig.key).is_some());
    let native = here.native();
    go(&mut here, &mut there, &cut(1), &parts).await;
    let refs = send(&mut there, &cut(2), &parts, &mut Vec::new()).await;
    let params = json!({"refs": refs, "cutId": cut(2)});
    for op in ["import", "activate"] {
        here.call(op, params.clone()).await.unwrap();
    }

    let mut route = owner_of(&here.rig);
    route.set_folder(here.world.root().join("project"));
    let stamp = route.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some(AGENT.into());
    stamp.project_id = Some("the-project".into());
    let pi = &here.world.harnesses[PI];
    pi.launches.store(true, Ordering::SeqCst);
    *pi.content.lock().unwrap() = Some(ContentLocator::Pi {
        file: here.journal(),
        session: native,
    });
    let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let next = json!({"prompt": "back again", "plan": plan, "send_id": "next",
        "model": model(PI)});
    let sent = dispatch(&here.rig.runner, &route, "session.send", next)
        .await
        .unwrap();
    assert!(
        sent["state"] == "pending" || sent["state"] == "active",
        "{sent}"
    );
    let after = here.old_messages(border).await;
    assert_eq!(after["rows"], before["rows"]);
    for tag in 0..60 {
        // How many tokens a part is worth is an estimate that the chat's start may change.
        let part = |answers: &Value| {
            let mut entries = answers["tags"][tag].clone();
            for entry in entries.as_array_mut().into_iter().flatten() {
                for part in entry["parts"].as_array_mut().unwrap() {
                    part.as_object_mut().unwrap().remove("tokens");
                }
            }
            entries
        };
        assert_eq!(part(&after), part(&before), "tag {}", tag + 1);
    }
}

/// The part that the chat goes on writing, once it reaches past `old`.
async fn grown(computer: &Computer, old: &SealedPart) -> SealedPart {
    for _ in 0..2_000 {
        let part = own_part(computer);
        if part.through.ordinal > old.through.ordinal {
            return part;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let why = computer.rig.runner.why_unsealed(&computer.rig.key);
    panic!("the part didn't grow: {why:?}");
}

fn own_part(computer: &Computer) -> SealedPart {
    computer
        .rig
        .runner
        .test_own_closed_part(&computer.rig.key)
        .unwrap()
}

#[tokio::test]
async fn a_cut_without_every_part_is_refused_and_freezes_nothing() {
    let (mut here, _there, _, parts) = two().await;
    here.at_rest();
    let chat = here.rig.key.clone();
    let part = part_refs(&parts);
    let elsewhere = json!([{"ref_kind": "broca-sealed-part", "ref": "p1.other"}]);
    for (case, refs, others) in [
        ("no part", refs_of(&chat, &[]), Some(json!([]))),
        ("another part", refs_of(&chat, &[]), Some(elsewhere)),
        ("an older caller", refs_of(&chat, &[]), None),
        (
            "an older caller with the part",
            refs_of(&chat, &parts),
            None,
        ),
    ] {
        let mut params = json!({"refs": refs, "cutId": cut(1)});
        if let Some(others) = others {
            params["others"] = others;
        }
        let refused = here.call("prepare", params).await.unwrap_err();
        assert_eq!(refused.code, RefusalCode::ParticipantFailed, "{case}");
        assert_eq!(reason(&refused), "sealed_history_not_carried", "{case}");
        assert_eq!(
            here.count("runner_move_freeze"),
            1,
            "{case}: only the old switch"
        );
        assert!(here.rig.runner.check_move_write(&chat).is_ok(), "{case}");
        let status = json!({"refs": [], "cutId": cut(1)});
        let status = here.call("status", status).await.unwrap();
        assert_eq!(status, json!({"step": "none"}), "{case}");
    }
    // A part of the same module in another request of the cut counts.
    let params = json!({"refs": refs_of(&chat, &[]), "cutId": cut(1), "others": part});
    here.prepare(params.clone()).await.unwrap();
    // 0.1.1 reads the saved request strictly, by a contract that hasn't got the member.
    let saved: String = here
        .world
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT request FROM runner_move_reply WHERE cut_id=?1 AND op='agent_data.prepare'",
                [cut(1)],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(
        saved.contains(&cut(1)) && !saved.contains("others"),
        "{saved}"
    );
    // The rest of the cut is part of the request that is answered again.
    let mut changed = params;
    changed["others"] = json!([]);
    let refused = here.call("prepare", changed).await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::IdReused);
}

#[tokio::test]
async fn with_the_switch_off_the_kind_is_unknown_and_the_chat_stays() {
    let (mut here, _there, _, parts) = two().await;
    here.at_rest();
    let on = here.call("describe", json!({})).await.unwrap();
    assert_eq!(on["features"], json!(["prepare_others"]));
    assert!(on["ref_kinds"]
        .as_array()
        .unwrap()
        .contains(&json!(REF_KIND)));
    let format = on["formats"]["writes"][REF_KIND].clone();
    assert!(format.as_str().unwrap().starts_with("broca-sessions/"));
    let reads = on["formats"]["reads"].as_array().unwrap();
    assert!(reads.contains(&format) && reads.contains(&json!("broca-sessions/1")));

    here.rig.runner.set_moves_sealed_parts(false);
    let off = here.call("describe", json!({})).await.unwrap();
    assert_eq!(off.get("features"), None);
    assert!(!off.to_string().contains("sealed"), "{off}");
    let refs = refs_of(&here.rig.key, &parts);
    let whole = json!({"refs": refs, "cutId": cut(1), "others": []});
    let refused = here.call("prepare", whole).await.unwrap_err();
    assert_eq!(reason(&refused), "sealed_history_not_carried");
    for op in ["busy", "prepare"] {
        let mut params = json!({"refs": part_refs(&parts)});
        if op == "prepare" {
            params["cutId"] = json!(cut(1));
        }
        let refused = here.call(op, params).await.unwrap_err();
        assert_eq!(refused.code, RefusalCode::UnknownRef, "{op}");
    }
}

#[tokio::test]
async fn a_computer_without_the_key_refuses_before_it_writes_anything() {
    let (mut here, mut there, _, parts) = two().await;
    let mut sample = Vec::new();
    let refs = send(&mut here, &cut(1), &parts, &mut sample).await;
    there.world.vault = Arc::new(Vault {
        locked: true.into(),
        ..Vault::default()
    });
    there.restart();
    let params = json!({"refs": refs, "cutId": cut(1)});
    let refused = there.call("import", params.clone()).await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable, "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "deployment_key_missing", "key_id": 1}))
    );
    assert!(refused.message.contains("storage key 1"), "{refused:?}");
    sample.clear();
    sample.push(("import".into(), params.clone(), wire(&refused)));
    record(&sample, "missing-key", &parts, &here);
    assert!(files(&there.world.root().join("closed-history")).is_empty());
    assert_eq!(there.count("runner_move_cut"), 0);

    there.world.vault = Arc::default();
    there.restart();
    there.call("import", params).await.unwrap();
}

fn wire(error: &ErrorBody) -> Value {
    json!({"code": error.code.as_str(), "message": error.message, "detail": error.detail})
}

#[tokio::test]
async fn a_stop_at_any_step_of_the_arrival_is_made_good_by_the_same_call() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    let sent = files(&here.archive());
    let refs = send(&mut here, &cut(1), &parts, &mut Vec::new()).await;
    let params = json!({"refs": refs, "cutId": cut(1)});
    let mut stops: Vec<(&str, String)> = ["import.downloaded", "import.unpacked"]
        .into_iter()
        .chain(["activate.started", "activate.placed"])
        .map(|at| (at.split('.').next().unwrap(), at.to_owned()))
        .collect();
    // And before each file that is put in place, of which the head goes last.
    let mut names: Vec<_> = sent.keys().cloned().collect();
    names.sort_by_key(|name| (name.ends_with("/head"), name.clone()));
    assert!(names.len() > 2);
    stops.splice(3..3, names.into_iter().map(|name| ("activate", name)));
    let mut done = false;
    for (op, at) in stops {
        if op == "activate" && !done {
            there.call("import", params.clone()).await.unwrap();
            done = true;
        }
        there.rig.runner.part_stops.arm(&at);
        if at.contains('/') {
            let refused = there.call(op, params.clone()).await.unwrap_err();
            assert_eq!(refused.code, RefusalCode::Unavailable, "{at}: {refused:?}");
        } else {
            let stopped = tokio::select! {
                answer = there.call(op, params.clone()) => Err(answer),
                () = there.rig.runner.part_stops.reached() => Ok(()),
            };
            assert!(stopped.is_ok(), "{at}: {stopped:?}");
        }
        there.restart();
        if op == "activate" {
            // The files are going to their places, so the move can only go forward.
            let refused = there.call("abort", params.clone()).await.unwrap_err();
            assert_eq!(refused.code, RefusalCode::Unavailable, "{at}");
            assert_eq!(there.count("harness_runner_closed_part"), 0, "{at}");
        }
    }
    there.call("activate", params).await.unwrap();
    let released = json!({"refs": refs, "cutId": cut(1), "holder": "the-other-computer"});
    here.call("release", released).await.unwrap();
    admit(&here, &mut there);
    assert_eq!(files(&there.archive()), sent);
    assert_eq!(there.old_messages(border).await, before);
    let waiting = there
        .world
        .root()
        .join("closed-history/closed-history-arriving");
    assert!(files(&waiting).is_empty());
}

#[tokio::test]
async fn a_move_that_is_called_off_leaves_both_computers_as_they_were() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    // Messages wait to be sealed when the move begins: nothing sealed them until now.
    here.rig
        .runner
        .hold_part_for_test("test", &parts[0].locator);
    let (system, tools) = surface();
    take_turns(&mut here.rig, 3).await;
    here.rig.hand_over(4).await;
    here.rig.step(&system, &tools).await;
    let refs = send(&mut here, &cut(1), &parts, &mut Vec::new()).await;
    here.rig.runner.end_hold_for_test("test");
    let params = json!({"refs": refs, "cutId": cut(1)});
    there.call("import", params.clone()).await.unwrap();
    let held = release_part(&here, &parts[0], "early").await.unwrap_err();
    assert_eq!(held.code, "sealed_part_in_use");
    // Between prepare and the end of the cut no seal step begins.
    let still = files(&here.archive());
    here.rig.runner.queue_sealing_for_test(&here.rig.key);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(files(&here.archive()), still);
    assert_eq!(own_part(&here), parts[0]);

    there.call("abort", params.clone()).await.unwrap();
    here.call("abort", params).await.unwrap();
    assert_eq!(there.count("harness_runner_closed_part"), 0);
    assert!(files(&there.world.root().join("closed-history")).is_empty());
    assert_eq!(here.old_messages(border).await, before);

    // What waited is sealed now, without anything new in the chat. The next move brings it.
    let grown = grown(&here, &parts[0]).await;
    go(&mut here, &mut there, &cut(2), &parts).await;
    assert_eq!(own_part(&there), grown);
    assert_eq!(there.old_messages(border).await, before);
}

/// Let the chat close more messages. They are sealed as soon as nobody holds its part.
async fn close_more(computer: &mut Computer) {
    let (system, tools) = surface();
    take_turns(&mut computer.rig, 3).await;
    computer.rig.hand_over(4).await;
    computer.rig.step(&system, &tools).await;
}

/// The part, after the job that seals has done for the chat what it can do now.
async fn sealed_now(computer: &Computer) -> SealedPart {
    let root = computer.world.root().join("closed-history");
    computer.rig.seal(&root).await
}

/// The cut names the digests of the files it copied. A seal step after the restart would change
/// the files, and the messages in them would come from another state than the cut's.
#[tokio::test]
async fn a_restart_during_a_move_leaves_the_files_of_the_part_as_they_were_copied() {
    let (mut here, _there, _, parts) = two().await;
    // The part alone, as when the cut of the chat itself comes later: the chat goes on, and
    // nothing but the hold on its part keeps the job from sealing.
    let refs = json!(part_refs(&parts));
    let mut prepare = json!({"refs": refs, "cutId": cut(1)});
    prepare["others"] = json!([]);
    here.prepare(prepare).await.unwrap();
    let copied = files(&here.archive());
    close_more(&mut here).await;

    here.restart();
    assert_eq!(sealed_now(&here).await, parts[0]);
    assert_eq!(files(&here.archive()), copied);

    // There was something to seal all the time.
    let params = json!({"refs": refs, "cutId": cut(1)});
    here.call("abort", params).await.unwrap();
    let after = sealed_now(&here).await;
    assert!(after.through.ordinal > parts[0].through.ordinal);
}

/// A chat whose move can't begin has nothing new to say, so no later view asks for its sealing.
#[tokio::test]
async fn a_chat_whose_move_could_not_begin_goes_on_sealing_by_itself() {
    let (mut here, _there, _, parts) = two().await;
    here.rig
        .runner
        .hold_part_for_test("test", &parts[0].locator);
    close_more(&mut here).await;
    // The job has given up for now. It would look again after five minutes.
    assert_eq!(sealed_now(&here).await, parts[0]);
    here.rig.runner.end_hold_for_test("test");
    here.write_journal();
    end_turn(&here.rig.runner, &here.rig.key);

    // Nothing streams the chat yet. That is found out when the chat and its part are held.
    let refs = refs_of(&here.rig.key, &parts);
    let params = json!({"refs": refs, "cutId": cut(1), "others": []});
    let refused = here.call("prepare", params).await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable);
    assert!(refused.message.contains("producer"), "{refused:?}");
    assert!(here.rig.runner.check_move_write(&here.rig.key).is_ok());

    grown(&here, &parts[0]).await;
}

/// The module here isn't restarted between the last read of the old messages and their return, so
/// it still has the part open. The files of the part are then taken away, which tells the two
/// apart: a part that is opened anew isn't there yet, and one that was kept open is lost.
#[tokio::test]
async fn old_messages_that_came_back_are_read_from_the_files_that_came() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    let refs = send(&mut there, &cut(2), &parts, &mut Vec::new()).await;
    let params = json!({"refs": refs, "cutId": cut(2)});
    for op in ["import", "activate"] {
        here.call(op, params.clone()).await.unwrap();
    }
    let mut released = params;
    released["holder"] = json!("the-other-computer");
    there.call("release", released).await.unwrap();
    admit_running(&there, &mut here);
    assert_eq!(parts_now(&here), parts, "the same part, read before");

    let (place, away) = (here.archive(), here.world.root().join("away"));
    std::fs::rename(&place, &away).unwrap();
    let page = json!({"from_ordinal": 1, "limit": 3, "include_sealed": true});
    let owner = owner_of(&here.rig);
    let refused = dispatch(&here.reads(), &owner, "session.read", page).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code, "sealed_part_unreadable");
    assert_eq!(refused.detail.unwrap()["reason"], "io");
    let _ = std::fs::remove_dir_all(&place);
    std::fs::rename(&away, &place).unwrap();
    assert_eq!(here.old_messages(border).await, before);
}

#[tokio::test]
async fn an_earlier_copy_in_front_of_the_last_header_changes_nothing() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    // The discard after the first move never reached the cloud, so the first copy is still there.
    let refs = send(&mut here, &cut(1), &parts, &mut Vec::new()).await;
    let params = json!({"refs": refs, "cutId": cut(1)});
    here.call("abort", params).await.unwrap();
    let stream = container(&parts[0].locator);
    let first = here.door.stream(&stream).1.len();
    let (system, tools) = surface();
    take_turns(&mut here.rig, 3).await;
    here.rig.hand_over(4).await;
    here.rig.step(&system, &tools).await;
    grown(&here, &parts[0]).await;
    go(&mut here, &mut there, &cut(2), &parts).await;
    let (floor, bytes) = here.door.stream(&stream);
    assert!(
        floor == 0 && bytes.len() > 2 * first,
        "both copies are there"
    );
    assert_eq!(files(&there.archive()), files(&here.archive()));
    assert_eq!(there.old_messages(border).await, before);
}

#[tokio::test]
async fn a_part_that_differs_here_is_refused_at_the_import() {
    let (mut here, mut there, _, parts) = two().await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    // The chat went on there, but the part here has something the other one never had.
    let (name, mut bytes) = files(&here.archive())
        .into_iter()
        .find(|(name, _)| name.starts_with("objects/"))
        .unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(here.archive().join(&name), bytes).unwrap();
    let other = files(&here.archive());
    let mut sample = Vec::new();
    let refs = send(&mut there, &cut(2), &parts, &mut sample).await;
    let params = json!({"refs": refs, "cutId": cut(2)});
    let refused = here.call("import", params.clone()).await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::ParticipantFailed);
    assert_eq!(reason(&refused), "sealed_part_differs");
    assert_eq!(files(&here.archive()), other, "nothing here is touched");
    let sample = vec![("import".into(), params, wire(&refused))];
    record(&sample, "part-differs", &parts, &there);
}

#[tokio::test]
async fn a_part_that_is_not_in_place_yet_may_be_asked_for_again_for_ten_minutes() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    // Another module puts its parts in place on its own time. This one's stands for it here.
    let (place, away) = (there.archive(), there.world.root().join("away"));
    std::fs::rename(&place, &away).unwrap();
    there.restart();
    let read = |there: &Computer| {
        let (runner, owner) = (there.reads(), owner_of(&there.rig));
        async move {
            let page = json!({"from_ordinal": 1, "limit": 3, "include_sealed": true});
            dispatch(&runner, &owner, "session.read", page).await
        }
    };
    let early = read(&there).await.unwrap_err();
    assert_eq!(early.code, "sealed_part_unreadable");
    assert_eq!(early.detail.unwrap()["reason"], "io");
    // The time counts from the move, whatever restarts in between.
    there
        .world
        .clock
        .fetch_add(11 * 60 * 1000, Ordering::SeqCst);
    there.restart();
    let late = read(&there).await.unwrap_err();
    assert_eq!(late.detail.unwrap()["reason"], "missing");
    // Neither answer is kept.
    let _ = std::fs::remove_dir_all(&place);
    std::fs::rename(&away, &place).unwrap();
    assert_eq!(there.old_messages(border).await, before);
}

/// Where the requests and answers of these moves are kept for other modules.
fn samples() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-sealed-part-moves-v1-pretag")
}

/// Compare `sample` with the kept files, or write them when `THALAMUS_SEALED_PART_SAMPLES_DIR`
/// names a folder. What a run makes up anew has a fixed name in them.
fn record(sample: &Sample, case: &str, parts: &[SealedPart], from: &Computer) {
    let mut names = vec![(from.rig.key.clone(), "a".repeat(32))];
    for (n, part) in parts.iter().enumerate() {
        names.push((container(&part.locator), format!("{:032x}", 0xb0 + n)));
        let locator = format!("p1.{:016x}.{}", 0xc0 + n, "d".repeat(64));
        names.push((part.locator.clone(), locator));
    }
    let digests = |value: &Value| -> Vec<String> {
        let items = value["items"].as_array().cloned().unwrap_or_default();
        let digest = |item: &Value| item["digest"].as_str().map(str::to_owned);
        items.iter().filter_map(digest).collect()
    };
    for digest in sample.iter().flat_map(|(_, _, answer)| digests(answer)) {
        if !names.iter().any(|(known, _)| *known == digest) {
            let made_up = format!("{:064x}", 0xe0 + names.len());
            names.push((digest, made_up));
        }
    }
    let written = std::env::var_os("THALAMUS_SEALED_PART_SAMPLES_DIR").map(PathBuf::from);
    for (n, (op, request, answer)) in sample.iter().enumerate() {
        let body = json!({"method": format!("agent_data.{op}"), "params": request});
        let refused = answer.get("code").is_some();
        let reply = if refused {
            answer.clone()
        } else {
            json!({ "result": answer })
        };
        for (what, value) in [("request", body), ("reply", reply)] {
            let mut value = value;
            // The length depends on the time that the messages are written with.
            // Indexing would add the members to a value that lacks them.
            let items = value.pointer_mut("/result/items");
            for item in items.and_then(Value::as_array_mut).into_iter().flatten() {
                item["endOffset"] = json!(4096);
            }
            let mut text = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
            for (made, fixed) in &names {
                text = text.replace(made, fixed);
            }
            let name = format!("{case}-{:02}-{op}-{what}.json", n + 1);
            match &written {
                Some(folder) => std::fs::write(folder.join(name), text).unwrap(),
                None => {
                    let kept = std::fs::read_to_string(samples().join(&name));
                    assert_eq!(kept.unwrap(), text, "{name}");
                }
            }
        }
    }
}

#[test]
fn the_kept_samples_have_the_listed_digests() {
    let sums = std::fs::read_to_string(samples().join("SHA256SUMS")).unwrap();
    let mut listed = BTreeSet::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(samples().join(name)).unwrap();
        assert_eq!(format!("{:x}", sha2_digest(&bytes)), digest, "{name}");
        listed.insert(name.to_owned());
    }
    for entry in std::fs::read_dir(samples()).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(
            name == "SHA256SUMS" || listed.contains(&name),
            "{name} isn't listed"
        );
    }
}

/// A discard waits while a cut still needs the container, and empties it once it is over.
#[tokio::test]
async fn both_computers_owe_the_discard_of_a_container_once_the_move_is_over() {
    let (mut here, mut there, _, parts) = two().await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    let stream = container(&parts[0].locator);
    for computer in [&here, &there] {
        let owed: (String, bool) = computer
            .world
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT agent_id,confirmed FROM harness_runner_stream_discard
                     WHERE session_ref=?1",
                    [&stream],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(owed, (String::new(), true));
    }
    let door: Arc<dyn Transport> = here.door.clone();
    let end = Door::new(door).discard(&stream).await.unwrap();
    // The next move goes on at the old end.
    go(&mut there, &mut here, &cut(2), &parts).await;
    assert_eq!(here.door.stream(&stream).0, end);
}

#[tokio::test]
async fn a_part_is_kept_until_its_chat_has_arrived_and_goes_after_the_chat_left() {
    let (mut here, mut there, _, parts) = two().await;
    here.at_rest();
    // The part alone, as when the cut of the chat itself comes later.
    let refs = json!(part_refs(&parts));
    let params = json!({"refs": refs, "cutId": cut(1)});
    let mut prepare = params.clone();
    prepare["others"] = json!([]);
    let prepared = here.prepare(prepare).await.unwrap();
    let item = &prepared["items"][0];
    let (stream, end) = (item["sessionRef"].as_str(), item["endOffset"].as_u64());
    here.door
        .seal_for_move(&cut(1), stream.unwrap(), end.unwrap());
    here.call("export", params.clone()).await.unwrap();
    for op in ["import", "activate"] {
        there.call(op, params.clone()).await.unwrap();
    }
    let early = release_part(&there, &parts[0], "early").await.unwrap_err();
    assert_eq!(early.code, "sealed_part_in_use");
    let mut released = params;
    released["holder"] = json!("the-other-computer");
    here.call("release", released).await.unwrap();

    go(&mut here, &mut there, &cut(2), &parts).await;
    let used = release_part(&there, &parts[0], "used").await.unwrap_err();
    assert_eq!(used.code, "sealed_part_in_use");
    go(&mut there, &mut here, &cut(3), &parts).await;
    // The copy that the chat left behind can be deleted before the part is.
    let runner = &there.rig.runner;
    runner.forget_closed_place_for_test(&there.rig.key);
    let stranger = {
        let mut binding = owner_of(&there.rig);
        binding.principal = Some(Principal::Reserved {
            module_id: "stranger".into(),
        });
        let request = json!({"part": {"store": parts[0].store, "locator": parts[0].locator,
            "incarnation": parts[0].incarnation}, "request_key": "stranger"});
        call(
            &there.rig.runner,
            &binding,
            "sealed_history.release_part",
            request,
        )
        .await
    };
    assert_eq!(stranger.unwrap_err().code, "harness_move_not_permitted");
    assert_eq!(
        release_part(&there, &parts[0], "gone").await.unwrap(),
        json!({"released": true})
    );
    assert!(files(&there.archive()).is_empty());
}

/// `others` names what the other requests of the cut hold, a chat's session among it. That says
/// nothing about this request's own references: no chat is missing because it stands there, and
/// none is taken because of it.
#[tokio::test]
async fn a_session_among_the_others_is_neither_missing_nor_taken() {
    let (mut here, _there, _, parts) = two().await;
    here.at_rest();
    let chat = here.rig.key.clone();
    let elsewhere = [
        json!({"ref_kind": "broca-sealed-part", "ref": "p1.other"}),
        json!({"ref_kind": "session", "ref": "session-1"}),
    ];

    // The chat runs in another module, and only a part of its older messages is here. The same
    // when the reference in `others` is a chat of this module.
    for (n, session) in [
        json!({"ref_kind": "broca-session", "ref": "session-1"}),
        json!({"ref_kind": PI_KIND, "ref": chat}),
    ]
    .into_iter()
    .enumerate()
    {
        let id = cut(n as u32 + 1);
        let mut others = elsewhere.to_vec();
        others.push(session);
        let refs = part_refs(&parts);
        let params = json!({"refs": refs, "cutId": id, "others": others});
        let prepared = here.prepare(params).await.unwrap();
        let items = prepared["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{prepared}");
        assert_eq!(items[0]["ref_kind"], REF_KIND);
        assert!(here.rig.runner.check_move_write(&chat).is_ok());
        let params = json!({"refs": refs, "cutId": id});
        here.call("abort", params).await.unwrap();
    }

    // And beside a chat of this module with all its parts, another chat's session.
    let params = json!({"refs": refs_of(&chat, &parts), "cutId": cut(3), "others": elsewhere});
    let prepared = here.prepare(params).await.unwrap();
    assert_eq!(prepared["items"].as_array().unwrap().len(), 2);
    assert!(here.rig.runner.check_move_write(&chat).is_err());
}
