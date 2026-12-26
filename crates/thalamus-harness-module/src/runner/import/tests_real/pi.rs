use super::*;
use crate::{config::HostedHeadsConfig, pi_head::open::tests as open_tests, pi_hosted};
use std::{fs, path::PathBuf, sync::Arc};

const AT: &str = "2026-01-01T00:00:00Z";
const ACTIVE: &[Row<'_>] = &[
    Row {
        mid: "a0000001",
        numbered: &[(0, "PI_ORIGINAL_QUESTION")],
    },
    Row {
        mid: "a0000003",
        numbered: &[(0, "PI_EDITED_ANSWER")],
    },
    Row {
        mid: "a0000005",
        numbered: &[(0, "PI_DROP_THIS"), (1, "PI_KEEP_THIS")],
    },
];

pub(super) fn assert_list_rows(actual: &Value, mut expected: Vec<Value>) {
    // The v2.2 import samples record the Pi message role and use the text slot
    // in part, text_ordinal, and edit_id. These digests pin the fixture's text.
    let active_parts: [(&str, &[&str]); 3] = [
        (
            "user",
            &["99ae3507b2f059d5d719ba315dc206df9e132a7b5edc5f316c9563015b573502"],
        ),
        (
            "assistant",
            &["eb901762e1a6b0d0a43798c0f7e2c66685ecd10e39e6eb4d885b38792cedbb56"],
        ),
        (
            "user",
            &[
                "cca672a3b08caf484fea03156b86274a56417ece661707cd00a4509e8c2ec64e",
                "bbda72a86d5d0d49073cf2ed858126f702ef5890ff079217d6b235c0db70b4fd",
            ],
        ),
    ];
    assert!(expected.is_empty() || expected.len() == active_parts.len());
    for (row, (role, digests)) in expected.iter_mut().zip(active_parts) {
        let mid = row["mid"].as_str().unwrap();
        let parts: Vec<_> = digests
            .iter()
            .enumerate()
            .map(|(slot, digest)| {
                json!({
                    "part":format!("{mid}:{slot}"), "kind":"text", "text_ordinal":slot,
                    "edit_id":slot.to_string(), "digest":digest,
                })
            })
            .collect();
        row["parts"] = json!(parts);
        row["pi"] = json!({"type":"message","role":role});
    }
    assert_eq!(*actual, json!(expected));
}

fn journal(folder: &Path, id: &str, empty: bool) -> String {
    let mut entries =
        vec![json!({"type":"session","version":3,"id":id,"cwd":folder,"timestamp":AT})];
    if !empty {
        entries.extend([
            json!({"type":"message","id":"a0000001","parentId":null,"timestamp":AT,
                "message":{"role":"user","timestamp":1,"content":[{"type":"text","text":"PI_ORIGINAL_QUESTION"}]}}),
            json!({"type":"message","id":"a0000002","parentId":"a0000001","timestamp":AT,
                "message":{"role":"user","timestamp":2,"content":[{"type":"text","text":"PI_ABANDONED"}]}}),
            json!({"type":"message","id":"a0000003","parentId":"a0000001","timestamp":AT,
                "message":{"role":"assistant","timestamp":3,"content":[{"type":"text","text":"PI_UNEDITED"}],
                    "api":"openai-completions","provider":"probe","model":"probe","stopReason":"stop",
                    "usage":{"input":1,"output":1,"cacheRead":0,"cacheWrite":0,"totalTokens":2,
                        "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}}}),
            json!({"type":"context_edit","id":"a0000004","parentId":"a0000003","timestamp":AT,
                "targetId":"a0000003","replacement":{"content":[{"type":"text","text":"PI_EDITED_ANSWER"}]}}),
            json!({"type":"message","id":"a0000005","parentId":"a0000004","timestamp":AT,
                "message":{"role":"user","timestamp":5,"content":[{"type":"text","text":"PI_DROP_THIS"},{"type":"text","text":"PI_KEEP_THIS"}]}}),
        ]);
    }
    entries
        .into_iter()
        .map(|line| format!("{line}\n"))
        .collect()
}

struct Rig {
    root: tempfile::TempDir,
    config: HostedHeadsConfig,
    extension: PathBuf,
    model: Model,
    mc: Arc<Mc>,
    secrets: crate::module_secrets::Secrets,
    home: PathBuf,
    commit: String,
}

impl Rig {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let pi =
            fs::canonicalize(std::env::var_os("PI_BIN").expect("set PI_BIN to Pi 1.11.0")).unwrap();
        let node = process::Command::new("which").arg("node").output().unwrap();
        assert!(node.status.success());
        let node = PathBuf::from(String::from_utf8(node.stdout).unwrap().trim());
        let version = process::Command::new(&node)
            .arg(&pi)
            .arg("--version")
            .output()
            .unwrap();
        assert!(
            version.status.success(),
            "{}",
            String::from_utf8_lossy(&version.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&version.stdout).trim(), "1.11.0");
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        configure_auth(&home);
        let data = root.path();
        let model = Model::start("pi");
        let agent = pi_hosted::sessions::prepare_agent(data, None).unwrap();
        fs::write(agent.join("models.json"), json!({"providers":{"probe":{
            "baseUrl":format!("http://127.0.0.1:{}/v1", model.port),"api":"openai-completions","apiKey":"test",
            "models":[{"id":"probe","name":"Probe","contextWindow":32768,"maxTokens":1024,
                "input":["text"],"reasoning":false}]
        }}}).to_string()).unwrap();
        let extension = fs::canonicalize(
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../thalamus-harness-module"
            ))
            .join("../../pi-extension/thalamus"),
        )
        .unwrap();
        let commit = pi_hosted::build_commit().unwrap_or_else(|| "012345678".to_owned());
        let loader = if std::env::var_os("THALAMUS_PI_LOADER").is_none() {
            std::os::unix::fs::symlink(&extension, data.join(format!("pi-extension-{commit}")))
                .unwrap();
            None
        } else {
            Some(crate::tests::loader_versions::stage_loader(
                "pi-extension",
                data,
            ))
        };
        let config = HostedHeadsConfig {
            found: None,
            loader,
            pi,
            node: node.parent().unwrap().to_owned(),
            cache_policy: Vec::new(),
            plugins: None,
            env: [
                ("PI_OFFLINE", "1"),
                ("PI_SKIP_VERSION_CHECK", "1"),
                ("PI_TELEMETRY", "0"),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect(),
        };
        Self {
            root,
            config,
            extension,
            model,
            mc: Arc::new(Mc::default()),
            secrets: crate::module_secrets::Secrets::stand_in(),
            home,
            commit,
        }
    }

    fn start(&self, fixture: &open_tests::Fixture) -> pi_hosted::Hosted {
        let data = self.root.path();
        let runner = open_tests::runner(fixture);
        let health = Arc::new(crate::health::Health::default());
        runner.set_harness_move_root(data.to_owned());
        crate::runner::test_providers::attach_to_runner(
            &runner,
            &open_tests::sqlite(fixture),
            &self.mc,
        );
        if let Some(loader) = &self.config.loader {
            fixture
                .endpoint
                .configure_loader(loader, &self.extension, &health);
        }
        pi_hosted::start_for_import_test(
            fixture,
            data,
            &self.home,
            self.commit.clone(),
            self.config.clone(),
            self.secrets.clone(),
            health,
        )
    }
}

fn assert_first_render_ids(fixture: &open_tests::Fixture, reference: &str) {
    // Pi's provider transport strips entry ids. Check them in the render plan
    // sent to the extension for the same request whose content the model captured.
    let render = fixture
        .endpoint
        .first_step_plans
        .lock()
        .unwrap()
        .remove(reference)
        .flatten()
        .expect("the first Pi step did not receive a render plan");
    let entries = render["items"].as_array().unwrap();
    let mut next = FLOOR;
    for (index, row) in ACTIVE.iter().enumerate() {
        assert_eq!(entries[index]["mid"], row.mid, "{render}");
        let tags: Vec<_> = entries[index]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|part| part["tag"].as_u64())
            .collect();
        let expected: Vec<_> = row
            .numbered
            .iter()
            .map(|_| {
                next += 1;
                next
            })
            .collect();
        assert_eq!(tags, expected, "{render}");
    }
}

fn configure_auth(home: &Path) {
    let agent = home.join(".pi/agent");
    let name = "@cortexkit/pi-anthropic-auth";
    let package = agent.join(name);
    fs::create_dir_all(&package).unwrap();
    fs::write(
        agent.join("settings.json"),
        json!({"packages":[format!("./{name}")]}).to_string(),
    )
    .unwrap();
    fs::write(
        package.join("package.json"),
        json!({"name":name,"type":"module","pi":{"extensions":["./index.js"]}}).to_string(),
    )
    .unwrap();
    fs::write(
        package.join("index.js"),
        "export default function noAuth() {}\n",
    )
    .unwrap();
}

async fn scenario(source: PathBuf) {
    let rig = Rig::new();
    let folder = rig.root.path().join("project");
    fs::create_dir(&folder).unwrap();
    let source = source.join("sessions/project");
    fs::create_dir_all(&source).unwrap();
    let mut fixture = open_tests::fixture();
    let mut hosted = rig.start(&fixture);
    for (case, cut) in [(1, 0), (3, 3), (4, 0), (2, 2)] {
        let id = format!("052216c3-ef7e-41bc-8be3-{case:012}");
        let empty = case == 4;
        let expected = journal(&folder, &id, empty);
        fs::write(source.join(format!("{id}.jsonl")), &expected).unwrap();
        let runner = open_tests::runner(&fixture);
        let chat = Chat::install(
            &runner,
            &folder,
            "pi",
            &id,
            if empty { &[] } else { ACTIVE },
            if empty { 0 } else { 3 },
        )
        .await;
        let path = pi_hosted::sessions::plan_paths(rig.root.path(), &chat.reference)
            .unwrap()
            .session_file;
        assert_eq!(fs::read(path).unwrap(), expected.as_bytes());

        let drop = (case == 2).then_some((ACTIVE[2].mid, "0"));
        let dropped = drop.map(|_| "PI_DROP_THIS");
        chat.start(&runner, &rig.mc, cut, drop).await;
        std::mem::drop(runner);
        if case == 3 {
            (fixture, hosted) = reopen(&rig, fixture, hosted).await;
        }
        if case == 1 {
            fixture
                .endpoint
                .first_step_plans
                .lock()
                .unwrap()
                .insert(chat.reference.clone(), None);
        }
        let runner = open_tests::runner(&fixture);
        let first = chat
            .turn(&runner, &rig.model, "PI_FIRST_AFTER_IMPORT")
            .await;
        chat.assert_first_request(&first, cut, dropped, "PI_FIRST_AFTER_IMPORT");
        for absent in ["PI_ABANDONED", "PI_UNEDITED"] {
            assert!(!first.contains(absent), "{first}");
        }
        chat.assert_indexed(&runner, cut.saturating_sub(1), chat.rows.len());
        if case == 2 {
            chat.fill_prefix(&runner, cut).await;
        }
        std::mem::drop(runner);
        if case == 1 {
            assert_first_render_ids(&fixture, &chat.reference);
            (fixture, hosted) = reopen(&rig, fixture, hosted).await;
            let runner = open_tests::runner(&fixture);
            let second = chat
                .turn(&runner, &rig.model, "PI_SECOND_AFTER_IMPORT")
                .await;
            chat.assert_request(&second, 0, None, "PI_SECOND_AFTER_IMPORT", chat.highest + 3);
        }
    }
    hosted.shutdown().await;
}

async fn reopen(
    rig: &Rig,
    fixture: open_tests::Fixture,
    hosted: pi_hosted::Hosted,
) -> (open_tests::Fixture, pi_hosted::Hosted) {
    hosted.shutdown().await;
    let fixture = open_tests::reopened(fixture).await;
    let hosted = rig.start(&fixture);
    tokio::spawn(open_tests::runner(&fixture).background_recovery());
    (fixture, hosted)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Pi 1.11.0 in PI_BIN, Node and the holder image"]
async fn real_pi_imports_the_active_path_and_applies_views() {
    if let Some(source) = isolated(
        "runner::import::tests_real::pi::real_pi_imports_the_active_path_and_applies_views",
        "PI_CODING_AGENT_DIR",
    ) {
        scenario(source).await;
    }
}

const OLD: &str = include_str!("old-pi.jsonl");
const OLD_ID: &str = "01a2b0aa-9880-7166-898f-b18e5fae4aa8";

/// A chat that Pi 0.87.1 wrote with the released Magic Context plugin, its two markers included.
async fn old_chat(source: PathBuf) {
    let rig = Rig::new();
    let folder = PathBuf::from("/tmp/paper-lanterns");
    fs::create_dir_all(&folder).unwrap();
    let source = source.join("sessions/project");
    fs::create_dir_all(&source).unwrap();
    let fixture = open_tests::fixture();
    let hosted = rig.start(&fixture);
    let runner = open_tests::runner(&fixture);
    let written: Vec<Value> = OLD
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|entry: &Value| entry["type"] == "message")
        .collect();
    assert_eq!(written.len(), 61);
    let mut bad = Vec::new();
    for (cut_at, id) in [
        (Some("73fba5db"), OLD_ID),
        (Some("af3153ab"), "01a2b0aa-9880-7166-898f-000000000003"),
        (None, "01a2b0aa-9880-7166-898f-000000000002"),
    ] {
        println!("##### cut {cut_at:?}");
        let text = OLD.replace(OLD_ID, id);
        fs::write(source.join(format!("2026-12-26T04-44-59-905Z_{id}.jsonl")), &text).unwrap();
        let listed =
            management(&runner, "magic-context", app::LIST_SOURCES, json!({"harness":"pi"})).await;
        let row = listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["session"] == id)
            .unwrap_or_else(|| panic!("not listed: {listed}"));
        println!("listed {row}");
        let reply = management(
            &runner,
            "prefrontal-core",
            app::INSTALL,
            json!({"request_key":id,"import_id":"old-pi","tag_floor":FLOOR,
                "source":{"harness":"pi","session":id}}),
        )
        .await;
        println!("installed {reply}");
        let installed = &reply["installed"];
        let list = list_page(&runner, &installed["list"]).await;
        if let Some(out) = std::env::var_os("OLD_PI_LISTS") {
            let name = cut_at.map_or("no-cut".to_owned(), |at| format!("cut-after-{at}"));
            let out = PathBuf::from(out).join(name);
            fs::create_dir_all(&out).unwrap();
            fs::write(out.join("install.json"), serde_json::to_string_pretty(&reply).unwrap()).unwrap();
            fs::write(out.join("list.json"), list.to_string()).unwrap();
            fs::write(out.join("sources.json"), serde_json::to_string_pretty(row).unwrap()).unwrap();
        }
        let rows = list["messages"].as_array().unwrap();
        let mids: Vec<&str> = rows.iter().map(|row| row["mid"].as_str().unwrap()).collect();
        let wanted: Vec<&str> = written.iter().map(|row| row["id"].as_str().unwrap()).collect();
        println!("list has {} rows; missing {:?}; besides {:?}", mids.len(),
            wanted.iter().filter(|id| !mids.contains(id)).collect::<Vec<_>>(),
            rows.iter().filter(|row| !wanted.contains(&row["mid"].as_str().unwrap())).collect::<Vec<_>>());
        println!("first {} last {}", rows[0], rows[rows.len() - 1]);
        let mut binding = stand_in::owner();
        binding.identity.harness = "pi".into();
        binding.identity.session = installed["session_id_new"].as_str().unwrap().into();
        binding.stamp.as_mut().unwrap().kind = ScopeKind::Head;
        binding.set_folder(folder.to_str().unwrap());
        let reference = binding.session_ref().unwrap();
        let known: Vec<Row<'_>> = mids.iter().map(|mid| Row { mid, numbered: &[] }).collect();
        let chat = Chat {
            binding,
            reference: reference.clone(),
            native: id,
            rows: &known,
            highest: installed["tag_highest"].as_u64().unwrap_or(FLOOR),
        };
        let cut = cut_at.map_or(0, |at| mids.iter().position(|mid| *mid == at).unwrap() + 1);
        chat.start(&runner, &rig.mc, cut, None).await;
        let captured = rig.model.captures().len();
        let prompt = "And what comes after the board?";
        let sent = open_tests::went_out(&runner, &chat.binding, &json!({"send_id":prompt,"prompt":prompt})).await;
        println!("sent {sent}");
        let mut status = Value::Null;
        for _ in 0..600 {
            status = call(&runner, &chat.binding, "run.status", json!({"run_id":sent["run_id"]})).await;
            if !matches!(status["state"].as_str(), Some("active" | "pending" | "paused")) { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        println!("ended {status}");
        let requests = rig.model.captures();
        let Some(request) = requests.get(captured) else {
            bad.push(format!("{cut_at:?}: no request, {status}"));
            continue;
        };
        let messages = request["body"]["messages"].as_array().unwrap();
        println!("request has {} messages", messages.len());
        for message in messages {
            println!("  {}", message.to_string().chars().take(170).collect::<String>());
        }
        let text = request["body"]["messages"].to_string();
        for (index, entry) in written.iter().enumerate() {
            let content = &entry["message"]["content"];
            let words = content.as_str().map(str::to_owned).or_else(|| {
                content.as_array()?.iter().find_map(|part| part["text"].as_str().map(str::to_owned))
            });
            let Some(words) = words.filter(|words| words.len() > 20) else { continue };
            let head: String = words.chars().take(45).collect();
            let head = json!(head).to_string();
            let there = text.contains(head.trim_matches('"'));
            let ordinal = mids.iter().position(|mid| *mid == entry["id"].as_str().unwrap()).map(|at| at + 1);
            let should = ordinal.is_some_and(|at| at > cut);
            let repeated = written.iter().filter(|other| other["message"]["content"] == *content).count() > 1;
            if there != should && !repeated && index > 0 {
                bad.push(format!("{cut_at:?}: message {} {} there={there} should={should}", index + 1, entry["id"]));
            }
        }
        if status["state"] != "completed" { bad.push(format!("{cut_at:?}: {status}")); }
        let read = call(&runner, &chat.binding, "session.read", json!({"limit":200})).await;
        println!("read {} entries, more {}", read["entries"].as_array().or(read["messages"].as_array()).map_or(0, Vec::len), read["has_more"]);
        println!("read keys {:?}", read.as_object().map(|map| map.keys().cloned().collect::<Vec<_>>()));
    }
    drop(runner);
    hosted.shutdown().await;
    println!("##### {} faults", bad.len());
    for line in &bad { println!("BAD {line}"); }
    assert!(bad.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a try of one chat"]
async fn real_pi_old_magic_context_chat() {
    if let Some(source) = isolated(
        "runner::import::tests_real::pi::real_pi_old_magic_context_chat",
        "PI_CODING_AGENT_DIR",
    ) {
        old_chat(source).await;
    }
}
