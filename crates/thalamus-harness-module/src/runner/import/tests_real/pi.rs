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
            // The Magic Context plugin's own marker, as version 0.49 left it. Pi by itself would
            // begin at the kept message; here only the import's view says what the model gets.
            json!({"type":"compaction","id":"a0000006","parentId":"a0000004","timestamp":AT,
                "summary":"PI_OLD_MARKER","firstKeptEntryId":"a0000003","tokensBefore":9,
                "details":{"source":"magic-context","lastCompactedOrdinal":1},"fromHook":true}),
            json!({"type":"message","id":"a0000005","parentId":"a0000006","timestamp":AT,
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
            fs::canonicalize(std::env::var_os("PI_BIN").expect("set PI_BIN to Pi 1.12.0")).unwrap();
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
        assert_eq!(String::from_utf8_lossy(&version.stdout).trim(), "1.12.0");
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
            extension_choice: Default::default(),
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
        for absent in ["PI_ABANDONED", "PI_UNEDITED", "PI_OLD_MARKER"] {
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
#[ignore = "needs Pi 1.12.0 in PI_BIN, Node and the holder image"]
async fn real_pi_imports_the_active_path_and_applies_views() {
    if let Some(source) = isolated(
        "runner::import::tests_real::pi::real_pi_imports_the_active_path_and_applies_views",
        "PI_CODING_AGENT_DIR",
    ) {
        scenario(source).await;
    }
}

/// The source chats lived in a folder that is gone, in a subfolder of the project and in a folder
/// beside it, as a git worktree is. Prefrontal's scope names the project.
async fn moved(source: PathBuf) {
    let rig = Rig::new();
    let root = rig.root.path().canonicalize().unwrap();
    let project = root.join("the project");
    fs::create_dir_all(project.join("web")).unwrap();
    fs::create_dir(root.join("worktree")).unwrap();
    let source = source.join("sessions/project");
    fs::create_dir_all(&source).unwrap();
    let fixture = open_tests::fixture();
    let hosted = rig.start(&fixture);
    let runner = open_tests::runner(&fixture);
    let provider = open_tests::provider(&fixture);
    for (case, old) in ["old project", "the project/web", "worktree"]
        .into_iter()
        .enumerate()
    {
        let old = root.join(old);
        let id = format!("052216c3-ef7e-41bc-8be3-1{case:011}");
        let written = journal(&old, &id, false);
        fs::write(source.join(format!("{id}.jsonl")), &written).unwrap();
        let mut chat = Chat::install(&runner, &old, "pi", &id, ACTIVE, 3).await;
        let path = pi_hosted::sessions::plan_paths(&root, &chat.reference)
            .unwrap()
            .session_file;
        assert_eq!(fs::read_to_string(&path).unwrap(), written);

        chat.start_elsewhere(&runner, &rig.mc, 1, &project).await;
        chat.assert_turn_elsewhere(&runner, &rig.model, &provider, 1, 0)
            .await;
        // Only the folder changed, and Pi wrote on behind the imported lines.
        let after = fs::read_to_string(&path).unwrap();
        assert!(after.starts_with(&journal(&project, &id, false)), "{after}");
    }
    drop((runner, provider));
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Pi 1.12.0 in PI_BIN, Node and the holder image"]
async fn real_pi_starts_an_imported_chat_in_another_folder() {
    if let Some(source) = isolated(
        "runner::import::tests_real::pi::real_pi_starts_an_imported_chat_in_another_folder",
        "PI_CODING_AGENT_DIR",
    ) {
        moved(source).await;
    }
}
