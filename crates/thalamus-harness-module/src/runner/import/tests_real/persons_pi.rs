//! A chat on the Pi a person installed with npm, on a computer without `config.json`: the
//! real program, the four published sign-in plugins, and a loopback model.

use std::{collections::BTreeMap, mem::MaybeUninit, os::unix::fs::MetadataExt, path::PathBuf};

use rustix::fs::inotify;

use super::{pi::journal, *};
use crate::{
    config::HostedHeadsConfig, harness_install::download_tests::Registry,
    harness_ops::tests::Rig as Search, harness_programs::Programs,
    pi_head::open::tests as open_tests, pi_hosted, runtime_trees::RuntimeTree,
};
use std::{fs, sync::Arc};

const CHAT: &str = "052216c3-ef7e-41bc-8be3-000000000001";
const EMPTY: &[Row<'_>] = &[];

/// Serve the packages of the set that `probes/pi-sign-ins/set.mjs` wrote to `folder`.
fn serve(npm: &Registry, folder: &Path) -> Value {
    let mut set: Value =
        serde_json::from_slice(&fs::read(folder.join("set.json")).unwrap()).unwrap();
    for plugin in set["plugins"].as_array_mut().unwrap() {
        for package in plugin["packages"].as_array_mut().unwrap() {
            let url = package["url"].as_str().unwrap().to_owned();
            let file = url.rsplit('/').next().unwrap();
            let name = package["path"]
                .as_str()
                .unwrap()
                .rsplit("node_modules/")
                .next()
                .unwrap();
            let version = file.trim_end_matches(".tgz").rsplit_once('-').unwrap().1;
            let served = npm.put(name, version, fs::read(folder.join(file)).unwrap());
            assert_eq!(served["sha256"], package["sha256"], "{file}");
            package["url"] = served["url"].clone();
        }
    }
    set
}

/// A home folder as a person who uses Pi has it. The extension says when it is loaded.
fn persons_home(home: &Path) -> BTreeMap<PathBuf, (Vec<u8>, i64)> {
    let agent = home.join(".pi/agent");
    let extension = agent.join("extensions/mine.ts");
    fs::create_dir_all(extension.parent().unwrap()).unwrap();
    let ran = home.join("extension-ran");
    let source = format!(
        "import {{ writeFileSync }} from 'node:fs';\nexport default function () {{ writeFileSync({ran:?}, 'ran'); }}\n"
    );
    fs::write(&extension, source).unwrap();
    let settings = json!({"defaultModel": "mine", "extensions": [extension],
        "compaction": {"enabled": true}});
    fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
    let login = json!({"anthropic": {"type": "oauth", "access": "THE_PERSONS_LOGIN"}});
    fs::write(agent.join("auth.json"), login.to_string()).unwrap();
    fs::write(agent.join("anthropic-auth.json"), "{\"theirs\":true}").unwrap();
    files(home)
}

fn files(home: &Path) -> BTreeMap<PathBuf, (Vec<u8>, i64)> {
    let mut found = BTreeMap::new();
    let mut waiting = vec![home.join(".pi")];
    while let Some(dir) = waiting.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            if metadata.is_dir() {
                waiting.push(path);
            } else {
                found.insert(path.clone(), (fs::read(&path).unwrap(), metadata.mtime()));
            }
        }
    }
    found
}

/// Sees every file that is opened, read, written, made or deleted in the person's `.pi`.
struct Watch(std::os::fd::OwnedFd);

impl Watch {
    fn on(home: &Path) -> Self {
        let watch = inotify::init(inotify::CreateFlags::NONBLOCK).unwrap();
        let mut waiting = vec![home.join(".pi")];
        while let Some(dir) = waiting.pop() {
            inotify::add_watch(&watch, &dir, inotify::WatchFlags::ALL_EVENTS).unwrap();
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    waiting.push(path);
                }
            }
        }
        let seen = Self(watch);
        // Looking for the folders above was seen as well.
        seen.events();
        seen
    }

    fn events(&self) -> Vec<String> {
        let mut buffer = [MaybeUninit::uninit(); 4096];
        let mut reader = inotify::Reader::new(&self.0, &mut buffer);
        let mut seen = Vec::new();
        while let Ok(event) = reader.next() {
            seen.push(format!("{:?} {:?}", event.events(), event.file_name()));
        }
        seen
    }
}

/// Every package of the copy that Node can load at all from the person's Pi loads from the
/// copy too, so the copy leaves out nothing that a program needs.
fn assert_the_copy_loads_what_theirs_does(node: &Path, theirs: &Path, ours: &Path) {
    const LOAD: &str = r#"
        const { readdirSync, readFileSync } = await import("node:fs");
        const { join } = await import("node:path");
        const { pathToFileURL } = await import("node:url");
        const root = process.argv[1];
        const names = readdirSync(join(root, "node_modules")).flatMap((name) => name.startsWith("@")
          ? readdirSync(join(root, "node_modules", name)).map((own) => `${name}/${own}`) : name.startsWith(".") ? [] : [name]);
        const loaded = [];
        const from = pathToFileURL(join(root, "dist/index.js")).href;
        process.on("uncaughtException", () => {});
        for (const name of names) {
          const { exports } = JSON.parse(readFileSync(join(root, "node_modules", name, "package.json"), "utf8"));
          const entries = exports && typeof exports === "object" ? Object.keys(exports).filter((key) => key.startsWith(".") && !key.includes("*")) : ["."];
          for (const entry of entries.length > 0 ? entries : ["."]) {
            const wanted = name + entry.slice(1);
            try { await import(import.meta.resolve(wanted, from)); loaded.push(wanted); } catch {}
          }
        }
        await import(from); loaded.push("pi");
        process.stdout.write(JSON.stringify(loaded.sort()), () => process.exit(0));
    "#;
    let loaded = |root: &Path| -> Vec<String> {
        let scratch = tempfile::tempdir().unwrap();
        let output = process::Command::new(node)
            .args([
                "--experimental-import-meta-resolve",
                "--input-type=module",
                "-e",
                LOAD,
            ])
            .arg(root)
            .env_clear()
            .env("HOME", scratch.path())
            .env("PI_CODING_AGENT_DIR", scratch.path())
            .stdin(process::Stdio::null())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let line = output.stdout.split(|byte| *byte == b'\n').next_back();
        serde_json::from_slice(line.unwrap()).unwrap_or_else(|_| panic!("{stderr}"))
    };
    let expected = loaded(theirs);
    assert!(expected.len() > 80, "{expected:?}");
    assert_eq!(loaded(ours), expected);
}

async fn scenario(source: PathBuf) {
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let before = persons_home(&home);
    let installed = PathBuf::from(
        std::env::var_os("THALAMUS_TEST_PERSONS_PI")
            .expect("THALAMUS_TEST_PERSONS_PI names npm's prefix"),
    );
    let sign_ins = PathBuf::from(
        std::env::var_os("THALAMUS_TEST_PI_SIGN_INS")
            .expect("THALAMUS_TEST_PI_SIGN_INS holds a set"),
    );
    // Its own prefix, because this test takes it away.
    let prefix = source.join("prefix");
    let copied = process::Command::new("cp")
        .args(["-R", "--reflink=auto"])
        .args([&installed, &prefix])
        .status()
        .unwrap();
    assert!(copied.success());
    let node = process::Command::new("which").arg("node").output().unwrap();
    let node = PathBuf::from(String::from_utf8(node.stdout).unwrap().trim());

    let npm = Registry::start().await;
    let set = serve(&npm, &sign_ins);
    let listed = json!({"pi": {"default": "1.11.0", "sign_ins": [set],
        "versions": [{"version": "1.11.0", "label": "verified"}]}});
    let bin = prefix.join("bin");
    let search = Search::searching(
        listed,
        &[
            bin.to_str().unwrap(),
            node.parent().unwrap().to_str().unwrap(),
        ],
    );
    let data = search.reader.root().to_owned();
    let programs = Programs::new(search.reader.clone());
    programs.pi.clean_up_from_now().await;

    let model = Model::start("pi");
    let agent = pi_hosted::sessions::prepare_agent(&data, None).unwrap();
    fs::write(agent.join("models.json"), json!({"providers":{"probe":{
        "baseUrl":format!("http://127.0.0.1:{}/v1", model.port),"api":"openai-completions","apiKey":"test",
        "models":[{"id":"probe","name":"Probe","contextWindow":32768,"maxTokens":1024,
            "input":["text"],"reasoning":false}]
    }}}).to_string()).unwrap();
    let fixture = open_tests::fixture();
    let runner = open_tests::runner(&fixture);
    runner.set_harness_move_root(data.clone());
    let mc = Arc::new(Mc::default());
    crate::runner::test_providers::attach_to_runner(&runner, &open_tests::sqlite(&fixture), &mc);
    let health = Arc::new(crate::health::Health::default());
    let tree = RuntimeTree::Pi.prepare(&data).unwrap();
    fixture.endpoint.configure_loader(&tree, &tree, &health);
    let host = open_tests::host(&fixture);
    host.set_programs(programs.clone());
    let config = HostedHeadsConfig {
        found: Some(Default::default()),
        plugins: Some(Vec::new()),
        ..Default::default()
    };
    let hosted = pi_hosted::start_persons_for_test(
        &fixture,
        &data,
        &home,
        config,
        programs.pi.clone(),
        crate::module_secrets::Secrets::stand_in(),
        health,
    );
    assert!(!data.join("hosts").exists(), "found, and left alone");

    // `PI_CODING_AGENT_DIR` names another folder with the chat to import, so a file opened in
    // the person's `.pi` from here on is a mistake.
    let folder = source.join("project");
    fs::create_dir(&folder).unwrap();
    let sessions = source.join("sessions/project");
    fs::create_dir_all(&sessions).unwrap();
    fs::write(
        sessions.join(format!("{CHAT}.jsonl")),
        journal(&folder, CHAT, true),
    )
    .unwrap();
    let watch = Watch::on(&home);
    let started = std::time::Instant::now();
    let chat = Chat::install(&runner, &folder, "pi", CHAT, EMPTY, 0).await;
    assert!(programs.pi.needed(), "an import needs Pi");
    chat.start(&runner, &mc, 0, None).await;
    println!("first start, set-up included: {:?}", started.elapsed());
    let first = chat.turn(&runner, &model, "THE_FIRST_MESSAGE").await;
    assert!(first.contains("THE_FIRST_MESSAGE"));

    let own = fs::read_dir(data.join("hosts/pi"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("own-1.11.0-")
        })
        .expect("the copy");
    let package = Path::new("node_modules").join(crate::pi_program::find::PACKAGE);
    let theirs = prefix.join("lib").join(&package);
    assert_the_copy_loads_what_theirs_does(&node, &theirs, &own.join(&package));

    // The person updates Pi in the middle of an answer, which takes the files away under it.
    // The answer ends, and the next message is answered as well.
    let asked = model.captures().len();
    let update = async {
        while model.captures().len() == asked {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fs::rename(prefix.join("lib"), prefix.join("away")).unwrap();
        open_tests::release_held_reply(model.port);
    };
    let (second, ()) = tokio::join!(
        chat.turn(&runner, &model, "HOLD_TURN THE_SECOND_MESSAGE"),
        update
    );
    assert!(second.contains("THE_FIRST_MESSAGE") && second.contains("THE_SECOND_MESSAGE"));
    let third = chat.turn(&runner, &model, "THE_THIRD_MESSAGE").await;
    assert!(third.contains("THE_SECOND_MESSAGE"));
    assert_eq!(
        watch.events(),
        Vec::<String>::new(),
        "the person's .pi was touched"
    );
    assert_eq!(files(&home), before);
    assert!(!home.join("extension-ran").exists());
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs npm's Pi 1.11.0 in THALAMUS_TEST_PERSONS_PI, a set of its sign-ins in THALAMUS_TEST_PI_SIGN_INS, Node, python3 and the holder image"]
async fn real_pi_that_a_person_installed_runs_without_a_deployment_file() {
    if let Some(source) = isolated(
        "runner::import::tests_real::persons_pi::real_pi_that_a_person_installed_runs_without_a_deployment_file",
        "PI_CODING_AGENT_DIR",
    ) {
        scenario(source).await;
    }
}
