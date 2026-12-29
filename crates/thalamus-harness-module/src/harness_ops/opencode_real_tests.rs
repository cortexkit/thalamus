//! The list of OpenCode 2.6.7 with its sign-in plugins: read, installed from npm, and started.

use std::{
    io::Read,
    process::{Child, Command, Stdio},
    time::Instant,
};

use tokio::net::TcpStream;

use super::*;

/// The list's `harnesses`, as the publishing script writes them.
const LISTED: &str = include_str!("../../tests/fixtures/harness-versions/opencode-2.6.7.json");
const OC: DiscoverableHarness = DiscoverableHarness::OpenCode;
const PARAMS: &[u8] = br#"{"harness":"opencode"}"#;

#[test]
fn the_publishers_list_is_read_and_offered_on_every_platform() {
    let document = json!({"format": "harness-versions/v1", "seq": 1,
        "issued_at": "2040-01-01T00:00:00Z", "valid_until": "2040-01-02T00:00:00Z",
        "harnesses": serde_json::from_str::<Value>(LISTED).unwrap()});
    let document = Document::parse(&document.to_string()).unwrap();
    for platform in [
        "darwin-arm64",
        "darwin-x64",
        "linux-x64",
        "linux-arm64",
        "win32-x64",
        "win32-arm64",
    ] {
        let default = document
            .eligible_default(Harness::OpenCode, platform, fixture::now())
            .unwrap_or_else(|why| panic!("{platform}: {why}"));
        assert_eq!(default.folder(), "2.6.7+20261224-1");
        assert!(InstallTarget::from(&default).download_bytes() > Some(100_000_000));
    }
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// OpenCode's answer to `GET path`, once it is up.
async fn ask(port: u16, path: &str) -> Option<Value> {
    let mut socket = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    // The user name `opencode` and the password `fixture`, in Base64.
    let head = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         Authorization: Basic b3BlbmNvZGU6Zml4dHVyZQ==\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await.ok()?;
    let mut reply = Vec::new();
    socket.read_to_end(&mut reply).await.ok()?;
    let reply = String::from_utf8_lossy(&reply).into_owned();
    // The body is one JSON object, with or without chunk sizes around it.
    let body = &reply[reply.find("\r\n\r\n")?..];
    serde_json::from_str(&body[body.find('{')?..=body.rfind('}')?]).ok()
}

/// Start the installed OpenCode with `plugins`, and answer each one's state by its folder,
/// with the server's log.
async fn loaded(program: &Path, plugins: &[PathBuf]) -> (BTreeMap<PathBuf, Value>, String) {
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("opencode.json");
    let entries: Vec<_> = plugins
        .iter()
        .map(|folder| {
            format!(
                "file://{}",
                folder.display().to_string().replace('+', "%2B")
            )
        })
        .collect();
    let settings = json!({"enabled_providers": [], "automations": false, "plugin": entries});
    fs::write(&config, settings.to_string()).unwrap();
    let port = {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        free.local_addr().unwrap().port()
    };
    let log = home.path().join("log");
    let output = fs::File::create(&log).unwrap();
    let server = Command::new(program)
        .args(["serve", "--hostname", "127.0.0.1", "--port"])
        .arg(port.to_string())
        .arg("--print-logs")
        .current_dir(home.path())
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .envs(
            [
                "HOME",
                "TMPDIR",
                "XDG_CONFIG_HOME",
                "XDG_DATA_HOME",
                "XDG_STATE_HOME",
                "XDG_CACHE_HOME",
            ]
            .map(|name| (name, home.path())),
        )
        .env("OPENCODE_CONFIG", &config)
        .env("OPENCODE_PASSWORD", "fixture")
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .stdin(Stdio::null())
        .stdout(output.try_clone().unwrap())
        .stderr(output)
        .spawn()
        .unwrap();
    let server = Server(server);
    let begun = Instant::now();
    let states = loop {
        sleep(Duration::from_millis(200)).await;
        let states: BTreeMap<_, _> = ask(port, "/api/plugin")
            .await
            .into_iter()
            .flat_map(|listing| listing["data"].as_array().cloned().unwrap_or_default())
            .filter_map(|plugin| {
                let path = plugin["source"]["path"].as_str()?;
                let own = plugins
                    .iter()
                    .find(|folder| Path::new(path).starts_with(folder))?;
                Some((own.clone(), plugin["state"].clone()))
            })
            .collect();
        let done = states.len() == plugins.len()
            && states.values().all(|state| {
                ["active", "failed"]
                    .iter()
                    .any(|end| state["status"] == *end)
            });
        if done || begun.elapsed() > Duration::from_secs(60) {
            break states;
        }
    };
    drop(server);
    let mut text = String::new();
    fs::File::open(log)
        .unwrap()
        .read_to_string(&mut text)
        .unwrap();
    (states, text)
}

/// Installs from npm what the list names, and starts it. OpenCode loads every plugin from the
/// installed packages alone, so the list leaves out none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the network: registry.npmjs.org, for some 150 MB"]
async fn real_opencode2_loads_the_four_installed_sign_in_plugins() {
    let rig = Rig::for_wire_with_list(serde_json::from_str(LISTED).unwrap());
    let begun = Instant::now();
    let started = rig.reader.install(PARAMS).await.unwrap();
    let total = started.result.total_bytes;
    println!("downloading {total:?} bytes");
    let mut last = 0;
    loop {
        match rig.store().job_state(OC).unwrap() {
            Some(JobState::Running(progress)) => {
                assert_eq!(progress.total_bytes, total);
                assert!(progress.received_bytes >= last);
                last = progress.received_bytes;
            }
            Some(JobState::Failed { reason, .. }) => panic!("{reason}"),
            None => break,
        }
        assert!(begun.elapsed() < Duration::from_secs(1200), "at {last}");
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(Some(last), total);
    println!("installed after {:?}", begun.elapsed());
    let looked = Instant::now();
    let row = serde_json::to_value(&rig.reader.read().await.unwrap().harnesses[2]).unwrap();
    println!("status after {:?}: {row}", looked.elapsed());
    assert_eq!(
        (&row["state"], &row["version"]),
        (&json!("ready"), &json!("2.6.7"))
    );
    let looked = Instant::now();
    rig.reader.read().await.unwrap();
    println!("the next status after {:?}", looked.elapsed());

    let copy = rig
        .store()
        .selected(OC, SelectionMode::Launch)
        .unwrap()
        .unwrap();
    let program = PathBuf::from(row["path"].as_str().unwrap());
    let plugins: Vec<_> = copy.sign_ins.iter().map(|it| it.folder.clone()).collect();
    assert_eq!(plugins.len(), 4);
    let (states, log) = loaded(&program, &plugins).await;
    for line in log.lines().filter(|line| line.contains("loading plugin")) {
        println!("{line}");
    }
    println!("{}", json!(states));
    assert_eq!(states.len(), 4, "{log}");
    assert!(
        states.values().all(|state| state["status"] == "active"),
        "{log}"
    );
    for plugin in &plugins {
        let loading = |line: &&str| {
            line.contains("loading plugin") && line.contains(plugin.to_str().unwrap())
        };
        assert!(log.lines().any(|line| loading(&line)), "{plugin:?}: {log}");
    }
    for wrong in ["Cannot find", "ResolveMessage", "level=ERROR"] {
        assert!(!log.contains(wrong), "{wrong}: {log}");
    }
    // A run leaves the installed files as they were, so the next launch may use them.
    assert!(rig.store().selected(OC, SelectionMode::Status).is_ok());

    // With one package removed, its plugin fails. So the check above does see a list that
    // leaves a package out.
    let store = plugins[1].parent().unwrap().join("store");
    fs::remove_dir_all(store).unwrap();
    let (states, _) = loaded(&program, &plugins).await;
    assert_eq!(states[&plugins[1]]["status"], "failed", "{states:?}");
    assert_eq!(states[&plugins[0]]["status"], "active", "{states:?}");
}
