use super::*;
use crate::personal::installed::place;
use std::{fs, time::Duration};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};

struct Rig {
    _temp: tempfile::TempDir,
    data: PathBuf,
    home: PathBuf,
    config: PathBuf,
    profile: Profile,
    store: std::sync::Arc<SqliteStore>,
    clock: std::sync::Arc<thalamus_high_water::HighWater>,
    checks: Checks,
}

impl Rig {
    fn new(app: App) -> Self {
        #[cfg(unix)]
        let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
        // The plugin takes a connection file only from inside the person's folder, and Windows
        // can name the folder for temporary files by its short name.
        #[cfg(windows)]
        let temp = {
            let folder = std::env::temp_dir().canonicalize().unwrap();
            let folder = folder.to_str().unwrap();
            tempfile::tempdir_in(folder.strip_prefix(r"\\?\").unwrap_or(folder)).unwrap()
        };
        let data = temp.path().join("module");
        let home = temp.path().join("home");
        let config = home.join(match app {
            App::Opencode2 => ".config/opencode",
            App::Pi => ".pi/agent",
        });
        fs::create_dir(&data).unwrap();
        fs::create_dir_all(&config).unwrap();
        let path = match app {
            App::Opencode2 => home.join("opencode.db"),
            App::Pi => config.join("sessions"),
        };
        let (store, _, clock) = crate::personal::store::open(&data).unwrap();
        let profile = Profile::ensure(&store, &data, app, &config, &path, true).unwrap();
        Self {
            _temp: temp,
            data,
            home,
            config,
            profile,
            store,
            clock,
            checks: Checks::default(),
        }
    }

    fn request(&self, bin: Option<&Path>) -> Value {
        let default_path = std::env::var_os("PATH").unwrap_or_default();
        let path = bin
            .and_then(Path::parent)
            .into_iter()
            .map(Path::to_owned)
            .chain(std::env::split_paths(&default_path));
        let path = std::env::join_paths(path).unwrap();
        let request = json!({"profile_id":self.profile.profile_id,"env":{
            "HOME": self.home, "PATH": path.to_str().unwrap(), "XDG_DATA_HOME": self.home.join("share"),
            "XDG_CONFIG_HOME":self.home.join(".config"), "USERPROFILE": self.home,
            "LOCALAPPDATA": self.home.join("AppData/Local"), "APPDATA": self.home.join("AppData/Roaming"),
        }});
        #[cfg(windows)]
        let request = {
            let mut request = request;
            request["env"]["TEMP"] = json!(self.home);
            request["env"]["TMP"] = json!(self.home);
            request["env"]["USER"] = json!("");
            request["env"]["USERNAME"] = json!("CortexKit Windows-Test");
            request
        };
        request
    }

    async fn run(&self, bin: Option<&Path>) -> Value {
        self.checks
            .run(&self.store, &self.data, self.request(bin))
            .await
            .unwrap()
    }

    #[cfg(unix)]
    fn script(&self, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let folder = self.home.join("bin");
        fs::create_dir_all(&folder).unwrap();
        let path = folder.join("opencode");
        fs::write(&path, format!("#!/bin/sh\n{}\nif [ \"$1\" = --version ]; then printf 'opencode v2.7.0\\n'; exit; fi\n{body}\n", crate::harness_discovery::STAND_IN)).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    fn close(self) {
        self.clock.close().unwrap();
    }
}

#[tokio::test]
async fn personal_check_reports_a_missing_app_and_rejects_non_path_environment() {
    let rig = Rig::new(App::Pi);
    let mut request = rig.request(None);
    request["env"]["PATH"] = json!(rig.home.join("nothing"));
    let reply = rig
        .checks
        .run(&rig.store, &rig.data, request.clone())
        .await
        .unwrap();
    assert_eq!(reply["reason"], "app_missing");
    request["env"]["SUBC_CONNECTION_FILE"] = json!("/untrusted");
    assert_eq!(
        rig.checks
            .run(&rig.store, &rig.data, request)
            .await
            .unwrap_err()
            .code,
        "invalid_request"
    );
    rig.close();
}

#[tokio::test]
#[cfg(unix)]
async fn personal_check_stand_in_reports_not_loaded_app_failed_and_an_old_entry() {
    let rig = Rig::new(App::Opencode2);
    let app = rig.script("exit 0");
    assert_eq!(rig.run(Some(&app)).await["reason"], "not_loaded");
    rig.script("exit 29");
    assert_eq!(rig.run(Some(&app)).await["reason"], "app_failed");
    rig.script(r#"printf '{"cortexkit_own_check":"%s","beside_old_plugin":"aft-opencode"}\n' "$CORTEXKIT_OWN_CHECK""#);
    let old = rig.run(Some(&app)).await;
    assert_eq!(old["reason"], "beside_old_plugin");
    assert!(old["message"].as_str().unwrap().contains("aft-opencode"));
    rig.close();
}

#[tokio::test]
async fn personal_check_needs_the_expected_route_and_nonempty_tools() {
    let rig = Rig::new(App::Pi);
    let folder = rig.data.join("personal/check");
    let (ticket, progress) = Registered::new(&rig.checks, rig.profile.clone(), folder.clone());
    assert!(rig
        .checks
        .attach("wrong word", App::Pi, &folder, "1.12.0".into())
        .is_err());
    assert!(rig
        .checks
        .attach(&ticket.word, App::Opencode2, &folder, "1.12.0".into())
        .is_err());
    assert!(rig
        .checks
        .attach(&ticket.word, App::Pi, &rig.home, "1.12.0".into())
        .is_err());
    let check = rig
        .checks
        .attach(&ticket.word, App::Pi, &folder, "1.12.0".into())
        .unwrap();
    assert!(matches!(*progress.borrow(), Progress::Attached));
    assert!(rig
        .checks
        .attach(&ticket.word, App::Pi, &folder, "1.12.0".into())
        .is_err());
    check.tools(&Ok(json!({"tools": [],"missing":["test-provider"]})));
    assert!(matches!(*progress.borrow(), Progress::Finished(None)));
    check.tools(&Ok(json!({"tools": [],"missing":[],"too_old":["aft"]})));
    assert!(matches!(&*progress.borrow(), Progress::TooOld(parts) if parts == &["aft"]));
    assert_eq!(
        failure(App::Pi, "too_old", Some("Agent Foundational Toolkit"))["message"],
        "Your version of Agent Foundational Toolkit is too old for your own Pi. Update CortexKit and try again."
    );
    check.tools(&Ok(
        json!({"tools": [{"name":"test_tool"}],"too_old":["magic-context"]}),
    ));
    assert!(
        matches!(&*progress.borrow(), Progress::Finished(Some(version)) if version == "1.12.0")
    );
    drop(ticket);
    rig.close();
}

#[tokio::test]
#[cfg(unix)]
async fn personal_check_times_out_when_the_stand_in_never_reaches_readiness() {
    let rig = Rig::new(App::Opencode2);
    let app = rig.script("exec /bin/sleep 8");
    let input: Input = serde_json::from_value(rig.request(Some(&app))).unwrap();
    let result = process::run(
        &rig.checks,
        rig.profile.clone(),
        &rig.data,
        rig.config.clone(),
        input.env,
        tokio::time::Instant::now() + Duration::from_secs(2),
    )
    .await;
    assert_eq!(result["reason"], "timeout");
    rig.close();
}

async fn stand_in(rig: &Rig) -> (tokio::net::TcpListener, connection_file::ConnectionInfo) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let info = connection_file::ConnectionInfo {
        schema: 1,
        wire_version: Some(subc_protocol::PROTOCOL_VERSION),
        endpoints: vec![connection_file::Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: [43; 32].into(),
        daemon_id: [87; 16],
        pid: std::process::id(),
        daemon_ver: "0.53.0".into(),
    };
    // On Windows exercise the same temporary-directory and account-name discovery as
    // the installed service, with no supplied connection path or home-directory candidate.
    #[cfg(windows)]
    let path = rig.home.join("subc-CortexKit_Windows-Test.connection.json");
    #[cfg(unix)]
    let path = rig.home.join("share/cortexkit/run/subc-connection.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    connection_file::write_atomic(path, &info).unwrap();
    (listener, info)
}

async fn serve_tools(
    rig: &Rig,
    listener: tokio::net::TcpListener,
    info: connection_file::ConnectionInfo,
) {
    let mut peer = loop {
        let (mut peer, _) = listener.accept().await.unwrap();
        if authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .is_ok()
        {
            break peer;
        }
    };
    let mut attached = None;
    while let Ok(Some(request)) = read_frame(&mut peer).await {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let mut fetched = false;
        let response = match body["op"].as_str() {
            // The plugin watches the service to hear of its end. Nothing changes here.
            Some("catalog.watch") => continue,
            Some("server.describe") => {
                json!({"op":"server.describe","protocol_ver":request.header.ver,"subc_ops":["route.open"],"capabilities":[],"connected_clients":1})
            }
            Some("route.open") => {
                assert_eq!(body["target"]["module_id"], "thalamus-harness");
                assert_eq!(body["identity"]["harness"], rig.profile.app.harness());
                assert!(body["identity"]["session"]
                    .as_str()
                    .unwrap()
                    .starts_with("own-app-"));
                json!({"op":"route.open","route_channel":7,"route_epoch":1,"request_window":32,"watch_window":24})
            }
            _ => match body["method"].as_str().unwrap() {
                "personal.attach" => {
                    let params = &body["params"];
                    assert_eq!(params["format"], 1);
                    let folder = Path::new(params["folder"].as_str().unwrap())
                        .canonicalize()
                        .unwrap();
                    let check = rig
                        .checks
                        .attach(
                            params["check"].as_str().unwrap(),
                            rig.profile.app,
                            &folder,
                            params["app"]["version"].as_str().unwrap().to_owned(),
                        )
                        .unwrap();
                    attached = Some(check);
                    json!({"result":{"profile_id":rig.profile.profile_id,"guidance_skip_marks":false}})
                }
                "personal.exchange" => {
                    assert_eq!(body["params"], json!({"path":"/own/tools","body":{}}));
                    fetched = true;
                    json!({"result":{"tools":[{"name":"fixture_tool"}],"missing":[]}})
                }
                _ => panic!("the check opened a chat or made an unexpected request"),
            },
        };
        let reply = Frame::build_with_version(
            request.header.ver,
            FrameType::Response,
            Flags(0),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&response).unwrap(),
        )
        .unwrap();
        write_frame(&mut peer, &reply).await.unwrap();
        if fetched {
            attached.unwrap().tools(&Ok(response["result"].clone()));
            return;
        }
    }
    panic!("the plugin did not fetch its tools");
}

async fn real(app: App, binary: &Path, version: &str) {
    let rig = Rig::new(app);
    place(&rig.data, app).unwrap();
    let entry = super::super::versions::entry(&rig.data, app);
    let (config, settings) = match app {
        App::Opencode2 => ("opencode.jsonc", json!({"plugins":[entry]})),
        App::Pi => ("settings.json", json!({"packages":[entry]})),
    };
    fs::write(rig.config.join(config), settings.to_string()).unwrap();
    let (listener, info) = stand_in(&rig).await;
    let reply = tokio::select! {
        reply = rig.run(Some(binary)) => reply,
        result = async {
            serve_tools(&rig, listener, info).await;
            std::future::pending::<Value>().await
        } => result,
    };
    let said = [
        format!(
            "share/cortexkit/thalamus-harness/personal/logs/{}.log",
            app.harness()
        ),
        format!(
            "AppData/Local/cortexkit/thalamus-harness/personal/logs/{}.log",
            app.harness()
        ),
    ]
    .map(|log| fs::read_to_string(rig.home.join(log)).unwrap_or_default());
    assert_eq!(
        reply,
        json!({"ok":true,"version":version}),
        "the plugin's log: {said:?}"
    );
    let worked: Value =
        serde_json::from_slice(&fs::read(entry.join("worked.json")).unwrap()).unwrap();
    assert_eq!(worked["format"], 1);
    #[cfg(windows)]
    {
        if app == App::Opencode2 {
            assert!(
                !rig.profile.store_path.exists(),
                "Setup opened the person's database"
            );
        }
        fs::remove_file(rig.config.join(config)).unwrap();
        let reply = rig.run(Some(binary)).await;
        assert_eq!(
            reply["reason"],
            "not_loaded",
            "{app:?}: {reply}",
            app = app.name()
        );
        let processes =
            thalamus_harness::process_identity::processes_of_current_user(&["node.exe"]).unwrap();
        let path = binary.canonicalize().unwrap();
        let pi_entry =
            (app == App::Pi).then(|| crate::pi_program::find::package(binary).unwrap().entry);
        assert!(
            !processes.iter().any(|process| {
                process.parent == std::process::id()
                    && match app {
                        App::Opencode2 => process
                            .program
                            .canonicalize()
                            .is_ok_and(|program| program == path),
                        App::Pi => process.arguments.as_deref().is_some_and(|args| {
                            args.first()
                                .is_some_and(|arg| Path::new(arg) == pi_entry.as_deref().unwrap())
                                && args.iter().any(|arg| arg == "--no-session")
                        }),
                    }
            }),
            "{} left its check running",
            app.name()
        );
    }
    rig.close();
}

#[tokio::test]
#[ignore = "needs real OpenCode 2.6.7 and 2.7.0 in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN"]
async fn real_opencode_loads_the_personal_folder_and_passes_check() {
    for (variable, version) in [
        ("THALAMUS_OPENCODE2_BIN", "2.6.7"),
        ("THALAMUS_OPENCODE2_COMPARE_BIN", "2.7.0"),
    ] {
        let path = PathBuf::from(std::env::var_os(variable).expect("stage both OpenCode releases"));
        real(App::Opencode2, &path, version).await;
    }
}

#[tokio::test]
#[ignore = "needs real Pi 1.12.0 in PI_BIN and a supported Node"]
async fn real_pi_loads_the_personal_folder_and_passes_check() {
    let path = PathBuf::from(std::env::var_os("PI_BIN").expect("stage Pi 1.12.0"));
    real(App::Pi, &path, "1.12.0").await;
}
