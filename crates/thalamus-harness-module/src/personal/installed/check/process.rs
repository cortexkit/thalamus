use super::{failure, Checks, Profile, Progress, Registered};
use crate::{
    harness_discovery::SearchPaths,
    personal::{
        installed::discovery::{discover, Env, Found, Program},
        profiles::App,
    },
    pi_program::find,
    runtime_trees,
};
use serde_json::{json, Value};
use std::{
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
mod child;
use child::Child;
use thalamus_harness_opencode::{host, http::ServerEndpoint, v2};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{mpsc, watch},
    task::JoinSet,
    time::Instant,
};

const TOOLS_BUDGET: Duration = Duration::from_secs(12);
const STOP_BUDGET: Duration = Duration::from_secs(3);
const READY_ID: &str = "cortexkit-own-ready";

enum Output {
    Port(u16),
    Ready,
    Old(String),
}

pub(super) async fn run(
    checks: &Checks,
    profile: Profile,
    data: &Path,
    config: PathBuf,
    env: Env,
    deadline: Instant,
) -> Value {
    let app = profile.app;
    let program = match discover(data, app, &env).await {
        Found::Missing => return failure(app, "app_missing", None),
        Found::Failed => return failure(app, "app_failed", None),
        Found::Program(program) if program.refusal.is_none() => program,
        Found::Program(_) => return failure(app, "app_failed", None),
    };
    let folder = data.join("personal/check");
    if runtime_trees::ensure_dir(&folder, data).is_err() {
        return failure(app, "app_failed", None);
    }
    let Ok(folder) = folder.canonicalize() else {
        return failure(app, "app_failed", None);
    };
    #[cfg(windows)]
    let check_store = if app == App::Opencode2 {
        // Even a server with no chats can initialize or migrate a database at startup.
        // The setup check needs the app's settings, not its chat data.
        match tempfile::tempdir_in(&folder) {
            Ok(store) => Some(store),
            Err(_) => return failure(app, "app_failed", None),
        }
    } else {
        None
    };
    let password = uuid::Uuid::new_v4().simple().to_string();
    let command = command(&profile, &program, &env, &config, &folder, &password).await;
    let (registered, progress) = Registered::new(checks, profile, folder.clone());
    let Ok(mut command) = command else {
        return failure(app, "app_failed", None);
    };
    #[cfg(windows)]
    if let Some(store) = &check_store {
        command.env("OPENCODE_DB", store.path().join("opencode.db"));
    }
    command.env("CORTEXKIT_OWN_CHECK", &registered.word);
    // The supervisor's startup handshake can block. Dropping its result on timeout
    // also drops the owned child, so a late startup cannot leave a check running.
    let launch = tokio::task::spawn_blocking(move || Child::spawn(command, app));
    let mut child = match tokio::time::timeout_at(deadline, launch).await {
        Ok(Ok(Ok(child))) => child,
        Ok(_) => return failure(app, "app_failed", None),
        Err(_) => return failure(app, "timeout", None),
    };
    let answer = observe(
        app,
        &mut child,
        folder,
        password,
        &registered.word,
        progress,
        deadline,
    )
    .await;
    if tokio::time::timeout(STOP_BUDGET, child.stop())
        .await
        .is_ok_and(|stopped| stopped.is_ok())
    {
        answer
    } else {
        failure(app, "timeout", None)
    }
}

async fn command(
    profile: &Profile,
    program: &Program,
    env: &Env,
    config: &Path,
    folder: &Path,
    password: &str,
) -> io::Result<Command> {
    let mut command = match profile.app {
        App::Opencode2 => {
            let mut command = Command::new(&program.path);
            command.args(host::served_arguments(0)).stdin(Stdio::null());
            command
        }
        App::Pi => {
            let package =
                find::package(&program.path).map_err(|why| io::Error::other(why.reason))?;
            let search = env.search();
            let shared = crate::harness_discovery::SHARED_DIRS.map(PathBuf::from);
            let paths = SearchPaths {
                shared_dirs: &shared,
                ..search.paths()
            };
            let mut selected = None;
            for node in package.nodes(&program.path, &paths) {
                if find::node_folder(&node).is_some()
                    && crate::harness_install::node_version(&node, folder)
                        .await
                        .is_ok_and(|version| package.runs_on(&version))
                {
                    selected = Some(node);
                    break;
                }
            }
            let mut command =
                Command::new(selected.ok_or_else(|| io::Error::other("Pi's Node was not found"))?);
            command
                .arg(package.entry)
                .args(["--mode", "rpc", "--no-session"])
                .stdin(Stdio::piped());
            command
        }
    };
    command
        .current_dir(folder)
        .env_clear()
        .envs(env.basics())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    match profile.app {
        App::Opencode2 => {
            command
                .env(host::PASSWORD_VARIABLE, password)
                .env("OPENCODE_CONFIG_DIR", config)
                .env("OPENCODE_DB", &profile.store_path)
                .env("OPENCODE_DISABLE_AUTOUPDATE", "true");
        }
        App::Pi => {
            command
                .env("PI_CODING_AGENT_DIR", config)
                .env("PI_CODING_AGENT_SESSION_DIR", &profile.store_path);
        }
    }
    Ok(command)
}

async fn observe(
    app: App,
    child: &mut Child,
    folder: PathBuf,
    password: String,
    word: &str,
    mut progress: watch::Receiver<Progress>,
    end: Instant,
) -> Value {
    let (events, mut output) = mpsc::channel(8);
    let mut work = JoinSet::new();
    work.spawn(read(
        child.stdout.take().expect("check stdout is piped"),
        word.to_owned(),
        events.clone(),
    ));
    let mut stdin = child.stdin.take();
    if let Some(stdin) = &mut stdin {
        let line = format!("{{\"id\":\"{READY_ID}\",\"type\":\"get_state\"}}\n");
        if stdin.write_all(line.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
            return failure(app, "app_failed", None);
        }
    }
    let mut asked = false;
    let mut deadline = None;
    let mut exited = None;
    let wait = child.wait_for_exit();
    tokio::pin!(wait);
    loop {
        let status = progress.borrow_and_update().clone();
        if let Progress::TooOld(providers) = &status {
            let parts: Vec<_> = providers
                .iter()
                .map(|id| crate::personal::plan::name(id))
                .collect();
            return failure(app, "too_old", Some(&parts.join(" and ")));
        }
        if let Progress::Finished(version) = status {
            return version.map_or_else(
                || failure(app, "no_tools", None),
                |version| json!({"ok": true, "version": version}),
            );
        }
        tokio::select! {
            biased;
            change = output.recv() => match change {
                Some(Output::Old(name)) => return failure(app, "beside_old_plugin", Some(&name)),
                Some(Output::Ready) => { deadline.get_or_insert_with(|| Instant::now() + TOOLS_BUDGET); }
                Some(Output::Port(port)) if app == App::Opencode2 && !asked => {
                    asked = true;
                    let client = v2::Client::new(ServerEndpoint { base_url: format!("http://127.0.0.1:{port}"), password: password.clone() });
                    let folder = folder.clone();
                    let events = events.clone();
                    work.spawn(async move {
                        if let Ok(client) = client {
                            if client.plugins(&folder.to_string_lossy()).await.is_ok() {
                                let _ = events.send(Output::Ready).await;
                            }
                        }
                    });
                }
                _ => {}
            },
            _ = progress.changed() => {},
            exit = &mut wait, if exited.is_none() => {
                // A short-lived app can report an old entry just before it exits.
                exited = Some(exit.is_ok_and(|status| status.success()));
                deadline = Some(Instant::now() + Duration::from_millis(250));
            }
            _ = wait_until(deadline) => return failure(app, if matches!(status, Progress::Attached) { "no_tools" }
                else if exited == Some(false) { "app_failed" } else { "not_loaded" }, None),
            _ = tokio::time::sleep_until(end) => return failure(app, if matches!(status, Progress::Attached) { "no_tools" } else { "timeout" }, None),
        }
    }
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline).await
    } else {
        std::future::pending::<()>().await
    }
}

async fn read(mut stdout: impl AsyncRead + Unpin, word: String, events: mpsc::Sender<Output>) {
    let mut chunk = [0; 4096];
    let mut line = Vec::new();
    let mut overflow = false;
    while let Ok(count @ 1..) = stdout.read(&mut chunk).await {
        for &byte in &chunk[..count] {
            if byte == b'\n' {
                if !overflow {
                    if let Some(event) = output(&line, &word) {
                        if events.send(event).await.is_err() {
                            return;
                        }
                    }
                }
                line.clear();
                overflow = false;
            } else if line.len() < 4096 {
                line.push(byte);
            } else {
                overflow = true;
            }
        }
    }
}

fn output(line: &[u8], word: &str) -> Option<Output> {
    let line = std::str::from_utf8(line).ok()?.trim_end();
    if let Some(port) = line.strip_prefix("server listening on http://127.0.0.1:") {
        return port.parse().ok().filter(|port| *port > 0).map(Output::Port);
    }
    let value: Value = serde_json::from_str(line).ok()?;
    if value["id"] == READY_ID && value["success"] == true {
        return Some(Output::Ready);
    }
    if value["cortexkit_own_check"] != word {
        return None;
    }
    let old = value["beside_old_plugin"].as_str()?;
    matches!(
        old,
        "@cortexkit/aft-opencode"
            | "aft-opencode"
            | "@cortexkit/opencode-magic-context"
            | "opencode-magic-context"
            | "@cortexkit/aft-pi"
            | "@cortexkit/pi-magic-context"
    )
    .then(|| Output::Old(old.to_owned()))
}
