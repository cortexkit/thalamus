use super::*;
use crate::runner::{HostLauncher, LaunchError, LaunchMode, Launcher, ToolFronts};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use thalamus_harness::contract::{HarnessIdentity, HostHandle, HostId};

mod live;

/// The gateway's registry, faked: every call is appended, one line each, to a log
/// file that a scripted Codex also writes to, so the order of registration and spawn
/// is read from one sequence.
pub(crate) struct RecordingRegistry {
    log: PathBuf,
    pub(crate) refuse_register: AtomicBool,
    pub(crate) refuse_bind: AtomicBool,
}

impl RecordingRegistry {
    pub(crate) fn new(log: PathBuf) -> Arc<Self> {
        std::fs::write(&log, "").unwrap();
        Arc::new(Self {
            log,
            refuse_register: AtomicBool::new(false),
            refuse_bind: AtomicBool::new(false),
        })
    }

    fn record(&self, line: String) {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.log)
            .unwrap();
        writeln!(file, "{line}").unwrap();
    }

    pub(crate) fn events(&self) -> Vec<String> {
        std::fs::read_to_string(&self.log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

impl GatewayRegistry for RecordingRegistry {
    fn register(&self, token: &InstanceToken, model: &str) -> Result<(), GatewayError> {
        self.record(format!("register {} {model}", token.as_str()));
        if self.refuse_register.load(Ordering::SeqCst) {
            return Err(GatewayError("refused".into()));
        }
        Ok(())
    }
    fn bind_thread(&self, token: &InstanceToken, thread_id: &str) -> Result<(), GatewayError> {
        self.record(format!("bind {} {thread_id}", token.as_str()));
        if self.refuse_bind.load(Ordering::SeqCst) {
            return Err(GatewayError("refused".into()));
        }
        Ok(())
    }
    fn report_admission(&self, token: &InstanceToken, admitted: bool) -> Result<(), GatewayError> {
        let status = if admitted { "admitted" } else { "refused" };
        self.record(format!("admission {} {status}", token.as_str()));
        Ok(())
    }
    fn unregister(&self, token: &InstanceToken) -> Result<(), GatewayError> {
        self.record(format!("unregister {}", token.as_str()));
        Ok(())
    }
}

#[test]
fn gateway_calls_carry_the_pinned_parameters() {
    let token = InstanceToken::generate();
    let t = token.as_str();
    assert_eq!(
        register_params(&token, "gpt-5.4"),
        json!({"instance_token":t,"harness":"codex","provider":"openai","credential_source":"claustrum","model":"gpt-5.4","lifetime_ms":120_000}),
        "a Codex registration carries no session id"
    );
    assert_eq!(
        bind_thread_params(&token, "T"),
        json!({"instance_token":t,"thread_id":"T"})
    );
    assert_eq!(
        admission_params(&token, true),
        json!({"instance_token":t,"status":"admitted"})
    );
    assert_eq!(
        admission_params(&token, false),
        json!({"instance_token":t,"status":"refused"})
    );
    assert_eq!(unregister_params(&token), json!({"instance_token":t}));
}

#[test]
fn instance_tokens_are_fresh_opaque_and_never_printed() {
    let (a, b) = (InstanceToken::generate(), InstanceToken::generate());
    assert_ne!(a.as_str(), b.as_str());
    for token in [&a, &b] {
        assert_eq!(token.as_str().len(), 32);
        assert!(token
            .as_str()
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        assert!(!format!("{token:?}").contains(token.as_str()));
    }
}

#[test]
fn provider_url_points_at_the_codex_route() {
    assert_eq!(
        provider_url(41234).unwrap(),
        "http://127.0.0.1:41234/codex/v1"
    );
    assert!(provider_url(9999).is_err(), "port 9999 is reserved");
    assert!(provider_url(0).is_err());
}

#[test]
fn initialize_names_the_codex_cli_client() {
    let params = crate::protocol::initialize_params();
    assert_eq!(params["clientInfo"]["name"], "codex_cli_rs");
}

/// Hands every launch the fixture front from `crate::config::test_front`.
struct FixtureFront;
impl ToolFronts for FixtureFront {
    fn front(
        &self,
        _: &HostHandle,
        _: &LaunchMode,
    ) -> Result<crate::config::ToolFrontBinding, LaunchError> {
        Ok(crate::config::test_front())
    }
}

fn codex_host() -> HostHandle {
    HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Codex,
    }
}

const GATEWAY_PORT: u16 = 41234;
const THREAD: &str = "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5b";

/// A scripted app-server standing in for codex-cli 0.144.0. It appends each spawn,
/// with the launch token it found in its environment, and the `clientInfo.name` it
/// was initialized with to `log`, and answers the audit with the clean fixture for
/// the root it was launched in.
#[cfg(unix)]
fn scripted_codex(dir: &Path, log: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let fixture = dir.join("effective-clean.json");
    std::fs::write(
        &fixture,
        include_str!("../../fixtures/effective-clean.json"),
    )
    .unwrap();
    let script = dir.join("fake-codex");
    let body = format!(
        r#"#!/usr/bin/python3
import json, os, pathlib, sys, time
def note(line):
    with open({log:?}, 'a') as f: f.write(line + '\n')
token = os.environ.get('{INSTANCE_ENV}', '<unset>')
if sys.argv[1:] == ['--version']:
    note('spawn version ' + token)
    print('codex-cli 0.144.0', flush=True)
    time.sleep(0.02)
    sys.exit(0)
note('spawn app-server ' + token)
home = os.environ['CODEX_HOME']
workspace = os.path.join(os.path.dirname(home), 'workspace')
audit = json.loads(pathlib.Path({fixture:?}).read_text())
audit['layers'][0]['name']['file'] = os.path.join(home, 'config.toml')
for config in (audit['layers'][0]['config'], audit['config']):
    config['projects'] = {{workspace: {{'trust_level': 'untrusted'}}}}
    config['model_providers']['thalamus']['base_url'] = 'http://127.0.0.1:{GATEWAY_PORT}/codex/v1'
sandbox = {{'type':'workspaceWrite','writableRoots':[],'networkAccess':False,'excludeTmpdirEnvVar':True,'excludeSlashTmp':True}}
for line in sys.stdin:
    req = json.loads(line)
    if 'id' not in req: continue
    method = req['method']
    if method == 'initialize':
        note('initialize ' + req['params']['clientInfo']['name'])
        result = {{'userAgent':'codex_cli_rs/0.144.0','codexHome':home}}
    elif method == 'config/read':
        result = audit
    elif method == 'skills/list':
        result = {{'data':[{{'cwd':workspace,'skills':[],'errors':[]}}]}}
    elif method == 'thread/start':
        result = {{'thread':{{'id':'{THREAD}','turns':[]}},'instructionSources':[],'approvalPolicy':'never','sandbox':sandbox}}
    else:
        result = {{}}
    print(json.dumps({{'id':req['id'],'result':result}}), flush=True)
"#,
        log = log.display().to_string(),
        fixture = fixture.display().to_string(),
    );
    std::fs::write(&script, body).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    script
}

#[cfg(unix)]
fn scripted_launcher(temp: &Path, registry: Arc<RecordingRegistry>) -> HostLauncher {
    let script = scripted_codex(temp, &temp.join("events.log"));
    let roots = temp.join("roots");
    std::fs::create_dir(&roots).unwrap();
    HostLauncher::new(
        script,
        roots,
        GATEWAY_PORT,
        Duration::from_secs(5),
        Arc::new(FixtureFront),
        registry,
    )
}

/// The private config the launcher wrote: the only `codex-*` root under `roots`.
#[cfg(unix)]
fn written_config(temp: &Path) -> String {
    let root = std::fs::read_dir(temp.join("roots"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::read_to_string(root.join("codex/config.toml")).unwrap()
}

#[cfg(unix)]
#[test]
fn launch_registers_before_spawn_and_binds_the_started_thread() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    let launcher = scripted_launcher(temp.path(), registry.clone());
    let mut conn = launcher
        .launch(&codex_host(), &LaunchMode::Start)
        .expect("scripted launch");
    let params = conn.thread_start_params();
    let reply = conn
        .call(Method::ThreadStart, params, Duration::from_secs(5))
        .unwrap();
    assert_eq!(reply["thread"]["id"], THREAD);
    let config = written_config(temp.path());
    conn.stop();

    let events = registry.events();
    let token = events[0]
        .strip_prefix("register ")
        .and_then(|rest| rest.strip_suffix(" gpt-5.4"))
        .expect("the first event is the registration")
        .to_owned();
    assert_eq!(
        events,
        vec![
            format!("register {token} gpt-5.4"),
            format!("spawn version {token}"),
            format!("spawn app-server {token}"),
            "initialize codex_cli_rs".to_owned(),
            format!("bind {token} {THREAD}"),
            format!("admission {token} admitted"),
            format!("unregister {token}"),
        ],
        "register before spawn, bind and admit after thread/start, unregister on stop"
    );
    assert!(
        config.contains(
            "base_url = \"http://127.0.0.1:41234/codex/v1\"\n\
             wire_api = \"responses\""
        ),
        "the sealed provider points at the gateway's Codex route"
    );
    assert!(
        config.contains("env_http_headers = { \"x-ck-instance\" = \"THALAMUS_CK_INSTANCE\" }\n")
    );
    assert!(
        !config.contains(&token),
        "the launch token is never written to the private config"
    );
}

#[cfg(unix)]
#[test]
fn gateway_connection_reports_host_liveness_and_exit_reason() {
    // The wrapper must pass both through to the host connection; the trait defaults
    // would report no liveness and an unknown exit for every gateway-launched Codex.
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    let launcher = scripted_launcher(temp.path(), registry);
    let mut conn = launcher
        .launch(&codex_host(), &LaunchMode::Start)
        .expect("scripted launch");
    assert_eq!(
        conn.process_alive(),
        Some(true),
        "the identity-checked host process is visible through the gateway wrapper"
    );
    conn.stop();
    assert_eq!(
        conn.exit_reason(),
        thalamus_harness::contract::ExitReason::Stopped,
        "our own stop reaches the wrapper as stopped"
    );
}

#[cfg(unix)]
#[test]
fn refused_registration_spawns_nothing() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    registry.refuse_register.store(true, Ordering::SeqCst);
    let launcher = scripted_launcher(temp.path(), registry.clone());
    assert_eq!(
        launcher.launch(&codex_host(), &LaunchMode::Start).err(),
        Some(LaunchError::Unavailable)
    );
    let events = registry.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(events[0].starts_with("register "));
}

#[cfg(unix)]
#[test]
fn refused_binding_stops_the_process_and_closes_the_launch() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    registry.refuse_bind.store(true, Ordering::SeqCst);
    let launcher = scripted_launcher(temp.path(), registry.clone());
    let mut conn = launcher
        .launch(&codex_host(), &LaunchMode::Start)
        .expect("scripted launch");
    let params = conn.thread_start_params();
    let started = conn.call(Method::ThreadStart, params, Duration::from_secs(5));
    assert!(
        matches!(started, Err(CallError::Unavailable(_))),
        "{started:?}"
    );
    assert!(
        !conn.alive(),
        "an unbound thread's process must not keep running"
    );
    let events = registry.events();
    let tail: Vec<_> = events
        .iter()
        .skip(4)
        .map(|line| {
            line.split(' ').next().unwrap().to_owned() + " " + line.rsplit(' ').next().unwrap()
        })
        .collect();
    assert_eq!(
        tail,
        vec![
            format!("bind {THREAD}"),
            "admission refused".to_owned(),
            format!("unregister {}", events[0].split(' ').nth(1).unwrap()),
        ]
    );
}

#[test]
fn a_launch_binds_one_thread_and_unregisters_once() {
    let temp = tempfile::tempdir().unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    let mut launch = GatewayLaunch::register(registry.clone(), "gpt-5.4").unwrap();
    launch.bind("T").unwrap();
    launch.bind("T").unwrap();
    assert!(launch.bind("U").is_err());
    launch.close();
    drop(launch);
    let token = registry.events()[0].split(' ').nth(1).unwrap().to_owned();
    assert_eq!(
        registry.events(),
        vec![
            format!("register {token} gpt-5.4"),
            format!("bind {token} T"),
            format!("admission {token} admitted"),
            format!("unregister {token}"),
        ]
    );
}
