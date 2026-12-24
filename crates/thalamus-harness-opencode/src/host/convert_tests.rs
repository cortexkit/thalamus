use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use thalamus_harness::{
    process_identity::{read_identity, ProcessIdentity},
    test_support::write_fixture_executable,
};

/// Stands in for OpenCode 2: appends to the database it is started on what a conversion
/// would, or does what `BEHAVIOUR` says instead.
const PROGRAM: &str = r#"#!/usr/bin/python3
import base64, http.server, json, os, signal, sys, threading, time
if sys.argv[1:] == ["--version"]:
    print("opencode v2.6.7"); sys.exit()
behaviour = "BEHAVIOUR"
if behaviour == "deaf": signal.signal(signal.SIGTERM, signal.SIG_IGN)
state = os.path.dirname(os.environ["OPENCODE_CONFIG"])
class Status(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        want = "Basic " + base64.b64encode(b"opencode:" + os.environ["OPENCODE_PASSWORD"].encode()).decode()
        ok = self.headers["Authorization"] == want
        body = json.dumps({"status": "error", "error": "JSON Parse error near SECRET WORDS"} if behaviour == "fails" else {"status": "running"}).encode()
        self.send_response(200 if ok else 401)
        self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers()
        self.wfile.write(body)
server = http.server.HTTPServer(("127.0.0.1", 0), Status)
print(f"server listening on http://127.0.0.1:{server.server_port}", flush=True)
report = os.path.join(os.path.dirname(os.path.realpath(__file__)), "report")
json.dump({"pid": os.getpid(), "args": sys.argv[1:], "cwd": os.getcwd(), "env": dict(os.environ),
           "config": json.load(open(os.environ["OPENCODE_CONFIG"]))}, open(report + ".new", "w"))
os.rename(report + ".new", report)
if behaviour == "ends": sys.exit(3)
if behaviour == "converts":
    time.sleep(0.2)
    with open(os.path.join(os.environ["XDG_DATA_HOME"], "opencode/opencode.db"), "a") as db: db.write(" converted")
server.serve_forever()
"#;

struct Fixture {
    root: tempfile::TempDir,
    executable: PathBuf,
}

impl Fixture {
    fn new(behaviour: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let program = root.path().join("program");
        fs::create_dir(&program).unwrap();
        let executable = program.join("opencode");
        write_fixture_executable(&executable, &PROGRAM.replace("BEHAVIOUR", behaviour), || {});
        Self { root, executable }
    }

    fn conversion(&self, limit: Duration) -> Conversion {
        let folder = self.root.path().join("work");
        fs::create_dir(&folder).unwrap();
        let database = folder.join("copy.db");
        fs::write(&database, "a chat").unwrap();
        Conversion {
            executable: self.executable.clone(),
            folder,
            database,
            limit,
        }
    }

    async fn convert(&self, limit: Duration) -> Result<PathBuf, ConvertError> {
        convert(self.conversion(limit), completed, std::future::pending()).await
    }

    async fn report(&self) -> serde_json::Value {
        let report = self.executable.with_file_name("report");
        for _ in 0..500 {
            if let Ok(report) = fs::read(&report) {
                return serde_json::from_slice(&report).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the program never started")
    }

    async fn process(&self) -> ProcessIdentity {
        let pid = self.report().await["pid"].as_u64().unwrap();
        read_identity(pid as u32).unwrap().expect("it runs")
    }

    async fn assert_gone(&self) {
        let pid = self.report().await["pid"].as_u64().unwrap();
        assert_eq!(read_identity(pid as u32).unwrap(), None, "it still runs");
    }
}

fn completed(database: &Path) -> bool {
    fs::read_to_string(database).is_ok_and(|text| text.ends_with("converted"))
}

const LONG: Duration = Duration::from_secs(60);

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_answers_the_converted_database_once_its_program_has_ended() {
    let fixture = Fixture::new("converts");
    let converted = fixture.convert(LONG).await.unwrap();
    assert_eq!(fs::read_to_string(&converted).unwrap(), "a chat converted");
    fixture.assert_gone().await;

    let report = fixture.report().await;
    let work = fixture.root.path().join("work").canonicalize().unwrap();
    assert!(converted.starts_with(&work));
    assert_eq!(
        report["args"],
        serde_json::json!([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--print-logs"
        ])
    );
    for private in [
        "HOME",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
        "TMPDIR",
    ] {
        let folder = report["env"][private].as_str().unwrap();
        assert!(Path::new(folder).starts_with(&work), "{private}={folder}");
    }
    assert!(Path::new(report["cwd"].as_str().unwrap()).starts_with(&work));
    assert_eq!(report["env"]["OPENCODE_DISABLE_MODELS_FETCH"], "true");
    assert_eq!(report["env"][PASSWORD_VARIABLE].as_str().unwrap().len(), 64);
    assert!(report["config"].get("plugin").is_none(), "{report}");
    assert_eq!(report["config"]["enabled_providers"], serde_json::json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_that_opencode_gives_up_fails_without_quoting_the_chat() {
    let fixture = Fixture::new("fails");
    let Err(ConvertError::Failed(reason)) = fixture.convert(LONG).await else {
        panic!("it didn't fail")
    };
    assert_eq!(
        reason,
        "OpenCode stopped the conversion: a row holds broken JSON"
    );
    fixture.assert_gone().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_whose_program_ends_early_fails() {
    let fixture = Fixture::new("ends");
    let Err(ConvertError::Failed(reason)) = fixture.convert(LONG).await else {
        panic!("it didn't fail")
    };
    assert!(reason.starts_with("the server ended first"), "{reason}");
    fixture.assert_gone().await;
}

/// The program ignores the polite signal, so this also covers the kill.
#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_past_its_limit_is_stopped() {
    let fixture = Fixture::new("deaf");
    assert!(matches!(
        fixture.convert(Duration::from_secs(2)).await,
        Err(ConvertError::TimedOut)
    ));
    fixture.assert_gone().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_that_is_stopped_ends_its_own_program_only() {
    let fixture = Fixture::new("hangs");
    let other = Fixture::new("hangs");
    let _other = tokio::spawn({
        let conversion = other.conversion(LONG);
        async move { convert(conversion, completed, std::future::pending()).await }
    });
    let other = other.process().await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let run = convert(fixture.conversion(LONG), completed, async {
        let _ = stopped.await;
    });
    let (outcome, _) = tokio::join!(run, async {
        fixture.process().await;
        drop(stop);
    });
    assert!(matches!(outcome, Err(ConvertError::Stopped)));
    fixture.assert_gone().await;
    assert_eq!(read_identity(other.pid).unwrap().as_ref(), Some(&other));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_that_nobody_waits_for_ends_its_program() {
    let fixture = Fixture::new("hangs");
    let looked = std::sync::Arc::new(AtomicBool::new(false));
    let seen = looked.clone();
    let look = move |_: &Path| {
        seen.store(true, Ordering::SeqCst);
        false
    };
    let run = tokio::spawn(convert(
        fixture.conversion(LONG),
        look,
        std::future::pending(),
    ));
    let process = fixture.process().await;
    while !looked.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    run.abort();
    for _ in 0..200 {
        if read_identity(process.pid).unwrap().as_ref() != Some(&process) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the program goes on");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_ends_with_the_module() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new("hangs");
    let Some(ready) = owner_death::run(
        "host::convert::tests::a_conversion_ends_with_the_module",
        fixture.root.path(),
    ) else {
        return;
    };
    owner_death::bound_fake(&fixture.executable);
    let _run = tokio::spawn({
        let conversion = fixture.conversion(LONG);
        async move { convert(conversion, completed, std::future::pending()).await }
    });
    let process = fixture.process().await;
    owner_death::publish_and_park(&ready, &[process]);
}

#[test]
fn the_port_is_read_from_a_complete_line_of_the_servers_own() {
    let line = "server listening on http://127.0.0.1:";
    assert_eq!(announced_port(format!("{line}40").as_bytes()), None);
    assert_eq!(announced_port(format!("a {line}4000\n").as_bytes()), None);
    assert_eq!(
        announced_port(format!("noise\n{line}4000\nmore").as_bytes()),
        Some(4000)
    );
}
