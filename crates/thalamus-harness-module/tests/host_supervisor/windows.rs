use cortexkit_test_support::ckdev_binary;
use std::io::{self, BufRead, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;
use thalamus_harness::process_identity::{proven_gone, windows_forward_pipe};
use thalamus_harness_module::holder_launch;
use thalamus_holder::{self as holder, client, protocol::FromHolder, record};

const FIXTURE: &str = "windows::test_process_fixture";
const ROLE: &str = "THALAMUS_SUPERVISOR_TEST_ROLE";
const TOKEN_HANDLE: &str = "TEST_PLUGIN_TOKEN_HANDLE";
const TIMEOUT: Duration = Duration::from_secs(20);

#[test]
fn test_process_fixture() {
    match std::env::var(ROLE).as_deref() {
        Ok("first-module") => {
            let data = std::path::PathBuf::from(std::env::var_os("TEST_DATA").unwrap());
            let image = data.join("host-supervisor").join("test-module.exe");
            let secret = std::env::var("TEST_SECRET").unwrap();
            let spec = holder::LaunchSpec {
                host_id: "held-host".into(),
                program: std::env::current_exe().unwrap(),
                args: vec!["--exact".into(), FIXTURE.into(), "--nocapture".into()],
                env: [
                    (ROLE.to_owned(), "host".into()),
                    ("SystemRoot".into(), std::env::var("SystemRoot").unwrap()),
                ]
                .into(),
                env_clear: true,
                kind: "test".into(),
                rpc: true,
                plugin_link: Some(holder::plugin::PluginLink {
                    url_variable: "TEST_PLUGIN_URL".into(),
                    token_variable: "TEST_PLUGIN_TOKEN".into(),
                    token_fd_variable: Some(TOKEN_HANDLE.into()),
                    withhold_token: false,
                    model_list: None,
                }),
                ..Default::default()
            };
            let launch = holder_launch::launch(&data, &image, &spec, &secret).unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let attached =
                    tokio::time::timeout(TIMEOUT, client::hello(&launch.credentials, "first", 1))
                        .await
                        .unwrap()
                        .unwrap();
                assert_eq!(attached.generation, 1);
                assert!(attached.record.host.is_some());
            });
            // Dropping the first module's launch handle must leave the holder running.
        }
        Ok("host") => {
            assert!(std::env::var_os("TEST_PLUGIN_TOKEN").is_none());
            assert!(std::env::var_os("TEST_SECRET").is_none());
            let raw = std::env::var(TOKEN_HANDLE).unwrap().parse().unwrap();
            let mut token = String::new();
            std::fs::File::from(windows_forward_pipe(raw).unwrap())
                .read_to_string(&mut token)
                .unwrap();
            assert_eq!(token.len(), 64);
            assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
            println!("\ntoken_pipe_ok");
            for line in io::stdin().lock().lines() {
                println!("host_echo:{}", line.unwrap());
                io::stdout().flush().unwrap();
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn windows_second_module_adopts_and_stops_the_same_held_host() {
    let data = tempfile::tempdir().unwrap();
    let pins = data.path().join("host-supervisor");
    std::fs::create_dir(&pins).unwrap();
    let module = pins.join("test-module.exe");
    let staged = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    std::fs::copy(&staged, &module).unwrap();
    let secret = holder::secret::random_hex(32);
    let first = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", FIXTURE, "--nocapture"])
        .env(ROLE, "first-module")
        .env("TEST_DATA", data.path())
        .env("TEST_SECRET", &secret)
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stdout)
    );

    let path = record::record_path(&holder::holders_dir(data.path()), "held-host");
    let before = record::read_record(&path).unwrap().unwrap();
    assert_eq!(before.highest_generation, 1);
    assert_eq!(before.pin, module);
    let host = before.host.as_ref().unwrap();
    assert!(!proven_gone(&host.identity));
    let credentials = client::Credentials::of(Some(secret.as_bytes()), &before).unwrap();
    tokio::time::timeout(TIMEOUT, async {
        let mut attachment = client::hello(&credentials, "second", 2).await.unwrap();
        assert_eq!(attachment.record.holder.identity, before.holder.identity);
        assert_eq!(attachment.record.keeper, before.keeper);
        assert_eq!(attachment.record.host, before.host);
        attachment.subscribe(Some(0)).await.unwrap();
        assert_event(&mut attachment, "token_pipe_ok").await;
        attachment
            .mutate(client::Mutation {
                op_id: "echo".into(),
                fingerprint: "echo".into(),
                conflict: None,
                method: "LINE".into(),
                path: String::new(),
                body: Some(serde_json::json!({"echo":42})),
                once: false,
                subject: None,
            })
            .await
            .unwrap();
        assert_event(&mut attachment, "host_echo:{\"echo\":42}").await;
        attachment.stop("test finished").await.unwrap();
        while let Some(msg) = attachment.next().await.unwrap() {
            if let FromHolder::Exit(notice) = msg {
                assert_eq!(notice.reason, record::ExitReason::Stopped);
                assert_eq!(notice.status, Some(0), "the host should exit on stdin EOF");
                return;
            }
        }
        panic!("no host exit notice");
    })
    .await
    .unwrap();
    wait_for_record_absence(&path).await;
}

async fn assert_event(attachment: &mut client::Attachment, expected: &str) {
    while let Some(msg) = attachment.next().await.unwrap() {
        if let FromHolder::Event { data: event, .. } = msg {
            if event == expected {
                return;
            }
        }
    }
    panic!("the host did not emit {expected}");
}

async fn wait_for_record_absence(path: &Path) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let after = record::read_record(path).unwrap().unwrap();
            if record::absence(&after) == record::Absence::Gone {
                assert!(after.stopped);
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
