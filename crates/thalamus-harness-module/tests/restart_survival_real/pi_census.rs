//! Real-Pi diagnostic and regression for the test-only native census; no daemon starts.
use super::*;
use std::io::{BufRead, Write};

/// Read only whether this exact marker remains in the kernel's raw argument area.
/// This is diagnostic data, never a source of process identity or signal authority.
fn raw_marker(pid: u32, marker: &str) -> (Option<bool>, i32) {
    let mut maximum: libc::c_int = 0;
    let mut length = std::mem::size_of_val(&maximum);
    let mut bound = [libc::CTL_KERN, libc::KERN_ARGMAX];
    // SAFETY: both output and length refer to the initialized integer above.
    let read = unsafe {
        libc::sysctl(
            bound.as_mut_ptr(),
            bound.len() as u32,
            (&mut maximum as *mut libc::c_int).cast(),
            &mut length,
            std::ptr::null_mut(),
            0,
        )
    };
    if read != 0 || !(1..=16 * 1024 * 1024).contains(&maximum) {
        return (
            None,
            std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
        );
    }
    let mut bytes = vec![0u8; maximum as usize];
    let mut length = bytes.len();
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as libc::c_int];
    // SAFETY: the output buffer has the kernel-reported maximum argument size.
    let read = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as u32,
            bytes.as_mut_ptr().cast(),
            &mut length,
            std::ptr::null_mut(),
            0,
        )
    };
    if read != 0 {
        return (
            None,
            std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
        );
    }
    if length < std::mem::size_of::<libc::c_int>() {
        return (None, libc::EINVAL);
    }
    let content = &bytes[std::mem::size_of::<libc::c_int>()..length];
    (
        Some(
            content
                .split(|byte| *byte == 0)
                .any(|part| part == marker.as_bytes()),
        ),
        0,
    )
}

fn snapshot(
    name: &str,
    receipt: &ProcessIdentity,
    node: &pi_inventory::PrivateNode,
    phase: &str,
) -> (Vec<u32>, bool) {
    let marker = format!("THALAMUS_MANAGED_HEAD={name}");
    let identity = read_identity(receipt.pid).unwrap();
    assert_eq!(identity.as_ref(), Some(receipt));
    let ps = Command::new("/bin/ps")
        .args(["eww", "-axo", "pid=,command="])
        .output()
        .unwrap();
    assert!(ps.status.success());
    let text = String::from_utf8_lossy(&ps.stdout);
    let own = text.lines().find(|line| {
        line.split_whitespace()
            .next()
            .and_then(|pid| pid.parse::<u32>().ok())
            == Some(receipt.pid)
    });
    let title = Command::new("/bin/ps")
        .args(["-ww", "-p", &receipt.pid.to_string(), "-o", "command="])
        .output()
        .unwrap();
    assert!(title.status.success());
    let (raw, raw_error) = raw_marker(receipt.pid, &marker);
    let found: Vec<_> = node
        .census(std::slice::from_ref(receipt))
        .iter()
        .map(|identity| identity.pid)
        .collect();
    let renamed = String::from_utf8_lossy(&title.stdout).trim() == "pi";
    eprintln!(
        "PI_CENSUS_PROBE {}",
        json!({"phase":phase,"receipt":receipt,
        "identity_matches":true,"ps_row_present":own.is_some(),
        "ps_marker":own.is_some_and(|line|line.split_whitespace().any(|part|part==marker)),
        "title_is_pi":renamed,
        "raw_marker":raw,"raw_marker_error":raw_error,"counted":found})
    );
    (found, renamed)
}

#[test]
#[ignore = "needs macOS and real Pi 1.5.2 on Node 24.11.1; starts no daemon"]
fn a_title_change_cannot_hide_a_real_pi_from_the_test_census() {
    let root = scratch::scratch("macos-pi-census");
    let home = root.join("home");
    let agent = root.join("head/agent");
    for folder in [&home.join(".pi/agent"), &agent] {
        scratch::create_private_dir_all(folder).unwrap();
    }
    std::fs::write(home.join(".pi/agent/settings.json"), "{}\n").unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"compaction":{"enabled":false},
        "cacheWarming":"off","defaultProvider":"anthropic","defaultModel":"claude-haiku-4-5"})
        .to_string(),
    )
    .unwrap();
    std::fs::write(agent.join("auth.json"), "{}\n").unwrap();
    let session = root.join("session.jsonl");
    std::fs::write(
        &session,
        format!(
            "{}\n",
            json!({"type":"session","version":3,
        "id":uuid::Uuid::new_v4().to_string(),"timestamp":"2026-11-11T00:00:00Z","cwd":root})
        ),
    )
    .unwrap();
    let extensions = [root.join("bridge.ts"), root.join("auth.ts")];
    for extension in &extensions {
        std::fs::write(extension, "export default function standaloneNoop() {}\n").unwrap();
    }
    let node = pi_inventory::PrivateNode::create(&root, &node_dir().join("node"));
    let node_path = node.image_path().to_path_buf();
    let private_node = node.folder();
    let name = format!("census-{}", uuid::Uuid::new_v4());
    let mut command = Command::new(staged("PI_BIN", "Pi 1.5.2"));
    command
        .args(["--mode", "rpc", "--session"])
        .arg(&session)
        .arg("--no-extensions");
    for extension in &extensions {
        command.arg("-e").arg(extension);
    }
    command
        .current_dir(agent.parent().unwrap())
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", private_node.display()))
        .env("HOME", &home)
        .env("PI_CODING_AGENT_DIR", &agent)
        .env("PI_OFFLINE", "1")
        .env("PI_SKIP_VERSION_CHECK", "1")
        .env("PI_TELEMETRY", "0")
        .env("THALAMUS_MANAGED_HEAD", &name)
        .env("THALAMUS_LAUNCH_TOKEN", "fixture-not-a-secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child =
        FixtureChild(thalamus_harness::process_identity::OwnedChild::spawn(&mut command).unwrap());
    let receipt = child.0.process().identity().clone();
    let mut stdin = child.0.stdin.take().unwrap();
    let stdout = child.0.stdout.take().unwrap();
    let (send, receive) = std::sync::mpsc::channel::<Value>();
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else {
                break;
            };
            if let Ok(value) = serde_json::from_str(&line) {
                if send.send(value).is_err() {
                    break;
                }
            }
        }
    });
    snapshot(&name, &receipt, &node, "owned_at_spawn");
    writeln!(stdin, "{}", json!({"id":"ready","type":"get_state"})).unwrap();
    stdin.flush().unwrap();
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let reply = receive
            .recv_timeout(until.saturating_duration_since(Instant::now()))
            .expect("Pi did not answer get_state");
        if reply["id"] == "ready" {
            assert_eq!(reply["success"], true, "{reply}");
            break;
        }
    }
    let mut settled = Vec::new();
    let mut renamed = false;
    for _ in 0..10 {
        std::thread::sleep(Duration::from_millis(200));
        let (found, title_is_pi) = snapshot(&name, &receipt, &node, "rpc_ready_and_settled");
        settled = found;
        renamed |= title_is_pi;
    }
    assert!(
        renamed,
        "Pi never changed its process title; the fixture did not reach its precondition"
    );
    assert_eq!(
        settled,
        [receipt.pid],
        "the census lost its owned live Pi after startup"
    );
    drop(stdin);
    drop(child);
    reader.join().unwrap();
    drop(node);
    assert!(
        !node_path.exists(),
        "the fixture did not remove its private executable"
    );
}
