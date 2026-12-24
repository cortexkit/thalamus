use super::*;

#[cfg(not(windows))]
const RECORD: &str = r#"{"pid":4100,"start":"boot:77","group":4000,"uid":501}"#;
#[cfg(windows)]
const RECORD: &str = r#"{"pid":4100,"start":"134350848000000000","group":0,"uid":"S-1-5-18"}"#;

#[test]
fn identity_record_uses_the_existing_keys_and_platform_values() {
    let recorded: ProcessIdentity = serde_json::from_str(RECORD).unwrap();
    assert_eq!(serde_json::to_string(&recorded).unwrap(), RECORD);
}

/// Records an earlier build reads may contain fields only the later build knows.
#[test]
fn an_identity_ignores_a_field_a_later_build_adds() {
    let recorded: ProcessIdentity = serde_json::from_str(RECORD).unwrap();
    let mut later: serde_json::Value = serde_json::from_str(RECORD).unwrap();
    later["extra"] = serde_json::json!("new field");
    assert_eq!(
        serde_json::from_value::<ProcessIdentity>(later).unwrap(),
        recorded
    );
}

#[test]
fn only_a_successful_read_proves_a_process_gone() {
    let recorded: ProcessIdentity = serde_json::from_str(RECORD).unwrap();
    assert!(proven_gone_with(&recorded, |_| Ok(None)));
    let reused = ProcessIdentity {
        start: "another start stamp".into(),
        ..recorded.clone()
    };
    assert!(proven_gone_with(&recorded, |_| Ok(Some(reused))));
    assert!(!proven_gone_with(&recorded, |_| Ok(Some(recorded.clone()))));
    let regrouped = ProcessIdentity {
        group: recorded.group + 1,
        ..recorded.clone()
    };
    assert!(!proven_gone_with(&recorded, |_| Ok(Some(regrouped))));
    assert!(!proven_gone_with(&recorded, |_| Err(IdentityError::Io(
        io::Error::other("unreadable")
    ))));
}

/// A system process can take the PID of one of ours that ended, and macOS doesn't show its
/// start time to us.
#[cfg(target_os = "macos")]
#[test]
fn a_system_process_at_the_pid_proves_the_recorded_one_gone() {
    let listed = std::process::Command::new("/bin/ps")
        .args(["-axo", "pid=,uid="])
        .output()
        .unwrap();
    let listed = String::from_utf8(listed.stdout).unwrap();
    let system = listed.lines().find_map(|line| {
        let mut words = line
            .split_whitespace()
            .map(|word| word.parse::<u32>().unwrap());
        let (pid, uid) = (words.next()?, words.next()?);
        (pid > 1 && uid == 0).then_some(pid)
    });
    let mut recorded = read_identity(std::process::id()).unwrap().unwrap();
    if recorded.uid == 0 {
        return;
    }
    recorded.pid = system.expect("a process of the system runs");
    assert!(read_identity(recorded.pid).is_err());
    assert!(proven_gone(&recorded));
    // Only a process of this user is proven gone this way.
    recorded.uid += 1;
    assert!(!proven_gone(&recorded));
}
