use super::*;
use DiscoverableHarness::{Antigravity, ClaudeCode, OpenCode};

const ON: Hosted = Hosted {
    antigravity: true,
    opencode: true,
};
const OFF: Hosted = Hosted {
    antigravity: false,
    opencode: false,
};

fn zen() -> ListedCredential {
    ListedCredential {
        id: "apikey:opencode-zen".into(),
        credential_type: "apikey".into(),
        categories: vec!["llm-provider".into()],
        auth_method: Some("apikey".into()),
        provider_ids: vec!["opencode".into()],
        state: "active".into(),
        operations: vec!["read".into()],
        ..ListedCredential::default()
    }
}

#[test]
fn only_an_opencode_zen_key_needs_opencode() {
    let needs = |row: ListedCredential, hosted| SignIns::of(&[row], hosted).need(OpenCode);
    assert!(needs(zen(), ON));
    let mut second = zen();
    second.id = "apikey:opencode-zen:work".into();
    assert!(needs(second, ON));
    assert!(!needs(zen(), OFF), "config.json names it, or it is off");
    let mut other = zen();
    other.id = "apikey:opencode-zenith".into();
    let mut gone = zen();
    gone.state = "needs_login".into();
    for row in [other, gone, claude(), antigravity()] {
        assert!(!needs(row, ON));
    }
    // A file of an earlier build says nothing of OpenCode.
    let old = format!(r#"{{"at_ms":{NOW},"claude-code":true,"antigravity":true}}"#);
    assert!(!read(old.as_bytes(), NOW).unwrap().need(OpenCode));
}

const NOW: u64 = 1_800_000_000_000;

fn claude() -> ListedCredential {
    ListedCredential {
        id: "oauth:anthropic:work".into(),
        credential_type: "oauth".into(),
        categories: vec!["llm-provider".into(), "anthropic-native".into()],
        auth_method: Some("oauth".into()),
        refresh_adapter: Some("anthropic".into()),
        provider_ids: vec!["anthropic".into(), "claude-code".into()],
        state: "active".into(),
        operations: vec!["read".into()],
        account_id: Some("account-0001".into()),
        email: Some("person@example.invalid".into()),
        org_name: Some("Example Org".into()),
        ..ListedCredential::default()
    }
}

fn antigravity() -> ListedCredential {
    ListedCredential {
        id: "antigravity:google".into(),
        credential_type: "oauth".into(),
        categories: vec!["llm-provider".into()],
        auth_method: Some("antigravity".into()),
        refresh_adapter: Some("antigravity".into()),
        provider_ids: vec!["google-antigravity".into()],
        state: "active".into(),
        operations: vec!["read".into()],
        ..ListedCredential::default()
    }
}

fn needs(rows: &[ListedCredential]) -> (bool, bool) {
    let sign_ins = SignIns::of(rows, ON);
    (sign_ins.need(ClaudeCode), sign_ins.need(Antigravity))
}

#[test]
fn only_a_login_that_the_program_can_run_on_needs_it() {
    assert_eq!(needs(&[]), (false, false));
    assert_eq!(needs(&[claude()]), (true, false));
    assert_eq!(needs(&[antigravity()]), (false, true));
    assert_eq!(needs(&[claude(), antigravity()]), (true, true));
    type Change = fn(&mut ListedCredential);
    let changes: [(&str, Change); 4] = [
        ("signed out", |row| row.state = "needs_login".into()),
        ("not readable", |row| row.operations.clear()),
        ("another adapter", |row| {
            row.refresh_adapter = Some("openai".into())
        }),
        ("no adapter", |row| row.refresh_adapter = None),
    ];
    for (what, change) in changes {
        let (mut first, mut second) = (claude(), antigravity());
        change(&mut first);
        change(&mut second);
        assert_eq!(needs(&[first, second]), (false, false), "{what}");
    }
    let mut key = claude();
    key.auth_method = Some("apikey".into());
    let mut gemini = antigravity();
    gemini.credential_type = "apikey".into();
    assert_eq!(needs(&[key, gemini]), (false, false), "API keys");
    // A program that is switched off is needed by nobody.
    assert!(!SignIns::of(&[antigravity()], OFF).need(Antigravity));
}

#[test]
fn the_file_holds_three_answers_and_a_time_and_no_login_detail() {
    let root = tempfile::tempdir().unwrap();
    listed(root.path(), &[claude(), antigravity()], ON);
    let path = root.path().join(FILE);
    let text = std::fs::read_to_string(&path).unwrap();
    let mut value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert!(value
        .as_object_mut()
        .unwrap()
        .remove("at_ms")
        .unwrap()
        .is_u64());
    assert_eq!(
        value,
        serde_json::json!({"claude-code": true, "antigravity": true, "opencode": false})
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[test]
fn an_unchanged_answer_is_written_again_only_after_a_day() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(FILE);
    let seen_at = || {
        let seen: Seen = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        seen.at_ms
    };
    let yes = SignIns::of(&[claude()], ON);
    let no = SignIns::of(&[], ON);
    record(root.path(), yes, NOW).unwrap();
    record(root.path(), yes, NOW + DAY_MS).unwrap();
    assert_eq!(seen_at(), NOW, "a day hasn't passed");
    record(root.path(), yes, NOW + DAY_MS + 1).unwrap();
    assert_eq!(seen_at(), NOW + DAY_MS + 1);
    record(root.path(), no, NOW + DAY_MS + 2).unwrap();
    assert_eq!(
        seen_at(),
        NOW + DAY_MS + 2,
        "a new answer is written at once"
    );
    std::fs::write(&path, "{").unwrap();
    record(root.path(), no, NOW).unwrap();
    assert_eq!(seen_at(), NOW, "a damaged file is replaced");
    forget(root.path());
    assert!(!path.exists());
    forget(root.path());
}

#[test]
fn an_old_damaged_or_future_answer_is_unknown() {
    let written =
        |at_ms: u64| format!(r#"{{"at_ms":{at_ms},"claude-code":true,"antigravity":false}}"#);
    let known = read(written(NOW - KNOWN_FOR_MS).as_bytes(), NOW).unwrap();
    assert!(known.need(ClaudeCode) && !known.need(Antigravity));
    for bytes in [
        written(NOW - KNOWN_FOR_MS - 1),
        written(NOW + 1),
        r#"{"claude-code":true,"antigravity":true}"#.into(),
        format!(r#"{{"at_ms":{NOW},"claude-code":"yes","antigravity":true}}"#),
        String::new(),
    ] {
        assert_eq!(read(bytes.as_bytes(), NOW), None, "{bytes}");
    }
}
