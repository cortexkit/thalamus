use crate::runner::import::list::pi::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::json;
use serde_json::Value;
use std::fs;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::time::SystemTime;

const ID: &str = "00000000-0000-4000-8000-000000000001";
const CREATED: &str = "2026-12-08T10:00:00.000Z";
const CREATED_MS: u64 = 1_796_724_000_000;

fn header(id: &str) -> Value {
    json!({"type":"session", "id":id, "version":3, "cwd":"/work", "timestamp":CREATED})
}

fn journal(dir: &Path, file: &str, header: Value, rows: &[Value]) -> PathBuf {
    let path = dir.join(file);
    let text = std::iter::once(&header)
        .chain(rows)
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    fs::write(&path, text).unwrap();
    path
}

fn rig() -> (tempfile::TempDir, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("project");
    fs::create_dir(&dir).unwrap();
    (root, dir)
}

#[test]
fn import_list_pi_counts_active_messages_and_uses_the_session_name_or_first_user_text() {
    let (root, dir) = rig();
    let mut h = header(ID);
    h["parentSession"] = json!("/path/to/parent.jsonl");
    let mut entries = vec![
        json!({"type":"message","id":"root","parentId":null,"message":{"role":"user","content":[{"type":"image"},{"type":"text","text":"<!-- prompt marker -->"},{"type":"text","text":"  First text  \nMore details"}]}}),
        json!({"type":"message","id":"off","parentId":"root","message":{"role":"assistant"}}),
        json!({"type":"session_info","id":"off-name","parentId":"off","name":"Abandoned name"}),
        json!({"type":"custom","id":"custom","parentId":"root"}),
        json!({"type":"custom_message","id":"custom-message","parentId":"custom","message":{"role":"user"}}),
        json!({"type":"message","id":"leaf","parentId":"custom-message","timestamp":"2026-12-08T10:00:01.123Z","message":{"role":"assistant"}}),
    ];
    journal(&dir, "chat.jsonl", h.clone(), &entries);
    fs::write(dir.join("empty.jsonl"), "").unwrap();
    fs::write(
        dir.join("no-header.jsonl"),
        "{\"type\":\"message\",\"id\":\"m0\"}\n",
    )
    .unwrap();
    journal(root.path(), "too-shallow.jsonl", header("not-a-uuid"), &[]);
    fs::create_dir(dir.join("nested")).unwrap();
    journal(
        &dir.join("nested"),
        "too-deep.jsonl",
        header("not-a-uuid"),
        &[],
    );
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(
        reply["source"],
        json!({"state":"ok","location":root.path(),"skipped":2})
    );
    assert_eq!(
        reply["sessions"],
        json!([{
            "session":ID,"title":"First text","folder":"/work","created_at_ms":CREATED_MS,
            "updated_at_ms":CREATED_MS+1123,"message_count":2,"subagent":"maybe",
            "writer_version":null,"supported":true,"unsupported":null,"installed":null
        }])
    );

    entries.push(
        json!({"type":"session_info","id":"named","parentId":"leaf","name":"  **Active name**  \nMore details"}),
    );
    h["name"] = json!("Header title");
    journal(&dir, "chat.jsonl", h.clone(), &entries);
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(reply["sessions"][0]["title"], "**Active name**");
    assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS);

    entries.push(json!({"type":"session_info","id":"blank","parentId":"named","name":"<!-- cleared title -->"}));
    journal(&dir, "chat.jsonl", h, &entries);
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(reply["sessions"][0]["title"], "First text");
}

#[test]
fn import_list_pi_does_not_skip_the_first_user_message_without_text() {
    let (root, dir) = rig();
    journal(
        &dir,
        "chat.jsonl",
        header(ID),
        &[
            json!({"type":"message","id":"u1","parentId":null,"message":{"role":"user","content":[{"type":"image"}]}}),
            json!({"type":"message","id":"u2","parentId":"u1","message":{"role":"user","content":"Do not use this message"}}),
        ],
    );
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(reply["sessions"][0]["title"], "");
}

/// `pi --session-id` takes a name of the person's own choice.
#[test]
fn import_list_pi_takes_every_name_that_pi_takes() {
    for (name, supported) in [
        ("p1", true),
        ("a", true),
        ("Release_notes-2.0", true),
        ("", false),
        ("-p1", false),
        ("p1.", false),
        ("p 1", false),
        ("p\u{e9}1", false),
    ] {
        let (root, dir) = rig();
        journal(&dir, "chat.jsonl", header(name), &[]);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["session"], name);
        assert_eq!(reply["sessions"][0]["supported"], supported, "{name:?}");
    }
}

#[test]
fn import_list_pi_reports_the_first_unknown_entry_before_parent_errors() {
    let (root, dir) = rig();
    let cycle = json!({"type":"message","id":"cycle","parentId":"cycle"});
    let cases = [
        (vec![cycle.clone()], "invalid_journal", Some("cycle")),
        (
            vec![json!({"type":"message","id":"orphan","parentId":"lost"})],
            "invalid_journal",
            Some("orphan"),
        ),
        (
            vec![
                cycle.clone(),
                json!({"type":"future","id":"first","parentId":"cycle"}),
                header("another"),
            ],
            "unknown_entry",
            Some("first"),
        ),
        (vec![header("another")], "unknown_entry", Some("another")),
        (
            vec![cycle, json!(["not", "an", "object"])],
            "unknown_entry",
            None,
        ),
        (
            vec![json!({"id":"missing-type"})],
            "unknown_entry",
            Some("missing-type"),
        ),
    ];
    for (entries, code, id) in cases {
        journal(&dir, "chat.jsonl", header(ID), &entries);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        let row = &reply["sessions"][0];
        assert_eq!(row["supported"], false);
        assert_eq!(row["unsupported"], json!({"code":code,"entry":id}));
        assert_eq!(row["updated_at_ms"], CREATED_MS);
    }
    journal(&dir, "chat.jsonl", header("no name/for Pi"), &[]);
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(
        reply["sessions"][0]["unsupported"],
        json!({"code":"invalid_journal","entry":null})
    );
    let mut old = header("no name/for Pi");
    old["version"] = json!(2);
    journal(&dir, "chat.jsonl", old, &[json!(true)]);
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(
        reply["sessions"][0]["unsupported"],
        json!({"code":"unproven_version","entry":null})
    );
}

#[test]
fn import_list_pi_deduplicates_before_paging_and_scans_only_returned_journals() {
    const NEXT: &str = "00000000-0000-4000-8000-000000000002";
    let (root, dir) = rig();
    let mut old = header(ID);
    old["cwd"] = json!("/older-file");
    let older = journal(
        &dir,
        "old.jsonl",
        old,
        &[json!({"type":"custom","id":"sort-ahead","timestamp":"2026-12-08T10:00:10Z"})],
    );
    let mut new = header(ID);
    new["cwd"] = json!("/newer-file");
    let newer = journal(
        &dir,
        "new.jsonl",
        new,
        &[json!({"type":"session_info","id":"name","parentId":null,"name":"Newest file"})],
    );
    for (path, seconds) in [(older, 1000), (newer, 1001)] {
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(seconds))
            .unwrap();
    }
    let next_path = journal(&dir, "next.jsonl", header(NEXT), &[]);
    let _truncate = TruncateAfterHeader::arm(next_path.clone());
    let first = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        1,
    ))
    .unwrap();
    assert_eq!(first["sessions"][0]["session"], ID);
    assert_eq!(first["sessions"][0]["folder"], "/newer-file");
    assert_eq!(first["sessions"][0]["title"], "Newest file");
    assert_eq!(first["sessions"][0]["updated_at_ms"], CREATED_MS);
    assert_eq!(
        first["sessions"][0]["unsupported"],
        json!({"code":"duplicate_session","entry":null})
    );
    assert_ne!(
        next_path.metadata().unwrap().len(),
        0,
        "off-page journal scanned"
    );

    let (time, id): (u64, String) = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(first["next"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    let second = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        Some((time, &id)),
        1,
    ))
    .unwrap();
    assert_eq!(second["sessions"][0]["session"], NEXT);
    assert_eq!(second["sessions"][0]["supported"], false);
    assert_eq!(
        second["sessions"][0]["unsupported"],
        json!({"code":"unreadable","entry":null})
    );
    assert_eq!(second["next"], Value::Null);
    assert_eq!(
        next_path.metadata().unwrap().len(),
        0,
        "test hook did not fire"
    );
}

#[test]
fn import_list_pi_reads_an_unterminated_tail_across_blocks() {
    let (root, dir) = rig();
    let custom = json!({"type":"custom", "id":"large", "parentId":null,
        "timestamp":"2026-12-08T10:00:02Z", "data":"x".repeat(16_384)});
    let path = dir.join("chat.jsonl");
    fs::write(&path, format!("{}\n{}", header(ID), custom)).unwrap();
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS + 2000);
    assert_eq!(reply["sessions"][0]["supported"], true);
    fs::write(&path, format!("{}\n{}\n\n", header(ID), custom)).unwrap();
    let reply = serde_json::to_value(list(
        crate::runner_assembly::test_move_hosts(),
        root.path(),
        None,
        10,
    ))
    .unwrap();
    assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS);
    assert_eq!(
        reply["sessions"][0]["unsupported"],
        json!({"code":"unknown_entry","entry":null})
    );
}

/// Pi was started with `sudo` once, and one project's folder belongs to another user.
#[cfg(unix)]
#[test]
fn a_folder_that_cannot_be_read_hides_only_its_own_chats() {
    use std::os::unix::fs::PermissionsExt;
    let (root, dir) = rig();
    journal(&dir, "chat.jsonl", header(ID), &[]);
    let closed = root.path().join("closed");
    fs::create_dir(&closed).unwrap();
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::read_dir(&closed).is_ok() {
        return; // The tests run as root, which reads everything.
    }
    let hosts = crate::runner_assembly::test_move_hosts();
    let reply = serde_json::to_value(list(hosts, root.path(), None, 10)).unwrap();
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(reply["source"]["state"], "ok", "{reply}");
    assert_eq!(reply["source"]["skipped"], 1, "{reply}");
    assert_eq!(reply["sessions"].as_array().unwrap().len(), 1, "{reply}");
}

/// The list is asked for each time somebody opens the page, and a journal can be gigabytes.
#[test]
fn only_a_journal_that_changed_is_read_again() {
    let (root, dir) = rig();
    let message = |id: &str, parent: Value| json!({"type":"message","id":id,"parentId":parent,"message":{"role":"user","content":"Hello"}});
    let path = journal(&dir, "chat.jsonl", header(ID), &[message("a", Value::Null)]);
    let written_at = |at: std::time::SystemTime| {
        let file = File::options().append(true).open(&path).unwrap();
        file.set_modified(at).unwrap();
    };
    let now = std::time::SystemTime::now();
    written_at(now - std::time::Duration::from_secs(60));
    // A time that stays "just now" however long the test takes.
    let just_now = now + std::time::Duration::from_secs(3600);
    let counted = || {
        let hosts = crate::runner_assembly::test_move_hosts();
        let page = serde_json::to_value(list(hosts, root.path(), None, 10)).unwrap();
        page["sessions"][0]["message_count"].clone()
    };
    assert_eq!(counted(), 1);

    // A reader of the whole journal would find it cut off behind its header.
    let cut = TruncateAfterHeader::arm(path.clone());
    assert_eq!(counted(), 1);
    drop(cut);

    let mut file = File::options().append(true).open(&path).unwrap();
    writeln!(file, "{}", message("b", json!("a"))).unwrap();
    written_at(just_now);
    assert_eq!(counted(), 2);

    // Written anew within one step of the clock, with as many bytes: nothing says so.
    let text = fs::read_to_string(&path).unwrap();
    let other = text.replace(r#""id":"a""#, r#""id":"c""#);
    assert!(other != text && other.len() == text.len());
    fs::write(&path, other).unwrap();
    written_at(just_now);
    assert_eq!(counted(), 1);
}
