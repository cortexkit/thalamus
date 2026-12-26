//! What becomes of CortexKit's own copies when the version list goes on to newer versions.

use std::os::unix::fs::PermissionsExt;

use super::*;
use crate::{
    harness_install::download_tests::{program, Registry},
    harness_ops::updates,
};

const CC: DiscoverableHarness = DiscoverableHarness::ClaudeCode;
const OC: DiscoverableHarness = DiscoverableHarness::OpenCode;
const PARAMS: &[u8] = br#"{"harness":"claude-code"}"#;
const OLD: &str = "2.1.400";
const NEW: &str = "2.1.401";

/// The list's entry for Claude Code `version`, whose download lies at `npm` and says `says`.
fn claude(npm: &Registry, version: &str, says: &str) -> Value {
    let bytes = program("package/claude", &format!("{says} (Claude Code)"));
    let mut artifact = npm.put("claude", version, bytes);
    artifact["kind"] = json!("tgz");
    artifact["entry"] = json!("package/claude");
    decisions::listed(version, 1, json!({"linux-x64": artifact}))
}

/// CortexKit's own copy of Claude Code [`OLD`], and a list that names [`NEW`].
fn outdated(npm: &Registry) -> Rig {
    let rig = Rig::for_wire_with_list(claude(npm, NEW, NEW));
    decisions::seed(&rig, OLD, None);
    rig
}

fn selected(rig: &Rig, harness: DiscoverableHarness) -> Option<String> {
    let copy = rig.store().selected(harness, SelectionMode::Status);
    copy.unwrap().map(|copy| copy.version)
}

fn runs(rig: &Rig, harness: DiscoverableHarness) -> bool {
    matches!(
        rig.store().job_state(harness),
        Ok(Some(JobState::Running(_)))
    )
}

async fn claude_row(rig: &Rig) -> Value {
    let rows = serde_json::to_value(rig.reader.read().await.unwrap()).unwrap();
    rows["harnesses"][0].clone()
}

#[tokio::test]
async fn a_newer_default_updates_cortexkits_own_copy_and_counts_from_the_next_start() {
    let npm = Registry::start().await;
    let rig = outdated(&npm);
    let running = rig.store().selected(CC, SelectionMode::Launch).unwrap();
    npm.hold("claude", NEW, 10);
    let look = async {
        until(|| runs(&rig, CC)).await;
        let row = claude_row(&rig).await;
        assert_eq!(row["state"], "installing", "{row}");
        assert_eq!(row["version"], OLD);
        npm.go_on();
    };
    tokio::join!(updates::look(&rig.reader), look);
    let row = claude_row(&rig).await;
    assert_eq!(
        (&row["state"], &row["version"]),
        (&json!("ready"), &json!(NEW))
    );
    assert!(updates::by_itself(&rig.reader.root, CC, NEW));
    // What still runs from the old copy keeps its files.
    let old = rig.path(&format!("harnesses/claude-code/{OLD}"));
    assert!(old.is_dir());
    drop(running);

    // Nothing newer: nothing is asked for.
    npm.asked();
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked(), [""; 0]);
}

/// The module's own loop, which looks after each check of the list.
#[tokio::test]
async fn each_check_of_the_list_looks_for_updates() {
    let npm = Registry::start().await;
    let rig = Rig::for_wire_with_list(decisions::listed(OLD, 1, json!({})));
    decisions::seed(&rig, OLD, None);
    let keeping = tokio::spawn(updates::keep(Arc::downgrade(&rig.reader)));
    let newer = claude(&npm, NEW, NEW);
    // The loop may not listen yet.
    sleep(Duration::from_millis(50)).await;
    rig.reader.list.take(&decisions::signed_list(2, newer));
    until(|| selected(&rig, CC).as_deref() == Some(NEW)).await;
    keeping.abort();
}

#[tokio::test]
async fn only_cortexkits_own_copy_in_use_is_updated() {
    let npm = Registry::start().await;
    let nothing_is_fetched = |rig: Rig, what: &'static str| {
        let npm = &npm;
        async move {
            updates::look(&rig.reader).await;
            assert_eq!(npm.asked(), [""; 0], "{what}");
            assert!(!runs(&rig, CC), "{what}");
        }
    };
    let rig = Rig::for_wire_with_list(claude(&npm, NEW, NEW));
    nothing_is_fetched(rig, "a program that isn't installed").await;

    let rig = Rig::for_wire_with_list(claude(&npm, NEW, NEW));
    rig.script("bin/claude.exe", &format!("echo '{OLD} (Claude Code)'"));
    nothing_is_fetched(rig, "the person's own copy").await;

    let rig = outdated(&npm);
    rig.script("bin/claude.exe", &format!("echo '{OLD} (Claude Code)'"));
    nothing_is_fetched(rig, "a copy that isn't used beside the person's").await;

    let rig = outdated(&npm);
    let named = rig.script("named", &format!("echo '{OLD} (Claude Code)'"));
    rig.config(json!({"format": 2, "claude_code": {"executable": named, "version": OLD}}));
    nothing_is_fetched(rig, "a copy that isn't used beside a named one").await;

    let rig = outdated(&npm);
    rig.reader.remove(PARAMS).await.unwrap();
    nothing_is_fetched(rig, "a program that was removed").await;

    let rig = outdated(&npm);
    rig.set_clock(fixture::expired());
    nothing_is_fetched(rig, "a list that ran out").await;
}

#[tokio::test]
async fn a_failed_update_leaves_the_copy_in_use_and_waits_before_it_tries_again() {
    let npm = Registry::start().await;
    let mut list = claude(&npm, NEW, NEW);
    let artifact = &mut list["claude-code"]["versions"][0]["artifacts"]["linux-x64"];
    let right = std::mem::replace(&mut artifact["sha256"], json!("0".repeat(64)));
    let rig = Rig::for_wire_with_list(list.clone());
    decisions::seed(&rig, OLD, None);
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked().len(), 1);
    let row = claude_row(&rig).await;
    assert_eq!(
        (&row["state"], &row["version"]),
        (&json!("ready"), &json!(OLD))
    );
    assert!(row.get("reason_code").is_none(), "{row}");
    assert!(!updates::by_itself(&rig.reader.root, CC, NEW));
    // Asked again at once, it waits, also after a restart.
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked(), [""; 0]);

    // Another version is another try.
    list["claude-code"]["versions"][0]["artifacts"]["linux-x64"]["sha256"] = right;
    let newest = claude(&npm, "2.1.402", "2.1.402");
    rig.reader.list.take(&decisions::signed_list(2, newest));
    updates::look(&rig.reader).await;
    assert_eq!(selected(&rig, CC).as_deref(), Some("2.1.402"));
}

#[tokio::test]
async fn a_version_whose_first_start_fails_waits_for_another_list() {
    let npm = Registry::start().await;
    // It says that it is another version than the list names.
    let list = claude(&npm, NEW, "9.9.9");
    let rig = Rig::for_wire_with_list(list.clone());
    decisions::seed(&rig, OLD, None);
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked().len(), 1);
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked(), [""; 0]);
    rig.reader.list.take(&decisions::signed_list(2, list));
    updates::look(&rig.reader).await;
    assert_eq!(npm.asked().len(), 1);
    assert_eq!(selected(&rig, CC).as_deref(), Some(OLD));
}

/// Who asks for the same program gets the job that runs, with its outcome.
#[tokio::test]
async fn a_persons_install_joins_the_update_that_runs() {
    let npm = Registry::start().await;
    let mut list = claude(&npm, NEW, NEW);
    list["claude-code"]["versions"][0]["artifacts"]["linux-x64"]["sha256"] = json!("0".repeat(64));
    let rig = Rig::for_wire_with_list(list);
    decisions::seed(&rig, OLD, None);
    npm.hold("claude", NEW, 10);
    let person = async {
        until(|| runs(&rig, CC)).await;
        let joined = rig.reader.install(PARAMS).await.unwrap().result;
        assert_eq!(joined.state, State::Installing);
        npm.go_on();
    };
    tokio::join!(updates::look(&rig.reader), person);
    assert_eq!(npm.asked().len(), 1);
    let row = claude_row(&rig).await;
    assert_eq!(row["reason_code"], "checksum_mismatch", "{row}");
    assert!(!updates::by_itself(&rig.reader.root, CC, NEW));
}

#[tokio::test]
async fn an_update_makes_room_for_what_a_person_asks() {
    let npm = Registry::start().await;
    let mut list = claude(&npm, NEW, NEW);
    list["opencode"] =
        json!({"default": "2.6.7", "versions": [npm.opencode("2.6.7", "20261224-1")]});
    let rig = Rig::for_wire_with_list(list);
    decisions::seed(&rig, OLD, None);
    // An install of another program.
    npm.hold("claude", NEW, 10);
    let person = async {
        until(|| runs(&rig, CC)).await;
        let install = rig.reader.install(br#"{"harness":"opencode"}"#);
        assert_eq!(install.await.unwrap().result.state, State::Installing);
        until(|| !runs(&rig, CC)).await;
        assert!(runs(&rig, OC) || selected(&rig, OC).is_some());
    };
    tokio::join!(updates::look(&rig.reader), person);
    until(|| !runs(&rig, OC)).await;
    assert_eq!(selected(&rig, CC).as_deref(), Some(OLD));
    assert_eq!(rig.store().job_state(CC).unwrap(), None);

    // A removal of the program itself.
    npm.hold("claude", NEW, 10);
    let person = async {
        until(|| runs(&rig, CC)).await;
        rig.reader.check_remove(PARAMS).unwrap();
        rig.reader.remove(PARAMS).await.unwrap();
    };
    tokio::join!(updates::look(&rig.reader), person);
    assert_eq!(selected(&rig, CC), None);
    let left = fs::read_dir(rig.path("harnesses/claude-code")).unwrap();
    let left: Vec<_> = left.map(|item| item.unwrap().file_name()).collect();
    assert_eq!(left, [".install-state.json"]);
}

/// While a person's install runs, no update begins.
#[tokio::test]
async fn an_update_waits_for_a_persons_install() {
    let npm = Registry::start().await;
    let mut list = claude(&npm, NEW, NEW);
    list["opencode"] =
        json!({"default": "2.6.7", "versions": [npm.opencode("2.6.7", "20261224-1")]});
    let rig = Rig::for_wire_with_list(list);
    decisions::seed(&rig, OLD, None);
    npm.hold("@opencode/cli-linux-x64", "2.6.7", 10);
    let install = rig.reader.install(br#"{"harness":"opencode"}"#);
    install.await.unwrap();
    updates::look(&rig.reader).await;
    assert_eq!(selected(&rig, CC).as_deref(), Some(OLD));
    npm.go_on();
    until(|| !runs(&rig, OC)).await;
    updates::look(&rig.reader).await;
    assert_eq!(selected(&rig, CC).as_deref(), Some(NEW));
}

#[tokio::test]
async fn newer_sign_in_plugins_of_the_same_opencode_are_an_update() {
    let npm = Registry::start().await;
    let list = |revision| json!({"opencode": {"default": "2.6.7", "versions": [npm.opencode("2.6.7", revision)]}});
    let rig = Rig::for_wire_with_list(list("20261224-1"));
    let install = rig.reader.install(br#"{"harness":"opencode"}"#);
    install.await.unwrap();
    until(|| !runs(&rig, OC)).await;
    assert_eq!(selected(&rig, OC).as_deref(), Some("2.6.7+20261224-1"));
    updates::look(&rig.reader).await;
    assert_eq!(selected(&rig, OC).as_deref(), Some("2.6.7+20261224-1"));
    let newer = decisions::signed_list(2, list("20261225-1"));
    rig.reader.list.take(&newer);
    updates::look(&rig.reader).await;
    assert_eq!(selected(&rig, OC).as_deref(), Some("2.6.7+20261225-1"));
    assert!(updates::by_itself(&rig.reader.root, OC, "2.6.7+20261225-1"));
}

/// A busy computer can keep the old program from saying its version. That is no reason to
/// delete it.
#[tokio::test]
async fn an_old_copy_that_only_didnt_answer_stays_on_the_disk() {
    let npm = Registry::start().await;
    let rig = Rig::for_wire_with_list(claude(&npm, NEW, NEW));
    let old = decisions::seed(&rig, OLD, None);
    let entry = "package/claude";
    // The same program as recorded, which can't be started just now.
    fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).unwrap();
    rig.reader.install(PARAMS).await.unwrap();
    until(|| !runs(&rig, CC)).await;
    assert_eq!(selected(&rig, CC).as_deref(), Some(NEW));
    let state = |rig: &Rig| -> Value {
        let state = fs::read(rig.path("harnesses/claude-code/.install-state.json")).unwrap();
        serde_json::from_slice(&state).unwrap()
    };
    assert_eq!(state(&rig)["rollback"], Value::Null);
    let folder = rig.path(&format!("harnesses/claude-code/{OLD}"));
    assert!(folder.join(entry).is_file());
    // Nor does a restart delete it.
    InstallStore::new(rig.reader.root.clone())
        .recover(CC)
        .unwrap();
    assert!(folder.join(entry).is_file());
    assert!(state(&rig)["versions"][OLD].is_object());
}
