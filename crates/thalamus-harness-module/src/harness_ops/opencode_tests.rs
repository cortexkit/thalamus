//! OpenCode with its sign-in plugins: from the signed list and a stand-in for npm to a folder
//! that a launch can use.

use super::*;
use crate::harness_install::download_tests::{tarball, Registry};

const OC: DiscoverableHarness = DiscoverableHarness::OpenCode;
const PARAMS: &[u8] = br#"{"harness":"opencode"}"#;
const FIRST: &str = "2.6.7+20261224-1";
const SECOND: &str = "2.6.7+20261225-1";

/// A list with these entries for OpenCode, the last one its default.
fn only(entries: Vec<Value>) -> Value {
    let default = entries.last().unwrap()["version"].clone();
    json!({"opencode": {"default": default, "versions": entries}})
}

fn rig(harnesses: Value) -> Rig {
    let rig = Rig::with_bundle(&decisions::signed_bundle(harnesses)).isolate_wire();
    // Scripts of one's own, which are never run to find out what they start.
    for name in ["opencode", "opencode.exe"] {
        let ran = rig.path("ran-personal");
        rig.script(
            &format!("bin/{name}"),
            &format!("touch '{}'", ran.display()),
        );
    }
    rig
}

async fn row(rig: &Rig) -> Value {
    let rows = serde_json::to_value(rig.reader.read().await.unwrap()).unwrap();
    rows["harnesses"][2].clone()
}

/// Install, and answer the row once the job has ended.
async fn installed(rig: &Rig) -> Value {
    let started = rig.reader.install(PARAMS).await.unwrap();
    assert_eq!(started.result.state, State::Installing);
    ended(rig).await
}

async fn ended(rig: &Rig) -> Value {
    let running = |store| matches!(rig.store().job_state(store), Ok(Some(JobState::Running(_))));
    timeout(Duration::from_secs(30), async {
        while running(OC) || running(SIGN_INS) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the install didn't end");
    row(rig).await
}

/// What lies in OpenCode's folder, without the state file.
fn versions(rig: &Rig) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(rig.path("harnesses/opencode"))
        .unwrap()
        .map(|item| item.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != ".install-state.json")
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn opencode_is_installed_with_its_four_sign_in_plugins() {
    let npm = Registry::start().await;
    let entry = npm.opencode("2.6.7", "20261224-1");
    let program = entry["artifacts"]["linux-x64"]["bytes"].as_u64().unwrap();
    // Plugins share some packages. Each is counted and downloaded once.
    let mut packages = BTreeMap::new();
    for package in entry["sign_ins"]["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|plugin| plugin["packages"].as_array().unwrap())
    {
        packages.insert(
            package["url"].as_str().unwrap().to_owned(),
            package["bytes"].as_u64().unwrap(),
        );
    }
    assert_eq!(packages.len(), 8);
    let total = program + packages.values().sum::<u64>();
    let rig = rig(only(vec![entry]));

    let before = row(&rig).await;
    assert_eq!(
        before,
        json!({"harness": "opencode", "sign_ins": [], "can_install": true,
            "state": "not_installed", "download_bytes": total})
    );

    // The downloads run in the list's order. This one starts when four packages are done.
    let done: u64 = [
        "anthropic-auth",
        "jsonc-parser",
        "openai-auth",
        "antigravity-auth",
    ]
    .iter()
    .map(|name| {
        let url = |url: &&String| url.contains(name);
        packages[packages.keys().find(url).unwrap()]
    })
    .sum();
    npm.hold("zod", "3.0.0", 10);
    let started = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(started.state, State::Installing);
    assert_eq!(
        (started.received_bytes, started.total_bytes),
        (Some(0), Some(total))
    );
    // Never less than before, and always of the same total.
    let last = std::cell::Cell::new(0);
    until(|| {
        let Some(JobState::Running(progress)) = rig.store().job_state(OC).unwrap() else {
            panic!("the install ended early");
        };
        assert_eq!(progress.total_bytes, Some(total));
        assert!(progress.received_bytes >= last.get());
        last.set(progress.received_bytes);
        last.get() == program + done + 10
    })
    .await;
    npm.go_on();
    let ready = ended(&rig).await;

    let folder = rig.path("harnesses/opencode").join(FIRST);
    assert_eq!(
        ready,
        json!({"harness": "opencode", "sign_ins": [], "can_install": true,
            "state": "ready", "source": "thalamus", "path": folder.join("package/bin/opencode"),
            "version": "2.6.7", "label": "verified", "update_available": false})
    );
    assert_eq!(versions(&rig), [FIRST]);
    let copy = rig
        .store()
        .selected(OC, SelectionMode::Launch)
        .unwrap()
        .unwrap();
    assert_eq!(copy.sign_ins.len(), 4);
    for sign_in in &copy.sign_ins {
        let name = format!("@cortexkit/opencode-{}", sign_in.plugin);
        let own = folder.join("sign-ins").join(&sign_in.plugin);
        assert_eq!(sign_in.folder, own.join("node_modules").join(&name));
        // Whole packages: what only another system reads is there too.
        for file in ["package.json", "dist/server.js", "prebuilds/win32-x64.node"] {
            assert!(sign_in.folder.join(file).is_file(), "{name} {file}");
            assert!(own.join("node_modules/jsonc-parser").join(file).is_file());
        }
        let server = fs::read_to_string(sign_in.folder.join("dist/server.js")).unwrap();
        assert_eq!(server, name);
    }
    let antigravity = folder.join("sign-ins/antigravity-auth/node_modules");
    for (path, version) in [
        ("zod", "4.6.7"),
        ("@cortexkit/subc-client/node_modules/zod", "3.0.0"),
    ] {
        let json = fs::read(antigravity.join(path).join("package.json")).unwrap();
        let json: Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(json["version"], version);
    }
    assert!(!rig.path("ran-personal").exists());

    let busy = rig.reader.remove(PARAMS).await.unwrap_err();
    assert_eq!(busy.code, "busy");
    drop(copy);
    let removed = serde_json::to_value(rig.reader.remove(PARAMS).await.unwrap()).unwrap();
    assert_eq!(removed["result"], before);
    assert!(versions(&rig).is_empty());
}

/// Two plugins that share a package cost one download.
#[tokio::test]
async fn a_shared_package_is_downloaded_once() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    assert_eq!(installed(&rig).await["state"], "ready");
    let mut asked = npm.asked();
    let all = asked.len();
    asked.sort();
    asked.dedup();
    assert_eq!((all, asked.len()), (9, 9));
}

/// Change a listed package, and put `bytes` there under their right digest and size.
fn replace(npm: &Registry, entry: &mut Value, plugin: usize, package: usize, bytes: Vec<u8>) {
    let listed = &mut entry["sign_ins"]["plugins"][plugin]["packages"][package];
    let path = listed["path"].clone();
    *listed = npm.put("@cortexkit/replaced", "1.0.0", bytes);
    listed["path"] = path;
}

#[tokio::test]
async fn a_package_that_cannot_be_used_ends_the_install_and_leaves_nothing() {
    let json: (&str, u32, &[u8]) = ("package/package.json", 0o644, b"{}");
    let mut cases: Vec<(Vec<u8>, &str, &str)> = vec![
        (
            b"no archive".to_vec(),
            "internal",
            "invalid artifact archive",
        ),
        (
            tarball(&[("package/index.js", 0o644, b"x")]),
            "internal",
            "missing expected tar entry \"package.json\"",
        ),
        (
            tarball(&[json, ("other/index.js", 0o644, b"x")]),
            "internal",
            "is outside package/",
        ),
    ];
    // A package may not bring files under the place of another listed one.
    let nested = ("package/node_modules/zod/extra.js", 0o644, &b"x"[..]);
    cases.push((tarball(&[json, nested]), "internal", "node_modules/zod"));
    for (bytes, code, reason) in cases {
        let npm = Registry::start().await;
        let mut entry = npm.opencode("2.6.7", "20261224-1");
        replace(&npm, &mut entry, 2, 4, bytes);
        let rig = rig(only(vec![entry]));
        let failed = installed(&rig).await;
        assert_eq!(failed["state"], "failed", "{reason}");
        assert_eq!(failed["reason_code"], code, "{failed}");
        let why = failed["reason"].as_str().unwrap();
        assert!(why.contains(reason) && why.contains("subc-client"), "{why}");
        assert!(versions(&rig).is_empty(), "{:?}", versions(&rig));
        assert!(rig
            .store()
            .selected(OC, SelectionMode::Status)
            .unwrap()
            .is_none());
    }

    let npm = Registry::start().await;
    let mut entry = npm.opencode("2.6.7", "20261224-1");
    entry["sign_ins"]["plugins"][1]["packages"][0]["sha256"] = json!("0".repeat(64));
    let rig = rig(only(vec![entry]));
    let failed = installed(&rig).await;
    assert_eq!(failed["reason_code"], "checksum_mismatch", "{failed}");
    assert!(failed["reason"]
        .as_str()
        .unwrap()
        .contains("@cortexkit/opencode-openai-auth"));
    assert!(failed["received_bytes"].is_u64());
    assert!(versions(&rig).is_empty());
}

/// The names are checked before anything is downloaded.
#[tokio::test]
async fn a_package_this_build_does_not_know_is_not_fetched() {
    let npm = Registry::start().await;
    let mut entry = npm.opencode("2.6.7", "20261224-1");
    // The last plugin's copy, whose bytes are those of an allowed package before it.
    entry["sign_ins"]["plugins"][3]["packages"][1]["path"] = json!("node_modules/left-pad");
    let rig = rig(only(vec![entry]));
    let failed = installed(&rig).await;
    assert_eq!(failed["state"], "failed");
    let why = failed["reason"].as_str().unwrap();
    assert!(why.contains("\"left-pad\" is not a package"), "{why}");
    assert!(npm.asked().is_empty());
    assert!(!rig.path("harnesses").exists());
}

#[tokio::test]
async fn a_new_set_of_plugins_is_an_update_of_the_same_program() {
    let npm = Registry::start().await;
    let first = npm.opencode("2.6.7", "20261224-1");
    let mut rig = rig(only(vec![first.clone()]));
    assert_eq!(installed(&rig).await["update_available"], false);
    // Nothing newer: the installed copy stays, and no job starts.
    let kept = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(kept.state, State::Ready);
    assert_eq!(rig.store().job_state(OC).unwrap(), None);

    rig.relist(2, only(vec![npm.opencode("2.6.7", "20261225-1")]));
    let old = row(&rig).await;
    assert_eq!(
        (&old["state"], &old["version"]),
        (&json!("ready"), &json!("2.6.7"))
    );
    assert_eq!(old["update_available"], true);
    assert!(old.get("download_bytes").is_none());
    let running = rig
        .store()
        .selected(OC, SelectionMode::Launch)
        .unwrap()
        .unwrap();
    let new = installed(&rig).await;
    assert_eq!(new["update_available"], false);
    assert!(new["path"].as_str().unwrap().contains(SECOND), "{new}");
    // A server that still runs from the older one keeps its files.
    assert_eq!(versions(&rig), [FIRST, SECOND]);
    assert!(running.sign_ins[0].folder.join("package.json").is_file());
    drop(running);

    // The older set again, under its name but with another package.
    let mut other = first;
    let json = br#"{"name":"jsonc-parser","version":"9.9.9"}"#;
    let bytes = tarball(&[("package/package.json", 0o644, json)]);
    replace(&npm, &mut other, 0, 1, bytes);
    other["sign_ins"]["plugins"][0]["packages"][1]["path"] = json!("node_modules/jsonc-parser");
    rig.relist(3, only(vec![other]));
    let failed = installed(&rig).await;
    assert_eq!(failed["state"], "failed", "{failed}");
    let selected = rig.store().selected(OC, SelectionMode::Status).unwrap();
    assert_eq!(selected.unwrap().version, SECOND);
}

/// The digests recorded at the install cover the plugins' files like the program's.
#[tokio::test]
async fn a_changed_plugin_file_makes_the_installed_copy_unusable() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    assert_eq!(installed(&rig).await["state"], "ready");
    let copy = rig.store().selected(OC, SelectionMode::Status).unwrap();
    let file = copy.unwrap().sign_ins[3].folder.join("dist/server.js");
    let text = fs::read(&file).unwrap();
    for change in ["other", "extra", "gone"] {
        match change {
            "other" => fs::write(&file, "x".repeat(text.len())).unwrap(),
            "extra" => fs::write(file.with_file_name("more.js"), "x").unwrap(),
            _ => fs::remove_file(&file).unwrap(),
        }
        assert_eq!(row(&rig).await["state"], "failed", "{change}");
        assert!(rig.store().selected(OC, SelectionMode::Launch).is_err());
        let _ = fs::remove_file(file.with_file_name("more.js"));
        fs::write(&file, &text).unwrap();
        assert_eq!(row(&rig).await["state"], "ready", "{change}");
    }
}

/// A list goes on to versions that need a newer CortexKit. An older build keeps what works.
#[tokio::test]
async fn an_older_build_keeps_the_newest_opencode_it_can_run() {
    let npm = Registry::start().await;
    let known = npm.opencode("2.6.7", "20261224-1");
    let mut newer = npm.opencode("99.0.0", "20270101-1");
    newer["min_level"] = json!(crate::harness_versions::HARNESS_LIST_LEVEL + 1);
    let mut rig = rig(only(vec![known, newer.clone()]));
    let ready = installed(&rig).await;
    assert_eq!(
        (&ready["state"], &ready["version"]),
        (&json!("ready"), &json!("2.6.7"))
    );
    assert_eq!(ready["update_available"], false);
    assert!(npm.asked().iter().all(|path| !path.contains("99.0.0")));

    rig.relist(2, only(vec![newer.clone()]));
    let kept = row(&rig).await;
    assert_eq!(
        (&kept["state"], &kept["can_install"]),
        (&json!("ready"), &json!(false))
    );
    assert!(kept.get("update_available").is_none());
    let kept = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(kept.state, State::Ready);

    rig.reader.remove(PARAMS).await.unwrap();
    let refused = rig.reader.install(PARAMS).await.unwrap_err();
    assert_eq!(refused.code, "update_required");
}

/// After a step back to an older build, the copy that a newer one installed is there. It goes
/// on running, and one that is too old is replaced.
#[tokio::test]
async fn a_copy_that_another_build_installed_runs_unless_it_is_too_old() {
    let npm = Registry::start().await;
    let copy = |version: &str| {
        let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
        let bytes = format!("#!/bin/sh\necho 'opencode v{version}'\n");
        let folder = format!("{version}+20270101-1");
        let entry = "package/bin/opencode";
        rig.selected_copy("opencode", &folder, entry, bytes.as_bytes());
        rig
    };
    let newer = row(&copy("99.0.0")).await;
    assert_eq!(newer["state"], "ready", "{newer}");
    assert_eq!(newer["label"], "not_verified_yet");

    let rig = copy("2.3.1");
    let left = row(&rig).await;
    assert_eq!(left["state"], "needs_update", "{left}");
    assert_eq!(left["version"], "2.3.1");
    assert_eq!(left["newer_version"], "2.6.7");
    let ready = installed(&rig).await;
    assert_eq!(
        (&ready["state"], &ready["version"]),
        (&json!("ready"), &json!("2.6.7"))
    );
}

/// A person's own OpenCode in PATH, under one of the two names.
pub(crate) fn own(rig: &Rig, name: &str, reports: &str) -> PathBuf {
    let prefix = if reports.starts_with('1') {
        ""
    } else {
        "opencode v"
    };
    let text = format!(
        "#!/bin/sh\n{}\necho '{prefix}{reports}'\n",
        crate::harness_discovery::STAND_IN
    );
    rig.executable(&format!("bin/{name}.exe"), text.as_bytes())
}

/// Everything below `folder`, with what the files hold.
fn contents(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(contents(&path));
        } else {
            found.insert(path.clone(), fs::read(&path).unwrap());
        }
    }
    found
}

#[tokio::test]
async fn a_persons_own_opencode_only_needs_the_sign_in_plugins() {
    let npm = Registry::start().await;
    let listed = npm.opencode("2.6.7", "20261224-1");
    let program = listed["artifacts"]["linux-x64"]["bytes"].as_u64().unwrap();
    let rig = rig(only(vec![listed]));
    let nothing = row(&rig).await;
    // An OpenCode 1 under the first name doesn't hide it, and an unknown newer one runs.
    own(&rig, "opencode", "1.19.5");
    let path = own(&rig, "opencode2", "2.99.0");
    let theirs = contents(&rig.path("bin"));

    let before = row(&rig).await;
    let plugins = nothing["download_bytes"].as_u64().unwrap() - program;
    assert_eq!(
        before,
        json!({"harness": "opencode", "sign_ins": [], "can_install": true,
            "state": "not_installed", "source": "person", "path": path, "version": "2.99.0",
            "label": "not_verified_yet", "update_available": false, "download_bytes": plugins})
    );
    assert!(npm.asked().is_empty(), "looking downloads nothing");
    assert!(!rig.path("harnesses").exists());

    npm.hold("zod", "3.0.0", 10);
    let started = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(started.state, State::Installing);
    assert_eq!(started.source, Some(PERSON));
    assert_eq!(started.total_bytes, Some(plugins));
    npm.go_on();
    let ready = ended(&rig).await;
    assert_eq!(
        ready,
        json!({"harness": "opencode", "sign_ins": [], "can_install": true,
            "state": "ready", "source": "person", "path": path, "version": "2.99.0",
            "label": "not_verified_yet", "update_available": false})
    );
    assert!(npm.asked().iter().all(|file| !file.contains("cli-linux")));
    assert!(rig
        .store()
        .selected(OC, SelectionMode::Status)
        .unwrap()
        .is_none());
    // Again: nothing to do.
    let again = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(again.state, State::Ready);
    assert!(npm.asked().is_empty());

    let removed = serde_json::to_value(rig.reader.remove(PARAMS).await.unwrap()).unwrap();
    assert_eq!(removed["result"], before);
    assert!(!rig.reader.own_opencode().needed());
    assert_eq!(theirs, contents(&rig.path("bin")), "theirs was changed");
    // The removal holds although CortexKit would know how to go on.
    rig.reader.renew_sign_ins("2.99.0");
    let plugins = rig.store().selected(SIGN_INS, SelectionMode::Status);
    assert!(plugins.unwrap().is_none());
}

#[tokio::test]
async fn a_failed_download_of_the_plugins_is_told_and_tried_again() {
    let npm = Registry::start().await;
    let mut listed = npm.opencode("2.6.7", "20261224-1");
    let good = listed.clone();
    listed["sign_ins"]["plugins"][1]["packages"][0]["sha256"] = json!("0".repeat(64));
    let mut rig = rig(only(vec![listed]));
    own(&rig, "opencode", "2.6.7");
    let failed = installed(&rig).await;
    assert_eq!(
        (&failed["state"], &failed["reason_code"], &failed["source"]),
        (
            &json!("failed"),
            &json!("checksum_mismatch"),
            &json!("person")
        ),
        "{failed}"
    );
    rig.relist(2, only(vec![good]));
    assert_eq!(installed(&rig).await["state"], "ready");
}

#[tokio::test]
async fn only_an_opencode_1_is_named_and_cortexkits_own_can_be_installed() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    let path = own(&rig, "opencode", "1.19.5");
    let old = row(&rig).await;
    assert_eq!(old["state"], "needs_update");
    assert_eq!(
        (&old["source"], &old["version"], &old["can_install"]),
        (&json!("person"), &json!("1.19.5"), &json!(true))
    );
    assert_eq!(
        old["reason"],
        "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2."
    );
    let ready = installed(&rig).await;
    assert_eq!(
        (&ready["state"], &ready["source"]),
        (&json!("ready"), &json!("thalamus"))
    );
    assert!(path.exists());
}

/// Newer plugins come by themselves, and the older ones run until then.
#[tokio::test]
async fn newer_plugins_for_a_persons_own_opencode_need_no_question() {
    let npm = Registry::start().await;
    let mut rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    own(&rig, "opencode", "2.6.6");
    assert_eq!(installed(&rig).await["state"], "ready");
    // The set that is listed with exactly the person's version goes before a newer one's.
    rig.relist(
        2,
        only(vec![
            npm.opencode("2.6.6", "20261220-1"),
            npm.opencode("2.6.7", "20261225-1"),
        ]),
    );
    rig.reader.renew_sign_ins("2.6.6");
    assert_eq!(row(&rig).await["state"], "ready", "nobody waits for it");
    ended(&rig).await;
    let set = rig.store().selected(SIGN_INS, SelectionMode::Status);
    assert_eq!(set.unwrap().unwrap().version, "2.6.6+20261220-1");
}

/// A version whose folder somebody deleted is downloaded again.
#[tokio::test]
async fn an_opencode_whose_folder_is_gone_is_installed_again() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    assert_eq!(installed(&rig).await["state"], "ready");
    fs::remove_dir_all(rig.path("harnesses/opencode").join(FIRST)).unwrap();
    assert_eq!(row(&rig).await["state"], "failed");
    assert_eq!(installed(&rig).await["state"], "ready");
}

#[tokio::test]
async fn an_opencode_with_a_damaged_file_is_installed_again() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    assert_eq!(installed(&rig).await["state"], "ready");
    let launch = || rig.store().selected(OC, SelectionMode::Launch);
    let running = launch().unwrap().unwrap();
    // Finder's own file in the folder changes nothing.
    npm.asked();
    fs::write(
        rig.path("harnesses/opencode").join(FIRST).join(".DS_Store"),
        "x",
    )
    .unwrap();
    let kept = rig.reader.install(PARAMS).await.unwrap().result;
    assert_eq!(kept.state, State::Ready);
    assert!(npm.asked().is_empty());

    let file = running.sign_ins[3].folder.join("dist/server.js");
    fs::remove_file(&file).unwrap();
    assert_eq!(row(&rig).await["state"], "failed");
    let busy = rig.reader.install(PARAMS).await.unwrap_err();
    assert_eq!(busy.code, "busy");
    drop(running);
    assert_eq!(installed(&rig).await["state"], "ready");
    assert!(file.is_file());
    assert!(launch().unwrap().is_some());
}

#[tokio::test]
async fn damaged_plugins_of_a_persons_own_opencode_are_downloaded_again() {
    let npm = Registry::start().await;
    let rig = rig(only(vec![npm.opencode("2.6.7", "20261224-1")]));
    own(&rig, "opencode", "2.6.7");
    assert_eq!(installed(&rig).await["state"], "ready");
    let plugins = || rig.store().selected(SIGN_INS, SelectionMode::Launch);
    let file = plugins().unwrap().unwrap().sign_ins[0]
        .folder
        .join("dist/server.js");
    for by_itself in [false, true] {
        fs::write(&file, "changed").unwrap();
        assert!(plugins().is_err());
        let ready = if by_itself {
            rig.reader.renew_sign_ins("2.6.7");
            ended(&rig).await
        } else {
            installed(&rig).await
        };
        assert_eq!(ready["state"], "ready", "by itself: {by_itself}");
        assert!(plugins().unwrap().is_some());
    }
}

/// `can_install` says where the list has a version for this computer.
#[tokio::test]
async fn can_install_follows_the_list_for_every_program() {
    async fn can(rig: &Rig) -> Vec<bool> {
        let rows = rig.reader.read().await.unwrap().harnesses;
        rows.iter().map(|row| row.can_install).collect()
    }
    let npm = Registry::start().await;
    let document: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/harness-versions/document.json"
    ))
    .unwrap();
    let mut harnesses = document["harnesses"].clone();
    // Without sign-in plugins the list's OpenCode can't be installed. Pi never can.
    let rig = Rig::for_wire_with_list(harnesses.clone());
    assert_eq!(can(&rig).await, [true, true, false, false]);
    harnesses["opencode"] = only(vec![npm.opencode("2.6.7", "20261224-1")])["opencode"].clone();
    let rig = Rig::for_wire_with_list(harnesses.clone());
    assert_eq!(can(&rig).await, [true, true, true, false]);
    rig.expire_list();
    assert_eq!(can(&rig).await, [false; 4]);

    harnesses["claude-code"]["versions"][0]["artifacts"]
        .as_object_mut()
        .unwrap()
        .remove("linux-x64");
    let rig = Rig::for_wire_with_list(harnesses);
    assert_eq!(can(&rig).await, [false, true, true, false]);
}
