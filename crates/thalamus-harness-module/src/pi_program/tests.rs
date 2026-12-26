//! A person's Pi from the search to the files a Pi is started with. Node and Pi are shell
//! scripts here, and a loopback server stands in for npm.

use std::os::unix::fs::MetadataExt;

use serde_json::{json, Value};

use super::*;
use crate::{
    harness_install::{download_tests::Registry, JobState},
    harness_ops::tests::Rig,
    harness_programs::Programs,
};

fn listed(sets: Value) -> Value {
    json!({"pi": {"default": "1.11.0", "sign_ins": sets,
        "versions": [{"version": "1.11.0", "label": "verified"}]}})
}

fn base() -> HostedHeadsConfig {
    HostedHeadsConfig {
        found: Some(Default::default()),
        plugins: Some(Vec::new()),
        ..Default::default()
    }
}

/// The folders in `hosts/pi`.
fn kept(rig: &Rig) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(rig.path("hosts/pi"))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

async fn row(rig: &Rig) -> Value {
    let rows = serde_json::to_value(rig.reader.read().await.unwrap()).unwrap();
    rows["harnesses"][3].clone()
}

async fn started(programs: &Programs) -> (HostedHeadsConfig, Hold) {
    match programs.pi.launch(&base()).await {
        Ok(started) => started,
        Err(why) => panic!("{}", why.reason()),
    }
}

#[tokio::test]
async fn a_pi_that_is_only_found_is_left_alone_until_an_install_sets_it_up() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", ">=1.3.0");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    let pi = rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    let found = row(&rig).await;
    assert_eq!(
        (
            &found["state"],
            &found["source"],
            &found["path"],
            &found["label"]
        ),
        (
            &json!("not_installed"),
            &json!("person"),
            &json!(pi),
            &json!("verified")
        )
    );
    assert_eq!(found["can_install"], true);
    let bytes = found["download_bytes"].as_u64().unwrap();
    assert!(bytes > 0);
    assert!(!programs.pi.needed());
    let told = Arc::new(Mutex::new(Vec::new()));
    let tell = told.clone();
    programs
        .pi
        .on_extension(move |tree| tell.lock().unwrap().push(tree.to_owned()));
    assert_eq!(programs.available(PI).await, Ok("1.11.0".into()));
    assert!(!rig.path("hosts").exists(), "looking makes nothing");
    assert!(npm.asked().is_empty());
    assert!(told.lock().unwrap().is_empty() && !RuntimeTree::Pi.folder(programs.root()).exists());

    let params = br#"{"harness":"pi"}"#;
    let reply = rig.reader.install(params).await.unwrap().result;
    assert_eq!(serde_json::to_value(reply.state).unwrap(), "installing");
    // It is done once Pi's models are known, which the catalog's reader tells.
    let mut changes = programs.pi.changes();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !programs.pi.is_set_up() {
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(row(&rig).await["state"], "installing");
    programs.pi.models_listed();
    tokio::time::timeout(Duration::from_secs(30), async {
        while programs.pi.asking() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let ready = row(&rig).await;
    assert_eq!(
        (&ready["state"], &ready["source"]),
        (&json!("ready"), &json!("person"))
    );
    assert!(ready.get("download_bytes").is_none());
    assert_eq!(kept(&rig).len(), 2);

    // It is remembered, and nothing is fetched or copied again.
    npm.asked();
    let again = Programs::new(rig.reader.clone());
    assert!(again.pi.needed());
    drop(started(&programs).await);
    assert!(npm.asked().is_empty());
    assert_eq!(
        *told.lock().unwrap(),
        [RuntimeTree::Pi.folder(programs.root())],
        "told once"
    );

    let removed = rig.reader.remove(params).await.unwrap().result;
    assert_eq!(
        serde_json::to_value(removed.state).unwrap(),
        "not_installed"
    );
    assert!(kept(&rig).is_empty());
    assert!(pi.exists(), "the person's own stays");
    // What only wants to read its models, and waited for the removal, finds it gone.
    assert!(programs.pi.launch_if_needed(&base()).await.is_none());
    assert!(!programs.pi.needed() && kept(&rig).is_empty());
    programs.pi.need_for_stored_chats().unwrap();
    assert!(!programs.pi.needed(), "stored chats don't bring it back");
    programs.pi.need().unwrap();
    assert!(programs.pi.needed(), "new work does");
}

#[tokio::test]
async fn a_start_gets_the_copy_the_plugins_and_files_of_its_own() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.12.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    let mut config = base();
    config.found.as_mut().unwrap().user_folder = rig.path("person");
    let (hosted, _hold) = match programs.pi.launch(&config).await {
        Ok(started) => started,
        Err(why) => panic!("{}", why.reason()),
    };
    let root = programs.root();
    let own = root.join("hosts/pi");
    assert!(hosted.pi.starts_with(&own) && hosted.pi.ends_with("dist/bundle/cli.js"));
    assert_eq!(
        fs::read_to_string(&hosted.pi).unwrap(),
        "never run by itself, 1.12.0"
    );
    assert_eq!(hosted.node, rig.path("bin").canonicalize().unwrap());
    assert!(hosted.loader.as_ref().unwrap().join("index.ts").is_file());
    assert!(hosted
        .extension(root, None)
        .unwrap()
        .join("catalog.ts")
        .is_file());
    let plugins = hosted.plugins.as_ref().unwrap();
    let ids: Vec<_> = plugins
        .iter()
        .map(|path| Plugin::from_path(path).unwrap())
        .collect();
    assert_eq!(ids, PLUGINS, "the vault relay tells each by its folder");
    assert!(plugins.iter().all(|path| path.join("index.js").is_file()));
    // Nothing points at the files of the person's Pi.
    let state = root.join("provider-auth");
    assert_eq!(fs::metadata(&state).unwrap().mode() & 0o777, 0o700);
    assert!(hosted
        .auth_file(Path::new("/home/person"))
        .starts_with(&state));
    for (name, _) in STATE_FILES {
        assert!(Path::new(&hosted.env[name]).starts_with(&state), "{name}");
    }
    let settings = rig.path("person/anthropic-auth.jsonc");
    assert_eq!(
        hosted.env["ANTHROPIC_AUTH_SETTINGS_FILE"],
        settings.to_str().unwrap()
    );
    // What a restarted module judges running Pis by is the same.
    assert_eq!(located(root, &config).unwrap(), hosted);
}

#[tokio::test]
async fn a_running_pi_keeps_its_files_after_an_update_until_it_is_gone() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    programs.pi.clean_up_from_now().await;
    let (first, hold) = started(&programs).await;
    // The Pi runs under a holder now, whose record names this process as alive.
    let holder = "pi-session.0123456789012345678901234567890123456789";
    hold.note(programs.root(), holder).unwrap();
    drop(hold);
    let mut record = crate::holder_launch::compat::tests::record();
    record.host_id = holder.into();
    record.holder.identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let holders = thalamus_holder::holders_dir(programs.root());
    let path = thalamus_holder::record::record_path(&holders, holder);
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();

    rig.npm_pi(".", "1.12.0", "v24.1.0");
    let (second, hold) = started(&programs).await;
    assert_ne!(first.pi, second.pi);
    assert!(fs::read_to_string(&first.pi).unwrap().ends_with("1.11.0"));
    assert!(fs::read_to_string(&second.pi).unwrap().ends_with("1.12.0"));
    drop(hold);
    programs.pi.clean_up().await;
    assert!(first.pi.exists(), "a Pi runs from it");
    let busy = programs.pi.remove().await.unwrap_err();
    assert_eq!(busy.code(), "busy");

    // A module that starts now still knows it, without having started that Pi.
    let next = Programs::new(rig.reader.clone());
    next.pi.clean_up_from_now().await;
    assert!(first.pi.exists(), "carried across a restart");

    fs::remove_file(&path).unwrap();
    next.pi.clean_up().await;
    assert!(!first.pi.exists(), "no Pi uses it");
    assert!(second.pi.exists(), "the next start does");
    assert_eq!(kept(&rig).len(), 2);
}

#[tokio::test]
async fn a_damaged_copy_is_made_again() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let (hosted, hold) = started(&Programs::new(rig.reader.clone())).await;
    drop(hold);
    // As a computer that lost power can leave it.
    let manifest = hosted.pi.ancestors().nth(3).unwrap().join("package.json");
    let whole = fs::read(&manifest).unwrap();
    fs::write(&manifest, "").unwrap();
    let (again, _hold) = started(&Programs::new(rig.reader.clone())).await;
    assert_eq!(again.pi, hosted.pi);
    assert_eq!(fs::read(&manifest).unwrap(), whole);
    assert_eq!(kept(&rig).len(), 2, "{:?}", kept(&rig));
}

#[tokio::test]
async fn a_damaged_set_of_plugins_is_fetched_again() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let (hosted, hold) = started(&Programs::new(rig.reader.clone())).await;
    drop(hold);
    let plugin = &hosted.plugins.as_ref().unwrap()[0];
    let names = kept(&rig);
    let set = names.iter().find(|name| name.starts_with("sign-ins-"));
    let count = rig.path("hosts/pi").join(set.unwrap()).join("copied.json");
    assert!(!npm.asked().is_empty());
    // A set that an earlier version of CortexKit fetched has no count.
    for (counted, damaged, again) in [
        (true, None, false),
        (true, Some("package.json"), true),
        (true, Some("index.js"), true),
        (false, None, false),
        (false, Some("package.json"), true),
    ] {
        if !counted {
            fs::remove_file(&count).unwrap();
        }
        let file = plugin.join(damaged.unwrap_or("package.json"));
        let whole = fs::read(&file).unwrap();
        if damaged.is_some() {
            // As a computer that lost power can leave it.
            fs::write(&file, "").unwrap();
        }
        let (now, _hold) = started(&Programs::new(rig.reader.clone())).await;
        let case = format!("counted: {counted}, damaged: {damaged:?}");
        assert_eq!(now.plugins, hosted.plugins, "{case}");
        assert_eq!(fs::read(&file).unwrap(), whole, "{case}");
        assert_eq!(!npm.asked().is_empty(), again, "{case}");
        assert_eq!(kept(&rig), names, "{case}");
        if !counted && !again {
            // Give the last case a set whose count is there to be removed.
            fs::write(&count, "").unwrap();
        }
    }
}

#[tokio::test]
async fn plugins_that_this_pi_cant_load_are_not_taken() {
    let npm = Registry::start().await;
    let sets = json!([
        npm.pi_sign_ins("2", ">=1.12.0"),
        npm.pi_sign_ins("1", ">=1.3.0")
    ]);
    let rig = Rig::searching(listed(sets), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let (hosted, _hold) = started(&Programs::new(rig.reader.clone())).await;
    let plugin = &hosted.plugins.as_ref().unwrap()[0];
    assert_eq!(fs::read_to_string(plugin.join("index.js")).unwrap(), "1");

    let rig = Rig::searching(listed(json!([npm.pi_sign_ins("3", ">=1.12.0")])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    let Err(NotStarted::Missing(NoProgram::Broken(why))) = programs.pi.launch(&base()).await else {
        panic!("started with a plugin that can't load");
    };
    assert_eq!(
        why,
        "CortexKit's sign-in anthropic-auth needs Pi >=1.12.0, and this computer has Pi 1.11.0. Update Pi to use it here."
    );
    assert!(!programs.pi.is_set_up());
}

/// A plugin names the versions its author has tried. A later Pi runs with it all the same, and
/// takes a set that names it before one that doesn't.
#[tokio::test]
async fn a_pi_after_the_versions_that_the_plugins_name_is_tried_with_them() {
    let npm = Registry::start().await;
    for (sets, taken) in [
        (json!([npm.pi_sign_ins("1", ">=1.3.0 <2")]), "1"),
        (
            json!([
                npm.pi_sign_ins("1", ">=1.3.0 <2"),
                npm.pi_sign_ins("2", ">=2.0.0")
            ]),
            "2",
        ),
    ] {
        let rig = Rig::searching(listed(sets), &["bin"]);
        rig.npm_pi(".", "2.1.0", "v24.1.0");
        let (hosted, _hold) = started(&Programs::new(rig.reader.clone())).await;
        let plugin = &hosted.plugins.as_ref().unwrap()[0];
        assert_eq!(fs::read_to_string(plugin.join("index.js")).unwrap(), taken);
    }
}

/// The network has nothing to do with it, so the sentence doesn't send the person there.
#[tokio::test]
async fn a_list_without_sign_ins_for_pi_is_told_as_what_it_is() {
    let rig = Rig::searching(listed(json!([])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    let Err(NotStarted::Unanswered(why)) = programs.pi.launch(&base()).await else {
        panic!("started without sign-ins");
    };
    let why = why.reason;
    assert!(why.contains("names no sign-ins for Pi yet"), "{why}");
}

#[tokio::test]
async fn a_failed_download_is_told_and_the_next_start_tries_again() {
    let npm = Registry::start().await;
    let mut set = npm.pi_sign_ins("1", "*");
    let sha256 = set["plugins"][0]["packages"][0]["sha256"].take();
    set["plugins"][0]["packages"][0]["sha256"] = json!("0".repeat(64));
    let mut rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    assert!(matches!(
        programs.pi.launch(&base()).await,
        Err(NotStarted::Unanswered(_))
    ));
    assert!(matches!(
        rig.store().job_state(PI).unwrap(),
        Some(JobState::Failed { .. })
    ));
    let failed = row(&rig).await;
    assert_eq!(
        (&failed["state"], &failed["reason_code"]),
        (&json!("failed"), &json!("checksum_mismatch"))
    );
    assert_eq!(kept(&rig).len(), 1, "only the copy");
    set["plugins"][0]["packages"][0]["sha256"] = sha256;
    drop(programs);
    rig.relist(2, listed(json!([set])));
    drop(started(&Programs::new(rig.reader.clone())).await);
    assert_eq!(row(&rig).await["state"], "ready");
}

/// Another program holds the record for a moment, or a later version wrote it. It could name
/// what is in use, and that the person removed Pi.
#[tokio::test]
async fn an_unreadable_record_deletes_nothing_and_is_not_written_over() {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let rig = Rig::searching(listed(json!([set])), &["bin"]);
    rig.npm_pi(".", "1.12.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    let (hosted, hold) = started(&programs).await;
    drop(hold);
    let path = folder(programs.root()).join(RECORD);
    let whole = fs::read(&path).unwrap();
    fs::write(&path, &whole[..whole.len() / 2]).unwrap();
    programs.pi.clean_up_from_now().await;
    assert!(hosted.pi.exists(), "the record may name it");
    assert!(programs.pi.need_for_stored_chats().is_err());
    assert_eq!(fs::read(&path).unwrap(), whole[..whole.len() / 2]);
    // New work sets Pi up again and mends the record.
    programs.pi.need().unwrap();
    assert!(programs.pi.needed());
}

/// Which set the started Pi loads, by the revision that the stand-ins write.
fn revision(hosted: &HostedHeadsConfig) -> String {
    let plugin = &hosted.plugins.as_ref().unwrap()[0];
    fs::read_to_string(plugin.join("index.js")).unwrap()
}

/// Wait for the download in the background, if one runs.
async fn renewed(programs: &Programs) {
    let task = lock(&programs.pi.renewal).task.take();
    if let Some(task) = task {
        task.await.unwrap();
    }
}

#[tokio::test]
async fn a_newer_set_that_cant_be_fetched_keeps_no_pi_from_starting() {
    const FIRST: (&str, &str) = ("@cortexkit/pi-anthropic-auth", "2.29.0-2");
    let npm = Registry::start().await;
    let old = npm.pi_sign_ins("1", "*");
    let mut rig = Rig::searching(listed(json!([old])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    drop(started(&Programs::new(rig.reader.clone())).await);
    npm.asked();

    let new = npm.pi_sign_ins("2", "*");
    // Not the file that the list names, as with a gateway that answers with a page of its own.
    npm.put(FIRST.0, FIRST.1, b"refused".to_vec());
    // The one that works is still listed, or isn't any more.
    for (seq, sets) in [(2, json!([new, old])), (3, json!([new]))] {
        rig.relist(seq, listed(sets));
        let programs = Programs::new(rig.reader.clone());
        programs.pi.clean_up_from_now().await;
        let (hosted, hold) = started(&programs).await;
        drop(hold);
        assert_eq!(revision(&hosted), "1");
        renewed(&programs).await;
        assert!(!npm.asked().is_empty(), "the newer one was tried");
        // The chats work, so nobody is told of a failed install.
        assert_eq!(row(&rig).await["state"], "ready");
        programs.pi.clean_up().await;
        assert_eq!(kept(&rig).len(), 2, "{:?}", kept(&rig));

        drop(started(&programs).await);
        renewed(&programs).await;
        assert!(npm.asked().is_empty(), "tried again too soon");
    }

    // npm can be reached again.
    npm.pi_sign_ins("2", "*");
    let programs = Programs::new(rig.reader.clone());
    programs.pi.clean_up_from_now().await;
    drop(started(&programs).await);
    renewed(&programs).await;
    npm.asked();
    programs.pi.clean_up().await;
    let (hosted, hold) = started(&programs).await;
    assert_eq!(revision(&hosted), "2");
    assert!(npm.asked().is_empty(), "a clean-up deleted it");
    drop(hold);
    programs.pi.clean_up().await;
    assert_eq!(kept(&rig).len(), 2, "{:?}", kept(&rig));
}

#[tokio::test]
async fn the_newer_set_is_tried_again_after_a_quarter_of_an_hour() {
    let npm = Registry::start().await;
    let old = npm.pi_sign_ins("1", "*");
    let mut rig = Rig::searching(listed(json!([old])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    drop(started(&Programs::new(rig.reader.clone())).await);
    let mut new = npm.pi_sign_ins("2", "*");
    new["plugins"][0]["packages"][0]["sha256"] = json!("0".repeat(64));
    rig.relist(2, listed(json!([new])));
    let programs = Programs::new(rig.reader.clone());
    let ahead = |seconds| async move {
        // Only the wait passes at once. The stand-in for Node is a real program.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    };
    npm.asked();
    for (seconds, tried) in [(0, true), (14 * 60, false), (60, true)] {
        ahead(seconds).await;
        drop(started(&programs).await);
        renewed(&programs).await;
        assert_eq!(!npm.asked().is_empty(), tried, "{seconds}");
    }
}

#[tokio::test]
async fn a_set_that_this_pi_cant_load_is_fetched_once() {
    let npm = Registry::start().await;
    let (new, old) = (
        npm.pi_sign_ins("2", ">=1.12.0"),
        npm.pi_sign_ins("1", ">=1.3.0"),
    );
    let mut rig = Rig::searching(listed(json!([new, old])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    for first in [true, false] {
        let programs = Programs::new(rig.reader.clone());
        programs.pi.clean_up_from_now().await;
        let (hosted, hold) = started(&programs).await;
        assert_eq!(revision(&hosted), "1");
        renewed(&programs).await;
        assert_eq!(!npm.asked().is_empty(), first);
        drop(hold);
        programs.pi.clean_up().await;
        assert_eq!(kept(&rig).len(), 2, "{:?}", kept(&rig));
    }
    let known = || read_record(rig.reader.root()).unwrap().cant_load;
    assert_eq!(known().len(), 1);
    assert!(known()[0].sign_ins.starts_with("sign-ins-2-"));

    // Another Pi may load it.
    rig.npm_pi(".", "1.12.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    drop(started(&programs).await);
    renewed(&programs).await;
    assert_eq!(revision(&started(&programs).await.0), "2");

    // Back on the old one, it's known again until the list names the set no more.
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    assert_eq!(revision(&started(&programs).await.0), "1");
    assert_eq!(read_record(rig.reader.root()).unwrap().cant_load.len(), 1);
    drop(programs);
    rig.relist(2, listed(json!([old])));
    drop(started(&Programs::new(rig.reader.clone())).await);
    assert!(read_record(rig.reader.root()).unwrap().cant_load.is_empty());
}

/// No set can be used, and the refusal is known without fetching the set again.
#[tokio::test]
async fn a_pi_of_ones_own_that_cant_be_used_has_a_reason_and_no_cause() {
    let npm = Registry::start().await;
    let rig = Rig::searching(listed(json!([npm.pi_sign_ins("3", ">=1.12.0")])), &["bin"]);
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(rig.reader.clone());
    for first in [true, false] {
        rig.reader.install(br#"{"harness":"pi"}"#).await.unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while programs.pi.asking() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let failed = row(&rig).await;
        assert_eq!(failed["state"], "failed");
        assert_eq!(
            failed["reason"],
            "CortexKit's sign-in anthropic-auth needs Pi >=1.12.0, and this computer has Pi 1.11.0. Update Pi to use it here."
        );
        assert_eq!(failed.get("reason_code"), None, "nothing was downloaded");
        assert_eq!(!npm.asked().is_empty(), first);
    }
}
