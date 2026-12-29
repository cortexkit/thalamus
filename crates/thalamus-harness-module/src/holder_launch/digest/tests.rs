//! The digest rule: what changes a host's launch or plugin digest, and what never does.

use super::*;
use crate::holder_launch::compat::Verdict;
use serde_json::json;

/// An OpenCode 2 configuration whose executable, plugin and auth plugin are files in
/// `dir`.
fn opencode2(dir: &Path) -> crate::opencode2::Config {
    for (path, content) in [
        ("bin/opencode", "opencode 2.2.3"),
        ("plugin/index.ts", "the bridge"),
        ("plugin/vault/index.ts", "the accessor"),
        ("auth/index.ts", "anthropic auth 1"),
    ] {
        let path = dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    serde_json::from_value(json!({
        "executable": dir.join("bin/opencode"),
        "plugin": dir.join("plugin"),
        "providers": {"anthropic": {"options": {"baseURL": "https://example.invalid"}}},
        "hosts": {
            "plugins": [dir.join("auth")],
            "env": {"ANTHROPIC_AUTH_ACCOUNT": "work"},
            "auth": {"anthropic": {"type": "oauth"}},
            "logins": [{"provider": "anthropic", "method": "vault"}],
        },
    }))
    .unwrap()
}

/// A change to the executable, a variable, a provider, a login, an auth plugin or the vault
/// relay changes the server's launch digest and leaves its plugin digest; a change to the
/// plugin's content changes only the plugin digest.
#[test]
fn each_change_to_how_the_server_launches_changes_its_launch_digest() {
    let dir = tempfile::tempdir().unwrap();
    let base = opencode2(dir.path());
    let digests = |config: &crate::opencode2::Config, relay: bool| {
        crate::opencode2::launch_digests(config, relay).unwrap()
    };
    let before = digests(&base, false);
    assert_eq!(before.algorithm, ALGORITHM);
    assert_eq!(before, digests(&base, false), "the digests aren't stable");
    type Change<'a> = (&'a str, Box<dyn Fn() -> Digests + 'a>);
    let mut changes: Vec<Change> = Vec::new();
    changes.push((
        "the executable",
        Box::new(|| {
            std::fs::write(dir.path().join("bin/opencode"), "opencode 2.2.4").unwrap();
            let changed = digests(&base, false);
            std::fs::write(dir.path().join("bin/opencode"), "opencode 2.2.3").unwrap();
            changed
        }),
    ));
    changes.push((
        "a variable",
        Box::new(|| {
            let mut config = base.clone();
            config
                .hosts
                .env
                .insert("ANTHROPIC_AUTH_ACCOUNT".into(), "home".into());
            digests(&config, false)
        }),
    ));
    changes.push((
        "a provider",
        Box::new(|| {
            let mut config = base.clone();
            config.providers["anthropic"]["options"]["baseURL"] = json!("https://other.invalid");
            digests(&config, false)
        }),
    ));
    changes.push((
        "a login",
        Box::new(|| {
            let mut config = base.clone();
            config.hosts.logins[0].method = "browser".into();
            digests(&config, false)
        }),
    ));
    changes.push((
        "an auth plugin",
        Box::new(|| {
            std::fs::write(dir.path().join("auth/index.ts"), "anthropic auth 2").unwrap();
            let changed = digests(&base, false);
            std::fs::write(dir.path().join("auth/index.ts"), "anthropic auth 1").unwrap();
            changed
        }),
    ));
    changes.push(("the vault relay", Box::new(|| digests(&base, true))));
    for (what, change) in changes {
        let after = change();
        assert_ne!(after.launch, before.launch, "{what} left the launch digest");
        assert_eq!(
            after.plugin, before.plugin,
            "{what} changed the plugin digest"
        );
    }
    std::fs::write(
        dir.path().join("plugin/vault/index.ts"),
        "the accessor, newer",
    )
    .unwrap();
    let after = digests(&base, false);
    assert_eq!(after.launch, before.launch);
    assert_ne!(
        after.plugin, before.plugin,
        "the plugin's content left its digest"
    );
}

#[test]
fn plugin_loader_server_digests_ignore_version_changes_and_loaders_enforce_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = opencode2(dir.path());
    config.providers["permission"] = json!("allow");
    assert_eq!(config.server_providers(), config.providers);
    let loader = dir.path().join("loader");
    std::fs::create_dir(&loader).unwrap();
    std::fs::write(loader.join("index.ts"), "fixed loader").unwrap();
    config.loader = Some(loader.clone());
    let before = crate::opencode2::launch_digests(&config, false).unwrap();
    std::fs::write(config.plugin.join("index.ts"), "next implementation").unwrap();
    assert_eq!(
        before,
        crate::opencode2::launch_digests(&config, false).unwrap()
    );
    std::fs::write(loader.join("index.ts"), "next loader").unwrap();
    assert_ne!(
        before.plugin,
        crate::opencode2::launch_digests(&config, false)
            .unwrap()
            .plugin
    );
    assert_eq!(config.loaded_plugin(), loader);
    assert_eq!(
        config.server_providers()["permission"].to_string(),
        r#"{"*":"deny","thalamus":"allow"}"#
    );
}

/// A head's digests don't depend on the build commit: two builds whose extension folders
/// hold the same content give equal digests, and a launch's fresh tokens never enter them.
/// A change to Pi's executable, the session file it resumes (an argument), a variable or
/// the auth package changes the launch digest.
#[test]
#[cfg(unix)]
fn a_heads_digests_ignore_the_build_commit_and_change_with_its_launch() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let home = root.join("home");
    let auth = root.join("packages/@cortexkit/pi-anthropic-auth");
    std::fs::create_dir_all(home.join(".pi/agent")).unwrap();
    std::fs::create_dir_all(&auth).unwrap();
    std::fs::write(auth.join("index.ts"), "auth 1").unwrap();
    std::fs::write(
        home.join(".pi/agent/settings.json"),
        json!({"packages": [auth]}).to_string(),
    )
    .unwrap();
    std::fs::create_dir_all(root.join("pi/node_modules/pi/dist")).unwrap();
    std::fs::write(root.join("pi/node_modules/pi/dist/cli.js"), "pi 1.5.0").unwrap();
    std::fs::write(
        root.join("pi/node_modules/pi/package.json"),
        r#"{"version":"1.5.0"}"#,
    )
    .unwrap();
    for commit in ["aaaaaaaaa", "bbbbbbbbb"] {
        let folder = root.join(format!("pi-extension-{commit}"));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("index.ts"), "the extension").unwrap();
        std::fs::write(folder.join("catalog.ts"), "its catalog").unwrap();
    }
    let record = crate::pi_hosted::HeadRecord {
        name: "demo".into(),
        session_file: root.join("session.jsonl"),
        agent_dir: root.join("heads/demo/agent"),
    };
    let hosted = crate::config::HostedHeadsConfig {
        found: None,
        extension_choice: Default::default(),
        loader: None,
        pi: root.join("pi/node_modules/pi/dist/cli.js"),
        node: root.join("node"),
        env: [("ANTHROPIC_AUTH_ACCOUNT".to_owned(), "work".to_owned())].into(),
        cache_policy: Vec::new(),
        plugins: None,
    };
    let digests = |record: &crate::pi_hosted::HeadRecord,
                   hosted: &crate::config::HostedHeadsConfig,
                   commit: &str| {
        crate::pi_hosted::head_digests(record, hosted, &home, false, root, Some(commit)).unwrap()
    };
    let before = digests(&record, &hosted, "aaaaaaaaa");
    assert_ne!(
        before.plugin,
        crate::runtime_trees::RuntimeTree::Pi.content_digest()
    );
    assert_eq!(
        before,
        digests(&record, &hosted, "bbbbbbbbb"),
        "the build commit changed the digests"
    );
    std::fs::write(
        root.join("pi/node_modules/pi/package.json"),
        r#"{"version":"1.5.1"}"#,
    )
    .unwrap();
    assert_ne!(
        digests(&record, &hosted, "aaaaaaaaa").launch,
        before.launch,
        "a Pi release"
    );
    std::fs::write(
        root.join("pi/node_modules/pi/package.json"),
        r#"{"version":"1.5.0"}"#,
    )
    .unwrap();
    let mut moved = record.clone();
    moved.session_file = root.join("other.jsonl");
    assert_ne!(
        digests(&moved, &hosted, "aaaaaaaaa").launch,
        before.launch,
        "an argument"
    );
    let mut variable = hosted.clone();
    variable
        .env
        .insert("ANTHROPIC_AUTH_ACCOUNT".into(), "home".into());
    assert_ne!(
        digests(&record, &variable, "aaaaaaaaa").launch,
        before.launch,
        "a variable"
    );
    std::fs::write(auth.join("index.ts"), "auth 2").unwrap();
    assert_ne!(
        digests(&record, &hosted, "aaaaaaaaa").launch,
        before.launch,
        "the auth package"
    );
}

/// A folder's digest covers each entry's name and content, in an order that doesn't depend
/// on how the folder lists them.
#[test]
fn a_folders_digest_covers_names_and_content() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("a/b")).unwrap();
    std::fs::write(dir.path().join("a/b/c"), "one").unwrap();
    std::fs::write(dir.path().join("a/d"), "two").unwrap();
    let before = content_digest(dir.path()).unwrap();
    std::fs::rename(dir.path().join("a/d"), dir.path().join("a/e")).unwrap();
    let renamed = content_digest(dir.path()).unwrap();
    assert_ne!(renamed, before, "a renamed file kept the digest");
    std::fs::write(dir.path().join("a/e"), "three").unwrap();
    assert_ne!(
        content_digest(dir.path()).unwrap(),
        renamed,
        "new content kept the digest"
    );
}

/// Configure the shared OpenCode 2 server in the module data folder `root`, its executable
/// and plugin folder files there, and answer the plugin digest this build gives it.
fn configured_opencode2(root: &Path) -> String {
    for (path, content) in [
        ("bin/opencode", "opencode 2.2.3"),
        ("plugin/index.ts", "bridge"),
    ] {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    std::fs::write(
        root.join("config.json"),
        json!({"format":2,"opencode2": {
            "executable": root.join("bin/opencode"),
            "plugin": root.join("plugin"),
        }})
        .to_string(),
    )
    .unwrap();
    content_digest(&root.join("plugin")).unwrap()
}

/// A live holder's record for the shared OpenCode 2 server in the module data folder
/// `root`, recording launch digest `launch` and plugin digest `plugin`, its holder this
/// test's own process, so nothing proves it gone. Nothing answers at its control endpoint,
/// so a start judges it from this record. Answers the holders folder and the record.
pub(crate) fn live_opencode2_holder(
    root: &Path,
    launch: &str,
    plugin: &str,
) -> (PathBuf, thalamus_holder::record::HolderRecord) {
    use thalamus_holder::record::{HolderEntry, HolderRecord, PluginEntry, RECORD_VERSION};
    let dir = thalamus_holder::holders_dir(root);
    thalamus_holder::record::private_dir(&dir).unwrap();
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .expect("this process's identity");
    let record = HolderRecord {
        version: RECORD_VERSION,
        host_id: crate::opencode2::held::HOST_ID.into(),
        holder: HolderEntry {
            identity,
            exe_digest: String::new(),
            protocol: thalamus_holder::protocol::HOLDER_PROTOCOL.into(),
        },
        keeper: None,
        host: None,
        control_endpoint: "127.0.0.1:1".into(),
        launch_digest: launch.into(),
        digest_algorithm: Some(ALGORITHM.into()),
        relay_provisioned: false,
        plugin: PluginEntry {
            path: None,
            digest: plugin.into(),
            protocols_in_use: [crate::opencode2::plugin_protocol()].into(),
        },
        highest_generation: 0,
        instance: None,
        pi: None,
        pin: "/pin".into(),
        stopped: false,
        exit_reason: None,
        exit_status: None,
    };
    thalamus_holder::record::write_record(
        &thalamus_holder::record::record_path(&dir, &record.host_id),
        &record,
    )
    .unwrap();
    (dir, record)
}

#[test]
fn a_same_build_restart_predicts_a_sign_in_only_update_will_keep_the_server() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    let config_path = root.join("config.json");
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    let a = root.join("auth-a.ts");
    let b = root.join("auth-b.ts");
    std::fs::write(&a, "sign-in plugin A").unwrap();
    std::fs::write(&b, "sign-in plugin B").unwrap();
    config["opencode2"]["loader"] = json!(root.join("plugin"));
    config["opencode2"]["hosts"] = json!({"plugins": [a]});
    std::fs::write(&config_path, config.to_string()).unwrap();
    let (_, facts) =
        crate::opencode2::auth_plugins::expectation(root, &crate::config::tests::at(root)).unwrap();
    let original_digest = launch_digest(&facts);
    let (dir, record) = live_opencode2_holder(root, &original_digest, &plugin);
    // The previous start adopted this server and recorded its launch facts.
    thalamus_holder::record::write_private_atomically(
        &dir.join("opencode2.launch-facts"),
        &serde_json::to_vec(&json!({
            "holder": record.holder.identity,
            "digest": original_digest,
            "facts": facts,
            "state": "applied",
        }))
        .unwrap(),
    )
    .unwrap();

    config["opencode2"]["hosts"]["plugins"] = json!([b]);
    std::fs::write(&config_path, config.to_string()).unwrap();
    assert_ne!(
        expected(root, crate::config::tests::at(root))["opencode2"].launch,
        record.launch_digest
    );
    assert_eq!(
        crate::wire::start_compat(root, crate::config::tests::at(root)).verdict(&record),
        Verdict::Adopt
    );
    let plan = restart_plan(root, &Ok(()), None, crate::config::tests::at(root));
    assert_eq!(plan.len(), 1, "{plan:?}");
    assert_eq!(plan[0].fate, "kept", "{plan:?}");
}

/// A configured host whose own plugin digest this build can't compute (its loader folder is
/// missing) never refuses the start: it is left unadopted and named. A restart into this
/// build keeps the hosts: the next start leaves that host unadopted by the same
/// measurement, and every other host goes on. The next ask measures it
/// again, and adopts it once the folder is back; a host judged adopted isn't measured
/// again. A host the configuration doesn't name is judged on its protocols alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_whose_plugin_cant_be_measured_is_left_and_measured_again_at_the_next_ask() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    let path = root.join("config.json");
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["opencode2"]["loader"] = json!(root.join("plugin"));
    std::fs::write(path, config.to_string()).unwrap();
    let (dir, record) = live_opencode2_holder(root, "sha256:launched-with-other-settings", &plugin);
    std::fs::rename(root.join("plugin"), root.join("plugin-away")).unwrap();

    let compat = crate::wire::start_compat(root, crate::config::tests::at(root));
    assert_eq!(
        crate::preflight::check_holders(
            &dir,
            &compat,
            &Default::default(),
            std::time::Duration::from_millis(500)
        )
        .await,
        Vec::<String>::new(),
        "an unmeasurable plugin refused the start"
    );
    let verdict = compat.verdict(&record);
    assert!(
        matches!(&verdict, Verdict::Leave(why) if why.contains("plugin folder")),
        "{verdict:?}"
    );
    let refused = compat.check(&record).unwrap_err();
    assert!(refused.contains("left unadopted"), "{refused}");
    assert_eq!(
        not_adoptable(root),
        Vec::<String>::new(),
        "a host left unadopted stopped every host at a restart"
    );

    std::fs::rename(root.join("plugin-away"), root.join("plugin")).unwrap();
    let again = compat
        .measured_again(&record)
        .await
        .expect("a host left unadopted wasn't measured again");
    assert!(
        matches!(again.verdict(&record), Verdict::Drain(_)),
        "{:?}",
        again.verdict(&record)
    );
    assert_eq!(again.check(&record), Ok(()));
    assert!(
        again.measured_again(&record).await.is_none(),
        "an adopted host was measured again"
    );

    std::fs::write(root.join("config.json"), json!({"format":2}).to_string()).unwrap();
    let compat = crate::wire::start_compat(root, crate::config::tests::at(root));
    assert_eq!(compat.verdict(&record), Verdict::NotConfigured);
    assert_eq!(compat.check(&record), Ok(()));
    assert_eq!(not_adoptable(root), Vec::<String>::new());
}

/// A restart into this same build keeps a held host launched with other settings, and one
/// whose plugin differs too: the next start replaces that host alone. Only a host speaking
/// a protocol this build doesn't serve stops the hosts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_into_the_same_build_keeps_the_hosts_unless_one_speaks_an_unserved_protocol() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    let image = root.join("image");
    std::fs::write(&image, "this build").unwrap();
    let bound = std::time::Duration::from_secs(5);
    live_opencode2_holder(root, "sha256:launched-with-other-settings", &plugin);
    assert_eq!(
        next_instance_adopts_with(root, &image, &image, bound, crate::config::tests::at(root))
            .await,
        Ok(()),
        "a launch difference stopped the hosts"
    );
    let (dir, mut record) =
        live_opencode2_holder(root, "sha256:launched-with-other-settings", "sha256:other");
    assert_eq!(
        next_instance_adopts_with(root, &image, &image, bound, crate::config::tests::at(root))
            .await,
        Ok(()),
        "a plugin difference stopped every host"
    );
    record.holder.protocol = "thalamus-holder/9".into();
    thalamus_holder::record::write_record(
        &thalamus_holder::record::record_path(&dir, &record.host_id),
        &record,
    )
    .unwrap();
    let stopped =
        next_instance_adopts_with(root, &image, &image, bound, crate::config::tests::at(root))
            .await;
    assert!(
        matches!(&stopped, Err(why) if why.contains("thalamus-holder/9")),
        "a protocol this build doesn't serve kept the hosts: {stopped:?}"
    );
}

/// A restart into another build keeps the held hosts only when that build's
/// `stage-compatibility` answers `restart` in time: a `terminal` answer, output that isn't
/// a placement, a failed run, and no answer within the bound all stop them.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_into_another_build_keeps_the_hosts_only_when_it_answers_restart() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    live_opencode2_holder(root, "sha256:launched-with-other-settings", &plugin);
    let running = root.join("running");
    std::fs::write(&running, "this build").unwrap();
    let next = |name: &str, body: &str| {
        let path = root.join(name);
        thalamus_harness::test_support::write_executable(
            &path,
            format!("#!/bin/sh\n{body}\n").as_bytes(),
        )
        .unwrap();
        path
    };
    let asked = root.join("asked");
    let restart = next(
        "restart",
        &format!(
            "echo \"$@\" > '{}'; echo '{{\"placement\":\"restart\"}}'",
            asked.display()
        ),
    );
    let bound = std::time::Duration::from_secs(5);
    assert_eq!(
        next_instance_adopts_with(
            root,
            &restart,
            &running,
            bound,
            crate::config::tests::at(root)
        )
        .await,
        Ok(())
    );
    assert_eq!(
        std::fs::read_to_string(&asked).unwrap().trim(),
        format!(
            "stage-compatibility --holders {} --data {}",
            thalamus_holder::holders_dir(root).display(),
            root.display()
        )
    );
    for (name, body) in [
        (
            "terminal",
            "echo '{\"placement\":\"terminal\",\"digests\":[\"x\"]}'",
        ),
        ("garbage", "echo 'not a placement'"),
        ("failed", "echo '{\"placement\":\"restart\"}'; exit 3"),
        (
            "unknown-command",
            "echo 'usage: ck-thalamus-harness' >&2; exit 2",
        ),
    ] {
        let answer = next_instance_adopts_with(
            root,
            &next(name, body),
            &running,
            bound,
            crate::config::tests::at(root),
        )
        .await;
        assert!(answer.is_err(), "{name} kept the hosts");
    }
    let started = std::time::Instant::now();
    let hang = next("hang", "sleep 30");
    let answer = next_instance_adopts_with(
        root,
        &hang,
        &running,
        std::time::Duration::from_millis(300),
        crate::config::tests::at(root),
    )
    .await;
    assert!(
        matches!(&answer, Err(why) if why.contains("within")),
        "{answer:?}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the bound didn't hold"
    );
}

/// A restart names what becomes of each held host: from another build's decision, kept,
/// replaced, or, when the restart stops the hosts, stopped with its own reason or the
/// restart's; from this build's own judgement when the next instance is this build.
#[test]
fn a_restart_names_what_becomes_of_each_held_host() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    let (dir, record) = live_opencode2_holder(root, "sha256:launched-with-other-settings", &plugin);
    let mut pi = record.clone();
    pi.host_id = "pi-demo".into();
    thalamus_holder::record::write_record(
        &thalamus_holder::record::record_path(&dir, "pi-demo"),
        &pi,
    )
    .unwrap();
    let fates = |plan: Vec<HostAtRestart>| {
        plan.into_iter()
            .map(|host| (host.host, host.fate, host.why))
            .collect::<Vec<_>>()
    };
    let replaced = "pi-demo: plugin digest sha256:a differs from this build's sha256:b";
    let restart = json!({"placement": "restart", "replaced": [replaced], "flagged": [],
        "protocols": [], "digests": [], "unmeasured": []});
    assert_eq!(
        fates(restart_plan(
            root,
            &Ok(()),
            Some(&restart),
            crate::config::tests::at(root)
        )),
        [
            (
                "opencode2".to_owned(),
                "kept",
                "adopted as it runs".to_owned()
            ),
            ("pi-demo".to_owned(), "replaced", replaced.to_owned()),
        ]
    );
    let unmeasured = "opencode2: this build's plugin digest can't be computed (denied)";
    let refused =
        json!({"placement": "refused", "unmeasured": [unmeasured], "replaced": [replaced]});
    let stopped = Err("the next build answers refused".to_owned());
    assert_eq!(
        fates(restart_plan(
            root,
            &stopped,
            Some(&refused),
            crate::config::tests::at(root)
        )),
        [
            ("opencode2".to_owned(), "stopped", unmeasured.to_owned()),
            (
                "pi-demo".to_owned(),
                "stopped",
                "the restart stops every host: the next build answers refused".to_owned()
            ),
        ]
    );
    // The next instance is this build: the server records another launch, and this
    // configuration names no `pi-demo` host.
    let same = fates(restart_plan(
        root,
        &Ok(()),
        None,
        crate::config::tests::at(root),
    ));
    assert_eq!((same[0].0.as_str(), same[0].1), ("opencode2", "kept"));
    assert!(same[0].2.contains("launch digest"), "{same:?}");
    assert_eq!(
        same[1],
        (
            "pi-demo".to_owned(),
            "kept",
            "adopted as it runs".to_owned()
        )
    );
    let mut other = record;
    other.plugin.digest = "sha256:another".into();
    thalamus_holder::record::write_record(
        &thalamus_holder::record::record_path(&dir, "opencode2"),
        &other,
    )
    .unwrap();
    let same = fates(restart_plan(
        root,
        &Ok(()),
        None,
        crate::config::tests::at(root),
    ));
    assert_eq!(
        (same[0].0.as_str(), same[0].1),
        ("opencode2", "replaced"),
        "{same:?}"
    );
    // A record a later build wrote is no host this restart can account for: it is named.
    let mut later = serde_json::to_value(&pi).unwrap();
    later["version"] = json!(thalamus_holder::record::RECORD_VERSION + 1);
    later["host_id"] = json!("pi-later");
    std::fs::write(
        thalamus_holder::record::record_path(&dir, "pi-later"),
        later.to_string(),
    )
    .unwrap();
    let plan = fates(restart_plan(
        root,
        &Ok(()),
        None,
        crate::config::tests::at(root),
    ));
    let named = plan
        .iter()
        .find(|(host, ..)| host == "pi-later")
        .expect("pi-later");
    assert_eq!(named.1, "unaccounted", "{plan:?}");
    assert!(
        named.2.contains(&format!(
            "version {}",
            thalamus_holder::record::RECORD_VERSION + 1
        )),
        "{plan:?}"
    );
}

#[test]
fn a_joined_user_environment_change_drains_the_held_server_without_a_loader() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path();
    let plugin = configured_opencode2(root);
    let original = expected(root, crate::config::tests::at(root));
    let (_, record) = live_opencode2_holder(root, &original["opencode2"].launch, &plugin);
    assert_eq!(
        crate::wire::start_compat(root, crate::config::tests::at(root)).verdict(&record),
        Verdict::Adopt
    );
    std::fs::write(
        root.join("user.jsonc"),
        r#"{"opencode2":{"env":{"AUTH_STATE_DIR":"/state/new"}}}"#,
    )
    .unwrap();
    let updated = crate::config::tests::at(root);
    let next = expected(root, updated.clone());
    assert_eq!(next["opencode2"].plugin, original["opencode2"].plugin);
    assert_ne!(next["opencode2"].launch, original["opencode2"].launch);
    assert!(matches!(
        crate::wire::start_compat(root, updated).verdict(&record),
        Verdict::Drain(_)
    ));
    let (_, replaced) = live_opencode2_holder(root, &next["opencode2"].launch, &plugin);
    assert_eq!(
        crate::wire::start_compat(root, crate::config::tests::at(root)).verdict(&replaced),
        Verdict::Adopt
    );
}

/// A module update that changes this digest replaces the server of every computer that has a
/// deployment file, and with it every OpenCode chat's running turn. Both values were
/// recorded from the build before OpenCode could run without such a file. They hold Unix
/// paths, and no Windows computer ever had a deployment file.
#[cfg(unix)]
#[test]
fn a_deployment_file_gives_the_launch_it_always_gave() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().canonicalize().unwrap();
    let file = |name: &str, text: &str| {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    file("opencode", "program");
    file("plugin/index.ts", "plugin");
    file("loader/index.ts", "loader");
    let plugins = [
        "anthropic-auth",
        "openai-auth",
        "claustrum-auth",
        "antigravity-auth",
    ];
    for plugin in plugins {
        file(&format!("{plugin}/index.js"), plugin);
    }
    let login = |provider: &str, method: &str, plugin: &str| json!({"provider": provider, "method": method, "plugin": plugin});
    let config = json!({"format": 2, "opencode2": {
        "executable": root.join("opencode"),
        "plugin": root.join("plugin"),
        "loader": root.join("loader"),
        "providers": {"provider": {
            "google": {"options": {"headerTimeout": 660000}},
            "openai": {"options": {"chunkTimeout": 300000}},
        }},
        "hosts": {
            "plugins": plugins.map(|plugin| root.join(plugin)),
            "cache_policy": ["openai", "anthropic"],
            "env": {
                "OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR": root.join("state/antigravity-auth"),
                "OPENCODE_MODELS_PATH": root.join("models.json"),
            },
            "logins": [
                login("anthropic", "native-claude-vault", "anthropic-auth"),
                login("openai", "openai-auth-vault", "openai-auth"),
                login("google", "antigravity-vault", "antigravity-auth"),
                login("deepseek", "claustrum-auth", "claustrum-auth"),
            ],
        },
    }});
    file("config.json", &config.to_string());
    file(
        "user.jsonc",
        r#"{"opencode2":{"worker_server":true,"env":{"A_PERSONS_SETTING":"on"}}}"#,
    );
    let config = crate::config::tests::at(&root);
    let facts = crate::opencode2::launch_facts(config.opencode2.as_ref().unwrap(), true).unwrap();
    let facts = facts
        .to_string()
        .replace(root.to_str().unwrap(), "/computer");
    assert_eq!(
        launch_digest(&serde_json::from_str(&facts).unwrap()),
        "sha256:021d75ce28338345fd51584ab3fc7d34fbba7d9b496a1d49ad2b2b4777c1ff35",
        "{facts}"
    );
    let digests = expected(&root, config);
    assert_eq!(
        digests["opencode2"].plugin,
        "sha256:7e71a24f4961c5496e8c32b5a99cf70a683d402346dbd52b472cd6d860aa15c9"
    );
    assert_eq!(digests["opencode2"], digests["opencode2-workers"]);
}
