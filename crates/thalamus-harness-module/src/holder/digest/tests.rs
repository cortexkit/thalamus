//! The digest rule: what changes a host's launch or plugin digest, and what never does.

use super::*;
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

/// A head's digests don't depend on the build commit: two builds whose extension folders
/// hold the same content give equal digests, and a launch's fresh tokens never enter them.
/// A change to Pi's executable, the session file it resumes (an argument), a variable or
/// the auth package changes the launch digest.
#[test]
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
    }
    let record = crate::pi_hosted::HeadRecord {
        name: "demo".into(),
        session_file: root.join("session.jsonl"),
        agent_dir: root.join("heads/demo/agent"),
    };
    let hosted = crate::config::HostedHeadsConfig {
        pi: root.join("pi/node_modules/pi/dist/cli.js"),
        node: root.join("node"),
        env: [("ANTHROPIC_AUTH_ACCOUNT".to_owned(), "work".to_owned())].into(),
    };
    let digests = |record: &crate::pi_hosted::HeadRecord,
                   hosted: &crate::config::HostedHeadsConfig,
                   commit: &str| {
        crate::pi_hosted::head_digests(record, hosted, &home, false, root, Some(commit)).unwrap()
    };
    let before = digests(&record, &hosted, "aaaaaaaaa");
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
