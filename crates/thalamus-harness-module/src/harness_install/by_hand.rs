//! An OpenCode in the folder and with the record that an install leaves, for tests that
//! download none.
use super::*;
use std::fs;

pub(crate) const ENTRY: &str = "package/bin/opencode";
pub(crate) const SIGN_INS: [&str; 4] = [
    "anthropic-auth",
    "openai-auth",
    "antigravity-auth",
    "claustrum-auth",
];

/// The folder of sign-in plugin `plugin` in a version's folder.
pub(crate) fn plugin_folder(plugin: &str) -> String {
    format!("sign-ins/{plugin}/node_modules/@cortexkit/opencode-{plugin}")
}

/// Record the files that `fill` writes to the version's folder, and have new servers run
/// them. An earlier version stays recorded.
pub(crate) fn opencode(store: &InstallStore, version: &str, fill: impl FnOnce(&Path)) -> Installed {
    install(store, Harness::OpenCode, version, ENTRY, fill)
}

/// The sign-in plugins alone, as a person's own OpenCode gets them. Each is a small file that
/// says `plugins`.
pub(crate) fn sign_ins(store: &InstallStore, version: &str, plugins: &str) -> Installed {
    let first = format!("{}/index.js", plugin_folder(SIGN_INS[0]));
    install(store, Harness::OpenCodeSignIns, version, &first, |folder| {
        write_plugins(folder, plugins);
    })
}

fn write_plugins(folder: &Path, text: &str) {
    for plugin in SIGN_INS {
        let plugin = folder.join(plugin_folder(plugin));
        fs::create_dir_all(&plugin).unwrap();
        fs::write(plugin.join("index.js"), text).unwrap();
    }
}

fn install(
    store: &InstallStore,
    harness: Harness,
    version: &str,
    entry: &str,
    fill: impl FnOnce(&Path),
) -> Installed {
    let active = store.lock(harness).unwrap();
    let layout = store.layout(harness);
    layout.create_harness().unwrap();
    let folder = layout.child(version);
    fs::create_dir(&folder).unwrap();
    fill(&folder);
    let mut record = disk::Record::from_stage(
        &folder,
        layout.child_id(version).unwrap().unwrap(),
        ArtifactId {
            sha256: "1".repeat(64),
            kind: "tgz".into(),
            entry: entry.into(),
        },
        SIGN_INS
            .map(|plugin| disk::SignInFolder {
                plugin: plugin.into(),
                folder: plugin_folder(plugin),
                packages: BTreeMap::new(),
            })
            .to_vec(),
        String::new(),
    )
    .unwrap();
    record.phase = Phase::Committed;
    record.staging_name = None;
    let mut state = layout.read().unwrap();
    state.versions.insert(version.into(), record);
    state.rollback = state.selected.replace(version.into());
    layout.write(&state).unwrap();
    drop(active);
    store.0.selection.send_replace(());
    recorded(&store.0.root, harness).unwrap()
}

/// A program that only reports `reports`, with one small file per sign-in plugin that says
/// `plugins`.
pub(crate) fn stand_in(
    store: &InstallStore,
    version: &str,
    reports: &str,
    plugins: &str,
) -> Installed {
    opencode(store, version, |folder| {
        let program = folder.join(ENTRY);
        fs::create_dir_all(program.parent().unwrap()).unwrap();
        let script = format!(
            "#!/bin/sh\ncase \"$1\" in --version) echo 'opencode v{reports}';; auth) ;; *) exit 1;; esac\n"
        );
        thalamus_harness::test_support::write_executable(&program, script.as_bytes()).unwrap();
        write_plugins(folder, plugins);
    })
}

/// The packages that a sign-in plugin loads in the server. The rest of an npm install belongs
/// to its terminal screens.
const THIRD_PARTY: [&str; 3] = ["jsonc-parser", "xxhash-wasm", "zod"];

/// Put the real program and the published sign-in plugins into a version's folder.
#[cfg(unix)]
pub(crate) fn copy_real(folder: &Path) {
    let program = std::env::var_os("THALAMUS_OPENCODE2_BIN")
        .expect("THALAMUS_OPENCODE2_BIN names the pinned OpenCode");
    let entry = folder.join(ENTRY);
    fs::create_dir_all(entry.parent().unwrap()).unwrap();
    fs::copy(program, entry).unwrap();
    copy_real_plugins(folder);
}

/// The published sign-in plugins alone, for a person's own OpenCode. `change` gets their
/// folder before it is recorded.
#[cfg(unix)]
pub(crate) fn real_sign_ins(store: &InstallStore, version: &str, change: impl FnOnce(&Path)) {
    let first = format!("{}/package.json", plugin_folder(SIGN_INS[0]));
    install(store, Harness::OpenCodeSignIns, version, &first, |folder| {
        copy_real_plugins(folder);
        change(folder);
    });
}

/// `THALAMUS_TEST_OPENCODE_AUTH_PACKAGES` holds one npm install per plugin.
#[cfg(unix)]
fn copy_real_plugins(folder: &Path) {
    let packages = PathBuf::from(
        std::env::var_os("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES")
            .expect("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES holds one install per sign-in plugin"),
    );
    for plugin in SIGN_INS {
        let from = packages.join(plugin).join("node_modules");
        let to = folder.join("sign-ins").join(plugin).join("node_modules");
        fs::create_dir_all(&to).unwrap();
        let mut names = vec!["@cortexkit"];
        names.extend(THIRD_PARTY.iter().filter(|name| from.join(name).exists()));
        for name in names {
            let copied = std::process::Command::new("cp")
                .args(["-RL"])
                .args([from.join(name), to.join(name)])
                .status()
                .unwrap();
            assert!(copied.success(), "{plugin}: {name}");
        }
    }
}
