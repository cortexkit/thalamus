use std::os::unix::fs::symlink;

use serde_json::json;

use super::{super::find, *};

struct Disk(tempfile::TempDir);

impl Disk {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self, at: &str) -> PathBuf {
        self.0.path().canonicalize().unwrap().join(at)
    }

    fn file(&self, at: &str, text: &str) -> PathBuf {
        let path = self.path(at);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        path
    }

    /// A package at `at` that needs `needs`, with one script.
    fn package(&self, at: &str, name: &str, needs: &[&str]) {
        let needs: serde_json::Map<_, _> = needs
            .iter()
            .map(|name| (name.to_string(), json!("1")))
            .collect();
        let manifest = json!({"name": name, "version": "1.11.0", "dependencies": needs,
            "bin": {"pi": "dist/bundle/cli.js"}});
        self.file(&format!("{at}/package.json"), &manifest.to_string());
        self.file(&format!("{at}/dist/index.js"), name);
    }

    /// Pi's own package at `at`, by its script.
    fn pi(&self, at: &str, needs: &[&str]) -> PathBuf {
        self.file(&format!("{at}/dist/bundle/chunks/a.js"), "a");
        self.package(at, find::PACKAGE, needs);
        self.file(&format!("{at}/dist/bundle/cli.js"), "cli")
    }

    fn copy(&self, cli: &Path) -> (Plan, PathBuf) {
        let plan = Plan::of(&find::package(cli).unwrap()).unwrap();
        let to = self.path("copy");
        fs::create_dir(&to).unwrap();
        plan.write(&to).unwrap();
        (plan, to)
    }
}

const PI: &str = "node_modules/@earendil-works/pi-coding-agent";

#[test]
fn a_global_package_is_copied_with_its_modules_and_without_what_nothing_loads() {
    let disk = Disk::new();
    let at = format!("prefix/lib/{PI}");
    let cli = disk.pi(&at, &["dep"]);
    disk.package(&format!("{at}/node_modules/dep"), "dep", &[]);
    disk.package("prefix/lib/node_modules/npm", "npm", &[]);
    for unused in [
        "README.md",
        "docs/rpc.txt",
        "docs/pictures/a.js",
        "examples/one.js",
        "dist/index.d.ts",
        "dist/index.js.map",
        "node_modules/dep/src/index.ts",
        "node_modules/dep/CHANGELOG.md",
        "node_modules/.bin/dep",
    ] {
        disk.file(&format!("{at}/{unused}"), "unused");
    }
    // Only a package's own folder has documents of that name. These are code.
    disk.file(&format!("{at}/dist/docs/reader.js"), "code");
    disk.file(&format!("{at}/node_modules/dep/lib/worker.node"), "code");
    let (plan, copy) = disk.copy(&cli);
    let found: Vec<_> = stamps(&copy).unwrap().into_keys().collect();
    let expected = [
        "dist/bundle/chunks/a.js",
        "dist/bundle/cli.js",
        "dist/docs/reader.js",
        "dist/index.js",
        "node_modules/dep/dist/index.js",
        "node_modules/dep/lib/worker.node",
        "node_modules/dep/package.json",
        "package.json",
    ];
    assert_eq!(found, expected.map(|file| Path::new(PI).join(file)));
    assert_eq!(plan.entry, Path::new(PI).join("dist/bundle/cli.js"));
    assert!(plan.name.starts_with("own-1.11.0-") && is_copy(&plan.name));
}

#[test]
fn packages_beside_pi_come_along_and_strangers_dont() {
    let disk = Disk::new();
    // As Pi's own installer and bun lay them out.
    let cli = disk.pi(&format!("release/{PI}"), &["@scope/dep"]);
    disk.package("release/node_modules/@scope/dep", "@scope/dep", &["deep"]);
    disk.package("release/node_modules/deep", "deep", &[]);
    disk.package("release/node_modules/stranger", "stranger", &[]);
    let (_, copy) = disk.copy(&cli);
    let modules = copy.join("node_modules");
    assert!(modules.join("deep/dist/index.js").is_file());
    assert!(modules.join("@scope/dep/package.json").is_file());
    assert!(!modules.join("stranger").exists());
}

#[test]
fn linked_packages_stay_linked_inside_the_copy() {
    let disk = Disk::new();
    // As pnpm lays them out: each package once, and a link wherever another finds it.
    let store = "global/node_modules/.pnpm";
    let cli = disk.pi(&format!("{store}/pi@1/{PI}"), &["dep"]);
    disk.package(&format!("{store}/dep@1/node_modules/dep"), "dep", &[]);
    let link = disk.path(&format!("{store}/pi@1/node_modules/dep"));
    symlink("../../dep@1/node_modules/dep", link).unwrap();
    let (plan, copy) = disk.copy(&cli);
    let link = copy.join("node_modules/.pnpm/pi@1/node_modules/dep");
    let script = fs::read_to_string(link.join("dist/index.js")).unwrap();
    assert_eq!(script, "dep");
    assert!(link.canonicalize().unwrap().starts_with(&copy));
    assert!(copy.join(&plan.entry).is_file());
}

#[test]
fn a_changed_pi_gets_another_name_and_an_unchanged_one_the_same() {
    let disk = Disk::new();
    let at = format!("prefix/lib/{PI}");
    let cli = disk.pi(&at, &["dep"]);
    let dep = format!("{at}/node_modules/dep");
    disk.package(&dep, "dep", &[]);
    let name = || Plan::of(&find::package(&cli).unwrap()).unwrap().name;
    let first = name();
    assert_eq!(name(), first);
    // Another package of the same prefix is no part of it.
    disk.package("prefix/lib/node_modules/other", "other", &[]);
    assert_eq!(name(), first);
    disk.file(
        &format!("{dep}/package.json"),
        r#"{"name":"dep","version":"2"}"#,
    );
    let updated = name();
    assert_ne!(updated, first);
    disk.file(&format!("{at}/dist/bundle/chunks/b.js"), "b");
    assert_ne!(name(), updated);

    fs::remove_dir_all(disk.path(&dep)).unwrap();
    let error = Plan::of(&find::package(&cli).unwrap()).unwrap_err();
    assert!(error.to_string().contains("it needs dep"), "{error}");
}

#[test]
fn only_the_names_of_copies_are_taken_for_one() {
    for name in ["own-1.11.0-0123456789ab", "own-1.12.0-beta.1-0123456789ab"] {
        assert!(is_copy(name), "{name}");
    }
    for name in [
        "own-1.11.0",
        "own--0123456789ab",
        "own-1.11.0-0123456",
        "my-1-0123456789ab",
    ] {
        assert!(!is_copy(name), "{name}");
    }
}
