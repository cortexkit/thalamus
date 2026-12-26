use std::os::unix::fs::symlink;

use serde_json::json;

use super::*;

/// npm's launchers for Windows and for a shell there, as npm 11 writes them.
const NPM_CMD: &str = "@ECHO off\r\nGOTO start\r\n:find_dp0\r\nSET dp0=%~dp0\r\nEXIT /b\r\n:start\r\nSETLOCAL\r\nCALL :find_dp0\r\n\r\nIF EXIST \"%dp0%\\node.exe\" (\r\n  SET \"_prog=%dp0%\\node.exe\"\r\n) ELSE (\r\n  SET \"_prog=node\"\r\n  SET PATHEXT=%PATHEXT:;.JS;=;%\r\n)\r\n\r\nendLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & \"%_prog%\"  \"%dp0%\\node_modules\\@earendil-works\\pi-coding-agent\\dist\\bundle\\cli.js\" %*\r\n";
/// The launcher of Pi's own installer, shortened to what tells it apart.
const INSTALLERS: &str = "#!/bin/sh\npi_bin_dir=${pi_launcher%/*}\npi_agent_dir=${pi_bin_dir%/*}\npi_current_file=$pi_agent_dir/install/current-version\nexec \"$pi_release_bin\" \"$@\"\n";

struct Home(tempfile::TempDir);

impl Home {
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

    /// Pi's package in `modules`, a `node_modules` folder.
    fn package(&self, modules: &str, version: &str) -> PathBuf {
        let folder = format!("{modules}/{PACKAGE}");
        let manifest = json!({"name": PACKAGE, "version": version, "type": "module",
            "bin": {"pi": "dist/bundle/cli.js"}, "engines": {"node": ">=22.19.0"}});
        self.file(&format!("{folder}/package.json"), &manifest.to_string());
        self.file(
            &format!("{folder}/dist/bundle/cli.js"),
            "#!/usr/bin/env node\n",
        );
        self.path(&folder)
    }

    fn link(&self, at: &str, to: &Path) -> PathBuf {
        let path = self.path(at);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        symlink(to, &path).unwrap();
        path
    }

    fn search<'a>(&self, platform: SearchPlatform, home: &'a Path) -> SearchPaths<'a> {
        SearchPaths {
            platform,
            path_dirs: &[],
            home: Some(home),
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: &[],
            login_dirs: &[],
        }
    }
}

#[test]
fn npms_link_leads_to_the_package_and_to_the_node_of_its_prefix() {
    let home = Home::new();
    let folder = home.package("prefix/lib/node_modules", "1.11.0");
    let cli = folder.join("dist/bundle/cli.js");
    home.link("prefix/bin/pi", &cli);
    let pi = home.link("person/.local/bin/pi", &home.path("prefix/bin/pi"));
    let found = package(&pi).unwrap();
    assert_eq!((&found.folder, &found.entry), (&folder, &cli));
    assert_eq!(found.version, "1.11.0");
    assert!(found.refusal().is_none());
    let person = home.path("person");
    let everybodys = [home.path("everybody/bin")];
    let search = SearchPaths {
        shared_dirs: &everybodys,
        ..home.search(SearchPlatform::Unix, &person)
    };
    let nodes = found.nodes(&pi, &search);
    assert_eq!(
        nodes[..2],
        [home.path("prefix/bin/node"), person.join(".local/bin/node")]
    );
    assert!(nodes.contains(&everybodys[0].join("node")));
    assert!(found.runs_on("v24.1.0") && !found.runs_on("v22.18.0"));
}

#[test]
fn the_installers_script_leads_to_its_current_release_and_its_own_node() {
    let home = Home::new();
    let agent = "person/.pi/agent";
    let launcher = home.file(&format!("{agent}/bin/pi"), INSTALLERS);
    home.file(&format!("{agent}/install/current-version"), "1.10.0\n");
    let old = home.package(
        &format!("{agent}/install/releases/1.10.0/node_modules"),
        "1.10.0",
    );
    let new = home.package(
        &format!("{agent}/install/releases/1.11.0/node_modules"),
        "1.11.0",
    );
    assert_eq!(package(&launcher).unwrap().folder, old);
    // `pi update` puts a release beside the last one and then names it here.
    home.file(&format!("{agent}/install/current-version"), "1.11.0\n");
    let linked = home.link("person/.local/bin/pi", &launcher);
    let found = package(&linked).unwrap();
    assert_eq!((&found.folder, &*found.version), (&new, "1.11.0"));

    let person = home.path("person");
    let mut search = home.search(SearchPlatform::Unix, &person);
    let own = person.join(".local/share/pi-node/current/bin/node");
    assert_eq!(found.nodes(&linked, &search)[0], own);
    let data = home.path("data");
    search.data_home = Some(&data);
    let own = data.join("pi-node/current/bin/node");
    assert_eq!(found.nodes(&linked, &search)[0], own);

    home.file(
        &format!("{agent}/install/current-version"),
        "../../outside\n",
    );
    let why = package(&launcher).unwrap_err().reason;
    assert!(why.contains("names no version of Pi"), "{why}");
}

#[test]
fn windows_launchers_lead_to_the_package_without_being_run() {
    let home = Home::new();
    let folder = home.package("roaming/npm/node_modules", "1.11.0");
    let pi = home.file("roaming/npm/pi.cmd", NPM_CMD);
    let found = package(&pi).unwrap();
    assert_eq!(found.folder, folder);
    let (person, local, files) = (home.path("p"), home.path("local"), home.path("files"));
    let search = SearchPaths {
        local_app_data: Some(&local),
        program_files: Some(&files),
        ..home.search(SearchPlatform::Windows, &person)
    };
    let nodes = found.nodes(&pi, &search);
    assert_eq!(nodes[0], home.path("roaming/npm/node.exe"));
    assert!(nodes.contains(&files.join("nodejs/node.exe")));

    // Pi's installer for Windows writes the same folders as the one for the others.
    let launcher = home.file(
        "p/.pi/agent/bin/pi.cmd",
        "@echo off\r\n\"%node%\" pi-launcher.js\r\n",
    );
    home.file("p/.pi/agent/install/current-version", "1.11.0");
    let release = home.package("p/.pi/agent/install/releases/1.11.0/node_modules", "1.11.0");
    let found = package(&launcher).unwrap();
    assert_eq!(found.folder, release);
    assert_eq!(
        found.nodes(&launcher, &search)[0],
        local.join("pi-node/current/node.exe")
    );

    let bun = home.package("p/.bun/install/global/node_modules", "1.10.0");
    let pi = home.file("p/.bun/bin/pi.exe", "MZ\0\0");
    home.file("p/.bun/bin/pi.bunx", "");
    assert_eq!(package(&pi).unwrap().folder, bun);
}

#[test]
fn a_shell_launcher_by_another_package_manager_leads_to_the_package() {
    let home = Home::new();
    let folder = home.package("pnpm/global/5/node_modules", "1.11.0");
    let pi = home.file(
        "pnpm/pi",
        "#!/bin/sh\nbasedir=$(dirname \"$(echo \"$0\" | sed -e 's,\\\\,/,g')\")\nexec node  \"$basedir/global/5/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js\" \"$@\"\n",
    );
    assert_eq!(package(&pi).unwrap().folder, folder);
}

#[test]
fn a_pi_that_cant_be_used_says_why() {
    let home = Home::new();
    let program = home.file("one/pi", "\x7fELF\x02\x01\x01\0\0");
    let why = package(&program).unwrap_err().reason;
    assert!(
        why.contains("one finished program") && why.contains(INSTALL),
        "{why}"
    );
    let other = home.file("two/pi", "#!/bin/sh\necho 3.14159\n");
    let why = package(&other).unwrap_err().reason;
    assert!(why.contains("leads to no Pi package"), "{why}");
    let gone = home.link("three/pi", &home.path("nowhere"));
    assert!(package(&gone).is_err());

    let folder = home.package("four/lib/node_modules", "1.5.2");
    let old = home.link("four/bin/pi", &folder.join("dist/bundle/cli.js"));
    assert_eq!(
        package(&old).unwrap().refusal().unwrap().reason,
        "Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer."
    );
    fs::remove_file(folder.join("package.json")).unwrap();
    let why = package(&old).unwrap_err().reason;
    assert!(why.contains("leads to no Pi package"), "{why}");
}

#[test]
fn a_missing_and_a_too_old_node_are_named() {
    let home = Home::new();
    let folder = home.package("lib/node_modules", "1.11.0");
    let pi = home.link("bin/pi", &folder.join("dist/bundle/cli.js"));
    let found = package(&pi).unwrap();
    assert_eq!(
        found.without_node(Some("v20.1.0")).reason,
        "Pi 1.11.0 needs Node.js 22.19.0 or newer, and this computer has Node.js 20.1.0."
    );
    assert_eq!(
        found.without_node(None).reason,
        "Pi 1.11.0 needs Node.js 22.19.0 or newer, and no Node.js was found on this computer."
    );
}

#[test]
fn nodes_folder_is_the_real_one_unless_its_program_has_another_name_there() {
    let home = Home::new();
    let node = home.file("cellar/24.1.0/bin/node", "");
    let linked = home.link("opt/bin/node", &node);
    assert_eq!(node_folder(&linked).unwrap(), node.parent().unwrap());
    let named = home.file("usr/lib/node24", "");
    let linked = home.link("usr/bin/node", &named);
    assert_eq!(node_folder(&linked).unwrap(), home.path("usr/bin"));
    let odd = home.file("a:b/node", "");
    assert_eq!(node_folder(&odd), None);
}
