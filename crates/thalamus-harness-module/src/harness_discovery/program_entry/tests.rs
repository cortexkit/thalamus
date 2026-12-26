use super::{opencode as program, *};
use std::os::unix::fs::symlink;

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn native(path: PathBuf) -> PathBuf {
    write(&path, b"\x7fELF and more");
    path
}

/// npm's package as it is without its install script, with `platform` as its only program.
fn npm_package(modules: &Path, name: &str, version: &str) -> (PathBuf, String) {
    let platform = Machine::this();
    let platform = format!("{name}-{}-{}", platform.system, platform.arch);
    let package = modules.join(name);
    let manifest = serde_json::json!({
        "name": name, "version": version, "optionalDependencies": {&platform: version},
    });
    write(
        &package.join("package.json"),
        manifest.to_string().as_bytes(),
    );
    write(
        &package.join("bin/opencode.exe"),
        b"echo \"Error: the postinstall script was not run.\" >&2\nexit 1\n",
    );
    (package, platform)
}

fn platform_package(modules: &Path, name: &str, version: &str) -> PathBuf {
    let package = modules.join(name);
    let manifest = serde_json::json!({"name": name, "version": version});
    write(
        &package.join("package.json"),
        manifest.to_string().as_bytes(),
    );
    native(package.join("bin/opencode"))
}

#[test]
fn a_program_is_its_own_entry_also_behind_a_link() {
    let temp = tempfile::tempdir().unwrap();
    let real = native(temp.path().join("Cellar/opencode/2.5.1/bin/opencode"));
    let link = temp.path().join("bin/opencode");
    fs::create_dir(temp.path().join("bin")).unwrap();
    symlink(&real, &link).unwrap();
    assert_eq!(program(&real), Some(real));
    assert_eq!(program(&link), Some(link));

    // A version manager's link, and one that leads nowhere.
    let manager = native(temp.path().join("mise/bin/mise"));
    for (name, target) in [("managed", manager), ("gone", temp.path().join("none"))] {
        let link = temp.path().join(name).join("opencode");
        fs::create_dir(temp.path().join(name)).unwrap();
        symlink(target, &link).unwrap();
        assert_eq!(program(&link), None, "{name}");
    }
}

#[test]
fn npm_without_its_install_script_has_the_program_in_the_platform_package() {
    let temp = tempfile::tempdir().unwrap();
    let link = temp.path().join("bin/opencode");
    fs::create_dir(temp.path().join("bin")).unwrap();
    let modules = temp.path().join("lib/node_modules");
    let (package, platform) = npm_package(&modules, "@opencode/cli", "2.6.7");
    symlink("../lib/node_modules/@opencode/cli/bin/opencode.exe", &link).unwrap();
    assert_eq!(program(&link), None, "no program was installed");

    let inside = package.canonicalize().unwrap().join("node_modules");
    let older = platform_package(&inside, &platform, "2.6.6");
    assert_eq!(program(&link), None, "left over from an earlier release");
    let nested = platform_package(&inside, &platform, "2.6.7");
    assert_eq!((older, program(&link)), (nested.clone(), Some(nested)));

    // Installed beside it, as npm does for a project and Bun always.
    fs::remove_dir_all(&inside).unwrap();
    let beside = platform_package(&modules.canonicalize().unwrap(), &platform, "2.6.7");
    assert_eq!(program(&link), Some(beside));

    // Its install script puts the program itself in the text's place.
    native(package.join("bin/opencode.exe"));
    assert_eq!(program(&link), Some(link));
}

#[test]
fn a_script_of_a_package_manager_names_the_package() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().canonicalize().unwrap();
    for (entry, script, modules, name) in [
        (
            // npm on Windows.
            "npm/opencode.cmd",
            "@ECHO off\r\nSET dp0=%~dp0\r\n\"%dp0%\\node_modules\\@opencode\\cli\\bin\\opencode.exe\"   %*\r\n",
            "npm/node_modules",
            "@opencode/cli",
        ),
        (
            // pnpm.
            "pnpm/opencode",
            "#!/bin/sh\nbasedir=$(dirname \"$0\")\nexec \"$basedir/global/5/node_modules/opencode-ai/bin/opencode.exe\"   \"$@\"\n",
            "pnpm/global/5/node_modules",
            "opencode-ai",
        ),
    ] {
        let entry = folder.join(entry);
        write(&entry, script.as_bytes());
        assert_eq!(program(&entry), None);
        let (package, platform) = npm_package(&folder.join(modules), name, "2.6.7");
        let found = platform_package(&folder.join(modules), &platform, "2.6.7");
        assert_eq!(program(&entry), Some(found));
        let own = native(package.join("bin/opencode.exe"));
        assert_eq!(program(&entry), Some(own));
    }
    let other = folder.join("mine/opencode");
    write(&other, b"#!/bin/sh\nexec \"$HOME/work/opencode/run\"\n");
    assert_eq!(program(&other), None, "it isn't run to find out");
}

#[test]
fn a_launcher_leads_to_its_program() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().canonicalize().unwrap();
    let real = native(folder.join("scoop/apps/opencode/current/opencode.exe"));
    let launcher = native(folder.join("scoop/shims/opencode.exe"));
    let shim = launcher.with_extension("shim");
    write(
        &shim,
        format!("path = \"{}\"\r\n", real.display()).as_bytes(),
    );
    assert_eq!(program(&launcher), Some(real.clone()));
    fs::remove_file(real).unwrap();
    assert_eq!(program(&launcher), None);

    let launcher = native(folder.join("bun/bin/opencode.exe"));
    write(&launcher.with_extension("bunx"), b"");
    let modules = folder.join("bun/install/global/node_modules");
    let (_, platform) = npm_package(&modules, "@opencode/cli", "2.6.7");
    let found = platform_package(&modules, &platform, "2.6.7");
    assert_eq!(program(&launcher), Some(found));
}

#[test]
fn the_platform_packages_are_tried_in_the_order_of_opencodes_install_script() {
    let names: Vec<String> = [
        "linux-x64",
        "darwin-x64",
        "linux-arm64",
        "windows-x64",
        "darwin-arm64",
        "windows-arm64",
        "linux-x64-musl",
        "linux-arm64-musl",
        "linux-x64-baseline",
        "darwin-x64-baseline",
        "windows-x64-baseline",
        "linux-x64-baseline-musl",
    ]
    .map(|end| format!("@opencode/cli-{end}"))
    .to_vec();
    let order = |system, arch, avx2, musl| {
        let machine = Machine {
            system,
            arch,
            avx2,
            musl,
        };
        machine
            .packages(names.iter())
            .into_iter()
            .map(|name| name.trim_start_matches("@opencode/cli-"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    for (found, expected) in [
        (
            order("linux", "x64", true, false),
            "linux-x64 linux-x64-baseline linux-x64-musl linux-x64-baseline-musl",
        ),
        (
            order("linux", "x64", false, true),
            "linux-x64-baseline-musl linux-x64-musl linux-x64-baseline linux-x64",
        ),
        (
            order("linux", "arm64", false, false),
            "linux-arm64 linux-arm64-musl",
        ),
        (order("darwin", "arm64", false, false), "darwin-arm64"),
        (
            order("darwin", "x64", false, false),
            "darwin-x64-baseline darwin-x64",
        ),
        (
            order("windows", "arm64", false, false),
            "windows-arm64 windows-x64-baseline windows-x64",
        ),
    ] {
        assert_eq!(found, expected);
    }
}

#[test]
fn a_claude_code_without_npms_install_script_is_the_platform_packages() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().canonicalize().unwrap();
    let script = folder.join("claude.cmd");
    write(
        &script,
        b"\"%dp0%\\node_modules\\@anthropic-ai\\claude-code\\bin\\claude.exe\"   %*\r\n",
    );
    let modules = folder.join("node_modules");
    let package = modules.join("@anthropic-ai/claude-code");
    let machine = Machine::this();
    let platform = format!(
        "@anthropic-ai/claude-code-{}-{}",
        machine.system, machine.arch
    );
    let manifest = |name: &str| {
        serde_json::json!({"name": name, "version": "2.1.358",
            "optionalDependencies": {&platform: "2.1.358"}})
        .to_string()
    };
    let name = "@anthropic-ai/claude-code";
    write(&package.join("package.json"), manifest(name).as_bytes());
    write(&package.join("bin/claude.exe"), b"echo not installed");
    assert_eq!(claude_code(&script), None);
    let inside = package.join("node_modules").join(&platform);
    write(&inside.join("package.json"), manifest(&platform).as_bytes());
    let program = native(inside.join("claude"));
    assert_eq!(claude_code(&script), Some(program));
}
