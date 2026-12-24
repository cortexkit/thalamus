use super::*;

pub(super) fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "pin-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A deploy renames a new build over the installed file. The pinned file must keep
/// the build the module started as, and pinning a later build removes the earlier
/// one's file.
#[test]
fn a_pinned_executable_survives_a_deploy_replacing_the_installed_file() {
    let root = scratch("deploy");
    let installed = root.join("ck-thalamus-harness");
    std::fs::write(&installed, b"build one").unwrap();
    let pins = root.join("host-supervisor");
    let pinned = pin_executable(
        &installed,
        &pins,
        "thalamus-host-supervisor/2:aaa:clean",
        &|_| false,
    )
    .unwrap();
    assert_eq!(
        pinned,
        pins.join(if cfg!(windows) {
            "thalamus-host-supervisor-2-aaa-clean.exe"
        } else {
            "thalamus-host-supervisor-2-aaa-clean"
        })
    );

    let staged = root.join("staged");
    std::fs::write(&staged, b"build two").unwrap();
    std::fs::rename(&staged, &installed).unwrap();
    assert_eq!(std::fs::read(&pinned).unwrap(), b"build one");

    let next = pin_executable(
        &installed,
        &pins,
        "thalamus-host-supervisor/2:bbb:clean",
        &|_| false,
    )
    .unwrap();
    assert_eq!(std::fs::read(&next).unwrap(), b"build two");
    let left: Vec<_> = std::fs::read_dir(&pins)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(
        left,
        vec![std::ffi::OsString::from(if cfg!(windows) {
            "thalamus-host-supervisor-2-bbb-clean.exe"
        } else {
            "thalamus-host-supervisor-2-bbb-clean"
        })]
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A pinned file some earlier build's holder or keeper may still run from stays when a
/// later build pins itself; only the files no one asks to keep go.
#[test]
fn pinning_keeps_every_file_a_running_holder_or_keeper_may_use() {
    let root = scratch("keep");
    let installed = root.join("ck-thalamus-harness");
    let pins = root.join("host-supervisor");
    // Each build is deployed as a deploy does it, renamed over the installed file, so
    // a pinned link keeps the build it was made from.
    let deploy = |bytes: &[u8]| {
        let staged = root.join("staged");
        std::fs::write(&staged, bytes).unwrap();
        std::fs::rename(&staged, &installed).unwrap();
    };
    deploy(b"build one");
    let one = pin_executable(&installed, &pins, "one", &|_| false).unwrap();
    deploy(b"build two");
    let two = pin_executable(&installed, &pins, "two", &|_| false).unwrap();
    assert!(!one.exists(), "nothing asked to keep build one's file");
    deploy(b"build three");
    let kept = two.clone();
    let three = pin_executable(&installed, &pins, "three", &|path| path == kept).unwrap();
    assert_eq!(std::fs::read(&two).unwrap(), b"build two");
    assert_eq!(std::fs::read(&three).unwrap(), b"build three");
    let _ = std::fs::remove_dir_all(&root);
}

/// macOS may name a file with two links by either path, and finds no app around it then.
#[cfg(target_os = "macos")]
#[test]
fn a_pinned_executable_is_no_link_to_the_installed_file() {
    use std::os::unix::fs::MetadataExt;
    let root = scratch("link");
    let installed = root.join("ck-thalamus-harness");
    fs::write(&installed, b"build one").unwrap();
    let pinned = pin_executable(&installed, &root.join("pins"), "one", &|_| false).unwrap();
    assert_eq!(fs::metadata(&installed).unwrap().nlink(), 1);
    assert_eq!(fs::metadata(&pinned).unwrap().nlink(), 1);
    let _ = fs::remove_dir_all(&root);
}

/// A program in an app folder is started by a link outside it. Its copy has the whole folder
/// under the name it has, a later start of the same build uses it again, and it stays for a
/// holder of that build when the next one is pinned.
#[cfg(unix)]
#[test]
fn a_program_in_an_app_folder_is_pinned_with_the_folder() {
    use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
    let root = scratch("app");
    let app = root.join("apps/thalamus-harness/Third-Party Harnesses.app");
    let program = app.join("Contents/MacOS/ck-thalamus-harness");
    let build = |bytes: &[u8]| {
        let _ = fs::remove_dir_all(&app);
        fs::create_dir_all(program.parent().unwrap()).unwrap();
        fs::create_dir_all(app.join("Contents/_CodeSignature")).unwrap();
        fs::write(&program, bytes).unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(app.join("Contents/Info.plist"), b"name").unwrap();
        fs::write(app.join("Contents/_CodeSignature/CodeResources"), bytes).unwrap();
        symlink("Info.plist", app.join("Contents/linked")).unwrap();
    };
    build(b"build one");
    fs::create_dir(root.join("bin")).unwrap();
    let started = root.join("bin/ck-thalamus-harness");
    symlink(&program, &started).unwrap();
    let pins = root.join("host-supervisor");

    let one = pin_executable(&started, &pins, "one", &|_| false).unwrap();
    let copied = pins.join("one-app/Third-Party Harnesses.app");
    assert_eq!(one, copied.join("Contents/MacOS/ck-thalamus-harness"));
    assert_eq!(app_folder(&one), Some(&*copied));
    assert!(same_tree(&app, &copied).unwrap());

    let inode = fs::metadata(&one).unwrap().ino();
    assert_eq!(
        pin_executable(&started, &pins, "one", &|_| false).unwrap(),
        one
    );
    assert_eq!(fs::metadata(&one).unwrap().ino(), inode, "used again");

    // The same build name with other contents, as a development build may have.
    build(b"build one, changed");
    assert_eq!(
        pin_executable(&started, &pins, "one", &|_| false).unwrap(),
        one
    );
    assert_eq!(fs::read(&one).unwrap(), b"build one, changed");

    build(b"build two");
    let kept = pins.join("one-app");
    let two = pin_executable(&started, &pins, "two", &|path| path == kept).unwrap();
    assert_eq!(fs::read(&one).unwrap(), b"build one, changed");
    assert_eq!(fs::read(&two).unwrap(), b"build two");
    let names = || {
        let mut names: Vec<_> = fs::read_dir(&pins)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(), ["one-app", "two-app"]);
    build(b"build three");
    pin_executable(&started, &pins, "three", &|_| false).unwrap();
    assert_eq!(names(), ["three-app"]);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn only_a_program_at_an_apps_place_for_it_lies_in_an_app() {
    for (program, app) in [
        ("/a/X.app/Contents/MacOS/x", Some("/a/X.app")),
        ("/a/X.app/Contents/Resources/x", None),
        ("/a/X/Contents/MacOS/x", None),
        ("/a/X.app/x", None),
        ("x", None),
    ] {
        assert_eq!(
            app_folder(Path::new(program)),
            app.map(Path::new),
            "{program}"
        );
    }
}

#[cfg(windows)]
mod windows;
