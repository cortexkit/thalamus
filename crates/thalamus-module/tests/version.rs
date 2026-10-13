//! `--version` is what the placement script warm-runs on every placed binary, so it
//! must answer before the module touches anything, and its commit must be the one the
//! binary was built from.
use std::{fs, path::Path, process::Command};

use cortexkit_test_support::ckdev_binary;

fn files_below(path: &Path) -> Vec<std::path::PathBuf> {
    if !path.exists() {
        return Vec::new();
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files.extend(files_below(&entry.path()));
        } else {
            files.push(entry.path());
        }
    }
    files
}

fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    fs::create_dir_all(path)?;
    Ok(())
}

#[test]
fn version_is_side_effect_free_and_reports_the_build_commit_state() {
    let scratch = thalamus_core::test_scratch_dir("version");
    let home = scratch.join("home");
    let data = scratch.join("data");
    create_private_dir_all(&home).unwrap();
    create_private_dir_all(&data).unwrap();
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    let output = Command::new(binary)
        .arg("--version")
        .env("HOME", &home)
        .env("XDG_DATA_HOME", &data)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        output.stderr.is_empty(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<_> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "stdout: {stdout:?}");
    let tree_clean = Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=no"])
        .output()
        .unwrap()
        .stdout
        .is_empty();
    if tree_clean {
        let revision = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        assert_eq!(
            lines[0],
            format!(
                "ck-thalamus {} (commit {})",
                env!("CARGO_PKG_VERSION"),
                revision.trim()
            )
        );
    } else {
        assert!(lines[0].contains("(dirty)"), "version line: {}", lines[0]);
    }
    assert!(files_below(&home).is_empty());
    assert!(files_below(&data).is_empty());
    fs::remove_dir_all(scratch).unwrap();
}
