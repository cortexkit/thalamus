use cortexkit_doctor::{CheckOutput, FixOutput, FixResult, LogSource, ModuleId};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::SystemTime;

const MODULE: &str = "thalamus-harness";

fn doctor(program: &Path, args: &[&str], data: &Path, config: &Path) -> Output {
    Command::new(program)
        .env_clear()
        .env("XDG_DATA_HOME", data)
        .env("XDG_CONFIG_HOME", config)
        .arg("doctor")
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn help_wins_before_usage_validation_and_usage_errors_only_use_stderr() {
    let program = super::staged_harness();
    let program_name = program.file_name().unwrap().to_string_lossy();
    let temp = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| doctor(&program, args, Path::new("relative"), temp.path());
    for (args, level) in [
        (&["--help"][..], "<manifest|check|fix>"),
        (&["manifest", "extra", "-h"][..], "manifest"),
        (&["check", "extra", "--help"][..], "check"),
        (&["fix", "id", "--digest", "-h"][..], "fix"),
    ] {
        let output = run(args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(String::from_utf8_lossy(&output.stdout)
            .starts_with(&format!("Usage: {program_name} doctor {level}")));
        assert!(output.stderr.is_empty());
    }
    for (args, level) in [
        (&["check"][..], " check"),
        (&["check", "--json", "--bogus"][..], " check"),
        (&["fix", "id", "--digest", "bad"][..], " fix"),
        (&["manifest", "extra"][..], " manifest"),
        (&["bogus"][..], ""),
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(stderr.lines().count(), 1);
        assert!(
            stderr.ends_with(&format!(
                "run \"{program_name} doctor{level} --help\" for usage\n"
            )),
            "{stderr:?}"
        );
    }
    assert!(fs::read_dir(temp.path()).unwrap().next().is_none());
}

#[test]
fn check_and_full_check_do_not_change_bytes_mtime_or_sqlite_sidecars() {
    let program = super::staged_harness();
    let temp = tempfile::tempdir().unwrap();
    // Characters that a SQLite URI must escape. Windows allows no `?` in a file name.
    let data = temp
        .path()
        .join(if cfg!(windows) { "data #%" } else { "data #?%" });
    let config = temp.path().join("config");
    seed(&data, &config).unwrap();
    let before = snapshot(temp.path());
    for args in [&["check", "--json"][..], &["check", "--full", "--json"][..]] {
        let output = doctor(&program, args, &data, &config);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let check = CheckOutput::decode(&output.stdout).unwrap();
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout.last(), Some(&b'\n'));
        let ids = check
            .findings()
            .iter()
            .map(|finding| finding.id().as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["store.schema_ahead"]);
        assert_eq!(snapshot(temp.path()), before);
        let store = data.join("cortexkit").join(MODULE);
        for sidecar in ["store.db-wal", "store.db-shm"] {
            assert!(!store.join(sidecar).exists());
        }
    }
    let digest = format!("sha256:{}", "0".repeat(64));
    let refusal = doctor(
        &program,
        &["fix", "store.schema_ahead", "--digest", &digest],
        &data,
        &config,
    );
    assert!(refusal.status.success());
    let refusal = FixOutput::decode(&refusal.stdout).unwrap();
    assert_eq!(refusal.result(), FixResult::Refused);
    assert_eq!(refusal.code(), Some("plan_changed"));
    assert_eq!(snapshot(temp.path()), before);
}

#[test]
fn fresh_homes_report_only_that_nothing_is_set_up_yet() {
    let program = super::staged_harness();
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let config = home.join("config");
    let data = home.join("data");
    fs::create_dir_all(config.join("cortexkit")).unwrap();
    fs::write(
        config.join("cortexkit/thalamus-harness.jsonc"),
        r#"{"opencode2":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    )
    .unwrap();
    let override_path = home.join("ignored-deployment.json");
    fs::write(&override_path, br#"{"format":2}"#).unwrap();
    let output = Command::new(&program)
        .env_clear()
        .env("XDG_DATA_HOME", &data)
        .env("XDG_CONFIG_HOME", &config)
        .env("THALAMUS_HARNESS_CONFIG", &override_path)
        .args(["doctor", "check", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let check = CheckOutput::decode(&output.stdout).unwrap();
    let ids = check
        .findings()
        .iter()
        .map(|finding| finding.id().as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["store.missing", "deployment.none"]);
    assert!(!data.exists());
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, (SystemTime, Option<Vec<u8>>)> {
    fn visit(path: &Path, out: &mut BTreeMap<PathBuf, (SystemTime, Option<Vec<u8>>)>) {
        let meta = fs::symlink_metadata(path).unwrap();
        let bytes = meta.is_file().then(|| fs::read(path).unwrap());
        out.insert(path.to_path_buf(), (meta.modified().unwrap(), bytes));
        if meta.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                visit(&entry.unwrap().path(), out);
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(root, &mut result);
    result
}

fn seed(data: &Path, config: &Path) -> io::Result<()> {
    let root = data.join("cortexkit").join(MODULE);
    fs::create_dir_all(config.join("cortexkit"))?;
    fs::create_dir_all(&root)?;
    fs::write(
        config.join("cortexkit/thalamus-harness.jsonc"),
        r#"{"opencode2":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    )?;
    fs::write(root.join("config.json"), br#"{"format":2}"#)?;
    let path = root.join("store.db");
    let db = rusqlite::Connection::open(&path).map_err(io::Error::other)?;
    db.execute_batch("PRAGMA journal_mode=WAL;
        CREATE TABLE cortexkit_schema_version (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL);
        INSERT INTO cortexkit_schema_version VALUES ('thalamus', 100000);").map_err(io::Error::other)?;
    db.close().map_err(|(_, error)| io::Error::other(error))?;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(86_400))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

struct DoctorAdapter(PathBuf);

impl Adapter for DoctorAdapter {
    fn program(&self) -> &Path {
        &self.0
    }

    fn seed(&mut self, data: &Path, config: &Path) -> io::Result<()> {
        seed(data, config)
    }
}

#[test]
fn conforms_to_doctor_v1_without_offering_fixes() {
    let results = cortexkit_doctor_conformance::run(&mut DoctorAdapter(super::staged_harness()));
    let mut passes = 0;
    let mut skips = 0;
    for result in results {
        println!("{}: {:?}", result.name, result.outcome);
        match result.outcome {
            Outcome::Passed => passes += 1,
            Outcome::Skipped { .. } if result.name.starts_with("fix.") => skips += 1,
            outcome => panic!("{}: {outcome:?}", result.name),
        }
    }
    assert_eq!((passes, skips), (6, 5));
}

#[test]
fn manifest_matches_templates_in_the_crate() {
    use cortexkit_log_manifest::{generate, ManifestMetadata};

    let metadata = ManifestMetadata::new(
        ModuleId::new(MODULE).unwrap(),
        "https://github.com/cortexkit/thalamus",
        vec![LogSource::new("logs/thalamus-harness.*.log").unwrap()],
    );
    let (manifest, _) = generate(env!("CARGO_MANIFEST_DIR"), &metadata).unwrap();
    assert_eq!(
        manifest.to_canonical_bytes().unwrap(),
        include_bytes!("../../doctor-manifest.json")
    );
}
