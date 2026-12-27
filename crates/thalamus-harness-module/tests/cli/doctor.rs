use cortexkit_doctor::{CheckOutput, FixOutput, FixResult, LogSource, ModuleId};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::SystemTime;

const MODULE: &str = "thalamus-harness";

fn doctor(program: &Path, args: &[&str], data: &Path, config: &Path) -> Output {
    doctor_command(program, args, data, config)
        .output()
        .unwrap()
}

fn doctor_command(program: &Path, args: &[&str], data: &Path, config: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .env("XDG_DATA_HOME", data)
        .env("XDG_CONFIG_HOME", config)
        .arg("doctor")
        .args(args);
    command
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
fn stopped_store_is_checked_through_its_wal_without_changing_files() {
    use rusqlite::{config::DbConfig, Connection};

    let program = super::staged_harness();
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data");
    let config = temp.path().join("config");
    seed(&data, &config).unwrap();
    let root = data.join("cortexkit").join(MODULE);
    let path = root.join("store.db");
    let db = Connection::open(&path).unwrap();
    // Leave the only evidence of a newer schema in the WAL of a stopped writer.
    db.execute_batch("DELETE FROM cortexkit_schema_version; PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    db.execute(
        "INSERT INTO cortexkit_schema_version VALUES ('thalamus', 100000)",
        [],
    )
    .unwrap();
    db.close().unwrap();
    fs::write(root.join("default.lease"), []).unwrap();
    let shm = root.join("store.db-shm");
    assert!(shm.is_file());
    assert!(fs::metadata(root.join("store.db-wal")).unwrap().len() > 32);
    let args = &["check", "--json"];
    let before = snapshot(temp.path());
    let opted_in = |capability| {
        let output = doctor_command(&program, args, &data, &config)
            .env("CORTEXKIT_DOCTOR_READS", capability)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        output.stdout
    };
    let old = doctor(&program, args, &data, &config);
    assert!(old.status.success(), "{old:?}");
    let old_check = CheckOutput::decode(&old.stdout).unwrap();
    let [finding] = old_check.findings() else {
        panic!("{old_check:?}")
    };
    assert_eq!(finding.id().as_str(), "store.schema_ahead");
    assert!(finding.causes().is_empty());
    assert_eq!(old.stdout, opted_in("finding-extras/v1,causes/v10"));
    let localized = opted_in("causes/v1");
    let new_check = CheckOutput::decode(&localized).unwrap();
    let [cause] = new_check.findings()[0].causes() else {
        panic!("{new_check:?}")
    };
    assert_eq!(
        cause.to_json_value(),
        serde_json::json!({
            "module":"cortexkit-store", "code":"database_newer", "group":"update",
            "values":{"module":{"id":MODULE}}
        })
    );
    assert_eq!(snapshot(temp.path()), before);

    fs::remove_file(shm).unwrap();
    let before = snapshot(temp.path());
    let not_checked = CheckOutput::decode(&opted_in("causes/v1")).unwrap();
    let [finding] = not_checked.findings() else {
        panic!("{not_checked:?}")
    };
    assert_eq!(finding.id().as_str(), "store.not_checked");
    let [cause] = finding.causes() else {
        panic!("{finding:?}")
    };
    let cause = cause.to_json_value();
    assert_eq!(
        cause,
        serde_json::json!({"module":"cortexkit-doctor", "code":"not_checked_needs_start", "group":"other"})
    );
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

type Snapshot = BTreeMap<PathBuf, (SystemTime, u64, Option<[u8; 32]>)>;

fn snapshot(root: &Path) -> Snapshot {
    fn visit(path: &Path, out: &mut Snapshot) {
        let meta = fs::symlink_metadata(path).unwrap();
        let digest = meta
            .is_file()
            .then(|| Sha256::digest(fs::read(path).unwrap()).into());
        out.insert(
            path.to_path_buf(),
            (meta.modified().unwrap(), meta.len(), digest),
        );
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
    assert_eq!((passes, skips), (7, 5));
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
