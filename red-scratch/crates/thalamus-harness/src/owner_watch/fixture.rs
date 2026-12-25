use std::fs::{self, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

static EXECUTABLE: OnceLock<Result<PathBuf, String>> = OnceLock::new();

pub(super) fn executable() -> io::Result<PathBuf> {
    if let Some(explicit) = std::env::var_os("THALAMUS_TEST_HOST_SUPERVISOR") {
        return fs::canonicalize(&explicit)
            .and_then(|path| {
                if path.is_file() {
                    Ok(path)
                } else {
                    Err(io::Error::other("explicit path is not a file"))
                }
            })
            .map_err(|error| {
                io::Error::other(format!(
                    "host_supervisor_fixture_unavailable: {}: {error}",
                    PathBuf::from(explicit).display()
                ))
            });
    }
    EXECUTABLE
        .get_or_init(build)
        .clone()
        .map_err(io::Error::other)
}

fn hash_sources(path: &Path, hash: &mut impl Hasher) -> io::Result<()> {
    if path.is_dir() {
        let mut entries = fs::read_dir(path)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort();
        for entry in entries {
            hash_sources(&entry, hash)?;
        }
    } else {
        path.hash(hash);
        fs::read(path)?.hash(hash);
    }
    Ok(())
}

fn build() -> Result<PathBuf, String> {
    build_inner().map_err(|error| format!("host_supervisor_fixture_build_failed: {error}"))
}

fn build_inner() -> io::Result<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let cargo = std::env::var_os("CARGO").ok_or_else(|| {
        io::Error::other(
            "CARGO is not set; supply THALAMUS_TEST_HOST_SUPERVISOR or run through cargo",
        )
    })?;
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target"));
    let target = if target.is_absolute() {
        target
    } else {
        root.join(target)
    };
    let target = target.join("host-supervisor-fixture");
    fs::create_dir_all(&target)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(target.join("build.lock"))?;
    // All test binaries share this lock and content stamp. They do not each
    // start a second Cargo graph while another test is building the fixture.
    while unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return Err(io::Error::last_os_error());
        }
    }
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    cargo.hash(&mut hash);
    std::env::var_os("RUSTUP_TOOLCHAIN").hash(&mut hash);
    hash_sources(&root.join("Cargo.lock"), &mut hash)?;
    hash_sources(&root.join("Cargo.toml"), &mut hash)?;
    hash_sources(
        &root.join("crates/thalamus-host-supervisor/Cargo.toml"),
        &mut hash,
    )?;
    hash_sources(&root.join("crates/thalamus-host-supervisor/src"), &mut hash)?;
    let fingerprint = format!("{:016x}\n", hash.finish());
    let binary = target.join("debug/ckdev-host-supervisor");
    let stamp = target.join("source.stamp");
    if binary.is_file() && fs::read_to_string(&stamp).ok().as_deref() == Some(&fingerprint) {
        return Ok(binary);
    }
    let output = Command::new(cargo)
        .arg("build")
        .arg("--locked")
        .arg("--offline")
        .arg("--manifest-path")
        .arg(root.join("Cargo.toml"))
        .args([
            "-p",
            "thalamus-host-supervisor",
            "--features",
            "test-support",
            "--bin",
            "ckdev-host-supervisor",
            "--target-dir",
        ])
        .arg(&target)
        .env("RUSTC_WRAPPER", "")
        .env("CARGO_BUILD_RUSTC_WRAPPER", "")
        .output()?;
    if !output.status.success() || !binary.is_file() {
        return Err(io::Error::other(format!(
            "cargo exited {}; stderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    fs::write(&stamp, fingerprint)?;
    drop(lock);
    Ok(binary)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_build_is_cached() {
        let first = std::time::Instant::now();
        let binary = executable().unwrap();
        let first_time = first.elapsed();
        let second = std::time::Instant::now();
        assert_eq!(executable().unwrap(), binary);
        eprintln!(
            "HOST_SUPERVISOR_FIXTURE first_ms={} cached_us={} binary={}",
            first_time.as_millis(),
            second.elapsed().as_micros(),
            binary.display()
        );
        assert!(binary.is_file());
    }

    #[test]
    fn fixture_build_failure_is_named_with_stderr() {
        let target = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"));
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "owner_watch::unix::fixture::tests::fixture_build_is_cached",
                "--nocapture",
            ])
            .env_remove("THALAMUS_TEST_HOST_SUPERVISOR")
            .env("CARGO", "/bin/sh")
            .env(
                "CARGO_TARGET_DIR",
                target.join("supervisor-named-failure-proof"),
            )
            .output()
            .unwrap();
        let diagnostic = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !output.status.success(),
            "a failed fixture build silently passed"
        );
        assert!(
            diagnostic.contains("host_supervisor_fixture_build_failed")
                && diagnostic.contains("stderr:"),
            "{diagnostic}"
        );
    }

    #[test]
    fn explicit_fixture_path_skips_the_build() {
        let binary = executable().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "owner_watch::unix::fixture::tests::fixture_build_is_cached",
                "--nocapture",
            ])
            .env("CARGO", "/bin/sh")
            .env("THALAMUS_TEST_HOST_SUPERVISOR", binary)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "explicit fixture path unexpectedly ran Cargo: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
