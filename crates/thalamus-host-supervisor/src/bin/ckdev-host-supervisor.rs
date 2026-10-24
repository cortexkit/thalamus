fn main() {
    match thalamus_host_supervisor::supervisor_entry(
        &thalamus_host_supervisor::fixture_build_identity(),
    ) {
        Some(code) => std::process::exit(code),
        None => {
            #[cfg(target_os = "linux")]
            if std::env::args_os().nth(1).as_deref()
                == Some(std::ffi::OsStr::new("--test-reexec-after-deploy"))
            {
                if let Err(error) = reexec_after_deploy() {
                    eprintln!("test_reexec_owner_failed: {error}");
                    std::process::exit(1);
                }
                return;
            }
            eprintln!("host_supervisor_missing_mode: this is a test-only supervisor entry");
            std::process::exit(2);
        }
    }
}

#[cfg(target_os = "linux")]
fn reexec_after_deploy() -> std::io::Result<()> {
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    use thalamus_host_supervisor::{Environment, PreparedWatch};
    let paths: Vec<PathBuf> = std::env::args_os().skip(2).map(PathBuf::from).collect();
    if paths.len() != 3 {
        return Err(std::io::Error::other(
            "expected ready, trigger and host marker paths",
        ));
    }
    std::fs::write(&paths[0], "ready")?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !paths[1].exists() {
        if Instant::now() >= deadline {
            return Err(std::io::Error::other("test deploy trigger did not arrive"));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            "trap '' TERM; printf started > \"$1\"; exec /bin/sleep 8",
            "host",
        ])
        .arg(&paths[2])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let executable = thalamus_host_supervisor::self_executable()?;
    let identity = thalamus_host_supervisor::module_build_identity()?;
    let prepared = PreparedWatch::install(
        &mut command,
        &executable,
        identity,
        &[],
        Environment::Inherit,
    )?;
    let supervisor = command.spawn()?;
    let (mut watch, _) = prepared.finish(supervisor)?;
    watch.start()?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !paths[2].exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    watch.close_owner();
    watch.wait_supervisor()?;
    if !paths[2].exists() {
        return Err(std::io::Error::other("test host did not start"));
    }
    Ok(())
}
