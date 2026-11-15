use super::write_executable;
use std::process::Command;

#[test]
fn executable_writer_preserves_bytes_and_literal_paths() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("fixture ' $HOME ; literal");
    let bytes = b"#!/bin/sh\n# \xff\nexit 0\n";
    write_executable(&path, bytes.as_slice()).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert!(Command::new(&path).status().unwrap().success());
    let copy = root.path().join("copy");
    write_executable(&copy, std::fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(std::fs::read(&copy).unwrap(), bytes);
    assert!(Command::new(&copy).status().unwrap().success());
}

#[test]
fn executable_writer_errors_name_the_target() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("missing-parent/fixture");
    let error = write_executable(&path, b"#!/bin/sh\nexit 0\n".as_slice()).unwrap_err();
    assert!(error.to_string().contains(&path.display().to_string()));
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "five-minute concurrent fork/exec stress proof; run explicitly on Linux"]
fn executable_writer_survives_concurrent_fork_exec_stress() {
    use std::os::unix::process::CommandExt;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    let root = tempfile::tempdir().unwrap();
    let deadline = Instant::now() + Duration::from_secs(300);
    let stop = AtomicBool::new(false);
    let executions = AtomicU64::new(0);
    let forks = AtomicU64::new(0);
    let busy = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
                    let mut command = Command::new("/bin/true");
                    // Keep the fork-to-exec interval observable without sleeps. Only
                    // async-signal-safe syscalls run in the forked child.
                    unsafe {
                        command.pre_exec(|| {
                            for _ in 0..1000 {
                                libc::sched_yield();
                            }
                            Ok(())
                        });
                    }
                    assert!(command.status().unwrap().success());
                    forks.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        for index in 0..4 {
            let path = root.path().join(format!("standin-{index}"));
            let (stop, executions, busy) = (&stop, &executions, &busy);
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
                    write_executable(&path, b"#!/bin/sh\nexit 0\n".as_slice()).unwrap();
                    match Command::new(&path).status() {
                        Ok(status) => assert!(status.success()),
                        Err(error) if error.raw_os_error() == Some(libc::ETXTBSY) => {
                            eprintln!("ETXTBSY executing {}: {error}", path.display());
                            busy.fetch_add(1, Ordering::Relaxed);
                            stop.store(true, Ordering::Relaxed);
                        }
                        Err(error) => panic!("exec {}: {error}", path.display()),
                    }
                    executions.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    eprintln!(
        "executable stress: executions={} concurrent_forks={} ETXTBSY={}",
        executions.load(Ordering::Relaxed),
        forks.load(Ordering::Relaxed),
        busy.load(Ordering::Relaxed),
    );
    assert!(executions.load(Ordering::Relaxed) > 0);
    assert!(forks.load(Ordering::Relaxed) > 0);
    assert_eq!(
        busy.load(Ordering::Relaxed),
        0,
        "executable was text file busy"
    );
}
