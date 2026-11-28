use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

pub(super) fn same_contents(left: &Path, right: &Path) -> io::Result<bool> {
    let left = File::open(left)?;
    let right = File::open(right)?;
    if left.metadata()?.len() != right.metadata()?.len() {
        return Ok(false);
    }
    let mut left = BufReader::new(left);
    let mut right = BufReader::new(right);
    loop {
        let a = left.fill_buf()?;
        let b = right.fill_buf()?;
        let len = a.len().min(b.len());
        if len == 0 {
            return Ok(a.is_empty() && b.is_empty());
        }
        if a[..len] != b[..len] {
            return Ok(false);
        }
        left.consume(len);
        right.consume(len);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    const MODE: &str = "THALAMUS_WINDOWS_EXECUTABLE_PIN_TEST";
    const FIXTURE: &str = "pin_windows::tests::pin_fixture";
    const TIMEOUT: Duration = Duration::from_secs(15);

    #[test]
    fn pin_fixture() {
        let Some(mode) = std::env::var_os(MODE) else {
            return;
        };
        let root = std::path::PathBuf::from(std::env::var_os("THALAMUS_PIN_TEST_ROOT").unwrap());
        if mode == "pin" {
            let pinned =
                crate::pin_self_executable(&root.join("host-supervisor"), "running-build", &|_| {
                    false
                })
                .unwrap();
            std::fs::write(root.join("ready"), []).unwrap();
            wait_for(&root.join("deployed"), || {});
            assert_eq!(crate::self_executable().unwrap(), pinned);
            let status = Command::new(&pinned)
                .args(["--exact", FIXTURE])
                .env(MODE, "reexec")
                .status()
                .unwrap();
            assert!(status.success());
        } else if mode == "reexec" {
            assert_eq!(
                std::env::current_exe().unwrap().file_name().unwrap(),
                "running-build.exe"
            );
            std::fs::write(root.join("reexecuted"), []).unwrap();
        } else {
            panic!("unexpected fixture mode {mode:?}");
        }
    }

    #[test]
    fn a_running_windows_executable_can_be_renamed_and_reexecs_from_its_pin() {
        let root = super::super::pin_tests::scratch("running-windows-pin");
        let installed = root.join("installed.exe");
        std::fs::copy(std::env::current_exe().unwrap(), &installed).unwrap();
        let mut running = Command::new(&installed)
            .args(["--exact", FIXTURE])
            .env(MODE, "pin")
            .env("THALAMUS_PIN_TEST_ROOT", &root)
            .spawn()
            .unwrap();
        wait_for(&root.join("ready"), || assert_running(&mut running));
        std::fs::rename(&installed, root.join("replaced.exe")).unwrap();
        std::fs::write(&installed, b"not the running executable").unwrap();
        std::fs::write(root.join("deployed"), []).unwrap();
        let status = running.wait().unwrap();
        assert!(status.success());
        assert!(root.join("reexecuted").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn assert_running(running: &mut Child) {
        assert!(
            running.try_wait().unwrap().is_none(),
            "the launched image exited before pinning"
        );
    }

    fn wait_for(path: &Path, mut waiting: impl FnMut()) {
        let deadline = Instant::now() + TIMEOUT;
        while !path.exists() {
            waiting();
            assert!(Instant::now() < deadline, "waiting for {}", path.display());
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
