//! The name that `ps` and `top` show for this program's processes on Linux.
//!
//! Linux names a process after the last part of the path it was started by. The CortexKit
//! service starts a module through the open file it has checked, so that path ends in the file's
//! number, and the module starts the processes that hold its harnesses through `/proc/self/exe`.
//! They would be called `20` and `exe`.

/// `ck-thalamus-harness`, cut to the 15 bytes that Linux keeps of a name.
const NAME: &[u8] = b"ck-thalamus-har";
const FILE: &str = "/proc/self/comm";

/// Give this process its program's name if it was started by a path that doesn't say it.
pub fn restore() {
    if std::fs::read(FILE).is_ok_and(|name| says_nothing(name.trim_ascii_end())) {
        let _ = std::fs::write(FILE, NAME);
    }
}

fn says_nothing(name: &[u8]) -> bool {
    name == b"exe" || (!name.is_empty() && name.iter().all(u8::is_ascii_digit))
}

#[cfg(test)]
mod tests {
    const CHILD: &str = "THALAMUS_TEST_PROCESS_NAME";

    /// Runs in the children of the next test, and does nothing in a normal run.
    #[test]
    fn a_child_says_its_name() {
        if std::env::var_os(CHILD).is_some() {
            super::restore();
            let name = std::fs::read_to_string(super::FILE).unwrap();
            println!("name={}", name.trim_end());
        }
    }

    #[test]
    fn only_a_name_that_says_nothing_is_replaced() {
        let folder = tempfile::tempdir().unwrap();
        for (started_as, name) in [
            ("20", "ck-thalamus-har"),
            ("exe", "ck-thalamus-har"),
            ("ckdev-thalamus", "ckdev-thalamus"),
        ] {
            let path = folder.path().join(started_as);
            std::os::unix::fs::symlink(std::env::current_exe().unwrap(), &path).unwrap();
            let child = std::process::Command::new(path)
                .args(["--exact", "process_name::tests::a_child_says_its_name"])
                .arg("--nocapture")
                .env(CHILD, "1")
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&child.stdout);
            assert!(
                said.contains(&format!("name={name}\n")),
                "{started_as}: {said}"
            );
        }
    }
}
