use std::path::{Path, PathBuf};

/// Stage Cargo's gateway binary under a development-only name for integration tests.
pub fn thalamus(scratch: &Path) -> PathBuf {
    stage(Path::new(env!("CARGO_BIN_EXE_ck-thalamus")), scratch)
}

/// Give a built binary a development-only process name inside an owned test directory.
/// The caller keeps the directory alive for as long as any child can execute the binary.
pub fn stage(binary: &Path, scratch: &Path) -> PathBuf {
    let name = binary
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("ck-"))
        .expect("test binary must have a ck- build name");
    let directory = scratch.join("bin");
    std::fs::create_dir_all(&directory).unwrap();
    let executable = directory.join(format!("ckdev-{name}"));
    assert!(!executable.exists(), "stage each test binary only once");
    if std::fs::hard_link(binary, &executable).is_err() {
        std::fs::copy(binary, &executable).expect("copy test binary to owned scratch directory");
        // Copies on another volume can lose the Mach-O signature the kernel requires.
        // Sign only the copy: a hard link already shares the original's signature.
        #[cfg(target_os = "macos")]
        {
            let output = std::process::Command::new("/usr/bin/codesign")
                .args(["--force", "--sign", "-"])
                .arg(&executable)
                .output()
                .expect("ad-hoc sign copied test binary");
            assert!(
                output.status.success(),
                "signing copied test binary failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    executable
}
