//! The pinned subconscious checkout the real-daemon tests run against, and how to get
//! its `ck-subc` binary. Shared so every test that starts a daemon builds it the same
//! way and stages it through `ckdev_binary`, never by a guessed `target/` path.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
};

/// Used when `THALAMUS_SUBCONSCIOUS_ROOT` is unset: a sibling checkout of this repo.
const SUBCONSCIOUS_REL: &str = "../../../subconscious";

pub fn subconscious_root() -> PathBuf {
    std::env::var_os("THALAMUS_SUBCONSCIOUS_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join(SUBCONSCIOUS_REL))
        .canonicalize()
        .expect("pinned subconscious checkout must exist for the real-daemon test")
}

pub fn build_ck_subc() -> PathBuf {
    // Private native proofs can use an explicitly supplied build of the pinned
    // daemon without writing into its source checkout or rebuilding its cache.
    if let Some(binary) = std::env::var_os("THALAMUS_SUBCONSCIOUS_BIN") {
        let binary = PathBuf::from(binary)
            .canonicalize()
            .expect("prebuilt daemon path");
        assert!(binary.is_file(), "prebuilt daemon is not a file");
        // Offline Windows runners receive a prebuilt binary and its attested hash.
        // Unix rigs may still point at a binary they built from the pinned checkout.
        let expected = std::env::var("THALAMUS_SUBCONSCIOUS_BIN_SHA256");
        if cfg!(windows) || expected.is_ok() {
            use sha2::{Digest, Sha256};
            let expected =
                expected.expect("set THALAMUS_SUBCONSCIOUS_BIN_SHA256 for the prebuilt daemon");
            let bytes =
                std::fs::read(&binary).expect("read prebuilt daemon for SHA-256 verification");
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                expected.to_ascii_lowercase(),
                "prebuilt daemon SHA-256 mismatch: {}",
                binary.display()
            );
        }
        return binary;
    }
    let root = subconscious_root();
    // Ask cargo where it put the binary rather than assuming `target/debug` under the
    // crate root. That assumption is wrong whenever a target directory is configured
    // elsewhere, which is common for shared build caches, and it fails as a missing
    // binary long after the build itself succeeded.
    let output = std::process::Command::new(env!("CARGO"))
        .current_dir(&root)
        .args([
            "build",
            "--locked",
            "--bin",
            "ck-subc",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(Stdio::inherit())
        .output()
        .expect("run cargo build for ck-subc");
    assert!(output.status.success(), "building ck-subc failed");
    let bin = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|msg| msg["reason"] == "compiler-artifact")
        .find_map(|msg| msg["executable"].as_str().map(PathBuf::from))
        .expect("cargo reported no executable for ck-subc");
    assert!(bin.exists(), "ck-subc binary missing at {}", bin.display());
    bin
}
