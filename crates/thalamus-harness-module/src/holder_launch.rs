//! The module's knowledge about holders: which hosts and plugin protocols it serves
//! and how it measures their launch digests. The holder mechanism lives in `thalamus-holder`.

pub mod compat;
pub mod digest;

use std::path::Path;
use thalamus_holder::{HolderLaunch, LaunchError, LaunchSpec};

pub fn holder_entry() -> Option<i32> {
    thalamus_holder::holder_entry(
        &crate::supervisor_build_identity(),
        &[crate::pi_hosted::LAUNCH_ENV, crate::vault_relay::TOKEN_ENV],
    )
}

pub fn launch(
    data: &Path,
    image: &Path,
    spec: &LaunchSpec,
    secret: &str,
) -> Result<HolderLaunch, LaunchError> {
    launch_recording_relay(data, image, spec, secret, false, None)
}

pub(crate) fn launch_recording_relay(
    data: &Path,
    image: &Path,
    spec: &LaunchSpec,
    secret: &str,
    relay_provisioned: bool,
    model_paths: Option<crate::model_facts::Paths>,
) -> Result<HolderLaunch, LaunchError> {
    let launched = thalamus_holder::launch(
        data,
        image,
        spec,
        secret,
        &crate::supervisor_build_identity(),
        relay_provisioned,
        cfg!(test),
    )?;
    if let Some(paths) = model_paths {
        if let Err(error) = crate::model_facts::held::write(
            &thalamus_holder::holders_dir(data),
            &launched.record,
            paths,
        ) {
            tracing::warn!(target: "model_facts", host = %spec.host_id, %error,
                "could not record the holder's model facts paths");
        }
    }
    Ok(launched)
}

/// The executable a holder runs: this module's own image, as a host supervisor launch
/// re-executes it (`/proc/self/exe` on Linux, this build's pinned file elsewhere). A test
/// build names it in `THALAMUS_TEST_HOLDER_IMAGE`, since a test binary can't run as a holder.
pub fn image() -> std::io::Result<std::path::PathBuf> {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(image) = std::env::var_os("THALAMUS_TEST_HOLDER_IMAGE") {
        return Ok(image.into());
    }
    #[cfg(test)]
    {
        test_image()
    }
    #[cfg(not(test))]
    thalamus_host_supervisor::self_executable()
}

/// The module binary built from this tree, for a unit test with no image named: built once
/// per test process with the cargo that runs the tests, into the same target folder.
#[cfg(test)]
fn test_image() -> std::io::Result<std::path::PathBuf> {
    static BUILT: std::sync::OnceLock<Result<std::path::PathBuf, String>> =
        std::sync::OnceLock::new();
    BUILT
        .get_or_init(|| {
            let cargo = std::env::var_os("CARGO").ok_or("CARGO is not set")?;
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .ancestors()
                .nth(2)
                .ok_or("no workspace root")?
                .to_path_buf();
            let mut build = std::process::Command::new(cargo);
            // Cargo tells a test about its own package in these variables, and `ring` is built
            // anew, with everything that uses it, whenever one of them is different. The next
            // Cargo run would build it all a third time.
            for (name, _) in std::env::vars_os() {
                if let Some(name) = name.to_str() {
                    if name == "OUT_DIR"
                        || name.starts_with("CARGO_PKG_")
                        || name.starts_with("CARGO_MANIFEST_")
                    {
                        build.env_remove(name);
                    }
                }
            }
            build.args([
                "build",
                "-p",
                "thalamus-harness-module",
                "--bin",
                "ck-thalamus-harness",
            ]);
            // The nested build publishes to the executable path the integration tests
            // launch. Match their features so the rebuilt image keeps the test-only code
            // those tests expect.
            let features: &[&str] = &[
                #[cfg(feature = "test-support")]
                "test-support",
                #[cfg(feature = "keeper-test-seams")]
                "keeper-test-seams",
                #[cfg(feature = "restart-survival-real")]
                "restart-survival-real",
                #[cfg(feature = "runner-crash-hooks")]
                "runner-crash-hooks",
            ];
            for feature in features {
                build.args(["--features", feature]);
            }
            let status = build
                .current_dir(&root)
                .status()
                .map_err(|error| error.to_string())?;
            if !status.success() {
                return Err(format!("building the holder image failed: {status}"));
            }
            let target = std::env::var_os("CARGO_TARGET_DIR")
                .map(std::path::PathBuf::from)
                .map(|target| {
                    if target.is_absolute() {
                        target
                    } else {
                        root.join(target)
                    }
                })
                .unwrap_or_else(|| root.join("target"));
            Ok(target.join("debug").join(format!(
                "ck-thalamus-harness{}",
                std::env::consts::EXE_SUFFIX
            )))
        })
        .clone()
        .map_err(std::io::Error::other)
}

#[cfg(all(test, feature = "test-support", unix))]
mod tests {
    #[tokio::test]
    async fn a_nested_holder_build_keeps_the_test_read_grant_request() {
        use thalamus_holder::{client, protocol, LaunchSpec};

        let root = tempfile::tempdir().unwrap();
        let image = cortexkit_test_support::ckdev_binary(super::test_image().unwrap());
        let secret = thalamus_holder::secret::random_hex(32);
        let spec = LaunchSpec {
            host_id: "test-read-grant".into(),
            kind: "test".into(),
            program: "/bin/sleep".into(),
            args: vec!["600".into()],
            ..LaunchSpec::default()
        };
        let mut holder = super::launch(root.path(), &image, &spec, &secret).unwrap();
        let credentials = client::Credentials::of(Some(secret.as_bytes()), &holder.record).unwrap();
        let answer = tokio::time::timeout(thalamus_holder::HELLO_WAIT, async {
            let mut module = client::hello(&credentials, "reader", 1).await?;
            module.read_grant_for_test().await
        })
        .await;
        let _ = holder.child.kill();
        holder.child.wait().unwrap();

        // A holder that recognizes the request refuses it because this host has no proxy.
        // A holder built without test-support closes the attachment instead.
        let error = answer
            .unwrap()
            .expect_err("a host without a proxy granted reads");
        assert!(
            matches!(
                &error,
                client::ClientError::Refused { code, message }
                    if code == protocol::code::BAD_REQUEST && message == "the host has no read listener"
            ),
            "{error:?}"
        );
    }
}
