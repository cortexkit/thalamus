pub(crate) use thalamus_host_supervisor::{OwnerWatch, PreparedWatch};

pub(crate) struct SupervisorTarget {
    pub executable: std::path::PathBuf,
    pub identity: String,
}

pub(crate) fn supervisor_target() -> std::io::Result<SupervisorTarget> {
    #[cfg(any(test, feature = "test-support"))]
    {
        // A supervisor launch re-executes this process's own image, which only works when
        // that image's `main` hands control to the supervisor entry: the module's does, and
        // registers its build identity there. A test executable's `main` is the test
        // harness, which never does, so it launches the separately built fixture instead.
        // The registered identity is what tells the two apart. Where Cargo puts a test
        // executable differs between its versions and says nothing reliable.
        if std::env::var_os("THALAMUS_TEST_HOST_SUPERVISOR").is_some()
            || cfg!(test)
            || thalamus_host_supervisor::module_build_identity().is_err()
        {
            return Ok(SupervisorTarget {
                executable: fixture::executable()?,
                identity: thalamus_host_supervisor::fixture_build_identity(),
            });
        }
    }
    Ok(SupervisorTarget {
        executable: thalamus_host_supervisor::self_executable()?,
        identity: thalamus_host_supervisor::module_build_identity()?.to_owned(),
    })
}

#[cfg(any(test, feature = "test-support"))]
#[path = "fixture.rs"]
mod fixture;

#[cfg(all(test, target_os = "linux"))]
mod tests;
