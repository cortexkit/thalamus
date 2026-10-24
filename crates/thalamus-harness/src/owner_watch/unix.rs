pub(crate) use thalamus_host_supervisor::{OwnerWatch, PreparedWatch};

pub(crate) struct SupervisorTarget {
    pub executable: std::path::PathBuf,
    pub identity: String,
}

pub(crate) fn supervisor_target() -> std::io::Result<SupervisorTarget> {
    #[cfg(any(test, feature = "test-support"))]
    {
        let current = std::env::current_exe()?;
        if std::env::var_os("THALAMUS_TEST_HOST_SUPERVISOR").is_some()
            || cfg!(test)
            || current.parent().and_then(|path| path.file_name())
                == Some(std::ffi::OsStr::new("deps"))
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
