use super::{launcher::HostError, start_failure};
use std::io::{Error, ErrorKind};

#[test]
fn each_start_failure_answers_its_own_code() {
    let present = std::env::current_exe().unwrap();
    let missing = std::path::Path::new("/nonexistent/opencode-for-a-test");
    let readiness = |cause: HostError| HostError::ReadinessFailed {
        cause: Box::new(cause),
        log_path: "/tmp/startup.log".into(),
    };
    for (error, executable, code) in [
        (
            HostError::VersionRefused("9.9.9".into()),
            present.as_path(),
            "host_version_unsupported",
        ),
        (
            HostError::UnsupportedPlatform,
            present.as_path(),
            "host_platform_unsupported",
        ),
        (
            HostError::InvalidLaunch("a launch rule".into()),
            present.as_path(),
            "host_configuration_invalid",
        ),
        (
            HostError::BridgeInactive("not loaded".into()),
            present.as_path(),
            "host_configuration_invalid",
        ),
        (
            HostError::Io(Error::from(ErrorKind::NotFound)),
            missing,
            "host_executable_missing",
        ),
        // A missing file while the executable is there is some other file, which may
        // come back.
        (
            HostError::Io(Error::from(ErrorKind::NotFound)),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::Io(Error::from(ErrorKind::PermissionDenied)),
            missing,
            "host_unavailable",
        ),
        (
            readiness(HostError::VersionRefused("9.9.9".into())),
            present.as_path(),
            "host_version_unsupported",
        ),
        (
            readiness(HostError::StartupTimeout),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::StartupTimeout,
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::ChildExited,
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::AuthenticationRejected,
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::Health("no answer".into()),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::IdentityMismatch(1),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::InvalidRecord("torn".into()),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::ShutdownTimeout(1),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::Worker("gone".into()),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::BootstrapUnsupported("system".into()),
            present.as_path(),
            "host_unavailable",
        ),
        (
            HostError::ForeignServer {
                port: 1,
                launched: 2,
                answered: Some(3),
            },
            present.as_path(),
            "host_unavailable",
        ),
    ] {
        assert_eq!(start_failure(&error, executable), code, "{error:?}");
    }
}
