//! Which versions of Pi run. The extension inside Pi applies the same rule before it attaches
//! (`versionRefusal` in pi-extension/thalamus/head/bootstrap.ts).

use std::cmp::Ordering;

use super::compare_versions;

/// The first version whose session journal and extension interface this module knows.
pub const OLDEST_PI: &str = "1.6.0";

/// Why Pi `version` doesn't run, in the words a person reads. `None` for 1.6.0 and every
/// later one, tested or not and of whatever main version: a Pi that broke its journal or its
/// extension interface is listed as known broken.
pub fn pi_refusal(version: &str) -> Option<String> {
    match below_floor(version) {
        None => Some(format!(
            "Pi reports the version {version:?}, which CortexKit can't read. It needs Pi {OLDEST_PI} or newer."
        )),
        Some(too_old) => too_old.then(|| {
            format!("Pi {version} is too old for CortexKit. It needs Pi {OLDEST_PI} or newer.")
        }),
    }
}

/// An unreadable version is not evidence that Pi is old.
pub(super) fn below_floor(version: &str) -> Option<bool> {
    let (numbers, pre_release) = match version.split_once('-') {
        Some((numbers, rest)) => (numbers, !rest.is_empty()),
        None => (version, false),
    };
    let numbers = numbers.split('+').next().unwrap_or_default();
    let three = numbers.split('.').count() == 3;
    let order = compare_versions(numbers, OLDEST_PI).filter(|_| three)?;
    // A pre-release comes before the release it is named after.
    Some(order == Ordering::Less || order == Ordering::Equal && pre_release)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_newer_version_runs_and_an_older_or_unreadable_one_says_why_not() {
        for version in [
            "1.6.0",
            "1.6.2",
            "1.10.0",
            "1.11.0",
            "1.12.0",
            "1.12.3",
            "1.100.0",
            "1.12.0-beta.1",
            "2.0.0",
            "2.0.0-beta.1",
            "10.0.0",
        ] {
            assert_eq!(pi_refusal(version), None, "{version}");
        }
        for version in ["1.5.2", "1.4.0-dev", "0.99.0", "1.6.0-rc.1"] {
            assert_eq!(
                pi_refusal(version).unwrap(),
                format!("Pi {version} is too old for CortexKit. It needs Pi 1.6.0 or newer.")
            );
        }
        for version in ["", "1.7", "latest", "1.7.x", "1.7.0.1"] {
            assert!(
                pi_refusal(version).unwrap().contains("can't read"),
                "{version}"
            );
        }
    }

    /// The extension checks first. A version only it takes would attach to a module that
    /// refuses it with a bare `invalid_request`, and leave that Pi running unmanaged.
    #[test]
    fn the_extension_names_the_same_oldest_version() {
        let source = include_str!("../../../../pi-extension/thalamus/head/bootstrap.ts");
        assert!(source.contains(&format!("const OLDEST_VERSION = \"{OLDEST_PI}\";")));
    }
}
