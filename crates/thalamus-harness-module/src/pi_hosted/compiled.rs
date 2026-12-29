//! Where the Pis of this module keep their compiled plugins.
//!
//! Pi compiles every plugin when it starts and keeps the result under the computer's temp
//! folder. With our plugin and the four sign-ins that takes 6 to 9 seconds on a small server,
//! and one second when the result is still there. The shared folder gets emptied by the
//! system, and another user of the computer could put files into it before Pi does, which
//! Pi would then run. So our Pis get a temp folder of their own in the module's data.
use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

/// The variable that Node takes its temp folder from.
pub(super) const TEMP_ENV: &str = if cfg!(windows) { "TEMP" } else { "TMPDIR" };

/// Pi's own name for its folder of compiled files.
const COMPILED: &str = "jiti";
const FOLDER: &str = "pi-temp";
/// Long after the last Pi with that plugin version. A file in use is simply compiled again.
const KEPT: Duration = Duration::from_secs(90 * 24 * 60 * 60);

pub(super) fn temp_folder(data: &Path) -> io::Result<PathBuf> {
    let folder = data.join(FOLDER);
    thalamus_holder::record::private_dir(&folder)?;
    Ok(folder)
}

/// Removes what earlier plugin versions left. Called once at the module's start.
pub(super) fn sweep(data: &Path, now: SystemTime) {
    let Ok(files) = fs::read_dir(data.join(FOLDER).join(COMPILED)) else {
        return;
    };
    for file in files.flatten() {
        let old = file
            .metadata()
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|written| now.duration_since(written).is_ok_and(|age| age > KEPT));
        if old {
            let _ = fs::remove_file(file.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_old_compiled_plugins_are_removed() {
        let data = tempfile::tempdir().unwrap();
        let compiled = temp_folder(data.path()).unwrap().join(COMPILED);
        fs::create_dir(&compiled).unwrap();
        let (old, new) = (compiled.join("old.mjs"), compiled.join("new.mjs"));
        let now = SystemTime::now();
        for (file, age) in [(&old, KEPT + Duration::from_secs(60)), (&new, KEPT / 2)] {
            fs::write(file, "x").unwrap();
            fs::File::options()
                .write(true)
                .open(file)
                .unwrap()
                .set_modified(now - age)
                .unwrap();
        }
        sweep(data.path(), now);
        assert!(!old.exists() && new.exists());
        // Nothing to do before the first Pi.
        sweep(&data.path().join("none"), now);
    }

    #[cfg(unix)]
    #[test]
    fn only_this_user_can_put_files_there() {
        use std::os::unix::fs::PermissionsExt;
        let data = tempfile::tempdir().unwrap();
        let folder = temp_folder(data.path()).unwrap();
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o777)).unwrap();
        let folder = temp_folder(data.path()).unwrap();
        assert_eq!(
            fs::metadata(folder).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}
