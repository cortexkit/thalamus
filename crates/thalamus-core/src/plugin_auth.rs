//! Authentication for the local Claude Code plugin routes, independent of provider auth.

use hyper::HeaderMap;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;

pub const PLUGIN_SECRET_FILE: &str = "plugin-auth.secret";
pub const PLUGIN_SECRET_HEADER: &str = "x-thalamus-plugin-secret";

/// A startup credential and the launches observed on native provider traffic.
/// No Debug implementation: neither credentials nor launch tokens belong in logs.
#[derive(Clone)]
pub struct PluginAuth {
    secret: Arc<String>,
    sessions: Arc<Mutex<HashMap<String, (String, u64)>>>,
}

impl PluginAuth {
    /// Rotate the credential before serving requests. Failure to publish privately is fatal.
    pub fn create(data_dir: &Path) -> std::io::Result<Self> {
        crate::private_fs::create_private_dir_all(data_dir)?;
        let metadata = std::fs::symlink_metadata(data_dir)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(std::io::Error::other(
                "plugin credential directory is not a directory",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let bytes: [u8; 32] = rand::random();
        let secret: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        crate::private_fs::replace_private(&data_dir.join(PLUGIN_SECRET_FILE), secret.as_bytes())?;
        Ok(Self {
            secret: Arc::new(secret),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn accepts_secret(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(PLUGIN_SECRET_HEADER).iter();
        let Some(value) = values.next() else {
            return false;
        };
        values.next().is_none() && constant_time_equal(self.secret.as_bytes(), value.as_bytes())
    }

    /// Parent provider traffic establishes the binding; plugin requests never establish it.
    /// A resumed session changes launch token on its next provider request.
    pub fn observe_parent(&self, session: &str, token: &str, now_ms: u64) {
        let Ok(mut sessions) = self.sessions.lock() else {
            return;
        };
        sessions.insert(session.to_owned(), (token.to_owned(), now_ms));
        if sessions.len() > crate::instance_map::INSTANCE_MAP_CAP {
            if let Some(oldest) = sessions
                .iter()
                .min_by_key(|(_, (_, time))| *time)
                .map(|(s, _)| s.clone())
            {
                sessions.remove(&oldest);
            }
        }
    }

    pub fn accepts_launch(&self, session: &str, token: Option<&str>) -> bool {
        let Some(token) = token else { return false };
        self.sessions
            .lock()
            .ok()
            .and_then(|sessions| {
                sessions
                    .get(session)
                    .map(|(expected, _)| constant_time_equal(expected.as_bytes(), token.as_bytes()))
            })
            .unwrap_or(false)
    }
}

// Lengths are public; subtle compares equal-length credentials without early exit.
fn constant_time_equal(expected: &[u8], supplied: &[u8]) -> bool {
    bool::from(expected.ct_eq(supplied))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn startup_secret_is_private_and_rotates_without_following_symlinks() {
        let root = crate::test_scratch_dir("plugin-auth");
        let auth = PluginAuth::create(&root).unwrap();
        let path = root.join(PLUGIN_SECRET_FILE);
        let first = std::fs::read_to_string(&path).unwrap();
        assert_eq!(first.len(), 64);
        assert_eq!(
            std::fs::metadata(&root).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut headers = HeaderMap::new();
        headers.insert(PLUGIN_SECRET_HEADER, first.parse().unwrap());
        assert!(auth.accepts_secret(&headers));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        PluginAuth::create(&root).unwrap();
        assert_ne!(std::fs::read_to_string(&path).unwrap(), first);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::remove_file(&path).unwrap();
        let target = root.join("target");
        std::fs::write(&target, b"untouched").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        PluginAuth::create(&root).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");
        assert!(!std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink());
    }
}
