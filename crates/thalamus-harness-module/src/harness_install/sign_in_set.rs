//! The download of a set of sign-in plugins that comes without a program: Pi's.

use std::{fs, io, path::Path};

use sha2::{Digest, Sha256};
use thalamus_harness_support::private_fs;

use super::{
    job::{self, SignInPackages, Sums},
    DownloadProgress, ErrorCode, InstallError, Result, SignInPlugin,
};
use crate::harness_versions::SignIns;

/// One listed set, with everything its install needs.
pub(crate) struct SignInSet {
    /// The name of its folder: the revision, and the digest of what the list says of it, so
    /// that two lists with the same revision never share one.
    pub name: String,
    packages: SignInPackages,
}

impl SignInSet {
    pub fn new(set: &SignIns) -> Self {
        let mut packages = SignInPackages::default();
        packages.add(set, "");
        let mut digest = Sha256::new();
        for folder in &packages.folders {
            digest.update(format!("{}\n{}\n", folder.plugin, folder.folder));
            for (place, sha256) in &folder.packages {
                digest.update(format!("{place}\n{sha256}\n"));
            }
        }
        let digest = format!("{:x}", digest.finalize());
        Self {
            name: format!("sign-ins-{}-{}", set.revision(), &digest[..12]),
            packages,
        }
    }

    /// Whether it lies in `folder` already.
    pub fn is_in(&self, folder: &Path) -> bool {
        folder.join(&self.name).is_dir()
    }

    pub fn bytes(&self) -> u64 {
        self.packages.packages.iter().map(|it| it.bytes).sum()
    }

    /// The plugins, once the set lies in `folder`.
    pub fn plugins_in(&self, folder: &Path) -> Vec<SignInPlugin> {
        self.packages
            .folders
            .iter()
            .map(|it| SignInPlugin {
                plugin: it.plugin.clone(),
                folder: folder.join(&it.folder),
            })
            .collect()
    }

    /// Download the set and unpack it into `stage`, an empty private folder.
    pub async fn fetch(
        self,
        stage: &Path,
        mut report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<Self> {
        let sources = job::package_sources(&self.packages.packages)?;
        let sums = Sums {
            before: 0,
            after: self.bytes(),
            listed: Some(self.bytes()),
        };
        let failed = |error: io::Error| InstallError::io(ErrorCode::InstallFailed, stage, error);
        let spool = || tempfile::tempfile_in(stage).map_err(failed);
        let packages = &self.packages.packages;
        let files = job::fetch_packages(packages, sources, spool, stage, sums, &mut report).await?;
        let folder = stage.to_owned();
        tokio::task::spawn_blocking(move || {
            let SignInPackages { folders, packages } = &self.packages;
            job::unpack_packages(
                &folder,
                folders,
                packages,
                files,
                || match fs::symlink_metadata(&folder) {
                    Ok(entry) if private_fs::directory(&entry) => Ok(()),
                    Ok(_) => Err(InstallError::at(
                        ErrorCode::UnsafePath,
                        &folder,
                        "not a real directory",
                    )),
                    Err(error) => Err(InstallError::io(ErrorCode::InstallFailed, &folder, error)),
                },
            )
            .map(|()| self)
        })
        .await
        .map_err(|error| InstallError::new(ErrorCode::InstallFailed, error.to_string()))?
    }
}
