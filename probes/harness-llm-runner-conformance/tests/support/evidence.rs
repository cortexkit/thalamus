//! Persistent, owner-only arming for surviving holder evidence. Credentials use a
//! separate revocable file; the arming survives so a replacement holder can prove
//! it belongs to the same experiment rather than append an earlier run's evidence.
use super::*;
use std::{
    io::{BufRead, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
};

fn owned(path: &Path, user: u32) -> Result<(), HarnessError> {
    let metadata = std::fs::symlink_metadata(path).map_err(error)?;
    if !metadata.is_file() || metadata.uid() != user || metadata.mode() & 0o777 != 0o600 {
        return Err(error("native evidence is not an owner-only regular file"));
    }
    Ok(())
}

fn header(path: &Path, marker: &str, arming: &str, user: u32) -> Result<(), HarnessError> {
    let value = json!({"marker":marker,"arming":arming});
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(mut file) => {
            writeln!(file, "{value}").map_err(error)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            owned(path, user)?;
            let file = std::fs::File::open(path).map_err(super::error)?;
            let mut first = String::new();
            std::io::BufReader::new(file)
                .read_line(&mut first)
                .map_err(super::error)?;
            if first.len() > 4096
                || serde_json::from_str::<Value>(&first).ok().as_ref() != Some(&value)
            {
                return Err(super::error("native evidence belongs to an earlier arming"));
            }
        }
        Err(error) => return Err(super::error(error)),
    }
    Ok(())
}

pub(super) fn arm(root: &Path) -> Result<(String, PathBuf, PathBuf), HarnessError> {
    let user = thalamus_harness_module::process_identity::read_identity(std::process::id())
        .map_err(error)?
        .ok_or_else(|| error("the probe has no kernel identity"))?
        .uid;
    let directory = std::fs::metadata(root).map_err(error)?;
    if !directory.is_dir() || directory.uid() != user || directory.mode() & 0o777 != 0o700 {
        return Err(error(
            "the native evidence directory is not private to the probe",
        ));
    }
    let sentinel = root.join("native-evidence-arming");
    let arming = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&sentinel)
    {
        Ok(mut file) => {
            let nonce = format!(
                "{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(error)?
                    .as_nanos()
            );
            file.write_all(nonce.as_bytes()).map_err(error)?;
            nonce
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            owned(&sentinel, user)?;
            let nonce = std::fs::read_to_string(&sentinel).map_err(super::error)?;
            if nonce.is_empty() || nonce.len() > 128 {
                return Err(super::error("invalid native evidence arming"));
            }
            nonce
        }
        Err(error) => return Err(super::error(error)),
    };
    let grant = root.join("instance-grant");
    let audit = root.join("host-calls.log");
    header(
        &grant.with_extension("arm"),
        "restart-survival-grant-witness/v1",
        &arming,
        user,
    )?;
    header(&audit, "restart-survival-host-audit/v1", &arming, user)?;
    Ok((arming, grant, audit))
}
