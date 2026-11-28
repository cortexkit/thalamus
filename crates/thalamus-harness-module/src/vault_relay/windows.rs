//! The Windows relay endpoint. The protocol above the byte stream is shared with Unix.

use rand::RngCore;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Read, Write},
    os::windows::ffi::OsStrExt,
    path::Path,
    ptr,
    time::Duration,
};
use tokio::{
    net::windows::named_pipe::{NamedPipeServer, ServerOptions},
    time::Instant,
};
use windows_sys::Win32::{
    Foundation::{LocalFree, ERROR_ACCESS_DENIED},
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
    },
};

const SALT_FILE: &str = ".vault-relay-pipe-salt";
const CLAIM_FOR: Duration = Duration::from_secs(2);
const CLAIM_INTERVAL: Duration = Duration::from_millis(50);

pub(super) struct Endpoint {
    pub name: String,
    sid: String,
}

impl Endpoint {
    pub fn new(data: &Path) -> io::Result<Self> {
        let sid = thalamus_harness::process_identity::current_uid().map_err(io::Error::other)?;
        // Validate the supplied root before resolving aliases, so a reparse point cannot
        // redirect the salt. The name is unguessable from the SID and path only while
        // the data root and salt stay private. Never log the resulting pipe name.
        // A plugin cannot verify the pipe owner's SID before sending its token; a local
        // user who learns the name may impersonate the relay after the pipe closes.
        broca_owner_only::validate_inheritable_directory(data)?;
        let root = data.canonicalize()?;
        let salt = persistent_salt(&root)?;
        let mut hash = Sha256::new();
        hash.update(salt);
        hash.update(sid.as_bytes());
        hash.update([0]);
        for unit in root.as_os_str().encode_wide() {
            hash.update(unit.to_le_bytes());
        }
        Ok(Self {
            name: format!(
                r"\\.\pipe\thalamus-harness-vault-relay-{:x}",
                hash.finalize()
            ),
            sid,
        })
    }

    pub fn create(&self, first: bool) -> io::Result<NamedPipeServer> {
        let descriptor = OwnerDescriptor::new(&self.sid)?;
        let mut attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        // SAFETY: the attributes and their LocalAlloc descriptor stay live for the
        // creation call; the kernel copies them. No handle is inherited.
        unsafe {
            ServerOptions::new()
                .first_pipe_instance(first)
                .reject_remote_clients(true)
                .create_with_security_attributes_raw(
                    &self.name,
                    (&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
                )
        }
    }

    pub async fn claim(&self) -> io::Result<NamedPipeServer> {
        let deadline = Instant::now() + CLAIM_FOR;
        loop {
            match self.create(true) {
                // A closing predecessor can still own a handle. Never open a later
                // instance as a fallback: that could join someone else's pipe.
                Err(error)
                    if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
                        && Instant::now() < deadline =>
                {
                    tokio::time::sleep_until((Instant::now() + CLAIM_INTERVAL).min(deadline)).await;
                }
                result => return result,
            }
        }
    }
}

fn persistent_salt(root: &Path) -> io::Result<[u8; 32]> {
    let path = root.join(SALT_FILE);
    match fs::symlink_metadata(&path) {
        Ok(_) => return read_salt(&path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    let mut salt = [0; 32];
    rand::rngs::OsRng
        .try_fill_bytes(&mut salt)
        .map_err(io::Error::other)?;
    let temporary = root.join(format!("{SALT_FILE}.{}.tmp", uuid::Uuid::new_v4()));
    let mut file = broca_owner_only::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)?;
    let written = file.write_all(&salt).and_then(|()| file.sync_all());
    drop(file);
    // Publish a complete salt without replacing any salt a concurrent start won.
    let installed = written.and_then(|()| thalamus_harness::files::move_new(&temporary, &path));
    let _ = fs::remove_file(&temporary);
    if installed? {
        Ok(salt)
    } else {
        read_salt(&path)
    }
}

fn read_salt(path: &Path) -> io::Result<[u8; 32]> {
    let mut file = broca_owner_only::OpenOptions::new().read(true).open(path)?;
    let mut salt = [0; 32];
    file.read_exact(&mut salt)?;
    if file.read(&mut [0])? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid relay pipe salt length",
        ));
    }
    Ok(salt)
}

struct OwnerDescriptor(PSECURITY_DESCRIPTOR);

impl OwnerDescriptor {
    fn new(sid: &str) -> io::Result<Self> {
        // The pipe's access control list grants access only to the token user's security
        // identifier (SID), not to groups from that token or other accounts.
        let sddl: Vec<_> = format!("D:P(A;;GA;;;{sid})")
            .encode_utf16()
            .chain([0])
            .collect();
        let mut descriptor = ptr::null_mut();
        // SAFETY: SDDL is NUL-terminated and the output pointer is writable.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                ptr::null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(descriptor))
    }
}

impl Drop for OwnerDescriptor {
    fn drop(&mut self) {
        // SAFETY: the descriptor was allocated by the SDDL conversion and is owned here.
        unsafe { LocalFree(self.0) };
    }
}

#[cfg(test)]
#[path = "windows/tests.rs"]
mod tests;
