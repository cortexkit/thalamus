//! Owner-only Windows named pipes.

use std::{ffi::OsStr, io, ptr};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
    },
};

/// Create a non-inheritable local pipe instance granting access only to the current user.
pub fn create_owner_pipe(name: &OsStr, first: bool) -> io::Result<NamedPipeServer> {
    let sid = crate::process_identity::current_uid().map_err(io::Error::other)?;
    let descriptor = OwnerDescriptor::new(&sid)?;
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    // SAFETY: the attributes and their descriptor stay live while the kernel copies them.
    unsafe {
        ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                name,
                (&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
            )
    }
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

#[cfg(feature = "test-support")]
pub(crate) mod test_support {
    use super::*;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Security::{
        Authorization::{ConvertStringSidToSidW, GetSecurityInfo, SE_KERNEL_OBJECT},
        EqualSid, GetAce, ACCESS_ALLOWED_ACE, ACL, DACL_SECURITY_INFORMATION,
    };

    pub fn assert_owner_only(pipe: &NamedPipeServer) {
        let (mut acl, mut descriptor) = (ptr::null_mut::<ACL>(), ptr::null_mut());
        // SAFETY: the pipe remains open, and both output pointers address writable storage.
        let status = unsafe {
            GetSecurityInfo(
                pipe.as_raw_handle(),
                SE_KERNEL_OBJECT,
                DACL_SECURITY_INFORMATION,
                ptr::null_mut(),
                ptr::null_mut(),
                &mut acl,
                ptr::null_mut(),
                &mut descriptor,
            )
        };
        assert_eq!(status, 0);
        let _descriptor = OwnerDescriptor(descriptor);
        assert!(!acl.is_null());
        // SAFETY: the DACL is part of the descriptor returned by GetSecurityInfo.
        assert_eq!(unsafe { (*acl).AceCount }, 1);
        let mut ace = ptr::null_mut();
        // SAFETY: the DACL contains one entry and `ace` is a writable output pointer.
        assert_ne!(unsafe { GetAce(acl, 0, &mut ace) }, 0);
        let ace = ace.cast::<ACCESS_ALLOWED_ACE>();
        // SAFETY: the ACE's header is present regardless of its kind.
        assert_eq!(
            unsafe { (*ace).Header.AceType },
            0,
            "expected ACCESS_ALLOWED_ACE_TYPE"
        );
        let mut expected = ptr::null_mut();
        let sid = crate::process_identity::current_uid().unwrap();
        let wide: Vec<_> = sid.encode_utf16().chain([0]).collect();
        // SAFETY: the SID string is NUL-terminated and the output pointer is writable.
        assert_ne!(
            unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut expected) },
            0
        );
        let _expected = OwnerDescriptor(expected);
        // SAFETY: this is an access-allowed ACE; SidStart is the start of its SID.
        let actual = unsafe { ptr::addr_of_mut!((*ace).SidStart).cast() };
        // SAFETY: both SIDs live until the comparison returns.
        assert_ne!(unsafe { EqualSid(actual, expected) }, 0);
    }
}
