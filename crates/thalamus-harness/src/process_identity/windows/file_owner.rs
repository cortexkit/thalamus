use super::{current_sid, process_token, sid_string, token_information};
use std::{
    fs::OpenOptions,
    io,
    mem::{offset_of, size_of},
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    path::Path,
    ptr::{null_mut, NonNull},
};
use windows_sys::Win32::{
    Foundation::{LocalFree, ERROR_SUCCESS},
    Security::{
        Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
        IsWellKnownSid, TokenGroups, WinBuiltinAdministratorsSid, OWNER_SECURITY_INFORMATION,
        SID_AND_ATTRIBUTES, TOKEN_GROUPS,
    },
    Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, READ_CONTROL,
    },
    System::Threading::GetCurrentProcess,
};

const ADMINISTRATORS: &str = "S-1-5-32-544";

/// A personal store may grant other users access; only its owner is relevant here. An
/// elevated app can create it under the Administrators SID instead of its own user SID.
pub fn store_owned_by_current_user(path: &Path) -> io::Result<bool> {
    // READ_CONTROL asks for the descriptor, not permission to read or change the store's rows.
    let file = OpenOptions::new()
        .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Ok(false);
    }
    let mut descriptor = null_mut();
    let mut owner = null_mut();
    // SAFETY: the handle is held by `file`; owner and descriptor are writable pointer slots.
    let result = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor,
        )
    };
    if result != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    let owner = NonNull::new(owner)
        .ok_or_else(|| io::Error::other("the store has no owner SID"))
        .and_then(|owner| sid_string(owner.as_ptr()));
    // SAFETY: GetSecurityInfo allocated the descriptor with LocalAlloc. Its SID has been copied.
    unsafe { LocalFree(descriptor.cast()) };
    let owner = owner?;
    if owner == current_sid()? {
        Ok(true)
    } else if owner == ADMINISTRATORS {
        administrator_group()
    } else {
        Ok(false)
    }
}

fn administrator_group() -> io::Result<bool> {
    // SAFETY: the current-process pseudo handle needs no close.
    let token = process_token(unsafe { GetCurrentProcess() })?;
    let offset = offset_of!(TOKEN_GROUPS, Groups);
    let (buffer, bytes) = token_information(&token, TokenGroups, offset)?;
    // SAFETY: the first field in the aligned result is the initialized group count.
    let count = unsafe { *buffer.as_ptr().cast::<u32>() } as usize;
    if count > (bytes - offset) / size_of::<SID_AND_ATTRIBUTES>() {
        return Err(io::Error::other("incomplete process token groups"));
    }
    // SAFETY: the bounds above cover the aligned array returned by GetTokenInformation.
    let groups = unsafe {
        std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>().add(offset).cast(), count)
    };
    Ok(has_administrator_group(groups))
}

fn has_administrator_group(groups: &[SID_AND_ATTRIBUTES]) -> bool {
    // Check membership, not elevation. A filtered administrator's group is deny-only and
    // CheckTokenMembership would report it as disabled.
    groups.iter().any(|group| {
        // SAFETY: each entry points to a SID in the live token buffer.
        unsafe { IsWellKnownSid(group.Sid, WinBuiltinAdministratorsSid) != 0 }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_personal_store_owner_does_not_require_a_private_acl() {
        let root = tempfile::tempdir().unwrap();
        let store = root.path().join("opencode.db");
        std::fs::write(&store, "not changed by inspection").unwrap();
        assert!(store_owned_by_current_user(&store).unwrap());
        assert!(store_owned_by_current_user(root.path()).unwrap());
        assert!(store_owned_by_current_user(&store.with_extension("missing")).is_err());
        assert_eq!(
            std::fs::read_to_string(store).unwrap(),
            "not changed by inspection"
        );
    }

    #[test]
    fn windows_personal_store_recognizes_deny_only_administrators_not_other_groups() {
        use windows_sys::Win32::Security::{
            CreateWellKnownSid, WinLocalSystemSid, SECURITY_MAX_SID_SIZE,
        };
        const DENY_ONLY: u32 = 0x10;
        for (kind, expected) in [
            (WinBuiltinAdministratorsSid, true),
            (WinLocalSystemSid, false),
        ] {
            let mut sid = [0u32; (SECURITY_MAX_SID_SIZE as usize).div_ceil(size_of::<u32>())];
            let mut bytes = SECURITY_MAX_SID_SIZE;
            let sid = sid.as_mut_ptr().cast();
            // SAFETY: the buffer is aligned and supplies the maximum size for a well-known SID.
            assert_ne!(
                unsafe { CreateWellKnownSid(kind, null_mut(), sid, &mut bytes) },
                0
            );
            assert_eq!(
                has_administrator_group(&[SID_AND_ATTRIBUTES {
                    Sid: sid,
                    Attributes: DENY_ONLY
                }]),
                expected
            );
        }
    }
}
