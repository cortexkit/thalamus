use std::{
    fs::{File, OpenOptions},
    io,
    mem::size_of,
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, FromRawHandle},
    },
    path::Path,
    ptr::{null, null_mut},
};
use windows_sys::{
    Wdk::{
        Foundation::OBJECT_ATTRIBUTES,
        Storage::FileSystem::{
            NtOpenFile, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN_REPARSE_POINT,
            FILE_SYNCHRONOUS_IO_NONALERT,
        },
    },
    Win32::{
        Foundation::{
            RtlNtStatusToDosError, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, UNICODE_STRING,
        },
        Storage::FileSystem::{
            FileDispositionInfo, SetFileInformationByHandle, DELETE, FILE_ATTRIBUTE_REPARSE_POINT,
            FILE_DISPOSITION_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TRAVERSE, SYNCHRONIZE,
        },
        System::IO::IO_STATUS_BLOCK,
    },
};

const DIRECTORY_ACCESS: u32 = FILE_TRAVERSE | FILE_READ_ATTRIBUTES;
const SHARE: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE;

/// Delete a file named by single components below a trusted directory. Each component is
/// opened relative to the preceding handle, so a path replacement cannot redirect deletion.
pub fn unlink_beneath(root: &Path, folders: &[&str], file: &str) -> io::Result<()> {
    let root = OpenOptions::new()
        .access_mode(DIRECTORY_ACCESS)
        .share_mode(SHARE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root)?;
    assert_directory(&root)?;
    // Keep every directory open without sharing deletion until the leaf is removed. That
    // also prevents a writer from renaming any opened directory out from under the root.
    let mut at = vec![root];
    for folder in folders {
        let next = open_relative(
            at.last().unwrap(),
            folder,
            DIRECTORY_ACCESS,
            FILE_DIRECTORY_FILE,
        )?;
        assert_directory(&next)?;
        at.push(next);
    }
    let file = open_relative(at.last().unwrap(), file, DELETE, FILE_NON_DIRECTORY_FILE)?;
    let disposition = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: the live non-directory handle names the leaf itself, not any reparse target.
    // SetFileInformationByHandle reads a correctly sized disposition structure.
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&raw const disposition).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn assert_directory(file: &File) -> io::Result<()> {
    let metadata = file.metadata()?;
    if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a real directory",
        ));
    }
    Ok(())
}

fn open_relative(parent: &File, name: &str, access: u32, kind: u32) -> io::Result<File> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "not a single path component");
    if matches!(name, "" | "." | "..") || name.contains(['/', '\\', ':', '\0']) {
        return Err(invalid());
    }
    let mut units: Vec<_> = name.encode_utf16().collect();
    let bytes = u16::try_from(units.len() * 2).map_err(|_| invalid())?;
    let name = UNICODE_STRING {
        Length: bytes,
        MaximumLength: bytes,
        Buffer: units.as_mut_ptr(),
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &name,
        Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
        SecurityDescriptor: null(),
        SecurityQualityOfService: null(),
    };
    let mut status_block = IO_STATUS_BLOCK::default();
    let mut handle = null_mut();
    // SAFETY: all input buffers and the parent handle outlive the synchronous call. The
    // caller supplies one validated relative component, and reparse resolution is disabled.
    let status = unsafe {
        NtOpenFile(
            &mut handle,
            access | SYNCHRONIZE,
            &attributes,
            &mut status_block,
            SHARE,
            kind | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        )
    };
    if status < 0 {
        // SAFETY: status is the NTSTATUS returned by NtOpenFile.
        return Err(io::Error::from_raw_os_error(
            unsafe { RtlNtStatusToDosError(status) } as i32,
        ));
    }
    // SAFETY: NtOpenFile succeeded and gave ownership of the new handle to this call.
    Ok(unsafe { File::from_raw_handle(handle) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_personal_unlink_refuses_directory_junctions_before_deleting() {
        let root = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let protected = external.path().join("view.json");
        std::fs::write(&protected, "keep").unwrap();
        let nested = root.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        let view = nested.join("view.json");
        std::fs::write(&view, "remove").unwrap();
        unlink_beneath(root.path(), &["nested"], "view.json").unwrap();
        assert!(!view.exists());
        let junction = nested.join("junction");
        let linked = std::process::Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .arg(&junction)
            .arg(external.path())
            .output()
            .unwrap();
        assert!(
            linked.status.success(),
            "{}",
            String::from_utf8_lossy(&linked.stderr)
        );
        assert!(unlink_beneath(root.path(), &["nested", "junction"], "view.json").is_err());
        assert!(unlink_beneath(root.path(), &["nested", ".."], "view.json").is_err());
        assert_eq!(std::fs::read_to_string(protected).unwrap(), "keep");
    }
}
